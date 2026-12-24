/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package compiler

import (
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const (
	sglangDistPort             = int32(20000)
	rayPortInt                 = int32(6379)
	labelNamespaceMetadataName = "kubernetes.io/metadata.name"
)

// NetworkPolicyName returns the deterministic worker NetworkPolicy name for svc.
func NetworkPolicyName(svcName string) string {
	return svcName + "-netpol"
}

// EPPNetworkPolicyName returns the deterministic Dedicated EPP NetworkPolicy name for svc.
func EPPNetworkPolicyName(svcName string) string {
	return svcName + "-epp-netpol"
}

func renderNetworkPolicies(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	eppMode v1.EPPMode,
	effectiveStopped bool,
) []*networkingv1.NetworkPolicy {
	if effectiveStopped || svc.Spec.Suspend {
		return nil
	}
	if svc.Spec.NetworkPolicy == nil || !svc.Spec.NetworkPolicy.Enabled {
		return nil
	}
	out := []*networkingv1.NetworkPolicy{
		renderWorkerNetworkPolicy(svc, plans),
	}
	if eppMode == v1.EPPModeDedicated {
		out = append(out, renderEPPNetworkPolicy(svc))
	}
	return out
}

func renderWorkerNetworkPolicy(svc *v1.InferenceDeployment, plans []RolePlan) *networkingv1.NetworkPolicy {
	cfg := svc.Spec.NetworkPolicy
	tcp := corev1.ProtocolTCP
	servingPort := intstr.FromInt32(EffectiveServingPort(svc))

	internalPorts := []networkingv1.NetworkPolicyPort{
		{Protocol: &tcp, Port: &servingPort},
	}
	hasMultiNode := false
	for _, rp := range plans {
		if rp.WorkloadKind == WorkloadKindLeaderWorkerSet {
			hasMultiNode = true
			break
		}
	}
	if hasMultiNode {
		rp := intstr.FromInt32(rayPortInt)
		sp := intstr.FromInt32(sglangDistPort)
		internalPorts = append(internalPorts,
			networkingv1.NetworkPolicyPort{Protocol: &tcp, Port: &rp},
			networkingv1.NetworkPolicyPort{Protocol: &tcp, Port: &sp},
		)
	}
	addInternalPort := func(ep v1.ContainerPortSpec) {
		proto := ep.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		p := intstr.FromInt32(ep.ContainerPort)
		internalPorts = append(internalPorts, networkingv1.NetworkPolicyPort{
			Protocol: &proto,
			Port:     &p,
		})
	}
	for _, ep := range svc.Spec.Ports {
		addInternalPort(ep)
	}
	for _, rp := range plans {
		for _, ep := range rp.Ports {
			addInternalPort(ep)
		}
	}
	for _, sc := range svc.Spec.Sidecars {
		for _, ep := range sc.Ports {
			addInternalPort(ep)
		}
	}

	// Rule 0: Intra-deployment peers (same InferenceDeployment) are permitted on serving,
	// distributed (Ray 6379 / SGLang 20000), and extraPorts — never exposing Ray/SGLang or
	// extraPorts to unrelated pods in the same namespace.
	intraPeer := networkingv1.NetworkPolicyPeer{
		PodSelector: &metav1.LabelSelector{
			MatchLabels: map[string]string{
				v1.LabelDeployment: svc.Name,
			},
		},
	}
	ingressRules := []networkingv1.NetworkPolicyIngressRule{
		{
			From:  []networkingv1.NetworkPolicyPeer{intraPeer},
			Ports: internalPorts,
		},
		// Rule 1: Same-namespace clients (e.g., local EPP, callers) may only reach servingPort.
		{
			From:  []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{}}},
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: &servingPort}},
		},
	}
	// MultiNode / Disaggregated sibling pods require ephemeral intra-deployment TCP ports
	// (Ray object-manager/workers, c10d MASTER_PORT 29500, NCCL/ZMQ, NIXL/Mooncake KV transfer).
	if hasMultiNode || IsDisaggregatedDeployment(svc) || len(plans) > 1 {
		ingressRules = append(ingressRules, networkingv1.NetworkPolicyIngressRule{
			From: []networkingv1.NetworkPolicyPeer{intraPeer},
		})
	}

	allowedNS := collectAllowedIngressNamespaces(svc, cfg)
	if len(allowedNS) > 0 {
		peers := make([]networkingv1.NetworkPolicyPeer, 0, len(allowedNS))
		for _, ns := range allowedNS {
			peers = append(peers, networkingv1.NetworkPolicyPeer{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						labelNamespaceMetadataName: ns,
					},
				},
			})
		}
		ingressRules = append(ingressRules, networkingv1.NetworkPolicyIngressRule{
			From:  peers,
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: &servingPort}},
		})
	}

	for _, extra := range cfg.ExtraIngressRules {
		peer := networkingv1.NetworkPolicyPeer{}
		if ns := strings.TrimSpace(extra.Namespace); ns != "" {
			peer.NamespaceSelector = &metav1.LabelSelector{
				MatchLabels: map[string]string{
					labelNamespaceMetadataName: ns,
				},
			}
		}
		if extra.PodSelector != nil {
			peer.PodSelector = extra.PodSelector.DeepCopy()
		}
		var rulePorts []networkingv1.NetworkPolicyPort
		seenPorts := map[string]struct{}{}
		addPort := func(proto corev1.Protocol, portNum int32) {
			if proto == "" {
				proto = corev1.ProtocolTCP
			}
			key := fmt.Sprintf("%s:%d", proto, portNum)
			if _, ok := seenPorts[key]; ok {
				return
			}
			seenPorts[key] = struct{}{}
			p := intstr.FromInt32(portNum)
			pr := proto
			rulePorts = append(rulePorts, networkingv1.NetworkPolicyPort{Protocol: &pr, Port: &p})
		}
		if extra.AllowExtraPorts {
			addPort(corev1.ProtocolTCP, EffectiveServingPort(svc))
			for _, ep := range svc.Spec.Ports {
				addPort(ep.Protocol, ep.ContainerPort)
			}
			for _, rp := range plans {
				for _, ep := range rp.Ports {
					addPort(ep.Protocol, ep.ContainerPort)
				}
			}
			for _, sc := range svc.Spec.Sidecars {
				for _, ep := range sc.Ports {
					addPort(ep.Protocol, ep.ContainerPort)
				}
			}
		}
		for _, ep := range extra.Ports {
			addPort(ep.Protocol, ep.Port)
		}
		if len(rulePorts) > 0 {
			ingressRules = append(ingressRules, networkingv1.NetworkPolicyIngressRule{
				From:  []networkingv1.NetworkPolicyPeer{peer},
				Ports: rulePorts,
			})
		}
	}

	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      NetworkPolicyName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    WorkloadLabels(svc, roleServing),
		},
		Spec: networkingv1.NetworkPolicySpec{
			// Strictly exclude role=epp so Dedicated EPP gRPC port 9002 is never blocked
			// by the worker NetworkPolicy; Dedicated EPP has its own dedicated policy below.
			PodSelector: metav1.LabelSelector{
				MatchLabels: map[string]string{
					v1.LabelDeployment: svc.Name,
				},
				MatchExpressions: []metav1.LabelSelectorRequirement{{
					Key:      v1.LabelRole,
					Operator: metav1.LabelSelectorOpNotIn,
					Values:   []string{roleEPP},
				}},
			},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress:     ingressRules,
		},
	}
}

func renderEPPNetworkPolicy(svc *v1.InferenceDeployment) *networkingv1.NetworkPolicy {
	cfg := svc.Spec.NetworkPolicy
	tcp := corev1.ProtocolTCP
	grpcPort := intstr.FromInt32(DefaultEPPPort)
	metricsPort := intstr.FromInt32(DefaultEPPMetricsPort)

	grpcPeers := []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{}}}
	for _, ns := range cfg.AllowedIngressNamespaces {
		if ns = strings.TrimSpace(ns); ns != "" && ns != svc.Namespace {
			grpcPeers = append(grpcPeers, networkingv1.NetworkPolicyPeer{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						labelNamespaceMetadataName: ns,
					},
				},
			})
		}
	}
	rules := []networkingv1.NetworkPolicyIngressRule{{
		From:  grpcPeers,
		Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: &grpcPort}},
	}}
	if monNS := strings.TrimSpace(cfg.MonitoringNamespace); monNS != "" {
		rules = append(rules, networkingv1.NetworkPolicyIngressRule{
			From: []networkingv1.NetworkPolicyPeer{{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						labelNamespaceMetadataName: monNS,
					},
				},
			}},
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: &metricsPort}},
		})
	}
	return &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{
			Name:      EPPNetworkPolicyName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    WorkloadLabels(svc, roleEPP),
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{
				MatchLabels: map[string]string{
					v1.LabelDeployment: svc.Name,
					v1.LabelRole:       roleEPP,
				},
			},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress:     rules,
		},
	}
}

func collectAllowedIngressNamespaces(svc *v1.InferenceDeployment, cfg *v1.InferNetworkPolicySpec) []string {
	allowedNS := make([]string, 0, len(cfg.AllowedIngressNamespaces)+1)
	addNS := func(ns string) {
		ns = strings.TrimSpace(ns)
		if ns == "" || ns == svc.Namespace || slices.Contains(allowedNS, ns) {
			return
		}
		allowedNS = append(allowedNS, ns)
	}
	for _, ns := range cfg.AllowedIngressNamespaces {
		addNS(ns)
	}
	addNS(cfg.MonitoringNamespace)
	return allowedNS
}
