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
	sglangDistPort = int32(20000)
	rayPortInt     = int32(6379)
)

// NetworkPolicyName returns the deterministic NetworkPolicy name for svc.
func NetworkPolicyName(svcName string) string {
	return svcName + "-netpol"
}

// RenderNetworkPolicy builds a tenant-isolating NetworkPolicy for svc when
// spec.networkPolicy.enabled is true and the service is not Stopped.
func RenderNetworkPolicy(svc *v1.InferenceDeployment) *networkingv1.NetworkPolicy {
	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		return nil
	}
	if svc.Spec.NetworkPolicy == nil || !svc.Spec.NetworkPolicy.Enabled {
		return nil
	}
	cfg := svc.Spec.NetworkPolicy
	tcp := corev1.ProtocolTCP
	servingPort := intstr.FromInt32(EffectiveServingPort(svc))

	// Rule 1: same-namespace peers (EPP, gateway, PD router, and intra-group LWS pods).
	internalPorts := []networkingv1.NetworkPolicyPort{
		{Protocol: &tcp, Port: &servingPort},
	}
	if EffectiveTopology(svc.Spec.Topology) == v1.TopologyMultiNode {
		rp := intstr.FromInt32(rayPortInt)
		sp := intstr.FromInt32(sglangDistPort)
		internalPorts = append(internalPorts,
			networkingv1.NetworkPolicyPort{Protocol: &tcp, Port: &rp},
			networkingv1.NetworkPolicyPort{Protocol: &tcp, Port: &sp},
		)
	}
	for _, ep := range svc.Spec.ExtraPorts {
		proto := ep.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		p := intstr.FromInt32(ep.Port)
		internalPorts = append(internalPorts, networkingv1.NetworkPolicyPort{
			Protocol: &proto,
			Port:     &p,
		})
	}

	ingressRules := []networkingv1.NetworkPolicyIngressRule{{
		From:  []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{}}},
		Ports: internalPorts,
	}}

	// Rule 2: external allowed namespaces (explicit list + monitoring namespace).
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

	if len(allowedNS) > 0 {
		peers := make([]networkingv1.NetworkPolicyPeer, 0, len(allowedNS))
		for _, ns := range allowedNS {
			peers = append(peers, networkingv1.NetworkPolicyPeer{
				NamespaceSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						"kubernetes.io/metadata.name": ns,
					},
				},
			})
		}
		ingressRules = append(ingressRules, networkingv1.NetworkPolicyIngressRule{
			From:  peers,
			Ports: []networkingv1.NetworkPolicyPort{{Protocol: &tcp, Port: &servingPort}},
		})
	}

	// Rule 3: fine-grained peer rules (e.g. cross-namespace RL trainers accessing extraPorts).
	for _, extra := range cfg.ExtraIngressRules {
		peer := networkingv1.NetworkPolicyPeer{}
		if ns := strings.TrimSpace(extra.Namespace); ns != "" {
			peer.NamespaceSelector = &metav1.LabelSelector{
				MatchLabels: map[string]string{
					"kubernetes.io/metadata.name": ns,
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
			for _, ep := range svc.Spec.ExtraPorts {
				addPort(ep.Protocol, ep.Port)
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
			PodSelector: metav1.LabelSelector{
				MatchLabels: map[string]string{
					v1.LabelDeployment: svc.Name,
				},
			},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress:     ingressRules,
		},
	}
}
