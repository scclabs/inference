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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

var (
	defaultEPPCPUReq = resource.MustParse("100m")
	defaultEPPMemReq = resource.MustParse("128Mi")
	defaultEPPCPULim = resource.MustParse("1")
	defaultEPPMemLim = resource.MustParse("1Gi")
)

// InferencePoolName returns the deterministic llm-d InferencePool name for svc.
func InferencePoolName(svcName string) string {
	return "ipool-" + svcName
}

// EPPName returns the deterministic Endpoint Picker Deployment/Service name.
func EPPName(svcName string) string {
	return svcName + "-epp"
}

// PrefillServiceName returns the internal ClusterIP Service name for Disaggregated Prefill pods.
func PrefillServiceName(svcName string) string {
	return svcName + "-prefill"
}

// DecodeServiceName returns the internal ClusterIP Service name for Disaggregated Decode pods.
func DecodeServiceName(svcName string) string {
	return svcName + "-decode"
}

// PDRouterName returns the Deployment name for the Disaggregated P/D router.
func PDRouterName(svcName string) string {
	return svcName + "-pd-router"
}

// EffectiveEPPMode resolves the active EPP mode for svc, falling back to defaultMode
// and finally Dedicated when both are unset.
func EffectiveEPPMode(svc *v1.InferenceDeployment, defaultMode v1.EPPMode) v1.EPPMode {
	if svc.Spec.RoutingAndCache.EPPMode != "" {
		return svc.Spec.RoutingAndCache.EPPMode
	}
	if defaultMode != "" {
		return defaultMode
	}
	return v1.EPPModeDedicated
}

// EPPServiceEndpoint returns the cluster DNS endpoint for svc's active EPP mode.
func EPPServiceEndpoint(svc *v1.InferenceDeployment, defaultMode v1.EPPMode) string {
	if EffectiveEPPMode(svc, defaultMode) == v1.EPPModeDisabled {
		return ""
	}
	return fmt.Sprintf("%s.%s.svc:%d", EPPName(svc.Name), svc.Namespace, DefaultEPPPort)
}

// InferenceObjectiveName returns the deterministic GAIE InferenceObjective name for svc.
func InferenceObjectiveName(svcName string) string {
	return "iobj-" + svcName
}

func renderInferenceObjective(
	svc *v1.InferenceDeployment,
	eppMode v1.EPPMode,
	effectiveStopped bool,
) *unstructured.Unstructured {
	if effectiveStopped || svc.Spec.DesiredState == v1.DesiredStateStopped || eppMode == v1.EPPModeDisabled {
		return nil
	}
	rc := svc.Spec.RoutingAndCache
	if rc.TargetTTFTMilliseconds <= 0 && rc.TargetTPOTMilliseconds <= 0 && rc.Priority == nil {
		return nil
	}
	priority := int64(0)
	if rc.Priority != nil {
		priority = int64(*rc.Priority)
	}
	specMap := map[string]any{
		"poolRef": map[string]any{
			fieldName: InferencePoolName(svc.Name),
		},
		"priority": priority,
	}
	ann := map[string]string{}
	if rc.TargetTTFTMilliseconds > 0 {
		ann["inference.scclabs.dev/target-ttft-ms"] = fmt.Sprintf("%d", rc.TargetTTFTMilliseconds)
	}
	if rc.TargetTPOTMilliseconds > 0 {
		ann["inference.scclabs.dev/target-tpot-ms"] = fmt.Sprintf("%d", rc.TargetTPOTMilliseconds)
	}
	u := newNamespacedUnstructured(
		"inference.networking.x-k8s.io/v1alpha2",
		"InferenceObjective",
		InferenceObjectiveName(svc.Name),
		svc.Namespace,
		WorkloadLabels(svc, roleServing),
		specMap,
	)
	if len(ann) > 0 {
		u.SetAnnotations(ann)
	}
	return u
}

// WorkersHeadlessServiceName returns the deterministic Headless Service name
// selecting every real engine worker Pod across all topologies.
func WorkersHeadlessServiceName(svcName string) string {
	return svcName + "-workers"
}

func renderWorkersHeadlessService(svc *v1.InferenceDeployment, rev string, opts RenderOptions) *corev1.Service {
	if svc.Spec.Discovery == nil || !svc.Spec.Discovery.HeadlessService {
		return nil
	}
	port := EffectiveServingPort(svc)
	ports := make([]corev1.ServicePort, 0, 1+len(svc.Spec.ExtraPorts))
	ports = append(ports, corev1.ServicePort{
		Name:       portNameHTTP,
		Port:       port,
		TargetPort: intstr.FromInt32(port),
		Protocol:   corev1.ProtocolTCP,
	})
	for _, ep := range svc.Spec.ExtraPorts {
		proto := ep.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		ports = append(ports, corev1.ServicePort{
			Name:       ep.Name,
			Port:       ep.Port,
			TargetPort: intstr.FromInt32(ep.Port),
			Protocol:   proto,
		})
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      WorkersHeadlessServiceName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, roleServing, rev, opts),
		},
		Spec: corev1.ServiceSpec{
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: svc.Spec.Discovery.PublishNotReadyAddresses,
			Selector: map[string]string{
				v1.LabelDeployment:   svc.Name,
				v1.LabelEngineWorker: v1.LabelEngineWorkerValue,
			},
			Ports: ports,
		},
	}
}

func renderServingService(svc *v1.InferenceDeployment, rev string, opts RenderOptions) *corev1.Service {
	port := EffectiveServingPort(svc)
	ports := make([]corev1.ServicePort, 0, 1+len(svc.Spec.ExtraPorts))
	ports = append(ports, corev1.ServicePort{
		Name:       portNameHTTP,
		Port:       port,
		TargetPort: intstr.FromInt32(port),
		Protocol:   corev1.ProtocolTCP,
	})
	for _, ep := range svc.Spec.ExtraPorts {
		proto := ep.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		ports = append(ports, corev1.ServicePort{
			Name:       ep.Name,
			Port:       ep.Port,
			TargetPort: intstr.FromInt32(ep.Port),
			Protocol:   proto,
		})
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      svc.Name,
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, roleServing, rev, opts),
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{
				v1.LabelDeployment: svc.Name,
				v1.LabelServing:    v1.LabelServingValue,
			},
			Ports: ports,
		},
	}
}

func renderDisaggregatedPoolServices(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	rev string,
	opts RenderOptions,
) []*corev1.Service {
	if svc.Spec.Topology.Mode != v1.TopologyDisaggregated {
		return nil
	}
	isLWSRole := func(role string) bool {
		for _, rp := range plans {
			if rp.Role == role {
				return rp.WorkloadKind == WorkloadKindLeaderWorkerSet
			}
		}
		return false
	}
	port := EffectiveServingPort(svc)
	var out []*corev1.Service
	if svc.Spec.Topology.PrefillPool != nil {
		sel := map[string]string{
			v1.LabelDeployment: svc.Name,
			v1.LabelRole:       rolePrefill,
			v1.LabelPDRole:     v1.LabelPDRolePrefill,
		}
		if isLWSRole(rolePrefill) {
			sel[v1.LabelLWSNode] = v1.LabelLWSNodeLeader
		}
		out = append(out, &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:      PrefillServiceName(svc.Name),
				Namespace: svc.Namespace,
				Labels:    workloadLabelsWithOptions(svc, rolePrefill, rev, opts),
			},
			Spec: corev1.ServiceSpec{
				Selector: sel,
				Ports: []corev1.ServicePort{{
					Name:       portNameHTTP,
					Port:       port,
					TargetPort: intstr.FromInt32(port),
					Protocol:   corev1.ProtocolTCP,
				}},
			},
		})
	}
	if svc.Spec.Topology.DecodePool != nil {
		sel := map[string]string{
			v1.LabelDeployment: svc.Name,
			v1.LabelRole:       roleDecode,
			v1.LabelPDRole:     v1.LabelPDRoleDecode,
		}
		if isLWSRole(roleDecode) {
			sel[v1.LabelLWSNode] = v1.LabelLWSNodeLeader
		}
		out = append(out, &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:      DecodeServiceName(svc.Name),
				Namespace: svc.Namespace,
				Labels:    workloadLabelsWithOptions(svc, roleDecode, rev, opts),
			},
			Spec: corev1.ServiceSpec{
				Selector: sel,
				Ports: []corev1.ServicePort{{
					Name:       portNameHTTP,
					Port:       port,
					TargetPort: intstr.FromInt32(port),
					Protocol:   corev1.ProtocolTCP,
				}},
			},
		})
	}
	return out
}

func renderEPPServiceAccount(svc *v1.InferenceDeployment, rev string, opts RenderOptions) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      EPPName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, roleEPP, rev, opts),
		},
	}
}

func renderEPPRole(svc *v1.InferenceDeployment, rev string, opts RenderOptions) *rbacv1.Role {
	readOnly := []string{"get", "list", "watch"}
	return &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{
			Name:      EPPName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, roleEPP, rev, opts),
		},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{InferencePoolGroup}, Resources: []string{"inferencepools"}, Verbs: readOnly},
			{APIGroups: []string{""}, Resources: []string{"pods"}, Verbs: readOnly},
			{
				APIGroups: []string{InferenceExtensionGroup},
				Resources: []string{"inferenceobjectives", "inferencemodelrewrites"},
				Verbs:     readOnly,
			},
		},
	}
}

func renderEPPRoleBinding(svc *v1.InferenceDeployment, rev string, opts RenderOptions) *rbacv1.RoleBinding {
	return &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:      EPPName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, roleEPP, rev, opts),
		},
		Subjects: []rbacv1.Subject{{
			Kind:      rbacv1.ServiceAccountKind,
			Name:      EPPName(svc.Name),
			Namespace: svc.Namespace,
		}},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "Role",
			Name:     EPPName(svc.Name),
		},
	}
}

func renderEPPDeployment(
	svc *v1.InferenceDeployment,
	rev string,
	opts RenderOptions,
	effectiveStopped bool,
) *appsv1.Deployment {
	eppName := EPPName(svc.Name)
	eppImg := svc.Spec.RoutingAndCache.EPPImage
	if eppImg == "" {
		eppImg = DefaultEPPImage
	}
	replicas := int32(1)
	if effectiveStopped || svc.Spec.DesiredState == v1.DesiredStateStopped {
		replicas = 0
	}
	labels := workloadLabelsWithOptions(svc, roleEPP, rev, opts)

	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      eppName,
			Namespace: svc.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					v1.LabelDeployment: svc.Name,
					v1.LabelRole:       roleEPP,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					ServiceAccountName: EPPName(svc.Name),
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot:   new(true),
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []corev1.Container{{
						Name:  "epp",
						Image: eppImg,
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false),
							ReadOnlyRootFilesystem:   new(true),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
						},
						Resources: corev1.ResourceRequirements{
							Requests: corev1.ResourceList{
								corev1.ResourceCPU:    defaultEPPCPUReq.DeepCopy(),
								corev1.ResourceMemory: defaultEPPMemReq.DeepCopy(),
							},
							Limits: corev1.ResourceList{
								corev1.ResourceCPU:    defaultEPPCPULim.DeepCopy(),
								corev1.ResourceMemory: defaultEPPMemLim.DeepCopy(),
							},
						},
						Args: []string{
							"--pool-name=" + InferencePoolName(svc.Name),
							"--pool-namespace=" + svc.Namespace,
							"--pool-group=" + InferencePoolGroup,
							fmt.Sprintf("--grpc-port=%d", DefaultEPPPort),
							fmt.Sprintf("--grpc-health-port=%d", DefaultEPPHealthPort),
							"--metrics-endpoint-auth=false",
							"--tracing=false",
						},
						Ports: []corev1.ContainerPort{
							{Name: portNameGRPC, ContainerPort: DefaultEPPPort, Protocol: corev1.ProtocolTCP},
							{Name: "grpc-health", ContainerPort: DefaultEPPHealthPort, Protocol: corev1.ProtocolTCP},
							{Name: "metrics", ContainerPort: DefaultEPPMetricsPort, Protocol: corev1.ProtocolTCP},
						},
						LivenessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{
								TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString("grpc-health")},
							},
							InitialDelaySeconds: 5,
							PeriodSeconds:       10,
						},
						ReadinessProbe: &corev1.Probe{
							ProbeHandler: corev1.ProbeHandler{
								TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString(portNameGRPC)},
							},
							InitialDelaySeconds: 5,
							PeriodSeconds:       5,
						},
					}},
				},
			},
		},
	}
}

func renderEPPService(svc *v1.InferenceDeployment, rev string, opts RenderOptions) *corev1.Service {
	eppName := EPPName(svc.Name)
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      eppName,
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, roleEPP, rev, opts),
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{
				v1.LabelDeployment: svc.Name,
				v1.LabelRole:       roleEPP,
			},
			Ports: []corev1.ServicePort{{
				Name:       portNameGRPC,
				Port:       DefaultEPPPort,
				TargetPort: intstr.FromInt32(DefaultEPPPort),
				Protocol:   corev1.ProtocolTCP,
			}},
		},
	}
}

func renderInferencePool(svc *v1.InferenceDeployment, eppMode v1.EPPMode) *unstructured.Unstructured {
	if eppMode == v1.EPPModeDisabled {
		return nil
	}
	eppRef := map[string]any{
		fieldName: EPPName(svc.Name),
		fieldKind: "Service",
		fieldPort: map[string]any{
			"number": int64(DefaultEPPPort),
		},
	}
	pool := newNamespacedUnstructured(
		"inference.networking.k8s.io/v1",
		kindInferencePool,
		InferencePoolName(svc.Name),
		svc.Namespace,
		WorkloadLabels(svc, roleServing),
		map[string]any{
			"selector": map[string]any{
				"matchLabels": map[string]any{
					v1.LabelDeployment: svc.Name,
					v1.LabelServing:    v1.LabelServingValue,
				},
			},
			"targetPorts": []any{
				map[string]any{"number": int64(EffectiveServingPort(svc))},
			},
			"endpointPickerRef": eppRef,
		},
	)
	if svc.Spec.Topology.Mode == v1.TopologyDisaggregated {
		ann := map[string]string{
			"inference.scclabs.dev/disaggregated":   "true",
			"inference.scclabs.dev/prefill-service": PrefillServiceName(svc.Name),
			"inference.scclabs.dev/decode-service":  DecodeServiceName(svc.Name),
		}
		if svc.Spec.Topology.KVTransferBackend != "" {
			ann["inference.scclabs.dev/kv-transfer-backend"] = svc.Spec.Topology.KVTransferBackend
		}
		if IsDisaggregatedRouterEnabled(svc) {
			ann["inference.scclabs.dev/pd-router"] = PDRouterName(svc.Name)
		}
		pool.SetAnnotations(ann)
	}
	return pool
}
