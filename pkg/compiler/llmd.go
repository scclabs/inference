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
	"strings"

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
	if effectiveStopped || svc.Spec.Suspend || eppMode == v1.EPPModeDisabled {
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
		WorkloadLabels(svc, primaryRoleLabel(svc)),
		specMap,
	)
	if len(ann) > 0 {
		u.SetAnnotations(ann)
	}
	return u
}

func primaryRoleLabel(svc *v1.InferenceDeployment) string {
	if svc != nil && len(svc.Spec.Roles) > 0 {
		return svc.Spec.Roles[0].Name
	}
	return roleServing
}

// WorkersHeadlessServiceName returns the deterministic Headless Service name
// selecting every real engine worker Pod across all roles.
func WorkersHeadlessServiceName(svcName string) string {
	return svcName + "-workers"
}

// ExposedPortServiceName returns the deterministic ClusterIP Service name for an
// exposed role or sidecar ContainerPortSpec.
func ExposedPortServiceName(svcName, roleName string, isPrimarySingle bool, portName string) string {
	var base string
	if isPrimarySingle {
		base = svcName + "-" + portName
	} else {
		base = svcName + "-" + roleName + "-" + portName
	}
	if len(base) <= 63 {
		return base
	}
	return strings.TrimRight(base[:63], "-")
}

func collectAllExtraServicePorts(svc *v1.InferenceDeployment, plans []RolePlan) []corev1.ServicePort {
	servingPort := EffectiveServingPort(svc)
	ports := make([]corev1.ServicePort, 0, 1+len(svc.Spec.Ports))
	ports = append(ports, corev1.ServicePort{
		Name:       portNameHTTP,
		Port:       servingPort,
		TargetPort: intstr.FromInt32(servingPort),
		Protocol:   corev1.ProtocolTCP,
	})
	seenNames := map[string]struct{}{portNameHTTP: {}}
	seenNums := map[string]struct{}{fmt.Sprintf("%s:%d", corev1.ProtocolTCP, servingPort): {}}
	addPort := func(ep v1.ContainerPortSpec) {
		proto := ep.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		key := fmt.Sprintf("%s:%d", proto, ep.ContainerPort)
		if _, dupN := seenNames[ep.Name]; dupN {
			return
		}
		if _, dupP := seenNums[key]; dupP {
			return
		}
		seenNames[ep.Name] = struct{}{}
		seenNums[key] = struct{}{}
		sp := corev1.ServicePort{
			Name:       ep.Name,
			Port:       ep.ContainerPort,
			TargetPort: intstr.FromInt32(ep.ContainerPort),
			Protocol:   proto,
		}
		if ep.AppProtocol != "" {
			ap := ep.AppProtocol
			sp.AppProtocol = &ap
		}
		ports = append(ports, sp)
	}
	for _, ep := range svc.Spec.Ports {
		addPort(ep)
	}
	for _, rp := range plans {
		for _, ep := range rp.Ports {
			addPort(ep)
		}
	}
	return ports
}

func renderWorkersHeadlessService(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	rev string,
	opts RenderOptions,
) *corev1.Service {
	if svc.Spec.Discovery == nil || !svc.Spec.Discovery.HeadlessService {
		return nil
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      WorkersHeadlessServiceName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, primaryRoleLabel(svc), v1.RoleKindServing, rev, opts),
		},
		Spec: corev1.ServiceSpec{
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: svc.Spec.Discovery.PublishNotReadyAddresses,
			Selector: map[string]string{
				v1.LabelDeployment:   svc.Name,
				v1.LabelEngineWorker: v1.LabelEngineWorkerValue,
			},
			Ports: collectAllExtraServicePorts(svc, plans),
		},
	}
}

func renderServingService(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	rev string,
	opts RenderOptions,
) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      svc.Name,
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, primaryRoleLabel(svc), v1.RoleKindServing, rev, opts),
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{
				v1.LabelDeployment: svc.Name,
				v1.LabelServing:    v1.LabelServingValue,
			},
			Ports: collectAllExtraServicePorts(svc, plans),
		},
	}
}

func renderRoleInternalServices(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	rev string,
	opts RenderOptions,
) []*corev1.Service {
	port := EffectiveServingPort(svc)
	var out []*corev1.Service
	for _, rp := range plans {
		if rp.IsPrimarySingle || !rp.IsEngineWorker {
			continue
		}
		sel := map[string]string{
			v1.LabelDeployment: svc.Name,
			v1.LabelRole:       rp.Role,
		}
		switch rp.Kind {
		case v1.RoleKindPrefill:
			sel[v1.LabelPDRole] = v1.LabelPDRolePrefill
		case v1.RoleKindDecode:
			sel[v1.LabelPDRole] = v1.LabelPDRoleDecode
		}
		if rp.WorkloadKind == WorkloadKindLeaderWorkerSet {
			sel[v1.LabelLWSNode] = v1.LabelLWSNodeLeader
		}
		svcPorts := []corev1.ServicePort{{
			Name:       portNameHTTP,
			Port:       port,
			TargetPort: intstr.FromInt32(port),
			Protocol:   corev1.ProtocolTCP,
		}}
		for _, ep := range rp.Ports {
			proto := ep.Protocol
			if proto == "" {
				proto = corev1.ProtocolTCP
			}
			sp := corev1.ServicePort{
				Name:       ep.Name,
				Port:       ep.ContainerPort,
				TargetPort: intstr.FromInt32(ep.ContainerPort),
				Protocol:   proto,
			}
			if ep.AppProtocol != "" {
				ap := ep.AppProtocol
				sp.AppProtocol = &ap
			}
			svcPorts = append(svcPorts, sp)
		}
		out = append(out, &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:      rp.ServiceName,
				Namespace: svc.Namespace,
				Labels:    workloadLabelsWithOptions(svc, rp.Role, rp.Kind, rev, opts),
			},
			Spec: corev1.ServiceSpec{
				Selector: sel,
				Ports:    svcPorts,
			},
		})
	}
	return out
}

func renderExposedPortServices(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	rev string,
	opts RenderOptions,
) ([]*corev1.Service, []v1.ServiceEndpoint) {
	var svcs []*corev1.Service
	var endpoints []v1.ServiceEndpoint
	seenSvcNames := map[string]struct{}{}

	emit := func(rp RolePlan, p v1.ContainerPortSpec) {
		if !p.Expose {
			return
		}
		svcName := ExposedPortServiceName(svc.Name, rp.Role, rp.IsPrimarySingle, p.Name)
		if _, dup := seenSvcNames[svcName]; dup {
			return
		}
		seenSvcNames[svcName] = struct{}{}
		proto := p.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		sel := map[string]string{
			v1.LabelDeployment: svc.Name,
			v1.LabelRole:       rp.Role,
		}
		if rp.WorkloadKind == WorkloadKindLeaderWorkerSet && p.EffectiveExposeTarget() == v1.PortExposeTargetLeader {
			sel[v1.LabelLWSNode] = v1.LabelLWSNodeLeader
		}
		sp := corev1.ServicePort{
			Name:       p.Name,
			Port:       p.ContainerPort,
			TargetPort: intstr.FromInt32(p.ContainerPort),
			Protocol:   proto,
		}
		if p.AppProtocol != "" {
			ap := p.AppProtocol
			sp.AppProtocol = &ap
		}
		svcs = append(svcs, &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:      svcName,
				Namespace: svc.Namespace,
				Labels:    workloadLabelsWithOptions(svc, rp.Role, rp.Kind, rev, opts),
			},
			Spec: corev1.ServiceSpec{
				Selector: sel,
				Ports:    []corev1.ServicePort{sp},
			},
		})
		scheme := p.AppProtocol
		if scheme == "" {
			scheme = strings.ToLower(string(proto))
		}
		endpoints = append(endpoints, v1.ServiceEndpoint{
			Name:        p.Name,
			Role:        rp.Role,
			ServiceName: svcName,
			Port:        p.ContainerPort,
			Protocol:    proto,
			AppProtocol: p.AppProtocol,
			URL:         fmt.Sprintf("%s://%s.%s.svc:%d", scheme, svcName, svc.Namespace, p.ContainerPort),
		})
	}

	for _, rp := range plans {
		for _, p := range rp.Ports {
			emit(rp, p)
		}
		if !rp.IsEngineWorker {
			continue
		}
		for i := range svc.Spec.Sidecars {
			sc := &svc.Spec.Sidecars[i]
			if !auxMatchesRole(sc.Roles, sc.LeaderOnly, rp.Role, MultiNodeRoleLeader) {
				continue
			}
			for _, p := range sc.Ports {
				emit(rp, p)
			}
		}
	}
	return svcs, endpoints
}

func buildDeploymentEndpoints(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	eppMode v1.EPPMode,
	portEndpoints []v1.ServiceEndpoint,
) []v1.ServiceEndpoint {
	port := EffectiveServingPort(svc)
	out := make([]v1.ServiceEndpoint, 0, 2+len(plans)+len(portEndpoints))
	out = append(out, v1.ServiceEndpoint{
		Name:        portNameHTTP,
		ServiceName: svc.Name,
		Port:        port,
		Protocol:    corev1.ProtocolTCP,
		AppProtocol: portNameHTTP,
		URL:         fmt.Sprintf("http://%s.%s.svc:%d", svc.Name, svc.Namespace, port),
	})
	for _, rp := range plans {
		if rp.IsPrimarySingle || !rp.IsEngineWorker {
			continue
		}
		out = append(out, v1.ServiceEndpoint{
			Name:        rp.Role,
			Role:        rp.Role,
			ServiceName: rp.ServiceName,
			Port:        port,
			Protocol:    corev1.ProtocolTCP,
			AppProtocol: portNameHTTP,
			URL:         fmt.Sprintf("http://%s.%s.svc:%d", rp.ServiceName, svc.Namespace, port),
		})
	}
	if svc.Spec.Discovery != nil && svc.Spec.Discovery.HeadlessService {
		wName := WorkersHeadlessServiceName(svc.Name)
		out = append(out, v1.ServiceEndpoint{
			Name:        "workers",
			ServiceName: wName,
			Port:        port,
			Protocol:    corev1.ProtocolTCP,
			AppProtocol: portNameHTTP,
			URL:         fmt.Sprintf("http://%s.%s.svc:%d", wName, svc.Namespace, port),
		})
	}
	if eppMode == v1.EPPModeDedicated {
		eName := EPPName(svc.Name)
		out = append(out, v1.ServiceEndpoint{
			Name:        roleEPP,
			Role:        roleEPP,
			ServiceName: eName,
			Port:        DefaultEPPPort,
			Protocol:    corev1.ProtocolTCP,
			AppProtocol: "grpc",
			URL:         fmt.Sprintf("grpc://%s.%s.svc:%d", eName, svc.Namespace, DefaultEPPPort),
		})
	}
	out = append(out, portEndpoints...)
	return out
}

func renderEPPServiceAccount(svc *v1.InferenceDeployment, rev string, opts RenderOptions) *corev1.ServiceAccount {
	return &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      EPPName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, roleEPP, "", rev, opts),
		},
	}
}

func renderEPPRole(svc *v1.InferenceDeployment, rev string, opts RenderOptions) *rbacv1.Role {
	readOnly := []string{"get", "list", "watch"}
	return &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{
			Name:      EPPName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, roleEPP, "", rev, opts),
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
			Labels:    workloadLabelsWithOptions(svc, roleEPP, "", rev, opts),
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
	if effectiveStopped || svc.Spec.Suspend {
		replicas = 0
	}
	labels := workloadLabelsWithOptions(svc, roleEPP, "", rev, opts)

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
			Labels:    workloadLabelsWithOptions(svc, roleEPP, "", rev, opts),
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

func renderInferencePool(svc *v1.InferenceDeployment, plans []RolePlan, eppMode v1.EPPMode) *unstructured.Unstructured {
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
		WorkloadLabels(svc, primaryRoleLabel(svc)),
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
	if IsDisaggregatedDeployment(svc) {
		ann := map[string]string{
			"inference.scclabs.dev/disaggregated": "true",
		}
		for _, rp := range plans {
			switch rp.Kind {
			case v1.RoleKindPrefill:
				if _, set := ann["inference.scclabs.dev/prefill-service"]; !set {
					ann["inference.scclabs.dev/prefill-service"] = rp.ServiceName
				}
			case v1.RoleKindDecode:
				if _, set := ann["inference.scclabs.dev/decode-service"]; !set {
					ann["inference.scclabs.dev/decode-service"] = rp.ServiceName
				}
			case v1.RoleKindRouter:
				if _, set := ann["inference.scclabs.dev/pd-router"]; !set {
					ann["inference.scclabs.dev/pd-router"] = rp.WorkloadName
				}
			}
		}
		if svc.Spec.KVTransferBackend != "" {
			ann["inference.scclabs.dev/kv-transfer-backend"] = svc.Spec.KVTransferBackend
		}
		pool.SetAnnotations(ann)
	}
	return pool
}
