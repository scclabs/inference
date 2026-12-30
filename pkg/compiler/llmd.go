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

func externalEPPServiceAccount(opts RenderOptions) string {
	return strings.TrimSpace(opts.EPPServiceAccountName)
}

// EffectiveEPPEnabled resolves whether InferencePool and Dedicated EPP are active for svc.
func EffectiveEPPEnabled(svc *v1.InferenceDeployment, defaultEnabled bool) bool {
	if svc != nil && svc.Spec.EPP != nil && svc.Spec.EPP.Enabled != nil {
		return *svc.Spec.EPP.Enabled
	}
	return defaultEnabled
}

// EPPServiceEndpoint returns the cluster DNS endpoint for svc's Dedicated EPP when enabled.
func EPPServiceEndpoint(svc *v1.InferenceDeployment, defaultEnabled bool) string {
	if !EffectiveEPPEnabled(svc, defaultEnabled) {
		return ""
	}
	return fmt.Sprintf("%s.%s.svc:%d", EPPName(svc.Name), svc.Namespace, DefaultEPPPort)
}

func inferenceObjectiveName(svcName string) string {
	return "iobj-" + svcName
}

func renderInferenceObjective(
	svc *v1.InferenceDeployment,
	rev string,
	opts RenderOptions,
	eppEnabled bool,
	effectiveStopped bool,
) *unstructured.Unstructured {
	if !eppEnabled || effectiveStopped || svc.Spec.Suspend || svc.Spec.EPP == nil || svc.Spec.EPP.Priority == nil {
		return nil
	}
	specMap := map[string]any{
		"poolRef": map[string]any{
			fieldName: InferencePoolName(svc.Name),
		},
		"priority": int64(*svc.Spec.EPP.Priority),
	}
	return newNamespacedUnstructured(
		"inference.networking.x-k8s.io/v1alpha2",
		"InferenceObjective",
		inferenceObjectiveName(svc.Name),
		svc.Namespace,
		workloadLabelsWithOptions(svc, primaryRoleLabel(svc), rev, opts),
		specMap,
	)
}

func primaryRoleLabel(svc *v1.InferenceDeployment) string {
	if svc != nil && len(svc.Spec.Roles) > 0 {
		return svc.Spec.Roles[0].Name
	}
	return roleServing
}

func workersHeadlessServiceName(svcName string) string {
	return svcName + "-workers"
}

func exposedPortServiceName(svcName, roleName string, isPrimarySingle bool, portName string) string {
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

func servingServicePorts(svc *v1.InferenceDeployment) []corev1.ServicePort {
	servingPorts := EffectiveServingPorts(svc)
	out := make([]corev1.ServicePort, 0, len(servingPorts))
	for idx, p := range servingPorts {
		out = append(out, corev1.ServicePort{
			Name:       servingPortName(idx, p),
			Port:       p,
			TargetPort: intstr.FromInt32(p),
			Protocol:   corev1.ProtocolTCP,
		})
	}
	return out
}

func collectRoleAndServingPorts(svc *v1.InferenceDeployment, plans []RolePlan) []corev1.ServicePort {
	ports := servingServicePorts(svc)
	seenNames := make(map[string]struct{}, len(ports)+4)
	seenNums := make(map[string]struct{}, len(ports)+4)
	for _, sp := range ports {
		seenNames[sp.Name] = struct{}{}
		seenNums[fmt.Sprintf("%s:%d", sp.Protocol, sp.Port)] = struct{}{}
	}
	for _, rp := range plans {
		appendContainerServicePorts(&ports, rp.Ports, seenNames, seenNums)
		appendMatchingSidecarServicePorts(&ports, svc, rp.Role, seenNames, seenNums)
	}
	return ports
}

func appendMatchingSidecarServicePorts(
	dst *[]corev1.ServicePort,
	svc *v1.InferenceDeployment,
	roleName string,
	seenNames, seenNums map[string]struct{},
) {
	if svc == nil {
		return
	}
	for i := range svc.Spec.Sidecars {
		sc := &svc.Spec.Sidecars[i]
		if !auxMatchesRole(sc.Roles, sc.LeaderOnly, roleName, MultiNodeRoleLeader) {
			continue
		}
		appendContainerServicePorts(dst, sc.Ports, seenNames, seenNums)
	}
}

func appendContainerServicePorts(
	dst *[]corev1.ServicePort,
	specs []v1.ContainerPortSpec,
	seenNames, seenNums map[string]struct{},
) {
	for _, ep := range specs {
		proto := ep.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		key := fmt.Sprintf("%s:%d", proto, ep.ContainerPort)
		if _, dupP := seenNums[key]; dupP {
			continue
		}
		name := ep.Name
		if _, dupN := seenNames[name]; dupN {
			name = disambiguateServicePortName(ep.ContainerPort, seenNames)
		}
		seenNames[name] = struct{}{}
		seenNums[key] = struct{}{}
		sp := corev1.ServicePort{
			Name:       name,
			Port:       ep.ContainerPort,
			TargetPort: intstr.FromInt32(ep.ContainerPort),
			Protocol:   proto,
		}
		if ep.AppProtocol != "" {
			ap := ep.AppProtocol
			sp.AppProtocol = &ap
		}
		*dst = append(*dst, sp)
	}
}

func disambiguateServicePortName(port int32, seen map[string]struct{}) string {
	candidate := fmt.Sprintf("p-%d", port)
	if _, dup := seen[candidate]; !dup {
		return candidate
	}
	for seq := 1; ; seq++ {
		candidate = fmt.Sprintf("p%d-%d", seq, port)
		if _, dup := seen[candidate]; !dup {
			return candidate
		}
	}
}

func renderWorkersHeadlessService(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	rev string,
	opts RenderOptions,
) *corev1.Service {
	if !svc.Spec.HeadlessService {
		return nil
	}
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      workersHeadlessServiceName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, primaryRoleLabel(svc), rev, opts),
		},
		Spec: corev1.ServiceSpec{
			ClusterIP:                corev1.ClusterIPNone,
			PublishNotReadyAddresses: true,
			Selector: map[string]string{
				v1.LabelDeployment:   svc.Name,
				v1.LabelEngineWorker: v1.LabelEngineWorkerValue,
			},
			Ports: collectRoleAndServingPorts(svc, plans),
		},
	}
}

// renderServingService renders the primary <name> Service exposing ONLY spec.servingPorts
// across pods carrying inference.scclabs.dev/serving=true.
func renderServingService(
	svc *v1.InferenceDeployment,
	rev string,
	opts RenderOptions,
) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      svc.Name,
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, primaryRoleLabel(svc), rev, opts),
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{
				v1.LabelDeployment: svc.Name,
				v1.LabelServing:    v1.LabelServingValue,
			},
			Ports: servingServicePorts(svc),
		},
	}
}

func renderRoleInternalServices(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	rev string,
	opts RenderOptions,
) []*corev1.Service {
	var out []*corev1.Service
	for _, rp := range plans {
		if rp.IsPrimarySingle {
			continue
		}
		sel := map[string]string{
			v1.LabelDeployment: svc.Name,
			v1.LabelRole:       rp.Role,
		}
		if rp.WorkloadKind == WorkloadKindLeaderWorkerSet {
			sel[v1.LabelLWSNode] = v1.LabelLWSNodeLeader
		}
		svcPorts := servingServicePorts(svc)
		seenNames := make(map[string]struct{}, len(svcPorts)+len(rp.Ports))
		seenNums := make(map[string]struct{}, len(svcPorts)+len(rp.Ports))
		for _, sp := range svcPorts {
			seenNames[sp.Name] = struct{}{}
			seenNums[fmt.Sprintf("%s:%d", sp.Protocol, sp.Port)] = struct{}{}
		}
		appendContainerServicePorts(&svcPorts, rp.Ports, seenNames, seenNums)
		appendMatchingSidecarServicePorts(&svcPorts, svc, rp.Role, seenNames, seenNums)

		out = append(out, &corev1.Service{
			ObjectMeta: metav1.ObjectMeta{
				Name:      rp.ServiceName,
				Namespace: svc.Namespace,
				Labels:    workloadLabelsWithOptions(svc, rp.Role, rev, opts),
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

	emit := func(rp RolePlan, p v1.ContainerPortSpec, forceLeader bool) {
		if !p.Expose {
			return
		}
		svcName := exposedPortServiceName(svc.Name, rp.Role, rp.IsPrimarySingle, p.Name)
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
		targetLeader := forceLeader || p.EffectiveExposeTarget() == v1.PortExposeTargetLeader
		if rp.WorkloadKind == WorkloadKindLeaderWorkerSet && targetLeader {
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
				Labels:    workloadLabelsWithOptions(svc, rp.Role, rev, opts),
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
			emit(rp, p, false)
		}
		for i := range svc.Spec.Sidecars {
			sc := &svc.Spec.Sidecars[i]
			if !auxMatchesRole(sc.Roles, sc.LeaderOnly, rp.Role, MultiNodeRoleLeader) {
				continue
			}
			for _, p := range sc.Ports {
				emit(rp, p, sc.LeaderOnly)
			}
		}
	}
	return svcs, endpoints
}

func buildDeploymentEndpoints(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	eppEnabled bool,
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
		if rp.IsPrimarySingle {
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
	if svc.Spec.HeadlessService {
		wName := workersHeadlessServiceName(svc.Name)
		out = append(out, v1.ServiceEndpoint{
			Name:        "workers",
			ServiceName: wName,
			Port:        port,
			Protocol:    corev1.ProtocolTCP,
			AppProtocol: portNameHTTP,
			URL:         fmt.Sprintf("http://%s.%s.svc:%d", wName, svc.Namespace, port),
		})
	}
	if eppEnabled {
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
	eppImg := DefaultEPPImage
	if strings.TrimSpace(opts.DefaultEPPImage) != "" {
		eppImg = strings.TrimSpace(opts.DefaultEPPImage)
	}
	replicas := int32(1)
	var extraArgs []string
	var env []corev1.EnvVar
	var volumes []corev1.Volume
	var mounts []corev1.VolumeMount
	res := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    defaultEPPCPUReq.DeepCopy(),
			corev1.ResourceMemory: defaultEPPMemReq.DeepCopy(),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    defaultEPPCPULim.DeepCopy(),
			corev1.ResourceMemory: defaultEPPMemLim.DeepCopy(),
		},
	}

	if epp := svc.Spec.EPP; epp != nil {
		if strings.TrimSpace(epp.Image) != "" {
			eppImg = strings.TrimSpace(epp.Image)
		}
		if epp.Replicas != nil && *epp.Replicas > 0 {
			replicas = *epp.Replicas
		}
		extraArgs = slices.Clone(epp.Args)
		env = slices.Clone(epp.Env)
		if epp.ConfigMapRef != nil && strings.TrimSpace(epp.ConfigMapRef.Name) != "" {
			volumes = append(volumes, corev1.Volume{
				Name: DefaultEPPConfigVolumeName,
				VolumeSource: corev1.VolumeSource{
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{
							Name: strings.TrimSpace(epp.ConfigMapRef.Name),
						},
					},
				},
			})
			mounts = append(mounts, corev1.VolumeMount{
				Name:      DefaultEPPConfigVolumeName,
				MountPath: DefaultEPPConfigMountPath,
				ReadOnly:  true,
			})
		}
		if len(epp.Resources) > 0 {
			req := make(corev1.ResourceList, len(epp.Resources))
			lim := make(corev1.ResourceList, len(epp.Resources))
			for k, q := range epp.Resources {
				req[k] = q.DeepCopy()
				lim[k] = q.DeepCopy()
			}
			res = corev1.ResourceRequirements{Requests: req, Limits: lim}
		}
	}
	if effectiveStopped || svc.Spec.Suspend {
		replicas = 0
	}

	args := make([]string, 0, 7+len(extraArgs))
	args = append(args,
		"--pool-name="+InferencePoolName(svc.Name),
		"--pool-namespace="+svc.Namespace,
		"--pool-group="+InferencePoolGroup,
		fmt.Sprintf("--grpc-port=%d", DefaultEPPPort),
		fmt.Sprintf("--grpc-health-port=%d", DefaultEPPHealthPort),
		"--metrics-endpoint-auth=false",
		"--tracing=false",
	)
	args = append(args, extraArgs...)

	saName := EPPName(svc.Name)
	if extSA := externalEPPServiceAccount(opts); extSA != "" {
		saName = extSA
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
					ServiceAccountName: saName,
					ImagePullSecrets:   slices.Clone(svc.Spec.ImagePullSecrets),
					Volumes:            volumes,
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot:   new(true),
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []corev1.Container{{
						Name:         "epp",
						Image:        eppImg,
						Args:         args,
						Env:          env,
						VolumeMounts: mounts,
						Resources:    res,
						SecurityContext: &corev1.SecurityContext{
							AllowPrivilegeEscalation: new(false),
							ReadOnlyRootFilesystem:   new(true),
							Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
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

func renderInferencePool(
	svc *v1.InferenceDeployment,
	rev string,
	opts RenderOptions,
	eppEnabled bool,
) *unstructured.Unstructured {
	if !eppEnabled {
		return nil
	}
	eppRef := map[string]any{
		fieldName: EPPName(svc.Name),
		fieldKind: "Service",
		fieldPort: map[string]any{
			"number": int64(DefaultEPPPort),
		},
	}
	if svc.Spec.EPP != nil && svc.Spec.EPP.FailureMode != "" {
		eppRef["failureMode"] = string(svc.Spec.EPP.FailureMode)
	}

	servingPorts := EffectiveServingPorts(svc)
	targetPorts := make([]any, 0, len(servingPorts))
	for _, p := range servingPorts {
		targetPorts = append(targetPorts, map[string]any{"number": int64(p)})
	}

	return newNamespacedUnstructured(
		"inference.networking.k8s.io/v1",
		kindInferencePool,
		InferencePoolName(svc.Name),
		svc.Namespace,
		workloadLabelsWithOptions(svc, primaryRoleLabel(svc), rev, opts),
		map[string]any{
			"selector": map[string]any{
				"matchLabels": map[string]any{
					v1.LabelDeployment: svc.Name,
					v1.LabelServing:    v1.LabelServingValue,
				},
			},
			"targetPorts":       targetPorts,
			"endpointPickerRef": eppRef,
		},
	)
}
