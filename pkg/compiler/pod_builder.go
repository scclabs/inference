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

// Package compiler compiles InferenceDeployment CRDs into Kubernetes Deployments,
// Services, LeaderWorkerSets, PodGroups, llm-d InferencePools/EPP, KEDA ScaledObjects,
// and Gateway HTTPRoutes without performing I/O.
package compiler

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const (
	// DefaultServingPort is the default primary HTTP/gRPC port exposed when spec.servingPorts is empty.
	DefaultServingPort = int32(8000)
	// DefaultEPPPort is the gRPC ExtProc port exposed by llm-d Endpoint Picker.
	DefaultEPPPort = int32(9002)
	// DefaultEPPHealthPort is the gRPC health-check port of the Endpoint Picker.
	DefaultEPPHealthPort = int32(9003)
	// DefaultEPPMetricsPort is the Prometheus metrics port of the Endpoint Picker.
	DefaultEPPMetricsPort = int32(9090)
	// DefaultEPPImage is used when spec.epp.image is omitted.
	DefaultEPPImage = "registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0"
	// InferencePoolGroup is the API group of the InferencePool the Endpoint Picker watches.
	InferencePoolGroup = "inference.networking.k8s.io"
	// DefaultShmVolumeName is the shared memory volume name.
	DefaultShmVolumeName = "dshm"
	// DefaultEPPConfigVolumeName is the ConfigMap volume name reserved for EPP config mounts.
	DefaultEPPConfigVolumeName = "epp-config"
	// DefaultEPPConfigMountPath is the mount directory for spec.epp.configMapRef.
	DefaultEPPConfigMountPath = "/etc/epp"
	// DefaultTerminationGracePeriodSeconds gives streaming inference requests time to drain.
	DefaultTerminationGracePeriodSeconds = int64(120)
	// DefaultPreStopSleepSeconds gives EndpointSlices and EPP time to remove the endpoint.
	DefaultPreStopSleepSeconds = int32(15)
	// DefaultFallbackShmSize is used when default worker memory is omitted (external webhook mode).
	DefaultFallbackShmSize = "8Gi"

	roleServing = "serving"
	roleEPP     = "epp"

	rdmaResourceKey = corev1.ResourceName("rdma/hca")
	capDropAll      = corev1.Capability("ALL")
	defaultShellBin = "/bin/sh"

	kueueLabelPrefix = "kueue.x-k8s.io/"

	envInferenceName        = "INFERENCE_NAME"
	envInferenceNamespace   = "INFERENCE_NAMESPACE"
	envInferenceRole        = "INFERENCE_ROLE"
	envInferenceServingPort = "INFERENCE_SERVING_PORT"
)

var (
	defaultCPUQty = resource.MustParse("8")
	defaultMemQty = resource.MustParse("32Gi")
	defaultAuxCPU = resource.MustParse("500m")
	defaultAuxMem = resource.MustParse("1Gi")

	// DefaultPropagateLabelPrefixes defines the default label prefixes copied from
	// InferenceDeployment metadata onto rendered workloads.
	DefaultPropagateLabelPrefixes = []string{kueueLabelPrefix}
	// DefaultPropagateAnnotationPrefixes defines the default annotation prefixes copied from
	// InferenceDeployment metadata onto rendered workload Pod templates.
	DefaultPropagateAnnotationPrefixes = []string{kueueLabelPrefix}
)

// RenderOptions configures optional cluster-detected and administrator-configured
// parameters passed into pure rendering functions.
type RenderOptions struct {
	GangProvider                string
	PropagateLabelPrefixes      []string
	PropagateAnnotationPrefixes []string
	// UseExecPreStop falls back from Kubernetes native LifecycleHandler.Sleep to
	// /bin/sh -c "sleep <N>" for clusters with legacy Pod mutating webhooks that strip SleepAction.
	UseExecPreStop bool
	// OmitDefaultResources disables automatic 8 CPU / 32Gi memory fallback when a role
	// omits CPU/memory (intended for external Mutating Webhook expansion overlays).
	OmitDefaultResources bool
	// DefaultWorkerCPU optionally overrides the default worker CPU quantity (default "8").
	DefaultWorkerCPU string
	// DefaultWorkerMemory optionally overrides the default worker Memory quantity (default "32Gi").
	DefaultWorkerMemory string
	// DefaultShmSize sets fallback /dev/shm sizeLimit when memory is omitted (default "8Gi").
	DefaultShmSize string
}

// EffectiveServingPorts returns deduplicated positive ports from spec.servingPorts,
// defaulting to [DefaultServingPort (8000)] when empty.
func EffectiveServingPorts(svc *v1.InferenceDeployment) []int32 {
	if svc == nil || len(svc.Spec.ServingPorts) == 0 {
		return []int32{DefaultServingPort}
	}
	out := make([]int32, 0, len(svc.Spec.ServingPorts))
	for _, p := range svc.Spec.ServingPorts {
		port := int32(p)
		if port > 0 && !slices.Contains(out, port) {
			out = append(out, port)
		}
	}
	if len(out) == 0 {
		return []int32{DefaultServingPort}
	}
	return out
}

// EffectiveServingPort returns the first primary serving port (default 8000).
func EffectiveServingPort(svc *v1.InferenceDeployment) int32 {
	return EffectiveServingPorts(svc)[0]
}

// IsWorkloadRole reports whether a Pod role label belongs to an inference workload (not EPP).
func IsWorkloadRole(role string) bool {
	return role != "" && role != roleEPP
}

// RevisionHash computes a deterministic 8-hex-char revision tag covering all
// Pod-template-impacting fields for rollout tracking.
func RevisionHash(svc *v1.InferenceDeployment) string {
	h := sha256.New()
	writePipe := func(s string) {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{'|'})
	}
	writeInt := func(v int64) {
		var numBuf [24]byte
		_, _ = h.Write(strconv.AppendInt(numBuf[:0], v, 10))
		_, _ = h.Write([]byte{'|'})
	}
	writeStrList := func(items []string) {
		for _, item := range items {
			_, _ = h.Write([]byte(item))
			_, _ = h.Write([]byte{'\x1f'})
		}
		_, _ = h.Write([]byte{'|'})
	}
	writeRes := func(res corev1.ResourceList) {
		if len(res) == 0 {
			writePipe("")
			return
		}
		keys := make([]string, 0, len(res))
		for k := range res {
			keys = append(keys, string(k))
		}
		slices.Sort(keys)
		for _, k := range keys {
			q := res[corev1.ResourceName(k)]
			writePipe(k + "=" + q.String())
		}
	}

	for _, p := range EffectiveServingPorts(svc) {
		writeInt(int64(p))
	}
	writePipe("|")
	writePipe(svc.Spec.PriorityClassName)
	for _, c := range svc.Spec.InitContainers {
		writePipe("init:" + c.Name + ":" + c.Image + ":" + c.Script)
		writeStrList(c.Command)
		writeStrList(c.Args)
	}
	for _, sc := range svc.Spec.Sidecars {
		writePipe("sidecar:" + sc.Name + ":" + sc.Image + ":" + sc.Script)
		writeStrList(sc.Command)
		writeStrList(sc.Args)
	}
	for _, vol := range svc.Spec.Volumes {
		writePipe("vol:" + vol.Name + ":" + vol.MountPath + ":" + vol.SubPath)
		if vol.Image != nil {
			writePipe("img:" + vol.Image.Reference)
		}
		if vol.PersistentVolumeClaim != nil {
			writePipe("pvc:" + vol.PersistentVolumeClaim.ClaimName)
		}
	}
	for i := range svc.Spec.Roles {
		r := &svc.Spec.Roles[i]
		writePipe("role:" + r.Name + ":" + r.Image + ":" + string(r.ImagePullPolicy))
		writeInt(int64(r.EffectiveGroupSize()))
		if r.Ingress != nil && *r.Ingress {
			writePipe("in:1")
		} else {
			writePipe("in:0")
		}
		if r.HostNetwork {
			writePipe("hn:1")
		}
		writePipe(r.ResourceClaimTemplateName)
		writeRes(r.Resources)
		writeStrList(r.Command)
		writeStrList(r.Args)
		writePipe(r.Script)
		if r.Worker != nil {
			writeStrList(r.Worker.Command)
			writeStrList(r.Worker.Args)
			writePipe(r.Worker.Script)
		}
		for _, ev := range r.Env {
			writePipe(ev.Name + "=" + ev.Value)
		}
	}

	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:4])
}

func buildWorkerPodTemplate(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	mn MultiNodeRole,
	rev string,
	opts RenderOptions,
) corev1.PodTemplateSpec {
	labels := buildWorkerPodLabels(svc, rp, rev, mn, opts)
	containerRes, podResourceClaims, memQty, hasMem := buildWorkerResources(rp, opts)
	volumes, mounts, initContainers := buildWorkerVolumesAndInits(svc, rp, memQty, hasMem, mn, opts)

	sidecarPortNums := collectMatchingSidecarPortNums(svc, rp.Role, mn)
	ports := buildWorkerContainerPorts(svc, rp, mn, sidecarPortNums)
	env := buildRoleEnv(svc, rp)

	var cmd, args []string
	if mn == MultiNodeRoleWorker && rp.Worker != nil {
		cmd, args = resolveExecSpec(rp.Worker.Command, rp.Worker.Args, rp.Worker.Script)
	} else {
		cmd, args = resolveExecSpec(rp.Command, rp.Args, rp.Script)
	}

	var startup, readiness *corev1.Probe
	if mn != MultiNodeRoleWorker {
		startup = buildProbe(rp.StartupProbe)
		readiness = buildProbe(rp.ReadinessProbe)
	}
	liveness := buildProbe(rp.LivenessProbe)

	engineContainer := corev1.Container{
		Name:            containerNameEngine,
		Image:           rp.Image,
		ImagePullPolicy: rp.ImagePullPolicy,
		WorkingDir:      rp.WorkingDir,
		Command:         cmd,
		Args:            args,
		Ports:           ports,
		Env:             env,
		EnvFrom:         slices.Clone(rp.EnvFrom),
		Resources:       containerRes,
		VolumeMounts:    mounts,
		StartupProbe:    startup,
		ReadinessProbe:  readiness,
		LivenessProbe:   liveness,
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
		},
	}
	if lifecycle := buildGracefulShutdownLifecycle(svc, opts); lifecycle != nil {
		engineContainer.Lifecycle = lifecycle
	}

	podSpec := corev1.PodSpec{
		AutomountServiceAccountToken:  new(false),
		ImagePullSecrets:              slices.Clone(svc.Spec.ImagePullSecrets),
		TerminationGracePeriodSeconds: resolveTerminationGracePeriod(svc),
		SecurityContext:               buildPodSecurityContext(svc.Spec.SecurityContext),
		InitContainers:                initContainers,
		Containers:                    []corev1.Container{engineContainer},
		Volumes:                       volumes,
		ResourceClaims:                podResourceClaims,
	}
	applyRoleSchedulingSpec(svc, rp, &podSpec)

	annotations := mergeStringMaps(
		rp.PodAnnotations,
		propagatedAnnotationsWithOptions(svc, opts.PropagateAnnotationPrefixes),
	)

	tmpl := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: podSpec,
	}
	applyGangSchedulingToPodTemplate(svc, opts.GangProvider, &tmpl)
	return tmpl
}

func collectMatchingSidecarPortNums(
	svc *v1.InferenceDeployment,
	roleName string,
	mn MultiNodeRole,
) map[string]struct{} {
	if svc == nil || len(svc.Spec.Sidecars) == 0 {
		return nil
	}
	out := map[string]struct{}{}
	for i := range svc.Spec.Sidecars {
		sc := &svc.Spec.Sidecars[i]
		if !auxMatchesRole(sc.Roles, sc.LeaderOnly, roleName, mn) {
			continue
		}
		for _, p := range sc.Ports {
			proto := p.Protocol
			if proto == "" {
				proto = corev1.ProtocolTCP
			}
			out[fmt.Sprintf("%s:%d", proto, p.ContainerPort)] = struct{}{}
		}
	}
	return out
}

func buildPodSecurityContext(sc *v1.PodSecurityContextSpec) *corev1.PodSecurityContext {
	out := &corev1.PodSecurityContext{
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	if sc == nil {
		return out
	}
	if sc.RunAsUser != nil {
		v := *sc.RunAsUser
		out.RunAsUser = &v
	}
	if sc.RunAsGroup != nil {
		v := *sc.RunAsGroup
		out.RunAsGroup = &v
	}
	if sc.FSGroup != nil {
		v := *sc.FSGroup
		out.FSGroup = &v
	}
	if sc.RunAsNonRoot != nil {
		v := *sc.RunAsNonRoot
		out.RunAsNonRoot = &v
	}
	return out
}

func buildWorkerPodLabels(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	rev string,
	mn MultiNodeRole,
	opts RenderOptions,
) map[string]string {
	labels := maps.Clone(rp.PodLabels)
	if labels == nil {
		labels = make(map[string]string, 12)
	}
	maps.Copy(labels, workloadLabelsWithOptions(svc, rp.Role, rev, opts))
	if rp.ServesTraffic && mn != MultiNodeRoleWorker {
		labels[v1.LabelServing] = v1.LabelServingValue
	}
	labels[v1.LabelEngineWorker] = v1.LabelEngineWorkerValue
	if mn != "" {
		labels[v1.LabelLWSNode] = string(mn)
	}
	return labels
}

func buildContainerPortsFromSpec(specs []v1.ContainerPortSpec) []corev1.ContainerPort {
	if len(specs) == 0 {
		return nil
	}
	out := make([]corev1.ContainerPort, 0, len(specs))
	for _, p := range specs {
		proto := p.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		out = append(out, corev1.ContainerPort{
			Name:          p.Name,
			ContainerPort: p.ContainerPort,
			Protocol:      proto,
		})
	}
	return out
}

func servingPortName(idx int, port int32) string {
	if idx == 0 {
		return portNameHTTP
	}
	return fmt.Sprintf("http-%d", port)
}

func buildWorkerContainerPorts(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	mn MultiNodeRole,
	sidecarPortNums map[string]struct{},
) []corev1.ContainerPort {
	explicit := buildContainerPortsFromSpec(rp.Ports)
	seenNames := make(map[string]struct{}, len(explicit)+2)
	seenNums := make(map[string]struct{}, len(explicit)+2)
	for _, cp := range explicit {
		seenNames[cp.Name] = struct{}{}
		seenNums[fmt.Sprintf("%s:%d", cp.Protocol, cp.ContainerPort)] = struct{}{}
	}

	var ports []corev1.ContainerPort
	if rp.ServesTraffic && mn != MultiNodeRoleWorker {
		for idx, sp := range EffectiveServingPorts(svc) {
			key := fmt.Sprintf("%s:%d", corev1.ProtocolTCP, sp)
			if _, inExplicit := seenNums[key]; inExplicit {
				continue
			}
			if _, inSidecar := sidecarPortNums[key]; inSidecar {
				continue
			}
			name := servingPortName(idx, sp)
			if _, nameTaken := seenNames[name]; nameTaken {
				name = fmt.Sprintf("srv-%d", sp)
			}
			seenNames[name] = struct{}{}
			seenNums[key] = struct{}{}
			ports = append(ports, corev1.ContainerPort{
				Name:          name,
				ContainerPort: sp,
				Protocol:      corev1.ProtocolTCP,
			})
		}
	}
	ports = append(ports, explicit...)
	return ports
}

func buildRoleEnv(svc *v1.InferenceDeployment, rp RolePlan) []corev1.EnvVar {
	userNames := make(map[string]struct{}, len(rp.Env))
	env := make([]corev1.EnvVar, 0, len(rp.Env)+8)
	for _, ev := range rp.Env {
		userNames[ev.Name] = struct{}{}
		env = append(env, ev)
	}

	defaults := []corev1.EnvVar{
		{Name: envInferenceName, Value: svc.Name},
		{Name: envInferenceNamespace, Value: svc.Namespace},
		{Name: envInferenceRole, Value: rp.Role},
		{Name: envInferenceServingPort, Value: strconv.Itoa(int(EffectiveServingPort(svc)))},
	}
	if fabName, fabCount := primaryFabric(rp.Resources); fabCount > 0 && fabName == rdmaResourceKey {
		defaults = append(defaults,
			corev1.EnvVar{Name: "NCCL_IB_DISABLE", Value: "0"},
			corev1.EnvVar{Name: "NCCL_DEBUG", Value: "WARN"},
		)
	}
	if isNonRootSecurityContext(svc.Spec.SecurityContext) {
		defaults = append(defaults,
			corev1.EnvVar{Name: "USER", Value: "inference"},
			corev1.EnvVar{Name: "HOME", Value: "/tmp"},
		)
	}
	for _, d := range defaults {
		if _, exists := userNames[d.Name]; !exists {
			env = append(env, d)
		}
	}
	return env
}

func isNonRootSecurityContext(sc *v1.PodSecurityContextSpec) bool {
	if sc == nil {
		return false
	}
	return (sc.RunAsNonRoot != nil && *sc.RunAsNonRoot) || (sc.RunAsUser != nil && *sc.RunAsUser != 0)
}

func workloadLabels(svc *v1.InferenceDeployment, role string) map[string]string {
	return workloadLabelsWithOptions(svc, role, RevisionHash(svc), RenderOptions{})
}

func workloadLabelsWithOptions(
	svc *v1.InferenceDeployment,
	role string,
	rev string,
	opts RenderOptions,
) map[string]string {
	prefixes := opts.PropagateLabelPrefixes
	if len(prefixes) == 0 {
		prefixes = DefaultPropagateLabelPrefixes
	}
	isWorkload := role != roleEPP
	out := make(map[string]string, 8+len(svc.Labels))
	for k, v := range svc.Labels {
		if k == v1.LabelQueueName {
			if !isWorkload || strings.EqualFold(strings.TrimSpace(v), "none") {
				continue
			}
		}
		for _, p := range prefixes {
			if p != "" && strings.HasPrefix(k, p) {
				out[k] = v
				break
			}
		}
	}
	out[v1.LabelManagedBy] = v1.ManagedBy
	out[v1.LabelAppName] = svc.Name
	out[v1.LabelAppComponent] = role
	out[v1.LabelDeployment] = svc.Name
	out[v1.LabelRole] = role
	out[v1.LabelRevision] = rev
	return out
}

// PropagatedAnnotations filters svc.Annotations by configured propagation prefixes.
func PropagatedAnnotations(svc *v1.InferenceDeployment, prefixes []string) map[string]string {
	return propagatedAnnotationsWithOptions(svc, prefixes)
}

func propagatedAnnotationsWithOptions(svc *v1.InferenceDeployment, prefixes []string) map[string]string {
	if len(prefixes) == 0 {
		prefixes = DefaultPropagateAnnotationPrefixes
	}
	var out map[string]string
	for k, v := range svc.Annotations {
		for _, p := range prefixes {
			if p != "" && strings.HasPrefix(k, p) {
				if out == nil {
					out = map[string]string{}
				}
				out[k] = v
				break
			}
		}
	}
	return out
}
