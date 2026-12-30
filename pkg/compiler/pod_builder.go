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
	// DefaultEPPImage optionally overrides DefaultEPPImage when spec.epp.image is omitted.
	DefaultEPPImage string
	// EPPServiceAccountName optionally names a pre-existing namespace ServiceAccount
	// assigned to Dedicated EPP Pods instead of rendering per-deployment
	// ServiceAccount, Role, and RoleBinding resources.
	EPPServiceAccountName string
	// RequireNonRoot enforces PodSecurityContext.RunAsNonRoot=true on workload Pods
	// when cluster security policy mandates non-root execution.
	RequireNonRoot bool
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
	hw := newRevisionHasher()
	for _, p := range EffectiveServingPorts(svc) {
		hw.int(int64(p))
	}
	hw.pipe("|")
	hashTopLevelPodSpec(&hw, svc)
	for i := range svc.Spec.InitContainers {
		hw.pipe("init")
		hashAuxContainer(&hw, &svc.Spec.InitContainers[i])
	}
	for i := range svc.Spec.Sidecars {
		sc := &svc.Spec.Sidecars[i]
		hw.pipe("sidecar")
		hashAuxContainer(&hw, &sc.AuxContainerSpec)
		hashPortSpecs(&hw, sc.Ports)
		hashProbe(&hw, sc.ReadyCheck)
	}
	for i := range svc.Spec.Volumes {
		hashVolumeSpec(&hw, &svc.Spec.Volumes[i])
	}
	for i := range svc.Spec.Roles {
		hashRolePodSpec(&hw, &svc.Spec.Roles[i])
	}
	return hw.sum8Hex()
}

type revisionHasher struct {
	d      hashWriter
	numBuf [24]byte
}

type hashWriter interface {
	Write([]byte) (int, error)
	Sum([]byte) []byte
}

func newRevisionHasher() revisionHasher {
	return revisionHasher{d: sha256.New()}
}

func (r *revisionHasher) pipe(s string) {
	_, _ = r.d.Write([]byte(s))
	_, _ = r.d.Write([]byte{'|'})
}

func (r *revisionHasher) int(v int64) {
	_, _ = r.d.Write(strconv.AppendInt(r.numBuf[:0], v, 10))
	_, _ = r.d.Write([]byte{'|'})
}

func (r *revisionHasher) flag(b bool) {
	if b {
		r.pipe("1")
		return
	}
	r.pipe("0")
}

func (r *revisionHasher) optInt64(p *int64) {
	if p == nil {
		r.pipe("")
		return
	}
	r.int(*p)
}

func (r *revisionHasher) optInt32(p *int32) {
	if p == nil {
		r.pipe("")
		return
	}
	r.int(int64(*p))
}

func (r *revisionHasher) optBool(p *bool) {
	if p == nil {
		r.pipe("")
		return
	}
	r.flag(*p)
}

func (r *revisionHasher) strList(items []string) {
	for _, item := range items {
		_, _ = r.d.Write([]byte(item))
		_, _ = r.d.Write([]byte{'\x1f'})
	}
	_, _ = r.d.Write([]byte{'|'})
}

func (r *revisionHasher) sortedSet(items []string) {
	if len(items) == 0 {
		r.pipe("")
		return
	}
	cp := slices.Clone(items)
	slices.Sort(cp)
	r.strList(cp)
}

func (r *revisionHasher) strMap(m map[string]string) {
	if len(m) == 0 {
		r.pipe("")
		return
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		r.pipe(k + "=" + m[k])
	}
}

func (r *revisionHasher) resources(res corev1.ResourceList) {
	if len(res) == 0 {
		r.pipe("")
		return
	}
	keys := make([]string, 0, len(res))
	for k := range res {
		keys = append(keys, string(k))
	}
	slices.Sort(keys)
	for _, k := range keys {
		q := res[corev1.ResourceName(k)]
		r.pipe(k + "=" + q.String())
	}
}

func (r *revisionHasher) sum8Hex() string {
	var sum [sha256.Size]byte
	r.d.Sum(sum[:0])
	return hex.EncodeToString(sum[:4])
}

func hashTopLevelPodSpec(hw *revisionHasher, svc *v1.InferenceDeployment) {
	hw.pipe(svc.Spec.PriorityClassName)
	for _, ips := range svc.Spec.ImagePullSecrets {
		hw.pipe("ips:" + ips.Name)
	}
	if sc := svc.Spec.SecurityContext; sc != nil {
		hw.pipe("sc")
		hw.optInt64(sc.RunAsUser)
		hw.optInt64(sc.RunAsGroup)
		hw.optInt64(sc.FSGroup)
		hw.optBool(sc.RunAsNonRoot)
	} else {
		hw.pipe("sc:nil")
	}
	if av := svc.Spec.Availability; av != nil {
		hw.optInt64(av.TerminationGracePeriodSeconds)
		hw.optInt32(av.PreStopSleepSeconds)
	} else {
		hw.pipe("av:nil")
	}
	if gs := svc.Spec.GangScheduling; gs != nil {
		hw.pipe("gs:" + gs.Provider + ":" + gs.SchedulerName + ":" + gs.Queue)
	} else {
		hw.pipe("gs:nil")
	}
}

func hashAuxContainer(hw *revisionHasher, c *v1.AuxContainerSpec) {
	hw.pipe(c.Name + ":" + c.Image + ":" + c.Script)
	hw.strList(c.Command)
	hw.strList(c.Args)
	hw.optBool(c.ShareVolumes)
	hw.flag(c.LeaderOnly)
	hw.sortedSet(c.Roles)
	hw.resources(c.Resources)
	hashEnvVars(hw, c.Env)
	hashEnvFrom(hw, c.EnvFrom)
}

func hashVolumeSpec(hw *revisionHasher, vol *v1.VolumeSpec) {
	hw.pipe("vol:" + vol.Name + ":" + vol.MountPath + ":" + vol.SubPath)
	hw.flag(vol.ReadOnly)
	hw.sortedSet(vol.Roles)
	switch {
	case vol.Image != nil:
		hw.pipe("img:" + vol.Image.Reference + ":" + string(vol.Image.PullPolicy))
	case vol.PersistentVolumeClaim != nil:
		hw.pipe("pvc:" + vol.PersistentVolumeClaim.ClaimName)
		hw.flag(vol.PersistentVolumeClaim.ReadOnly)
	case vol.EmptyDir != nil:
		sz := ""
		if vol.EmptyDir.SizeLimit != nil {
			sz = vol.EmptyDir.SizeLimit.String()
		}
		hw.pipe("ed:" + string(vol.EmptyDir.Medium) + ":" + sz)
	case vol.ConfigMap != nil:
		hw.pipe("cm:" + vol.ConfigMap.Name)
		hw.optInt32(vol.ConfigMap.DefaultMode)
		hw.optBool(vol.ConfigMap.Optional)
		hashKeyToPaths(hw, vol.ConfigMap.Items)
	case vol.Secret != nil:
		hw.pipe("sec:" + vol.Secret.SecretName)
		hw.optInt32(vol.Secret.DefaultMode)
		hw.optBool(vol.Secret.Optional)
		hashKeyToPaths(hw, vol.Secret.Items)
	case vol.CSI != nil:
		hw.pipe("csi:" + vol.CSI.Driver)
		hw.optBool(vol.CSI.ReadOnly)
		if vol.CSI.FSType != nil {
			hw.pipe(*vol.CSI.FSType)
		}
		if vol.CSI.NodePublishSecretRef != nil {
			hw.pipe(vol.CSI.NodePublishSecretRef.Name)
		}
		hw.strMap(vol.CSI.VolumeAttributes)
	}
}

func hashKeyToPaths(hw *revisionHasher, items []corev1.KeyToPath) {
	for _, it := range items {
		hw.pipe(it.Key + "->" + it.Path)
		hw.optInt32(it.Mode)
	}
}

func hashRolePodSpec(hw *revisionHasher, r *v1.RoleSpec) {
	hw.pipe("role:" + r.Name + ":" + r.Image + ":" + string(r.ImagePullPolicy))
	hw.int(int64(r.EffectiveGroupSize()))
	hw.flag(r.Ingress != nil && *r.Ingress)
	hw.flag(r.HostNetwork)
	hw.pipe(r.WorkingDir)
	hw.pipe(r.ShmRatio)
	if r.RuntimeClassName != nil {
		hw.pipe(*r.RuntimeClassName)
	} else {
		hw.pipe("")
	}
	hw.pipe(r.ResourceClaimTemplateName)
	hw.resources(r.Resources)
	hw.strList(r.Command)
	hw.strList(r.Args)
	hw.pipe(r.Script)
	if r.Worker != nil {
		hw.strList(r.Worker.Command)
		hw.strList(r.Worker.Args)
		hw.pipe(r.Worker.Script)
	}
	hashPortSpecs(hw, r.Ports)
	hashEnvVars(hw, r.Env)
	hashEnvFrom(hw, r.EnvFrom)
	hashProbe(hw, r.StartupProbe)
	hashProbe(hw, r.ReadinessProbe)
	hashProbe(hw, r.LivenessProbe)
	hw.strMap(r.NodeSelector)
	hashTolerations(hw, r.Tolerations)
	hw.strMap(r.PodLabels)
	hw.strMap(r.PodAnnotations)
}

func hashPortSpecs(hw *revisionHasher, ports []v1.ContainerPortSpec) {
	for _, p := range ports {
		hw.pipe(p.Name + ":" + string(p.Protocol) + ":" + p.AppProtocol + ":" + string(p.ExposeTarget))
		hw.int(int64(p.ContainerPort))
		hw.flag(p.Expose)
	}
}

func hashEnvVars(hw *revisionHasher, envs []corev1.EnvVar) {
	for _, ev := range envs {
		hw.pipe(ev.Name + "=" + ev.Value)
		if vf := ev.ValueFrom; vf != nil {
			if vf.FieldRef != nil {
				hw.pipe("fr:" + vf.FieldRef.APIVersion + ":" + vf.FieldRef.FieldPath)
			}
			if vf.ResourceFieldRef != nil {
				hw.pipe("rfr:" + vf.ResourceFieldRef.ContainerName + ":" + vf.ResourceFieldRef.Resource)
			}
			if vf.ConfigMapKeyRef != nil {
				hw.pipe("cmk:" + vf.ConfigMapKeyRef.Name + ":" + vf.ConfigMapKeyRef.Key)
				hw.optBool(vf.ConfigMapKeyRef.Optional)
			}
			if vf.SecretKeyRef != nil {
				hw.pipe("sk:" + vf.SecretKeyRef.Name + ":" + vf.SecretKeyRef.Key)
				hw.optBool(vf.SecretKeyRef.Optional)
			}
		}
	}
}

func hashEnvFrom(hw *revisionHasher, list []corev1.EnvFromSource) {
	for _, ef := range list {
		hw.pipe("ef:" + ef.Prefix)
		if ef.ConfigMapRef != nil {
			hw.pipe("cm:" + ef.ConfigMapRef.Name)
			hw.optBool(ef.ConfigMapRef.Optional)
		}
		if ef.SecretRef != nil {
			hw.pipe("sec:" + ef.SecretRef.Name)
			hw.optBool(ef.SecretRef.Optional)
		}
	}
}

func hashProbe(hw *revisionHasher, p *v1.ProbeSpec) {
	if p == nil {
		hw.pipe("pr:nil")
		return
	}
	switch {
	case p.HTTPGet != nil:
		hw.pipe("http:" + p.HTTPGet.Path + ":" + string(p.HTTPGet.Scheme))
		hw.int(int64(p.HTTPGet.Port))
	case p.TCPSocket != nil:
		hw.pipe("tcp")
		hw.int(int64(p.TCPSocket.Port))
	case p.GRPC != nil:
		svc := ""
		if p.GRPC.Service != nil {
			svc = *p.GRPC.Service
		}
		hw.pipe("grpc:" + svc)
		hw.int(int64(p.GRPC.Port))
	case p.Exec != nil:
		hw.pipe("exec")
		hw.strList(p.Exec.Command)
	}
	hw.int(int64(p.InitialDelaySeconds))
	hw.int(int64(p.PeriodSeconds))
	hw.int(int64(p.TimeoutSeconds))
	hw.int(int64(p.SuccessThreshold))
	hw.int(int64(p.FailureThreshold))
}

func hashTolerations(hw *revisionHasher, tols []corev1.Toleration) {
	for _, t := range tols {
		hw.pipe(t.Key + ":" + string(t.Operator) + ":" + t.Value + ":" + string(t.Effect))
		hw.optInt64(t.TolerationSeconds)
	}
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

	sidecarPortNums, sidecarPortNames := collectMatchingSidecarPorts(svc, rp.Role, mn)
	ports := buildWorkerContainerPorts(svc, rp, mn, sidecarPortNums, sidecarPortNames)
	env := buildRoleEnv(svc, rp, opts.RequireNonRoot)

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
		SecurityContext:               buildPodSecurityContext(svc.Spec.SecurityContext, opts.RequireNonRoot),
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

func collectMatchingSidecarPorts(
	svc *v1.InferenceDeployment,
	roleName string,
	mn MultiNodeRole,
) (portNums, portNames map[string]struct{}) {
	if svc == nil || len(svc.Spec.Sidecars) == 0 {
		return nil, nil
	}
	portNums = map[string]struct{}{}
	portNames = map[string]struct{}{}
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
			portNums[fmt.Sprintf("%s:%d", proto, p.ContainerPort)] = struct{}{}
			if p.Name != "" {
				portNames[p.Name] = struct{}{}
			}
		}
	}
	return portNums, portNames
}

func buildPodSecurityContext(sc *v1.PodSecurityContextSpec, requireNonRoot bool) *corev1.PodSecurityContext {
	out := &corev1.PodSecurityContext{
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	if requireNonRoot {
		out.RunAsNonRoot = new(true)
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
	sidecarPortNames map[string]struct{},
) []corev1.ContainerPort {
	explicit := buildContainerPortsFromSpec(rp.Ports)
	seenNames := make(map[string]struct{}, len(explicit)+len(sidecarPortNames)+2)
	seenNums := make(map[string]struct{}, len(explicit)+2)
	for name := range sidecarPortNames {
		seenNames[name] = struct{}{}
	}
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
				for seq := 1; ; seq++ {
					if _, clash := seenNames[name]; !clash {
						break
					}
					name = fmt.Sprintf("s%d-%d", seq, sp)
				}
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

func buildRoleEnv(svc *v1.InferenceDeployment, rp RolePlan, requireNonRoot bool) []corev1.EnvVar {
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
	if requireNonRoot || isNonRootSecurityContext(svc.Spec.SecurityContext) {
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
