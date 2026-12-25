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

// Package compiler compiles Inference CRDs into Kubernetes Deployments,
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
	// DefaultServingPort is the OpenAI-compatible HTTP port exposed by engine containers.
	DefaultServingPort = int32(8000)
	// DefaultEPPPort is the gRPC ExtProc port exposed by llm-d Endpoint Picker.
	DefaultEPPPort = int32(9002)
	// DefaultEPPHealthPort is the gRPC health-check port of the Endpoint Picker (upstream default).
	DefaultEPPHealthPort = int32(9003)
	// DefaultEPPMetricsPort is the Prometheus metrics port of the Endpoint Picker.
	DefaultEPPMetricsPort = int32(9090)
	// DefaultEPPImage is used when RoutingAndCacheSpec.EPPImage is omitted.
	DefaultEPPImage = "registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0"
	// InferencePoolGroup is the API group of the InferencePool the Endpoint Picker watches.
	InferencePoolGroup = "inference.networking.k8s.io"
	// DefaultModelMountPath is where model weights appear in engine containers.
	DefaultModelMountPath = "/models"
	// DefaultShmVolumeName is the shared memory volume name.
	DefaultShmVolumeName = "dshm"
	// DefaultModelVolumeName is the read-only model weight volume name.
	DefaultModelVolumeName = "model-weights"
	// DefaultCredentialsVolumeName is the read-only Secret volume mounted into model-fetcher.
	DefaultCredentialsVolumeName = "model-credentials"
	// DefaultCredentialsMountPath is the read-only mount path for model-fetcher credentials.
	DefaultCredentialsMountPath = "/var/run/model-credentials"
	// DefaultTerminationGracePeriodSeconds gives streaming inference requests time to drain.
	DefaultTerminationGracePeriodSeconds = int64(120)
	// DefaultPreStopSleepSeconds gives EndpointSlices and EPP time to remove the endpoint.
	DefaultPreStopSleepSeconds = int32(15)
	// DefaultFallbackShmSize is used when default worker memory is omitted (external webhook mode).
	DefaultFallbackShmSize = "8Gi"

	roleServing = "serving"
	roleEPP     = "epp"

	gpuResourceKey  = corev1.ResourceName("nvidia.com/gpu")
	rdmaResourceKey = corev1.ResourceName("rdma/hca")
	capDropAll      = corev1.Capability("ALL")

	defaultShellBin       = "/bin/sh"
	rayPort               = "6379"
	rayExecutorBackendArg = "--distributed-executor-backend=ray"
	rayWorkerScript       = "ray start --address=$(LWS_LEADER_ADDRESS):" + rayPort + " --block"

	kueueLabelPrefix = "kueue.x-k8s.io/"

	envInferenceName              = "INFERENCE_NAME"
	envInferenceNamespace         = "INFERENCE_NAMESPACE"
	envInferenceRole              = "INFERENCE_ROLE"
	envInferenceRoleKind          = "INFERENCE_ROLE_KIND"
	envInferenceModelPath         = "INFERENCE_MODEL_PATH"
	envInferenceServingPort       = "INFERENCE_SERVING_PORT"
	envInferenceKVTransferBackend = "INFERENCE_KV_TRANSFER_BACKEND"
)

var (
	defaultCPUQty        = resource.MustParse("8")
	defaultMemQty        = resource.MustParse("32Gi")
	defaultFetcherCPUReq = resource.MustParse("100m")
	defaultFetcherMemReq = resource.MustParse("256Mi")
	defaultFetcherCPULim = resource.MustParse("2")
	defaultFetcherMemLim = resource.MustParse("2Gi")
	defaultAuxCPU        = resource.MustParse("500m")
	defaultAuxMem        = resource.MustParse("1Gi")

	// DefaultPropagateLabelPrefixes defines the default label prefixes copied from
	// InferenceDeployment metadata onto rendered workloads.
	DefaultPropagateLabelPrefixes = []string{kueueLabelPrefix}
	// DefaultPropagateAnnotationPrefixes defines the default annotation prefixes copied from
	// InferenceDeployment metadata onto rendered workload Pod templates.
	DefaultPropagateAnnotationPrefixes = []string{kueueLabelPrefix}
	// DefaultSpotTolerationKey is the default preemptible node taint key tolerated when capacityPolicy=Preemptible.
	DefaultSpotTolerationKey = "cloud.kubernetes.io/spot"
)

// RenderOptions configures optional cluster-detected and administrator-configured
// parameters passed into pure rendering functions.
type RenderOptions struct {
	GangProvider                string
	PropagateLabelPrefixes      []string
	PropagateAnnotationPrefixes []string
	// TenantLabelKey optionally names a metadata label key read by tenantCacheSalt
	// before falling back to svc.Namespace.
	TenantLabelKey string
	// SpotTolerationKey optionally overrides the taint key tolerated when capacityPolicy=Preemptible.
	SpotTolerationKey string
	// DefaultRDMAMode selects the RDMA mode used when role rdmaMode is empty.
	// Defaults to IB (secure by default: requests rdma/hca without enabling hostNetwork).
	DefaultRDMAMode string
	// DefaultStorageInitializerImage configures the initContainer image used for
	// spec.modelSource.storageUri when spec.modelSource.fetcherImage is omitted.
	DefaultStorageInitializerImage string
	// ExtraFlavorLabelKey optionally mirrors the resolved flavor name onto an additional
	// platform label when an external spi.FlavorLabelProvider supplies one.
	ExtraFlavorLabelKey string
	// EngineProfiles optionally overrides the built-in EngineProfileRegistry so custom
	// inference engines (e.g. trtllm, llamacpp, mindie) can be rendered declaratively.
	EngineProfiles *EngineProfileRegistry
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

// ModelMountSpec describes the resolved storage location of model weights.
type ModelMountSpec struct {
	PVCName            string
	SubPath            string
	MountPath          string
	OCIImage           string
	OCIImagePullPolicy corev1.PullPolicy
	ActiveDigest       string
	BoundCache         string
}

// EffectiveServingPort returns spec.engine.servingPort when configured, else DefaultServingPort (8000).
func EffectiveServingPort(svc *v1.InferenceDeployment) int32 {
	if svc != nil && svc.Spec.Engine.ServingPort > 0 {
		return svc.Spec.Engine.ServingPort
	}
	return DefaultServingPort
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

	writePipe(svc.Spec.Engine.Image)
	writePipe(string(svc.Spec.Engine.Type))
	writePipe(string(svc.Spec.Engine.ImagePullPolicy))
	writeStrList(svc.Spec.Engine.Command)
	writeStrList(svc.Spec.Engine.Args)
	writePipe(svc.Spec.Engine.Script)
	writePipe(svc.Spec.Engine.WorkingDir)
	writeStrList(svc.Spec.Engine.ExtraArgs)
	writeInt(int64(EffectiveServingPort(svc)))
	writeInt(int64(svc.Spec.Engine.MaxModelLen))
	writePipe(svc.Spec.Engine.GPUMemoryUtilization)
	writePipe(svc.Spec.KVTransferBackend)
	if svc.Spec.FlavorRef != nil {
		writePipe(svc.Spec.FlavorRef.APIGroup + "/" + svc.Spec.FlavorRef.Kind + "/" + svc.Spec.FlavorRef.Name)
	}
	for _, ev := range svc.Spec.Engine.Env {
		writePipe(ev.Name + "=" + ev.Value)
	}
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
	}
	ms := &svc.Spec.ModelSource
	if ms.PVC != nil {
		writePipe(ms.PVC.ClaimName + ":" + ms.PVC.SubPath + ":" + ms.PVC.CheckpointSubPath)
	}
	writePipe(ms.SubPath)
	writePipe(ms.OCIImage)
	writePipe(ms.StorageURI)
	if ext := ms.ExternalRef; ext != nil {
		writePipe(ext.APIGroup + "/" + ext.Kind + "/" + ext.Namespace + "/" + ext.Name + "@" + ext.Version)
	}
	for i := range svc.Spec.Roles {
		r := &svc.Spec.Roles[i]
		writePipe("role:" + r.Name + ":" + string(r.EffectiveKind()) + ":" + string(r.WorkloadMode) + ":" + r.Image)
		writePipe(r.RDMAMode)
		writePipe(r.ResourceClaimTemplateName)
		if r.Parallelism != nil {
			writeInt(int64(r.Parallelism.TP))
			writeInt(int64(r.Parallelism.PP))
			if r.Parallelism.ExpertParallel {
				writePipe("ep")
			}
			if r.Parallelism.GroupSize != nil {
				writeInt(int64(*r.Parallelism.GroupSize))
			}
		}
		if r.FlavorRef != nil {
			writePipe(r.FlavorRef.APIGroup + "/" + r.FlavorRef.Kind + "/" + r.FlavorRef.Name)
		}
		writeRes(r.Resources)
		writeStrList(r.Command)
		writeStrList(r.Args)
		writePipe(r.Script)
		writeStrList(r.ExtraArgs)
		for _, ev := range r.Env {
			writePipe(ev.Name + "=" + ev.Value)
		}
	}

	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:4])
}

func effectiveEngineType(svc *v1.InferenceDeployment) v1.EngineType {
	if svc.Spec.Engine.Type == "" {
		return v1.EngineVLLM
	}
	return svc.Spec.Engine.Type
}

func engineArgsForRole(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	modelPath string,
	mn MultiNodeRole,
	reg *EngineProfileRegistry,
) []string {
	if modelPath == "" {
		modelPath = DefaultModelMountPath
	}
	if rp.Script != "" || (len(rp.Command) == 0 && len(rp.Args) == 0 && svc.Spec.Engine.Script != "") {
		return nil
	}
	if len(rp.Args) > 0 {
		out := make([]string, 0, len(rp.Args)+len(rp.ExtraArgs))
		out = append(out, rp.Args...)
		return append(out, rp.ExtraArgs...)
	}
	tp := max(rp.TP, 1)
	pp := max(rp.PP, 1)
	port := EffectiveServingPort(svc)
	profile, ok := resolveEngineProfile(svc, reg)
	extraRole := rp.ExtraArgs

	if ok && profile.Custom {
		out := make([]string, 0, len(svc.Spec.Engine.Args)+len(svc.Spec.Engine.ExtraArgs)+len(extraRole))
		out = append(out, svc.Spec.Engine.Args...)
		out = append(out, svc.Spec.Engine.ExtraArgs...)
		out = append(out, extraRole...)
		return out
	}
	if len(svc.Spec.Engine.Args) > 0 {
		if mn == MultiNodeRoleWorker && ok && profile.BuildMultiNodeSpec != nil {
			return nil
		}
		out := make([]string, 0, len(svc.Spec.Engine.Args)+len(svc.Spec.Engine.ExtraArgs)+len(extraRole))
		out = append(out, svc.Spec.Engine.Args...)
		out = append(out, svc.Spec.Engine.ExtraArgs...)
		out = append(out, extraRole...)
		return out
	}
	if !ok {
		out := make([]string, 0, len(svc.Spec.Engine.ExtraArgs)+len(extraRole))
		out = append(out, svc.Spec.Engine.ExtraArgs...)
		out = append(out, extraRole...)
		return out
	}

	var args []string
	if profile.BuildArgs != nil {
		combinedExtra := make([]string, 0, len(svc.Spec.Engine.ExtraArgs)+len(extraRole))
		combinedExtra = append(combinedExtra, svc.Spec.Engine.ExtraArgs...)
		combinedExtra = append(combinedExtra, extraRole...)
		args = profile.BuildArgs(EngineRenderContext{
			Service:        svc,
			ModelPath:      modelPath,
			ServingPort:    port,
			TP:             tp,
			PP:             pp,
			ExpertParallel: rp.ExpertParallel,
			Role:           mn,
			ExtraArgs:      combinedExtra,
		})
	}
	if len(args) == 0 && mn == MultiNodeRoleWorker && profile.BuildMultiNodeSpec != nil {
		return nil
	}
	args = append(args, svc.Spec.Engine.ExtraArgs...)
	return append(args, extraRole...)
}

func rayLeaderScript(vllmArgs []string) (string, error) {
	quoted := make([]string, len(vllmArgs))
	for i, arg := range vllmArgs {
		if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
			return "", fmt.Errorf("unsafe characters in vLLM argument %d", i)
		}
		quoted[i] = shellQuote(arg)
	}
	// Backticks are intentionally used instead of $(...) because kubelet expands
	// $(VAR) expressions anywhere in container args before invoking /bin/sh.
	return strings.Join([]string{
		"ray start --head --port=" + rayPort,
		"nodes=0",
		`while [ "${nodes:-0}" -lt "${LWS_GROUP_SIZE}" ]; do`,
		"  sleep 5",
		"  nodes=`ray status 2>/dev/null | awk " +
			"'/^Active:/{a=1;next} /^Pending:|^Recent failures:|^Resources/{a=0} " +
			"a && /^ *[0-9]+ node_/{n++} END{print n+0}'`",
		"done",
		"exec vllm serve " + strings.Join(quoted, " "),
	}, "\n"), nil
}

func isShellSafeChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
		c == '_' || c == '.' || c == '/' || c == ':' || c == '=' || c == '+' || c == '-'
}

func shellQuote(arg string) string {
	if arg == "" {
		return "''"
	}
	for i := 0; i < len(arg); i++ {
		if !isShellSafeChar(arg[i]) {
			return "'" + strings.ReplaceAll(arg, "'", `'\''`) + "'"
		}
	}
	return arg
}

func applyMultiNodeCommand(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	mn MultiNodeRole,
	modelPath string,
	reg *EngineProfileRegistry,
	container *corev1.Container,
) error {
	if rp.Script != "" {
		container.Command = []string{defaultShellBin, "-c"}
		container.Args = []string{rp.Script}
		return nil
	}
	if len(rp.Command) == 0 && len(rp.Args) == 0 && svc.Spec.Engine.Script != "" {
		container.Command = []string{defaultShellBin, "-c"}
		container.Args = []string{svc.Spec.Engine.Script}
		return nil
	}
	profile, ok := resolveEngineProfile(svc, reg)
	if !ok {
		return nil
	}
	if mn == "" || profile.BuildMultiNodeSpec == nil {
		if len(container.Command) == 0 && len(profile.DefaultCommand) > 0 {
			container.Command = slices.Clone(profile.DefaultCommand)
		}
		return nil
	}
	cmd, args, err := profile.BuildMultiNodeSpec(EngineRenderContext{
		Service:        svc,
		ModelPath:      modelPath,
		ServingPort:    EffectiveServingPort(svc),
		TP:             rp.TP,
		PP:             rp.PP,
		ExpertParallel: rp.ExpertParallel,
		Role:           mn,
	}, container.Args)
	if err != nil {
		return err
	}
	if len(cmd) > 0 {
		container.Command = cmd
	}
	container.Args = args
	return nil
}

func buildWorkerPodTemplate(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	mount ModelMountSpec,
	mn MultiNodeRole,
	rev string,
	opts RenderOptions,
) (corev1.PodTemplateSpec, error) {
	labels := buildWorkerPodLabels(svc, rp, rev, mn, opts)
	netDev := resolveRoleFabric(rp, opts.DefaultRDMAMode)
	containerRes, podResourceClaims, memQty, hasMem := buildWorkerResources(rp, netDev, opts)

	mountPath := mount.MountPath
	if mountPath == "" {
		mountPath = DefaultModelMountPath
	}
	volumes, mounts, initContainers, err := buildWorkerVolumesAndInits(
		svc, rp, memQty, hasMem, mount, mountPath, mn, opts,
	)
	if err != nil {
		return corev1.PodTemplateSpec{}, err
	}

	ports := buildWorkerContainerPorts(svc, rp)
	env := buildEngineEnvWithOptions(svc, rp, mountPath, EffectiveServingPort(svc), netDev, opts)
	envFrom := mergeEnvFrom(svc.Spec.Engine.EnvFrom, rp.EnvFrom)
	readiness, startup, liveness := engineHTTPProbesWithRegistry(svc, opts.EngineProfiles)

	workingDir := rp.WorkingDir
	if workingDir == "" {
		workingDir = svc.Spec.Engine.WorkingDir
	}

	engineContainer := corev1.Container{
		Name:            containerNameEngine,
		Image:           rp.Image,
		ImagePullPolicy: svc.Spec.Engine.ImagePullPolicy,
		WorkingDir:      workingDir,
		Args:            engineArgsForRole(svc, rp, mountPath, mn, opts.EngineProfiles),
		Ports:           ports,
		Env:             env,
		EnvFrom:         envFrom,
		Resources:       containerRes,
		VolumeMounts:    mounts,
		ReadinessProbe:  readiness,
		StartupProbe:    startup,
		LivenessProbe:   liveness,
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
		},
	}
	profile, hasProfile := resolveEngineProfile(svc, opts.EngineProfiles)
	switch {
	case len(rp.Command) > 0:
		engineContainer.Command = slices.Clone(rp.Command)
	case len(svc.Spec.Engine.Command) > 0 && (mn == "" || !hasProfile || profile.BuildMultiNodeSpec == nil):
		engineContainer.Command = slices.Clone(svc.Spec.Engine.Command)
	}
	if lifecycle := buildGracefulShutdownLifecycle(svc, opts); lifecycle != nil {
		engineContainer.Lifecycle = lifecycle
	}
	if err := applyMultiNodeCommand(svc, rp, mn, mountPath, opts.EngineProfiles, &engineContainer); err != nil {
		return corev1.PodTemplateSpec{}, err
	}

	podSpec := corev1.PodSpec{
		AutomountServiceAccountToken:  new(false),
		ImagePullSecrets:              svc.Spec.Engine.ImagePullSecrets,
		TerminationGracePeriodSeconds: resolveTerminationGracePeriod(svc),
		SecurityContext:               buildPodSecurityContext(svc.Spec.SecurityContext),
		InitContainers:                initContainers,
		Containers:                    []corev1.Container{engineContainer},
		Volumes:                       volumes,
		ResourceClaims:                podResourceClaims,
	}
	if netDev.Enabled && netDev.Mode == v1.RDMAModeHostNetwork {
		podSpec.HostNetwork = true
		podSpec.DNSPolicy = corev1.DNSClusterFirstWithHostNet
	}
	applyRoleSchedulingSpec(svc, rp, &podSpec, opts)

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
	return tmpl, nil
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
	// Start from custom podLabels so operator-owned labels always win and cannot be spoofed.
	labels := maps.Clone(rp.PodLabels)
	if labels == nil {
		labels = make(map[string]string, 12)
	}
	maps.Copy(labels, workloadLabelsWithOptions(svc, rp.Role, rp.Kind, rev, opts))
	switch rp.Kind {
	case v1.RoleKindPrefill:
		labels[v1.LabelPDRole] = v1.LabelPDRolePrefill
	case v1.RoleKindDecode:
		labels[v1.LabelPDRole] = v1.LabelPDRoleDecode
	}
	if rp.ServesTraffic && mn != MultiNodeRoleWorker {
		labels[v1.LabelServing] = v1.LabelServingValue
	}
	if rp.IsEngineWorker {
		labels[v1.LabelEngineWorker] = v1.LabelEngineWorkerValue
	}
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

func buildWorkerContainerPorts(svc *v1.InferenceDeployment, rp RolePlan) []corev1.ContainerPort {
	servingPort := EffectiveServingPort(svc)
	ports := make([]corev1.ContainerPort, 0, 1+len(rp.Ports))
	ports = append(ports, corev1.ContainerPort{
		Name:          portNameHTTP,
		ContainerPort: servingPort,
		Protocol:      corev1.ProtocolTCP,
	})
	ports = append(ports, buildContainerPortsFromSpec(rp.Ports)...)
	return ports
}

func buildEngineEnvWithOptions(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	mountPath string,
	servingPort int32,
	netDev resolvedNetworkDevice,
	opts RenderOptions,
) []corev1.EnvVar {
	saltEnvVar := ""
	if profile, ok := resolveEngineProfile(svc, opts.EngineProfiles); ok {
		saltEnvVar = profile.CacheSaltEnvVar
	}
	roleEnv := rp.Env
	roleEnvNames := make(map[string]struct{}, len(roleEnv))
	for _, ev := range roleEnv {
		roleEnvNames[ev.Name] = struct{}{}
	}
	userNames := make(map[string]struct{}, len(svc.Spec.Engine.Env)+len(roleEnv))
	env := make([]corev1.EnvVar, 0, len(svc.Spec.Engine.Env)+len(roleEnv)+10)
	appendUserEnv := func(ev corev1.EnvVar) {
		if svc.Spec.RoutingAndCache.EnforceTenantCacheSalt && saltEnvVar != "" && ev.Name == saltEnvVar {
			return
		}
		if svc.Spec.KVTransferBackend != "" && ev.Name == envInferenceKVTransferBackend {
			return
		}
		userNames[ev.Name] = struct{}{}
		env = append(env, ev)
	}
	for _, ev := range svc.Spec.Engine.Env {
		if _, overriddenByRole := roleEnvNames[ev.Name]; overriddenByRole {
			continue
		}
		appendUserEnv(ev)
	}
	for _, ev := range roleEnv {
		appendUserEnv(ev)
	}

	defaults := []corev1.EnvVar{
		{Name: envInferenceName, Value: svc.Name},
		{Name: envInferenceNamespace, Value: svc.Namespace},
		{Name: envInferenceRole, Value: rp.Role},
		{Name: envInferenceRoleKind, Value: strings.ToLower(string(rp.Kind))},
		{Name: envInferenceModelPath, Value: mountPath},
		{Name: envInferenceServingPort, Value: strconv.Itoa(int(servingPort))},
	}
	defaultNames := map[string]struct{}{
		envInferenceName:              {},
		envInferenceNamespace:         {},
		envInferenceRole:              {},
		envInferenceRoleKind:          {},
		envInferenceModelPath:         {},
		envInferenceServingPort:       {},
		envInferenceKVTransferBackend: {},
	}
	if saltEnvVar != "" {
		defaultNames[saltEnvVar] = struct{}{}
	}
	if netDev.Enabled {
		if len(netDev.EnvOverrides) > 0 {
			keys := make([]string, 0, len(netDev.EnvOverrides))
			for k := range netDev.EnvOverrides {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			for _, k := range keys {
				if _, reserved := defaultNames[k]; reserved {
					continue
				}
				defaults = append(defaults, corev1.EnvVar{Name: k, Value: netDev.EnvOverrides[k]})
			}
		} else if netDev.ResourceName == rdmaResourceKey {
			defaults = append(defaults,
				corev1.EnvVar{Name: "NCCL_IB_DISABLE", Value: "0"},
				corev1.EnvVar{Name: "NCCL_DEBUG", Value: "WARN"},
			)
		}
	}
	if isNonRootSecurityContext(svc.Spec.SecurityContext) {
		// Prevent Python/PyTorch getpass.getuser() and home-dir failures when running
		// with an arbitrary non-root UID absent from /etc/passwd.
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

	if svc.Spec.RoutingAndCache.EnforceTenantCacheSalt && saltEnvVar != "" {
		env = append(env, corev1.EnvVar{Name: saltEnvVar, Value: tenantCacheSalt(svc, opts.TenantLabelKey)})
	}
	if svc.Spec.KVTransferBackend != "" {
		env = append(env, corev1.EnvVar{
			Name:  envInferenceKVTransferBackend,
			Value: svc.Spec.KVTransferBackend,
		})
	}
	return env
}

func mergeEnvFrom(base, extra []corev1.EnvFromSource) []corev1.EnvFromSource {
	if len(base) == 0 && len(extra) == 0 {
		return nil
	}
	out := make([]corev1.EnvFromSource, 0, len(base)+len(extra))
	out = append(out, base...)
	out = append(out, extra...)
	return out
}

func isNonRootSecurityContext(sc *v1.PodSecurityContextSpec) bool {
	if sc == nil {
		return false
	}
	return (sc.RunAsNonRoot != nil && *sc.RunAsNonRoot) || (sc.RunAsUser != nil && *sc.RunAsUser != 0)
}

func workloadLabels(svc *v1.InferenceDeployment, role string) map[string]string {
	kind := v1.RoleKindServing
	if role == roleEPP {
		kind = ""
	} else if svc != nil {
		for i := range svc.Spec.Roles {
			if svc.Spec.Roles[i].Name == role {
				kind = svc.Spec.Roles[i].EffectiveKind()
				break
			}
		}
	}
	return workloadLabelsWithOptions(svc, role, kind, RevisionHash(svc), RenderOptions{})
}

func workloadLabelsWithOptions(
	svc *v1.InferenceDeployment,
	role string,
	kind v1.RoleKind,
	rev string,
	opts RenderOptions,
) map[string]string {
	prefixes := opts.PropagateLabelPrefixes
	if len(prefixes) == 0 {
		prefixes = DefaultPropagateLabelPrefixes
	}
	engineRole := role != roleEPP && kind != v1.RoleKindRouter
	out := make(map[string]string, 10+len(svc.Labels))
	for k, v := range svc.Labels {
		if k == v1.LabelQueueName {
			if !engineRole || strings.EqualFold(strings.TrimSpace(v), "none") {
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
	if engineRole {
		flavorName := roleFlavorNameByName(svc, role)
		if flavorName != "" {
			out[v1.LabelFlavor] = flavorName
			if key := strings.TrimSpace(opts.ExtraFlavorLabelKey); key != "" {
				out[key] = flavorName
			}
		}
	}
	out[v1.LabelManagedBy] = v1.ManagedBy
	out[v1.LabelAppName] = svc.Name
	out[v1.LabelAppComponent] = role
	out[v1.LabelDeployment] = svc.Name
	out[v1.LabelRole] = role
	if kind != "" {
		out[v1.LabelRoleKind] = strings.ToLower(string(kind))
	} else if role == roleEPP {
		out[v1.LabelRoleKind] = roleEPP
	}
	out[v1.LabelRevision] = rev
	return out
}

func tenantCacheSalt(svc *v1.InferenceDeployment, labelKey string) string {
	if labelKey != "" {
		if tenant := svc.Labels[labelKey]; tenant != "" {
			return tenant
		}
	}
	return svc.Namespace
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
