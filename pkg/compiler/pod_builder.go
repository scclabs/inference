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
	"path"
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

	roleServing  = "serving"
	rolePrefill  = "prefill"
	roleDecode   = "decode"
	rolePDRouter = "pd-router"
	roleEPP      = "epp"

	gpuResourceKey  = corev1.ResourceName("nvidia.com/gpu")
	rdmaResourceKey = corev1.ResourceName("rdma/hca")
	capDropAll      = corev1.Capability("ALL")

	defaultShellBin       = "/bin/sh"
	rayPort               = "6379"
	rayExecutorBackendArg = "--distributed-executor-backend=ray"
	rayWorkerScript       = "ray start --address=$(LWS_LEADER_ADDRESS):" + rayPort + " --block"
)

var (
	defaultCPUQty        = resource.MustParse("8")
	defaultMemQty        = resource.MustParse("32Gi")
	defaultFetcherCPUReq = resource.MustParse("100m")
	defaultFetcherMemReq = resource.MustParse("256Mi")
	defaultFetcherCPULim = resource.MustParse("2")
	defaultFetcherMemLim = resource.MustParse("2Gi")

	// DefaultPropagateLabelPrefixes defines the default label prefixes copied from
	// InferenceDeployment metadata onto rendered workloads.
	DefaultPropagateLabelPrefixes = []string{"kueue.x-k8s.io/"}
	// DefaultPropagateAnnotationPrefixes defines the default annotation prefixes copied from
	// InferenceDeployment metadata onto rendered workload Pod templates.
	DefaultPropagateAnnotationPrefixes = []string{"kueue.x-k8s.io/"}
	// DefaultSpotTolerationKey is the default preemptible node taint key tolerated when capacityPolicy=Preemptible.
	DefaultSpotTolerationKey = "cloud.kubernetes.io/spot"
)

// RenderOptions configures optional cluster-detected and administrator-configured
// parameters passed into pure rendering functions.
type RenderOptions struct {
	GangProvider                string
	PropagateLabelPrefixes      []string
	PropagateAnnotationPrefixes []string
	// TenantLabelKey optionally names a metadata label key read by TenantCacheSalt
	// before falling back to svc.Namespace.
	TenantLabelKey string
	// SpotTolerationKey optionally overrides the taint key tolerated when capacityPolicy=Preemptible.
	SpotTolerationKey string
	// DefaultRDMAMode selects the RDMA mode used when WorkerResources.NetworkDevice.Mode is empty.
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
	// /bin/sh -c "sleep <N>" for K8s 1.28-1.29 clusters or clusters with legacy Pod
	// mutating webhooks (e.g. older HAMi builds) that strip SleepAction from Pods.
	UseExecPreStop bool
}

// ResolvedAccelerator holds normalized vendor-neutral accelerator requirements.
type ResolvedAccelerator struct {
	ResourceName              corev1.ResourceName
	Count                     int32
	ProductLabelKey           string
	ProductLabelValue         string
	ResourceClaimTemplateName string
}

// ResolveAccelerator normalizes WorkerResources into a generic accelerator descriptor,
// preferring spec.accelerator over the gpus shorthand.
func ResolveAccelerator(res v1.WorkerResources) ResolvedAccelerator {
	if acc := res.Accelerator; acc != nil {
		resName := strings.TrimSpace(acc.ResourceName)
		if resName == "" {
			resName = string(gpuResourceKey)
		}
		return ResolvedAccelerator{
			ResourceName:              corev1.ResourceName(resName),
			Count:                     max(acc.Count, 0),
			ProductLabelKey:           strings.TrimSpace(acc.ProductLabelKey),
			ProductLabelValue:         strings.TrimSpace(acc.ProductLabelValue),
			ResourceClaimTemplateName: strings.TrimSpace(acc.ResourceClaimTemplateName),
		}
	}
	var count int32
	if res.GPUs != nil {
		count = max(*res.GPUs, 0)
	}
	return ResolvedAccelerator{
		ResourceName: gpuResourceKey,
		Count:        count,
	}
}

// ResolvedNetworkDevice holds normalized vendor-neutral high-speed fabric requirements.
type ResolvedNetworkDevice struct {
	Enabled      bool
	ResourceName corev1.ResourceName
	Count        int32
	Mode         string
	Annotations  map[string]string
	EnvOverrides map[string]string
}

// ResolveNetworkDevice normalizes WorkerResources into a generic high-speed fabric descriptor.
func ResolveNetworkDevice(res v1.WorkerResources, forceFabric bool, defaultMode string) ResolvedNetworkDevice {
	resolveMode := func(raw string) string {
		m := strings.TrimSpace(raw)
		if m == "" {
			m = strings.TrimSpace(defaultMode)
		}
		if m == "" {
			m = v1.RDMAModeIB
		}
		return m
	}
	if nd := res.NetworkDevice; nd != nil {
		resName := strings.TrimSpace(nd.ResourceName)
		if resName == "" {
			resName = string(rdmaResourceKey)
		}
		accCount := ResolveAccelerator(res).Count
		enabled := nd.Count > 0 || (forceFabric && accCount >= 8)
		count := nd.Count
		if enabled && count == 0 {
			count = 1
		}
		return ResolvedNetworkDevice{
			Enabled:      enabled,
			ResourceName: corev1.ResourceName(resName),
			Count:        count,
			Mode:         resolveMode(nd.Mode),
			Annotations:  nd.Annotations,
			EnvOverrides: nd.EnvOverrides,
		}
	}
	accCount := ResolveAccelerator(res).Count
	enabled := forceFabric && accCount >= 8
	var count int32
	if enabled {
		count = 1
	}
	return ResolvedNetworkDevice{
		Enabled:      enabled,
		ResourceName: rdmaResourceKey,
		Count:        count,
		Mode:         resolveMode(""),
	}
}

// EffectiveServingPort returns spec.engine.servingPort when configured, else DefaultServingPort (8000).
func EffectiveServingPort(svc *v1.InferenceDeployment) int32 {
	if svc != nil && svc.Spec.Engine.ServingPort > 0 {
		return svc.Spec.Engine.ServingPort
	}
	return DefaultServingPort
}

// IsWorkloadRole reports whether a Pod role belongs to an inference workload (not EPP).
func IsWorkloadRole(role string) bool {
	switch role {
	case roleServing, rolePrefill, roleDecode, rolePDRouter:
		return true
	}
	return false
}

// IsDisaggregatedRouterEnabled reports whether Disaggregated topology deploys a
// dedicated P/D router Deployment fronted by the primary Service.
func IsDisaggregatedRouterEnabled(svc *v1.InferenceDeployment) bool {
	if svc == nil || svc.Spec.Topology.Mode != v1.TopologyDisaggregated {
		return false
	}
	r := svc.Spec.Topology.DisaggregatedRouter
	if r == nil {
		return false
	}
	return r.Enabled == nil || *r.Enabled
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
	writePipe(svc.Spec.Engine.Image)
	writePipe(string(svc.Spec.Engine.Type))
	for _, c := range svc.Spec.Engine.Command {
		_, _ = h.Write([]byte(c))
		_, _ = h.Write([]byte{'\x1f'})
	}
	_, _ = h.Write([]byte{'|'})
	for _, a := range svc.Spec.Engine.Args {
		_, _ = h.Write([]byte(a))
		_, _ = h.Write([]byte{'\x1f'})
	}
	_, _ = h.Write([]byte{'|'})
	writePipe(svc.Spec.Engine.WorkingDir)
	for _, arg := range svc.Spec.Engine.ExtraArgs {
		_, _ = h.Write([]byte(arg))
		_, _ = h.Write([]byte{' '})
	}
	_, _ = h.Write([]byte{'|'})
	writeInt(int64(EffectiveServingPort(svc)))
	writeInt(int64(svc.Spec.Topology.TensorParallelSize))
	writeInt(int64(svc.Spec.Topology.PipelineParallelSize))
	writeInt(int64(svc.Spec.Engine.MaxModelLen))
	writePipe(svc.Spec.Engine.GPUMemoryUtilization)
	if svc.Spec.Topology.ExpertParallel {
		writePipe("ep")
	}
	if svc.Spec.FlavorRef != nil {
		writePipe(svc.Spec.FlavorRef.APIGroup + "/" + svc.Spec.FlavorRef.Kind + "/" + svc.Spec.FlavorRef.Name)
	}
	for _, ev := range svc.Spec.Engine.Env {
		writePipe(ev.Name + "=" + ev.Value)
	}
	for _, c := range svc.Spec.InitContainers {
		writePipe("init:" + c.Name + ":" + c.Image)
	}
	for _, sc := range svc.Spec.Sidecars {
		writePipe("sidecar:" + sc.Container.Name + ":" + sc.Container.Image)
	}
	for _, vol := range svc.Spec.Volumes {
		writePipe("vol:" + vol.Name + ":" + vol.MountPath + ":" + vol.SubPath)
	}
	ms := &svc.Spec.ModelSource
	if ms.PVC != nil {
		writePipe(ms.PVC.ClaimName + ":" + ms.PVC.SubPath + ":" + ms.PVC.CheckpointSubPath)
	}
	if ms.SubPath != "" {
		writePipe(ms.SubPath)
	}
	if ms.OCIImage != "" {
		writePipe(ms.OCIImage)
	}
	if ms.StorageURI != "" {
		writePipe(ms.StorageURI)
	}
	if ext := ms.ExternalRef; ext != nil {
		writePipe(ext.APIGroup + "/" + ext.Kind + "/" + ext.Namespace + "/" + ext.Name + "@" + ext.Version)
	}
	writeRoleHash := func(tag string, pool *v1.InferDisaggRoleSpec) {
		if pool == nil {
			return
		}
		if pool.FlavorRef == nil && len(pool.ExtraArgs) == 0 && len(pool.Env) == 0 {
			return
		}
		writePipe(tag)
		if pool.FlavorRef != nil {
			writePipe(pool.FlavorRef.APIGroup + "/" + pool.FlavorRef.Kind + "/" + pool.FlavorRef.Name)
		}
		for _, a := range pool.ExtraArgs {
			writePipe(a)
		}
		for _, ev := range pool.Env {
			writePipe(ev.Name + "=" + ev.Value)
		}
	}
	writeRoleHash("prefill", svc.Spec.Topology.PrefillPool)
	writeRoleHash("decode", svc.Spec.Topology.DecodePool)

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
		args = profile.BuildArgs(EngineRenderContext{
			Service:     svc,
			ModelPath:   modelPath,
			ServingPort: port,
			TP:          tp,
			PP:          pp,
			Role:        mn,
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
	// Note: backticks are intentionally used instead of $(...) because kubelet expands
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
		Service:     svc,
		ModelPath:   modelPath,
		ServingPort: EffectiveServingPort(svc),
		TP:          rp.TP,
		PP:          rp.PP,
		Role:        mn,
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
	labels := buildWorkerPodLabels(svc, rp.Role, rev, mn, opts)
	cpuQty := parseQty(rp.Resources.CPU, "8")
	memQty := parseQty(rp.Resources.Memory, "32Gi")
	acc := ResolveAccelerator(rp.Resources)
	netDev := ResolveNetworkDevice(rp.Resources, rp.ForceRDMA, opts.DefaultRDMAMode)
	containerRes, podResourceClaims := buildWorkerResources(cpuQty, memQty, acc, netDev)

	mountPath := mount.MountPath
	if mountPath == "" {
		mountPath = DefaultModelMountPath
	}
	volumes, mounts, initContainers, err := buildWorkerVolumesAndInits(
		svc, memQty, rp.Resources.ShmRatio, mount, mountPath, opts,
	)
	if err != nil {
		return corev1.PodTemplateSpec{}, err
	}
	sharedMounts := sharedAuxiliaryVolumeMounts(mounts)
	ports := buildWorkerContainerPorts(svc)
	env := buildEngineEnvWithOptions(svc, rp, mountPath, EffectiveServingPort(svc), netDev, opts)
	readiness, startup, liveness := engineHTTPProbesWithRegistry(svc, opts.EngineProfiles)

	engineContainer := corev1.Container{
		Name:           containerNameEngine,
		Image:          svc.Spec.Engine.Image,
		WorkingDir:     svc.Spec.Engine.WorkingDir,
		Args:           engineArgsForRole(svc, rp, mountPath, mn, opts.EngineProfiles),
		Ports:          ports,
		Env:            env,
		Resources:      containerRes,
		VolumeMounts:   mounts,
		ReadinessProbe: readiness,
		StartupProbe:   startup,
		LivenessProbe:  liveness,
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
		},
	}
	profile, hasProfile := resolveEngineProfile(svc, opts.EngineProfiles)
	if len(svc.Spec.Engine.Command) > 0 && (mn == "" || !hasProfile || profile.BuildMultiNodeSpec == nil) {
		engineContainer.Command = slices.Clone(svc.Spec.Engine.Command)
	}
	if lifecycle := buildGracefulShutdownLifecycle(svc, opts); lifecycle != nil {
		engineContainer.Lifecycle = lifecycle
	}
	if err := applyMultiNodeCommand(svc, rp, mn, mountPath, opts.EngineProfiles, &engineContainer); err != nil {
		return corev1.PodTemplateSpec{}, err
	}

	containers := make([]corev1.Container, 0, 1+len(svc.Spec.Sidecars))
	containers = append(containers, engineContainer)
	for _, sc := range svc.Spec.Sidecars {
		if !sidecarMatchesRole(sc.TargetRoles, rp.Role, mn) {
			continue
		}
		shareVol := sc.ShareModelVolume == nil || *sc.ShareModelVolume
		containers = append(containers, hardenAuxiliaryContainer(sc.Container, sharedMounts, shareVol))
	}

	podSpec := corev1.PodSpec{
		AutomountServiceAccountToken:  new(false),
		ImagePullSecrets:              svc.Spec.Engine.ImagePullSecrets,
		TerminationGracePeriodSeconds: resolveTerminationGracePeriod(svc),
		SecurityContext: &corev1.PodSecurityContext{
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		InitContainers: initContainers,
		Containers:     containers,
		Volumes:        volumes,
		ResourceClaims: podResourceClaims,
	}
	if netDev.Enabled && netDev.Mode == v1.RDMAModeHostNetwork {
		podSpec.HostNetwork = true
		podSpec.DNSPolicy = corev1.DNSClusterFirstWithHostNet
	}
	applyRoleSchedulingSpec(svc, rp, &podSpec, opts)

	annotations := propagatedAnnotationsWithOptions(svc, opts.PropagateAnnotationPrefixes)
	if netDev.Enabled && netDev.Mode == v1.RDMAModeMultus {
		annotations = mergeStringMaps(netDev.Annotations, annotations)
	}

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

func buildWorkerPodLabels(
	svc *v1.InferenceDeployment,
	role, rev string,
	mn MultiNodeRole,
	opts RenderOptions,
) map[string]string {
	labels := workloadLabelsWithOptions(svc, role, rev, opts)
	if role != roleServing {
		labels[v1.LabelRole] = role
	}
	switch role {
	case rolePrefill:
		labels[v1.LabelPDRole] = v1.LabelPDRolePrefill
	case roleDecode:
		labels[v1.LabelPDRole] = v1.LabelPDRoleDecode
	}
	if servesUserTraffic(svc, role) && mn != MultiNodeRoleWorker {
		labels[v1.LabelServing] = v1.LabelServingValue
	}
	if isEngineWorkerRole(role) {
		labels[v1.LabelEngineWorker] = v1.LabelEngineWorkerValue
	}
	if mn != "" {
		labels[v1.LabelLWSNode] = string(mn)
	}
	return labels
}

func buildWorkerResources(
	cpuQty, memQty resource.Quantity,
	acc ResolvedAccelerator,
	netDev ResolvedNetworkDevice,
) (corev1.ResourceRequirements, []corev1.PodResourceClaim) {
	limits := corev1.ResourceList{
		corev1.ResourceCPU:    cpuQty.DeepCopy(),
		corev1.ResourceMemory: memQty.DeepCopy(),
	}
	requests := corev1.ResourceList{
		corev1.ResourceCPU:    cpuQty.DeepCopy(),
		corev1.ResourceMemory: memQty.DeepCopy(),
	}
	if acc.Count > 0 && acc.ResourceClaimTemplateName == "" {
		accQty := *resource.NewQuantity(int64(acc.Count), resource.DecimalSI)
		limits[acc.ResourceName] = accQty
		requests[acc.ResourceName] = accQty.DeepCopy()
	}
	if netDev.Enabled {
		netQty := *resource.NewQuantity(int64(netDev.Count), resource.DecimalSI)
		limits[netDev.ResourceName] = netQty
		requests[netDev.ResourceName] = netQty.DeepCopy()
	}
	containerRes := corev1.ResourceRequirements{Requests: requests, Limits: limits}
	var podResourceClaims []corev1.PodResourceClaim
	if acc.ResourceClaimTemplateName != "" {
		const claimName = "accelerator"
		tplName := acc.ResourceClaimTemplateName
		podResourceClaims = append(podResourceClaims, corev1.PodResourceClaim{
			Name:                      claimName,
			ResourceClaimTemplateName: &tplName,
		})
		containerRes.Claims = append(containerRes.Claims, corev1.ResourceClaim{Name: claimName})
	}
	return containerRes, podResourceClaims
}

func buildWorkerVolumesAndInits(
	svc *v1.InferenceDeployment,
	memQty resource.Quantity,
	shmRatio string,
	mount ModelMountSpec,
	mountPath string,
	opts RenderOptions,
) ([]corev1.Volume, []corev1.VolumeMount, []corev1.Container, error) {
	shmBytes := int64(float64(memQty.Value()) * parseShmRatio(shmRatio))
	volumes := []corev1.Volume{{
		Name: DefaultShmVolumeName,
		VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{
				Medium:    corev1.StorageMediumMemory,
				SizeLimit: resource.NewQuantity(shmBytes, resource.BinarySI),
			},
		},
	}}
	mounts := []corev1.VolumeMount{{Name: DefaultShmVolumeName, MountPath: "/dev/shm"}}
	checkpointSubPath := ""
	if svc.Spec.ModelSource.PVC != nil {
		checkpointSubPath = svc.Spec.ModelSource.PVC.CheckpointSubPath
	}
	effectiveSubPath := joinModelSubPath(mount.SubPath, checkpointSubPath)

	var initContainers []corev1.Container
	ociImage := strings.TrimSpace(mount.OCIImage)
	if ociImage == "" {
		ociImage = strings.TrimSpace(svc.Spec.ModelSource.OCIImage)
	}
	switch {
	case ociImage != "":
		pullPolicy := mount.OCIImagePullPolicy
		if pullPolicy == "" {
			pullPolicy = svc.Spec.ModelSource.OCIImagePullPolicy
		}
		if pullPolicy == "" {
			pullPolicy = corev1.PullIfNotPresent
		}
		volumes = append(volumes, corev1.Volume{
			Name: DefaultModelVolumeName,
			VolumeSource: corev1.VolumeSource{
				Image: &corev1.ImageVolumeSource{
					Reference:  ociImage,
					PullPolicy: pullPolicy,
				},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name: DefaultModelVolumeName, MountPath: mountPath, SubPath: mount.SubPath, ReadOnly: true,
		})
	case mount.PVCName != "":
		volumes = append(volumes, corev1.Volume{
			Name: DefaultModelVolumeName,
			VolumeSource: corev1.VolumeSource{
				PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: mount.PVCName, ReadOnly: true,
				},
			},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name: DefaultModelVolumeName, MountPath: mountPath, SubPath: effectiveSubPath, ReadOnly: true,
		})
	case strings.TrimSpace(svc.Spec.ModelSource.StorageURI) != "":
		fetcher, err := buildModelFetcherInitContainer(svc, mountPath, opts)
		if err != nil {
			return nil, nil, nil, err
		}
		volumes = append(volumes, corev1.Volume{
			Name:         DefaultModelVolumeName,
			VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
		})
		mounts = append(mounts, corev1.VolumeMount{
			Name: DefaultModelVolumeName, MountPath: mountPath, ReadOnly: true,
		})
		if svc.Spec.ModelSource.CredentialsSecretRef != "" {
			mode := int32(0o400)
			volumes = append(volumes, corev1.Volume{
				Name: DefaultCredentialsVolumeName,
				VolumeSource: corev1.VolumeSource{
					Secret: &corev1.SecretVolumeSource{
						SecretName:  svc.Spec.ModelSource.CredentialsSecretRef,
						DefaultMode: &mode,
					},
				},
			})
		}
		initContainers = append(initContainers, fetcher)
	}

	for _, ev := range svc.Spec.Volumes {
		vol, vm := buildExtraVolume(ev)
		volumes = append(volumes, vol)
		mounts = append(mounts, vm)
	}
	sharedMounts := sharedAuxiliaryVolumeMounts(mounts)
	for i := range svc.Spec.InitContainers {
		initContainers = append(initContainers, hardenAuxiliaryContainer(svc.Spec.InitContainers[i], sharedMounts, true))
	}
	return volumes, mounts, initContainers, nil
}

func buildWorkerContainerPorts(svc *v1.InferenceDeployment) []corev1.ContainerPort {
	servingPort := EffectiveServingPort(svc)
	ports := make([]corev1.ContainerPort, 0, 1+len(svc.Spec.ExtraPorts))
	ports = append(ports, corev1.ContainerPort{
		Name:          portNameHTTP,
		ContainerPort: servingPort,
		Protocol:      corev1.ProtocolTCP,
	})
	for _, ep := range svc.Spec.ExtraPorts {
		proto := ep.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		ports = append(ports, corev1.ContainerPort{Name: ep.Name, ContainerPort: ep.Port, Protocol: proto})
	}
	return ports
}

func joinModelSubPath(base, checkpoint string) string {
	base = strings.TrimSpace(base)
	checkpoint = strings.TrimSpace(checkpoint)
	if base == "" {
		return checkpoint
	}
	if checkpoint == "" {
		return base
	}
	return path.Join(base, checkpoint)
}

func buildExtraVolume(ev v1.InferVolume) (corev1.Volume, corev1.VolumeMount) {
	vol := corev1.Volume{Name: ev.Name}
	readOnly := ev.ReadOnly
	switch {
	case ev.ClaimName != "":
		vol.VolumeSource = corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: ev.ClaimName,
				ReadOnly:  ev.ReadOnly,
			},
		}
	case ev.EmptyDir != nil:
		vol.VolumeSource = corev1.VolumeSource{
			EmptyDir: ev.EmptyDir.DeepCopy(),
		}
	case ev.ConfigMapName != "":
		readOnly = true
		vol.VolumeSource = corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: ev.ConfigMapName},
			},
		}
	case ev.SecretName != "":
		readOnly = true
		mode := int32(0o400)
		vol.VolumeSource = corev1.VolumeSource{
			Secret: &corev1.SecretVolumeSource{
				SecretName:  ev.SecretName,
				DefaultMode: &mode,
			},
		}
	case ev.CSI != nil:
		vol.VolumeSource = corev1.VolumeSource{
			CSI: ev.CSI.DeepCopy(),
		}
	}
	vm := corev1.VolumeMount{
		Name:      ev.Name,
		MountPath: ev.MountPath,
		SubPath:   ev.SubPath,
		ReadOnly:  readOnly,
	}
	return vol, vm
}

const (
	envInferenceName              = "INFERENCE_NAME"
	envInferenceNamespace         = "INFERENCE_NAMESPACE"
	envInferenceRole              = "INFERENCE_ROLE"
	envInferenceModelPath         = "INFERENCE_MODEL_PATH"
	envInferenceServingPort       = "INFERENCE_SERVING_PORT"
	envInferenceKVTransferBackend = "INFERENCE_KV_TRANSFER_BACKEND"
)

func buildEngineEnvWithOptions(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	mountPath string,
	servingPort int32,
	netDev ResolvedNetworkDevice,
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
		if svc.Spec.Topology.KVTransferBackend != "" && ev.Name == envInferenceKVTransferBackend {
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
		{Name: envInferenceModelPath, Value: mountPath},
		{Name: envInferenceServingPort, Value: strconv.Itoa(int(servingPort))},
	}
	defaultNames := map[string]struct{}{
		envInferenceName:              {},
		envInferenceNamespace:         {},
		envInferenceRole:              {},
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
	for _, d := range defaults {
		if _, exists := userNames[d.Name]; !exists {
			env = append(env, d)
		}
	}

	if svc.Spec.RoutingAndCache.EnforceTenantCacheSalt && saltEnvVar != "" {
		env = append(env, corev1.EnvVar{Name: saltEnvVar, Value: TenantCacheSalt(svc, opts.TenantLabelKey)})
	}
	if svc.Spec.Topology.KVTransferBackend != "" {
		env = append(env, corev1.EnvVar{
			Name:  envInferenceKVTransferBackend,
			Value: svc.Spec.Topology.KVTransferBackend,
		})
	}
	return env
}

// isEngineWorkerRole reports whether role runs actual inference engine worker Pods
// (eligible for <name>-workers headless discovery), excluding pd-router and EPP.
func isEngineWorkerRole(role string) bool {
	switch role {
	case roleServing, rolePrefill, roleDecode:
		return true
	default:
		return false
	}
}

func sidecarMatchesRole(targetRoles []string, role string, mn MultiNodeRole) bool {
	if len(targetRoles) == 0 {
		return true
	}
	for _, r := range targetRoles {
		trimmed := strings.TrimSpace(r)
		if trimmed == "" {
			continue
		}
		if trimmed == role || (mn != "" && trimmed == string(mn)) {
			return true
		}
	}
	return false
}

func sharedAuxiliaryVolumeMounts(mounts []corev1.VolumeMount) []corev1.VolumeMount {
	out := make([]corev1.VolumeMount, 0, len(mounts))
	for _, vm := range mounts {
		if vm.Name == DefaultShmVolumeName {
			continue
		}
		out = append(out, vm)
	}
	return out
}

func hardenAuxiliaryContainer(
	in corev1.Container,
	sharedMounts []corev1.VolumeMount,
	shareVolumes bool,
) corev1.Container {
	c := *in.DeepCopy()
	if c.SecurityContext == nil {
		c.SecurityContext = &corev1.SecurityContext{}
	}
	defaultProcMount := corev1.DefaultProcMount
	c.SecurityContext.AllowPrivilegeEscalation = new(false)
	c.SecurityContext.Privileged = new(false)
	c.SecurityContext.RunAsNonRoot = new(true)
	c.SecurityContext.ProcMount = &defaultProcMount
	c.SecurityContext.SELinuxOptions = nil
	c.SecurityContext.WindowsOptions = nil
	c.SecurityContext.AppArmorProfile = nil
	c.SecurityContext.SeccompProfile = &corev1.SeccompProfile{
		Type: corev1.SeccompProfileTypeRuntimeDefault,
	}
	if c.SecurityContext.RunAsUser != nil && *c.SecurityContext.RunAsUser == 0 {
		c.SecurityContext.RunAsUser = nil
	}
	if c.SecurityContext.RunAsGroup != nil && *c.SecurityContext.RunAsGroup == 0 {
		c.SecurityContext.RunAsGroup = nil
	}
	c.SecurityContext.Capabilities = &corev1.Capabilities{
		Drop: []corev1.Capability{capDropAll},
	}
	filteredMounts := c.VolumeMounts[:0]
	for _, vm := range c.VolumeMounts {
		if vm.Name == DefaultCredentialsVolumeName {
			continue
		}
		if vm.Name == DefaultModelVolumeName {
			vm.ReadOnly = true
		}
		filteredMounts = append(filteredMounts, vm)
	}
	c.VolumeMounts = filteredMounts
	if shareVolumes && len(sharedMounts) > 0 {
		existingPaths := make(map[string]struct{}, len(c.VolumeMounts))
		for _, vm := range c.VolumeMounts {
			existingPaths[path.Clean(vm.MountPath)] = struct{}{}
		}
		for _, vm := range sharedMounts {
			if _, exists := existingPaths[path.Clean(vm.MountPath)]; !exists {
				c.VolumeMounts = append(c.VolumeMounts, vm)
			}
		}
	}
	return c
}

// servesUserTraffic reports whether Pods of role should carry LabelServing=true so they
// are selected by the primary Service and InferencePool.
func servesUserTraffic(svc *v1.InferenceDeployment, role string) bool {
	switch role {
	case roleServing, rolePDRouter:
		return true
	case roleDecode:
		return !IsDisaggregatedRouterEnabled(svc)
	default:
		return false
	}
}

// WorkloadLabels merges propagated labels with Inference ownership labels.
func WorkloadLabels(svc *v1.InferenceDeployment, role string) map[string]string {
	return workloadLabelsWithOptions(svc, role, RevisionHash(svc), RenderOptions{})
}

func workloadLabelsWithOptions(svc *v1.InferenceDeployment, role, rev string, opts RenderOptions) map[string]string {
	prefixes := opts.PropagateLabelPrefixes
	if len(prefixes) == 0 {
		prefixes = DefaultPropagateLabelPrefixes
	}
	engineRole := isEngineWorkerRole(role)
	out := make(map[string]string, 8+len(svc.Labels))
	for k, v := range svc.Labels {
		if !engineRole && k == v1.LabelQueueName {
			continue
		}
		for _, p := range prefixes {
			if p != "" && strings.HasPrefix(k, p) {
				out[k] = v
				break
			}
		}
	}
	if engineRole {
		flavorName := RoleFlavorName(svc, role)
		if flavorName != "" {
			out[v1.LabelFlavor] = flavorName
			if key := strings.TrimSpace(opts.ExtraFlavorLabelKey); key != "" {
				out[key] = flavorName
			}
		}
		if svc.Spec.QueueName != "" {
			out[v1.LabelQueueName] = svc.Spec.QueueName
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

// TenantCacheSalt derives a per-tenant Prefix Cache salt from labelKey when set,
// falling back to svc.Namespace so standalone clusters require no private tenant labels.
func TenantCacheSalt(svc *v1.InferenceDeployment, labelKey string) string {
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

func parseQty(raw, fallback string) resource.Quantity {
	s := strings.TrimSpace(raw)
	if s == "" {
		s = fallback
	}
	switch s {
	case "8":
		return defaultCPUQty.DeepCopy()
	case "32Gi":
		return defaultMemQty.DeepCopy()
	}
	q, err := resource.ParseQuantity(s)
	if err != nil {
		return resource.MustParse(fallback)
	}
	return q
}

func parseShmRatio(raw string) float64 {
	if strings.TrimSpace(raw) == "" {
		return 0.5
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || f <= 0 || f > 1 {
		return 0.5
	}
	return f
}

func resolveTerminationGracePeriod(svc *v1.InferenceDeployment) *int64 {
	if svc.Spec.Availability != nil && svc.Spec.Availability.TerminationGracePeriodSeconds != nil {
		v := *svc.Spec.Availability.TerminationGracePeriodSeconds
		return &v
	}
	v := DefaultTerminationGracePeriodSeconds
	return &v
}

// buildGracefulShutdownLifecycle uses Kubernetes native SleepAction by default so Distroless
// and shell-less engine/router containers drain gracefully without requiring /bin/sh.
// When opts.UseExecPreStop is enabled (for K8s 1.28-1.29 or legacy Pod mutating webhooks
// that strip SleepAction), it renders an Exec sleep handler instead.
func buildGracefulShutdownLifecycle(svc *v1.InferenceDeployment, opts RenderOptions) *corev1.Lifecycle {
	sleepSec := DefaultPreStopSleepSeconds
	if svc.Spec.Availability != nil && svc.Spec.Availability.PreStopSleepSeconds != nil {
		sleepSec = *svc.Spec.Availability.PreStopSleepSeconds
	}
	if sleepSec <= 0 {
		return nil
	}
	if opts.UseExecPreStop {
		return &corev1.Lifecycle{
			PreStop: &corev1.LifecycleHandler{
				Exec: &corev1.ExecAction{
					Command: []string{defaultShellBin, "-c", fmt.Sprintf("sleep %d", sleepSec)},
				},
			},
		}
	}
	return &corev1.Lifecycle{
		PreStop: &corev1.LifecycleHandler{
			Sleep: &corev1.SleepAction{Seconds: int64(sleepSec)},
		},
	}
}

func buildModelFetcherInitContainer(
	svc *v1.InferenceDeployment,
	mountPath string,
	opts RenderOptions,
) (corev1.Container, error) {
	img := strings.TrimSpace(svc.Spec.ModelSource.FetcherImage)
	if img == "" {
		img = strings.TrimSpace(opts.DefaultStorageInitializerImage)
	}
	if img == "" {
		return corev1.Container{}, fmt.Errorf(
			"spec.modelSource.storageUri requires spec.modelSource.fetcherImage or --default-storage-initializer-image",
		)
	}
	args := []string{"--source=" + svc.Spec.ModelSource.StorageURI, "--target=" + mountPath}
	env := []corev1.EnvVar{
		{Name: "STORAGE_URI", Value: svc.Spec.ModelSource.StorageURI},
		{Name: "MOUNT_PATH", Value: mountPath},
	}
	volMounts := []corev1.VolumeMount{{
		Name:      DefaultModelVolumeName,
		MountPath: mountPath,
	}}
	if svc.Spec.ModelSource.CredentialsSecretRef != "" {
		args = append(args, "--credentials-dir="+DefaultCredentialsMountPath)
		env = append(env, corev1.EnvVar{Name: "CREDENTIALS_DIR", Value: DefaultCredentialsMountPath})
		volMounts = append(volMounts, corev1.VolumeMount{
			Name:      DefaultCredentialsVolumeName,
			MountPath: DefaultCredentialsMountPath,
			ReadOnly:  true,
		})
	}
	return corev1.Container{
		Name:         "model-fetcher",
		Image:        img,
		Args:         args,
		Env:          env,
		VolumeMounts: volMounts,
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    defaultFetcherCPUReq.DeepCopy(),
				corev1.ResourceMemory: defaultFetcherMemReq.DeepCopy(),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    defaultFetcherCPULim.DeepCopy(),
				corev1.ResourceMemory: defaultFetcherMemLim.DeepCopy(),
			},
		},
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			ReadOnlyRootFilesystem:   new(true),
			RunAsNonRoot:             new(true),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
		},
	}, nil
}

func applyRoleSchedulingSpec(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	podSpec *corev1.PodSpec,
	opts RenderOptions,
) {
	if len(rp.NodeSelector) > 0 {
		podSpec.NodeSelector = rp.NodeSelector
	}
	podSpec.Tolerations = buildEffectiveTolerationsWithOptions(svc, rp.Tolerations, opts.SpotTolerationKey)
	if svc.Spec.Scheduling.Affinity != nil {
		podSpec.Affinity = svc.Spec.Scheduling.Affinity.DeepCopy()
	}
	podSpec.TopologySpreadConstraints = buildTopologySpreadConstraints(svc, rp.Role)
	if svc.Spec.Scheduling.PriorityClassName != "" {
		podSpec.PriorityClassName = svc.Spec.Scheduling.PriorityClassName
	}
	if svc.Spec.Scheduling.RuntimeClassName != nil {
		rc := *svc.Spec.Scheduling.RuntimeClassName
		podSpec.RuntimeClassName = &rc
	}
}

func buildEffectiveTolerationsWithOptions(
	svc *v1.InferenceDeployment,
	base []corev1.Toleration,
	spotKey string,
) []corev1.Toleration {
	out := make([]corev1.Toleration, 0, len(base)+1)
	out = append(out, base...)
	if svc.Spec.Scheduling.CapacityPolicy == v1.CapacityPolicyPreemptible {
		if strings.TrimSpace(spotKey) == "" {
			spotKey = DefaultSpotTolerationKey
		}
		spotTol := corev1.Toleration{
			Key:      spotKey,
			Operator: corev1.TolerationOpEqual,
			Value:    "true",
			Effect:   corev1.TaintEffectNoSchedule,
		}
		found := false
		for _, t := range out {
			if t.Key == spotTol.Key && t.Effect == spotTol.Effect {
				found = true
				break
			}
		}
		if !found {
			out = append(out, spotTol)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func buildTopologySpreadConstraints(svc *v1.InferenceDeployment, role string) []corev1.TopologySpreadConstraint {
	out := make([]corev1.TopologySpreadConstraint, 0, len(svc.Spec.Scheduling.TopologySpreadConstraints)+1)
	out = append(out, svc.Spec.Scheduling.TopologySpreadConstraints...)
	if svc.Spec.Scheduling.SpreadAcrossZones {
		hasZone := false
		for _, c := range out {
			if c.TopologyKey == corev1.LabelTopologyZone {
				hasZone = true
				break
			}
		}
		if !hasZone {
			out = append(out, corev1.TopologySpreadConstraint{
				MaxSkew:           1,
				TopologyKey:       corev1.LabelTopologyZone,
				WhenUnsatisfiable: corev1.ScheduleAnyway,
				LabelSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						v1.LabelDeployment: svc.Name,
						v1.LabelRole:       role,
					},
				},
			})
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
