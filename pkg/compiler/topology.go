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
	"path"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const (
	// DefaultServingPort is the OpenAI-compatible HTTP port exposed by engine containers.
	DefaultServingPort = int32(8000)
	// DefaultEPPPort is the gRPC ExtProc port exposed by llm-d Endpoint Picker.
	DefaultEPPPort = int32(9002)
	// DefaultEPPHealthPort is the gRPC health-check port of the Endpoint Picker (upstream default).
	DefaultEPPHealthPort = int32(9003)
	// DefaultEPPImage is used when RoutingAndCacheSpec.EPPImage is omitted.
	DefaultEPPImage = "registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0"
	// InferencePoolGroup is the API group of the InferencePool the Endpoint Picker watches.
	InferencePoolGroup = "inference.networking.k8s.io"
	// DefaultModelMountPath is where model weights appear in engine containers.
	DefaultModelMountPath = "/models"
	// DefaultShmVolumeName is the shared memory volume name.
	DefaultShmVolumeName = "dshm"
	// DefaultModelVolumeName is the read-only model weight PVC volume name.
	DefaultModelVolumeName = "model-weights"
	// DefaultCredentialsVolumeName is the read-only Secret volume mounted into model-fetcher.
	DefaultCredentialsVolumeName = "model-credentials"
	// DefaultCredentialsMountPath is the read-only mount path for model-fetcher credentials.
	DefaultCredentialsMountPath = "/var/run/model-credentials"
	// DefaultModelFetcherImage is the default init container image for spec.modelRef.storageUri.
	DefaultModelFetcherImage = "ghcr.io/scclabs/model-fetcher:v0.1.0"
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
)

var (
	defaultCPUQty = resource.MustParse("8")
	defaultMemQty = resource.MustParse("32Gi")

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
	// DefaultStorageInitializerImage overrides DefaultModelFetcherImage when
	// spec.modelRef.fetcherImage is empty.
	DefaultStorageInitializerImage string
	// ExtraFlavorLabelKey optionally mirrors the resolved flavor name onto an additional
	// platform label (for example, when an external flavor adapter is enabled).
	ExtraFlavorLabelKey string
	// EngineProfiles optionally overrides the built-in EngineProfileRegistry so custom
	// inference engines (e.g. trtllm, llamacpp, mindie) can be rendered declaratively.
	EngineProfiles *EngineProfileRegistry
	// RoleFlavorShapes optionally supplies role-specific flavor placement (NodeSelector
	// and Tolerations) resolved from prefillPool.flavorRef or decodePool.flavorRef.
	RoleFlavorShapes map[string]InstanceTypeShape
}

const (
	rayPort               = "6379"
	rayExecutorBackendArg = "--distributed-executor-backend=ray"
	rayWorkerScript       = "ray start --address=$(LWS_LEADER_ADDRESS):" + rayPort + " --block"
)

// ResolvedAccelerator holds normalized vendor-neutral accelerator requirements.
type ResolvedAccelerator struct {
	ResourceName              corev1.ResourceName
	Count                     int32
	ProductLabelKey           string
	ProductLabelValue         string
	ResourceClaimTemplateName string
}

// ResolveAccelerator normalizes WorkerResources into a generic accelerator descriptor,
// preferring spec.accelerator over legacy gpus/gpuModel fields.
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
	return ResolvedAccelerator{
		ResourceName: gpuResourceKey,
		Count:        max(res.GPUs, 0),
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
	if EffectiveTopology(svc.Spec.Topology) != v1.TopologyDisaggregated {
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

// EffectiveTopology resolves Auto topology to SingleNode or MultiNode.
func EffectiveTopology(spec v1.InferTopologySpec) v1.TopologyMode {
	if spec.Mode != "" && spec.Mode != v1.TopologyAuto {
		return spec.Mode
	}
	tp := max(spec.TensorParallelSize, 1)
	pp := max(spec.PipelineParallelSize, 1)
	accPerWorker := max(ResolveAccelerator(spec.ResourcesPerWorker).Count, 1)
	if tp*pp > accPerWorker {
		return v1.TopologyMultiNode
	}
	return v1.TopologySingleNode
}

// ComputeDesiredReplicas calculates the desired replica count in the unit the
// workloads take: LeaderWorkerSet groups for MultiNode, replicas otherwise.
func ComputeDesiredReplicas(svc *v1.InferenceDeployment) int32 {
	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		return 0
	}
	if EffectiveTopology(svc.Spec.Topology) == v1.TopologyDisaggregated {
		var total int32
		if svc.Spec.Topology.PrefillPool != nil {
			total += max(svc.Spec.Topology.PrefillPool.Replicas, 1)
		}
		if svc.Spec.Topology.DecodePool != nil {
			total += max(svc.Spec.Topology.DecodePool.Replicas, 1)
		}
		if total > 0 {
			return total
		}
	}
	desired := max(svc.Spec.Topology.Replicas, 1)
	if svc.Spec.Autoscaling != nil && svc.Spec.Autoscaling.MinReplicas != nil {
		desired = *svc.Spec.Autoscaling.MinReplicas
	}
	return desired
}

// LeaderWorkerGroupSize returns the Pods in one MultiNode group: the pipeline
// parallel size (or cross-node accelerator span), never fewer than a leader plus one worker.
func LeaderWorkerGroupSize(svc *v1.InferenceDeployment) int32 {
	acc := ResolveAccelerator(svc.Spec.Topology.ResourcesPerWorker).Count
	return RoleGroupSize(svc.Spec.Topology.TensorParallelSize, svc.Spec.Topology.PipelineParallelSize, acc)
}

// ComputeDesiredPods returns the desired engine worker Pod count across all roles.
func ComputeDesiredPods(svc *v1.InferenceDeployment) int32 {
	if svc == nil || svc.Spec.DesiredState == v1.DesiredStateStopped {
		return 0
	}
	var total int32
	for _, rp := range BuildRolePlans(svc) {
		if rp.IsEngineWorker {
			total += rp.DesiredReplicas * rp.PodsPerReplica
		}
	}
	return total
}

// RevisionHash computes a deterministic 8-hex-char revision tag for rollout tracking.
func RevisionHash(svc *v1.InferenceDeployment) string {
	h := sha256.New()
	_, _ = h.Write([]byte(svc.Spec.Engine.Image))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(svc.Spec.Engine.Type))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(strings.Join(svc.Spec.Engine.Command, "\x1f")))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(strings.Join(svc.Spec.Engine.Args, "\x1f")))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(svc.Spec.Engine.WorkingDir))
	_, _ = h.Write([]byte{'|', '['})
	for i, arg := range svc.Spec.Engine.ExtraArgs {
		if i > 0 {
			_, _ = h.Write([]byte{' '})
		}
		_, _ = h.Write([]byte(arg))
	}
	_, _ = h.Write([]byte{']', '|'})
	var numBuf [24]byte
	_, _ = h.Write(strconv.AppendInt(numBuf[:0], int64(EffectiveServingPort(svc)), 10))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write(strconv.AppendInt(numBuf[:0], int64(svc.Spec.Topology.TensorParallelSize), 10))
	ms := &svc.Spec.ModelSource
	if ms.PVC != nil {
		_, _ = h.Write([]byte{'|'})
		_, _ = h.Write([]byte(ms.PVC.ClaimName))
		_, _ = h.Write([]byte{':'})
		_, _ = h.Write([]byte(ms.PVC.SubPath))
		_, _ = h.Write([]byte{':'})
		_, _ = h.Write([]byte(ms.PVC.CheckpointSubPath))
	}
	if ms.SubPath != "" {
		_, _ = h.Write([]byte{':'})
		_, _ = h.Write([]byte(ms.SubPath))
	}
	if ms.OCIImage != "" {
		_, _ = h.Write([]byte{'|'})
		_, _ = h.Write([]byte(ms.OCIImage))
	}
	if ms.StorageURI != "" {
		_, _ = h.Write([]byte{'|'})
		_, _ = h.Write([]byte(ms.StorageURI))
	}
	if ext := ms.ExternalRef; ext != nil {
		_, _ = h.Write([]byte{'|'})
		_, _ = h.Write([]byte(ext.APIGroup + "/" + ext.Kind + "/" + ext.Namespace + "/" + ext.Name + "@" + ext.Version))
	}
	writeRoleHash := func(tag string, pool *v1.InferDisaggRoleSpec) {
		if pool == nil {
			return
		}
		if pool.FlavorRef == nil && len(pool.ExtraArgs) == 0 && len(pool.Env) == 0 {
			return
		}
		_, _ = h.Write([]byte{'|'})
		_, _ = h.Write([]byte(tag))
		if pool.FlavorRef != nil {
			_, _ = h.Write([]byte(":" + pool.FlavorRef.APIGroup + "/" + pool.FlavorRef.Kind + "/" + pool.FlavorRef.Name))
		}
		if len(pool.ExtraArgs) > 0 {
			_, _ = h.Write([]byte(":" + strings.Join(pool.ExtraArgs, "\x1f")))
		}
		for _, ev := range pool.Env {
			_, _ = h.Write([]byte(":" + ev.Name + "=" + ev.Value))
		}
	}
	writeRoleHash("prefill", svc.Spec.Topology.PrefillPool)
	writeRoleHash("decode", svc.Spec.Topology.DecodePool)

	var sum [sha256.Size]byte
	h.Sum(sum[:0])
	return hex.EncodeToString(sum[:4])
}

// ValidateInferenceDeployment rejects unsafe paths, control characters, kubelet
// substitution tokens in shell arguments, malformed utilization/ports, and invalid volumes.
func ValidateInferenceDeployment(svc *v1.InferenceDeployment) error {
	if err := validateFlavorRefs(svc); err != nil {
		return err
	}
	if err := validateEngineSpec(&svc.Spec.Engine); err != nil {
		return err
	}
	if err := validateModelAndVolumes(&svc.Spec.ModelSource, svc.Spec.Volumes); err != nil {
		return err
	}
	if err := validateAvailabilityAndLifecycle(svc); err != nil {
		return err
	}
	if err := validateAuxiliaryContainers(svc); err != nil {
		return err
	}
	if err := validateNetworkPolicySpec(svc.Spec.NetworkPolicy); err != nil {
		return err
	}
	if err := ValidateServiceExposeSpec(svc.Spec.Expose); err != nil {
		return err
	}
	return validateAutoscalingAndRouter(svc)
}

func validateFlavorRefs(svc *v1.InferenceDeployment) error {
	if svc.Spec.FlavorRef != nil && strings.TrimSpace(svc.Spec.FlavorRef.Name) == "" {
		return fmt.Errorf("spec.flavorRef.name must not be empty")
	}
	if p := svc.Spec.Topology.PrefillPool; p != nil && p.FlavorRef != nil && strings.TrimSpace(p.FlavorRef.Name) == "" {
		return fmt.Errorf("spec.topology.prefillPool.flavorRef.name must not be empty")
	}
	if d := svc.Spec.Topology.DecodePool; d != nil && d.FlavorRef != nil && strings.TrimSpace(d.FlavorRef.Name) == "" {
		return fmt.Errorf("spec.topology.decodePool.flavorRef.name must not be empty")
	}
	return nil
}

func validateAuxiliaryContainers(svc *v1.InferenceDeployment) error {
	seenInit := map[string]struct{}{"model-fetcher": {}}
	for i, c := range svc.Spec.InitContainers {
		if err := validateAuxContainer(fmt.Sprintf("spec.initContainers[%d]", i), c, seenInit); err != nil {
			return err
		}
	}
	seenSidecar := map[string]struct{}{"engine": {}}
	for i, sc := range svc.Spec.Sidecars {
		if err := validateAuxContainer(fmt.Sprintf("spec.sidecars[%d].container", i), sc.Container, seenSidecar); err != nil {
			return err
		}
	}
	return nil
}

func validateAuxContainer(pathPrefix string, c corev1.Container, seen map[string]struct{}) error {
	name := strings.TrimSpace(c.Name)
	if name == "" {
		return fmt.Errorf("%s.name must not be empty", pathPrefix)
	}
	if _, dup := seen[name]; dup {
		return fmt.Errorf("%s.name %q collides with an existing container name", pathPrefix, name)
	}
	seen[name] = struct{}{}
	if strings.TrimSpace(c.Image) == "" {
		return fmt.Errorf("%s.image must not be empty", pathPrefix)
	}
	for i, cmd := range c.Command {
		if strings.ContainsAny(cmd, "\x00\r\n") || strings.Contains(cmd, "$(") {
			return fmt.Errorf("%s.command[%d] contains forbidden control characters or $(...) substitution", pathPrefix, i)
		}
	}
	for i, arg := range c.Args {
		if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
			return fmt.Errorf("%s.args[%d] contains forbidden control characters or $(...) substitution", pathPrefix, i)
		}
	}
	for i, vm := range c.VolumeMounts {
		if err := validateContainerMountPath(vm.MountPath); err != nil {
			return fmt.Errorf("%s.volumeMounts[%d].mountPath: %w", pathPrefix, i, err)
		}
		if vm.SubPath != "" {
			if err := validateVolumeSubPath(vm.SubPath); err != nil {
				return fmt.Errorf("%s.volumeMounts[%d].subPath: %w", pathPrefix, i, err)
			}
		}
	}
	return nil
}

func validateNetworkPolicySpec(np *v1.InferNetworkPolicySpec) error {
	if np == nil {
		return nil
	}
	for i, rule := range np.ExtraIngressRules {
		if strings.TrimSpace(rule.Namespace) == "" && rule.PodSelector == nil {
			return fmt.Errorf("spec.networkPolicy.extraIngressRules[%d] must specify namespace or podSelector", i)
		}
		if !rule.AllowExtraPorts && len(rule.Ports) == 0 {
			return fmt.Errorf("spec.networkPolicy.extraIngressRules[%d] must enable allowExtraPorts or specify ports", i)
		}
		for j, p := range rule.Ports {
			if p.Port < 1 || p.Port > 65535 {
				return fmt.Errorf("spec.networkPolicy.extraIngressRules[%d].ports[%d].port %d must be in [1, 65535]", i, j, p.Port)
			}
		}
	}
	return nil
}

func validateEngineSpec(eng *v1.InferEngineSpec) error {
	if eng.ServingPort < 0 || eng.ServingPort > 65535 {
		return fmt.Errorf("spec.engine.servingPort %d must be in [1, 65535]", eng.ServingPort)
	}
	if eng.WorkingDir != "" {
		if strings.ContainsAny(eng.WorkingDir, "\x00\r\n") || !strings.HasPrefix(eng.WorkingDir, "/") {
			return fmt.Errorf("spec.engine.workingDir must be a clean absolute path, got %q", eng.WorkingDir)
		}
	}
	if eng.GPUMemoryUtilization != "" {
		f, err := strconv.ParseFloat(strings.TrimSpace(eng.GPUMemoryUtilization), 64)
		if err != nil || !(f > 0 && f <= 1) {
			return fmt.Errorf("spec.engine.gpuMemoryUtilization %q must be a number in (0, 1]",
				eng.GPUMemoryUtilization)
		}
	}
	if err := ValidateProbesSpec(eng.Probes); err != nil {
		return err
	}
	for i, c := range eng.Command {
		if strings.ContainsAny(c, "\x00\r\n") || strings.Contains(c, "$(") {
			return fmt.Errorf("spec.engine.command[%d] contains forbidden control characters or $(...) substitution", i)
		}
	}
	for i, arg := range eng.Args {
		if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
			return fmt.Errorf("spec.engine.args[%d] contains forbidden control characters or $(...) substitution", i)
		}
	}
	for i, arg := range eng.ExtraArgs {
		if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
			return fmt.Errorf("spec.engine.extraArgs[%d] contains forbidden control characters or $(...) substitution", i)
		}
	}
	return nil
}

func validateModelAndVolumes(src *v1.ModelSource, volumes []v1.InferVolume) error {
	if src.OCIImage != "" {
		if strings.ContainsAny(src.OCIImage, "\x00\r\n \t") {
			return fmt.Errorf("spec.modelSource.ociImage contains forbidden whitespace or control characters")
		}
	}
	if src.PVC != nil {
		if strings.TrimSpace(src.PVC.ClaimName) == "" {
			return fmt.Errorf("spec.modelSource.pvc.claimName must not be empty")
		}
		if src.PVC.SubPath != "" {
			if err := validateVolumeSubPath(src.PVC.SubPath); err != nil {
				return fmt.Errorf("spec.modelSource.pvc.subPath: %w", err)
			}
		}
		if src.PVC.CheckpointSubPath != "" {
			if err := validateVolumeSubPath(src.PVC.CheckpointSubPath); err != nil {
				return fmt.Errorf("spec.modelSource.pvc.checkpointSubPath: %w", err)
			}
		}
	}
	if ext := src.ExternalRef; ext != nil {
		if strings.TrimSpace(ext.Name) == "" {
			return fmt.Errorf("spec.modelSource.externalRef.name must not be empty")
		}
		if ext.Version != "" {
			if err := validateModelVersion(ext.Version); err != nil {
				return fmt.Errorf("spec.modelSource.externalRef.version: %w", err)
			}
		}
	}
	if src.MountPath != "" {
		if err := validateContainerMountPath(src.MountPath); err != nil {
			return fmt.Errorf("spec.modelSource.mountPath: %w", err)
		}
	}
	if src.SubPath != "" {
		if err := validateVolumeSubPath(src.SubPath); err != nil {
			return fmt.Errorf("spec.modelSource.subPath: %w", err)
		}
	}
	if src.StorageURI != "" {
		if err := validateStorageURI(src.StorageURI); err != nil {
			return fmt.Errorf("spec.modelSource.storageUri: %w", err)
		}
	}
	for i, vol := range volumes {
		if err := validateInferVolume(i, vol); err != nil {
			return err
		}
	}
	return nil
}

func validateAvailabilityAndLifecycle(svc *v1.InferenceDeployment) error {
	if svc.Spec.Availability != nil {
		if err := ValidatePDBSpec(svc.Spec.Availability.PDB); err != nil {
			return err
		}
		if h := svc.Spec.Availability.HardwareFaultHealing; h != nil {
			for i, cond := range h.UnhealthyNodeConditions {
				if strings.TrimSpace(cond) == "" || strings.ContainsAny(cond, "\x00\r\n") {
					return fmt.Errorf("spec.availability.hardwareFaultHealing.unhealthyNodeConditions[%d] is invalid", i)
				}
			}
		}
	}
	if err := ValidateGangScheduling(svc.Spec.Scheduling.GangScheduling); err != nil {
		return err
	}
	if lc := svc.Spec.Lifecycle; lc != nil {
		if lc.TTLSecondsAfterReady != nil && *lc.TTLSecondsAfterReady < 1 {
			return fmt.Errorf("spec.lifecycle.ttlSecondsAfterReady must be >= 1")
		}
		if lc.IdleStopSeconds != nil && *lc.IdleStopSeconds < 1 {
			return fmt.Errorf("spec.lifecycle.idleStopSeconds must be >= 1")
		}
	}
	return nil
}

func validateAutoscalingAndRouter(svc *v1.InferenceDeployment) error {
	if err := validateAutoscalingSecurity(svc.Spec.Autoscaling, "spec.autoscaling"); err != nil {
		return err
	}
	if p := svc.Spec.Topology.PrefillPool; p != nil {
		if err := validateAutoscalingSecurity(p.Autoscaling, "spec.topology.prefillPool.autoscaling"); err != nil {
			return err
		}
		for i, arg := range p.ExtraArgs {
			if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
				return fmt.Errorf("spec.topology.prefillPool.extraArgs[%d] contains forbidden characters", i)
			}
		}
	}
	if d := svc.Spec.Topology.DecodePool; d != nil {
		if err := validateAutoscalingSecurity(d.Autoscaling, "spec.topology.decodePool.autoscaling"); err != nil {
			return err
		}
		for i, arg := range d.ExtraArgs {
			if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
				return fmt.Errorf("spec.topology.decodePool.extraArgs[%d] contains forbidden characters", i)
			}
		}
	}
	if r := svc.Spec.Topology.DisaggregatedRouter; r != nil {
		if r.Replicas < 0 {
			return fmt.Errorf("spec.topology.disaggregatedRouter.replicas must be non-negative")
		}
		for i, arg := range r.ExtraArgs {
			if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
				return fmt.Errorf("spec.topology.disaggregatedRouter.extraArgs[%d] contains forbidden characters", i)
			}
		}
	}
	return nil
}

func validateInferVolume(i int, vol v1.InferVolume) error {
	if strings.TrimSpace(vol.Name) == "" {
		return fmt.Errorf("spec.volumes[%d].name must not be empty", i)
	}
	if err := validateContainerMountPath(vol.MountPath); err != nil {
		return fmt.Errorf("spec.volumes[%d].mountPath: %w", i, err)
	}
	if vol.SubPath != "" {
		if err := validateVolumeSubPath(vol.SubPath); err != nil {
			return fmt.Errorf("spec.volumes[%d].subPath: %w", i, err)
		}
	}
	sources := 0
	if vol.ClaimName != "" {
		sources++
	}
	if vol.EmptyDir != nil {
		sources++
	}
	if vol.ConfigMapName != "" {
		sources++
	}
	if vol.SecretName != "" {
		sources++
	}
	if vol.CSI != nil {
		if strings.TrimSpace(vol.CSI.Driver) == "" {
			return fmt.Errorf("spec.volumes[%d].csi.driver must not be empty", i)
		}
		sources++
	}
	if sources != 1 {
		return fmt.Errorf(
			"spec.volumes[%d] must specify exactly one source (claimName, emptyDir, configMapName, secretName, or csi), got %d",
			i, sources,
		)
	}
	return nil
}

func validateStorageURI(uri string) error {
	trimmed := strings.TrimSpace(uri)
	if trimmed == "" {
		return nil
	}
	if strings.ContainsAny(trimmed, "\x00\r\n \t'\"`$;|&<>") {
		return fmt.Errorf("contains forbidden characters")
	}
	for _, prefix := range []string{"s3://", "gs://", "hf://", "oci://"} {
		if strings.HasPrefix(trimmed, prefix) && len(trimmed) > len(prefix) {
			return nil
		}
	}
	if strings.HasPrefix(trimmed, "http://") || strings.HasPrefix(trimmed, "https://") {
		return ValidateHTTPURLNoSSRF(trimmed)
	}
	return fmt.Errorf("must use a supported scheme (s3://, gs://, hf://, oci://, http://, https://), got %q", uri)
}

func validateAutoscalingSecurity(as *v1.AutoscalingSpec, fieldPath string) error {
	if as == nil || strings.TrimSpace(as.PrometheusAddress) == "" {
		return nil
	}
	if err := ValidatePrometheusAddress(as.PrometheusAddress); err != nil {
		return fmt.Errorf("%s.prometheusAddress: %w", fieldPath, err)
	}
	return nil
}

// ValidatePrometheusAddress rejects SSRF-prone URLs (non-HTTP(S), embedded credentials,
// loopback, unspecified, and link-local/cloud metadata addresses).
func ValidatePrometheusAddress(raw string) error {
	return ValidateHTTPURLNoSSRF(raw)
}

func validateModelVersion(version string) error {
	if version == "current" {
		return fmt.Errorf("%q is reserved by ModelHub; omit version to use defaultVersion", version)
	}
	if len(version) > 63 {
		return fmt.Errorf("must be at most 63 characters, got %d", len(version))
	}
	for i := 0; i < len(version); i++ {
		c := version[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if i == 0 && !isAlphaNum {
			return fmt.Errorf("must start with an alphanumeric character, got %q", version)
		}
		if !isAlphaNum && c != '.' && c != '_' && c != '-' {
			return fmt.Errorf("contains invalid character %q in %q", c, version)
		}
	}
	return nil
}

func validateVolumeSubPath(subPath string) error {
	if strings.ContainsAny(subPath, "\x00\r\n") {
		return fmt.Errorf("must not contain control characters")
	}
	if strings.HasPrefix(subPath, "/") {
		return fmt.Errorf("must be a relative path, got %q", subPath)
	}
	for seg := range strings.SplitSeq(subPath, "/") {
		if seg == ".." {
			return fmt.Errorf("must not contain '..' traversal segments, got %q", subPath)
		}
	}
	return nil
}

func validateContainerMountPath(mountPath string) error {
	if strings.ContainsAny(mountPath, "\x00\r\n") {
		return fmt.Errorf("must not contain control characters")
	}
	if !strings.HasPrefix(mountPath, "/") {
		return fmt.Errorf("must be an absolute path, got %q", mountPath)
	}
	cleaned := path.Clean(mountPath)
	switch cleaned {
	case "/", "/etc", "/proc", "/sys", "/dev", "/var/run", "/var/run/secrets":
		return fmt.Errorf("cannot mount over system path %q", mountPath)
	}
	if strings.HasPrefix(cleaned, "/var/run/secrets/") ||
		strings.HasPrefix(cleaned, "/proc/") ||
		strings.HasPrefix(cleaned, "/sys/") {
		return fmt.Errorf("cannot mount under restricted system path %q", mountPath)
	}
	return nil
}

// EngineArgs renders the container CLI arguments for the selected inference engine.
func EngineArgs(svc *v1.InferenceDeployment, modelPath string, tp, pp int32) []string {
	return engineArgsWithRegistry(svc, roleServing, modelPath, tp, pp, "", nil)
}

func roleExtraArgs(svc *v1.InferenceDeployment, role string) []string {
	switch role {
	case rolePrefill:
		if p := svc.Spec.Topology.PrefillPool; p != nil {
			return p.ExtraArgs
		}
	case roleDecode:
		if d := svc.Spec.Topology.DecodePool; d != nil {
			return d.ExtraArgs
		}
	}
	return nil
}

func roleExtraEnv(svc *v1.InferenceDeployment, role string) []corev1.EnvVar {
	switch role {
	case rolePrefill:
		if p := svc.Spec.Topology.PrefillPool; p != nil {
			return p.Env
		}
	case roleDecode:
		if d := svc.Spec.Topology.DecodePool; d != nil {
			return d.Env
		}
	}
	return nil
}

func engineArgsWithRegistry(
	svc *v1.InferenceDeployment,
	role string,
	modelPath string,
	tp, pp int32,
	mn MultiNodeRole,
	reg *EngineProfileRegistry,
) []string {
	if modelPath == "" {
		modelPath = DefaultModelMountPath
	}
	tp = max(tp, 1)
	pp = max(pp, 1)
	port := EffectiveServingPort(svc)
	profile, ok := resolveEngineProfile(svc, reg)
	extraRole := roleExtraArgs(svc, role)

	if ok && profile.Custom {
		out := make([]string, 0, len(svc.Spec.Engine.Args)+len(svc.Spec.Engine.ExtraArgs)+len(extraRole))
		out = append(out, svc.Spec.Engine.Args...)
		out = append(out, svc.Spec.Engine.ExtraArgs...)
		out = append(out, extraRole...)
		return out
	}
	if len(svc.Spec.Engine.Args) > 0 && (mn == "" || !ok || profile.BuildMultiNodeSpec == nil) {
		out := make([]string, 0, len(svc.Spec.Engine.Args)+len(svc.Spec.Engine.ExtraArgs)+len(extraRole))
		out = append(out, svc.Spec.Engine.Args...)
		out = append(out, svc.Spec.Engine.ExtraArgs...)
		out = append(out, extraRole...)
		return out
	}
	if !ok {
		out := make([]string, 0, len(svc.Spec.Engine.Args)+len(svc.Spec.Engine.ExtraArgs)+len(extraRole))
		out = append(out, svc.Spec.Engine.Args...)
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

func effectiveEngineType(svc *v1.InferenceDeployment) v1.EngineType {
	if svc.Spec.Engine.Type == "" {
		return v1.EngineVLLM
	}
	return svc.Spec.Engine.Type
}

func rayLeaderScript(vllmArgs []string) (string, error) {
	quoted := make([]string, len(vllmArgs))
	for i, arg := range vllmArgs {
		if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
			return "", fmt.Errorf("unsafe characters in vLLM argument %d", i)
		}
		quoted[i] = shellQuote(arg)
	}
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
	mn MultiNodeRole,
	modelPath string,
	tp, pp int32,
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
		TP:          tp,
		PP:          pp,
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

// RenderWorkloadsFromPlans compiles normalized RolePlans into Deployments and
// LeaderWorkerSets without duplicating role rendering logic across topologies.
func RenderWorkloadsFromPlans(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	mount ModelMountSpec,
	opts RenderOptions,
	enableLWS bool,
) ([]*appsv1.Deployment, []*unstructured.Unstructured, error) {
	var deps []*appsv1.Deployment
	var lwsList []*unstructured.Unstructured
	for _, rp := range plans {
		if !rp.IsEngineWorker {
			deps = append(deps, renderPDRouterDeployment(svc, opts))
			continue
		}
		if rp.WorkloadKind == WorkloadKindLeaderWorkerSet {
			if !enableLWS {
				continue
			}
			lws, err := renderRoleLeaderWorkerSet(svc, rp, mount, opts)
			if err != nil {
				return nil, nil, err
			}
			lwsList = append(lwsList, lws)
			continue
		}
		dep, err := renderRoleDeployment(svc, rp, mount, opts)
		if err != nil {
			return nil, nil, err
		}
		deps = append(deps, dep)
	}
	return deps, lwsList, nil
}

// RenderDeployments compiles SingleNode or Disaggregated Deployments
// using cluster-resolved render options.
func RenderDeployments(
	svc *v1.InferenceDeployment,
	mount ModelMountSpec,
	opts RenderOptions,
) []*appsv1.Deployment {
	deps, _, _ := RenderWorkloadsFromPlans(svc, BuildRolePlans(svc), mount, opts, false)
	return deps
}

func renderPDRouterDeployment(svc *v1.InferenceDeployment, opts RenderOptions) *appsv1.Deployment {
	routerCfg := svc.Spec.Topology.DisaggregatedRouter
	replicas := max(routerCfg.Replicas, 1)
	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		replicas = 0
	}
	img := strings.TrimSpace(routerCfg.Image)
	if img == "" {
		img = svc.Spec.Engine.Image
	}
	port := EffectiveServingPort(svc)
	rev := RevisionHash(svc)
	labels := workloadLabelsWithOptions(svc, rolePDRouter, rev, opts)
	labels[v1.LabelServing] = v1.LabelServingValue

	prefillURL := fmt.Sprintf("http://%s.%s.svc:%d", PrefillServiceName(svc.Name), svc.Namespace, port)
	decodeURL := fmt.Sprintf("http://%s.%s.svc:%d", DecodeServiceName(svc.Name), svc.Namespace, port)
	env := []corev1.EnvVar{
		{Name: "INFERENCE_NAME", Value: svc.Name},
		{Name: "INFERENCE_NAMESPACE", Value: svc.Namespace},
		{Name: "INFERENCE_ROLE", Value: rolePDRouter},
		{Name: "INFERENCE_SERVING_PORT", Value: strconv.Itoa(int(port))},
		{Name: "PREFILL_SERVICE_URL", Value: prefillURL},
		{Name: "DECODE_SERVICE_URL", Value: decodeURL},
	}
	if svc.Spec.Topology.KVTransferBackend != "" {
		env = append(env, corev1.EnvVar{
			Name:  "KV_TRANSFER_BACKEND",
			Value: svc.Spec.Topology.KVTransferBackend,
		})
	}

	res := corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("250m"),
			corev1.ResourceMemory: resource.MustParse("256Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		},
	}
	if routerCfg.Resources != nil {
		res = *routerCfg.Resources.DeepCopy()
	}

	readiness, startup, liveness := engineHTTPProbesWithRegistry(svc, opts.EngineProfiles)
	container := corev1.Container{
		Name:           "pd-router",
		Image:          img,
		Args:           slices.Clone(routerCfg.ExtraArgs),
		Env:            env,
		Resources:      res,
		ReadinessProbe: readiness,
		StartupProbe:   startup,
		LivenessProbe:  liveness,
		Ports: []corev1.ContainerPort{{
			Name:          portNameHTTP,
			ContainerPort: port,
			Protocol:      corev1.ProtocolTCP,
		}},
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
		},
	}
	if lifecycle := buildGracefulShutdownLifecycle(svc); lifecycle != nil {
		container.Lifecycle = lifecycle
	}

	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      PDRouterName(svc.Name),
			Namespace: svc.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					v1.LabelDeployment: svc.Name,
					v1.LabelRole:       rolePDRouter,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec: corev1.PodSpec{
					AutomountServiceAccountToken:  new(false),
					ImagePullSecrets:              svc.Spec.Engine.ImagePullSecrets,
					TerminationGracePeriodSeconds: resolveTerminationGracePeriod(svc),
					SecurityContext: &corev1.PodSecurityContext{
						SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
					},
					Containers: []corev1.Container{container},
				},
			},
		},
	}
}

func renderRoleDeployment(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	mount ModelMountSpec,
	opts RenderOptions,
) (*appsv1.Deployment, error) {
	rev := RevisionHash(svc)
	labels := workloadLabelsWithOptions(svc, rp.Role, rev, opts)
	podTemplate, err := buildWorkerPodTemplate(
		svc, rp.Role, rp.TP, rp.PP, rp.Resources, mount, rp.ForceRDMA, "", rev, opts,
	)
	if err != nil {
		return nil, err
	}
	if rp.Role != roleServing {
		podTemplate.Labels[v1.LabelRole] = rp.Role
	}
	replicas := rp.DesiredReplicas

	var strategy appsv1.DeploymentStrategy
	if svc.Spec.Rollout != nil && (svc.Spec.Rollout.MaxSurge > 0 || svc.Spec.Rollout.MaxUnavailable > 0) {
		strategy = appsv1.DeploymentStrategy{
			Type: appsv1.RollingUpdateDeploymentStrategyType,
			RollingUpdate: &appsv1.RollingUpdateDeployment{
				MaxSurge:       &intstr.IntOrString{Type: intstr.Int, IntVal: svc.Spec.Rollout.MaxSurge},
				MaxUnavailable: &intstr.IntOrString{Type: intstr.Int, IntVal: svc.Spec.Rollout.MaxUnavailable},
			},
		}
	} else if svc.Spec.Scheduling.CapacityPolicy == v1.CapacityPolicyPreemptible {
		// Surge-before-Evict default for Preemptible pools so replacement pods spin up before eviction.
		strategy = appsv1.DeploymentStrategy{
			Type: appsv1.RollingUpdateDeploymentStrategyType,
			RollingUpdate: &appsv1.RollingUpdateDeployment{
				MaxSurge:       &intstr.IntOrString{Type: intstr.Int, IntVal: 1},
				MaxUnavailable: &intstr.IntOrString{Type: intstr.Int, IntVal: 0},
			},
		}
	}

	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      rp.WorkloadName,
			Namespace: svc.Namespace,
			Labels:    labels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					v1.LabelDeployment: svc.Name,
					v1.LabelRole:       rp.Role,
				},
			},
			Strategy: strategy,
			Template: podTemplate,
		},
	}, nil
}

// LeaderWorkerSetName returns the MultiNode workload name for svc.
func LeaderWorkerSetName(svcName string) string {
	return svcName + "-lws"
}

// RenderLeaderWorkerSet builds a leaderworkerset.x-k8s.io/v1 object for MultiNode serving
// with cluster-resolved options.
func RenderLeaderWorkerSet(
	svc *v1.InferenceDeployment,
	mount ModelMountSpec,
	opts RenderOptions,
) (*unstructured.Unstructured, error) {
	rp := RolePlan{
		Role:            roleServing,
		IsEngineWorker:  true,
		WorkloadKind:    WorkloadKindLeaderWorkerSet,
		WorkloadName:    LeaderWorkerSetName(svc.Name),
		FlavorName:      RoleFlavorName(svc, roleServing),
		DesiredReplicas: ComputeDesiredReplicas(svc),
		PodsPerReplica:  LeaderWorkerGroupSize(svc),
		TP:              max(svc.Spec.Topology.TensorParallelSize, 1),
		PP:              max(svc.Spec.Topology.PipelineParallelSize, 1),
		ForceRDMA:       true,
		Resources:       svc.Spec.Topology.ResourcesPerWorker,
	}
	return renderRoleLeaderWorkerSet(svc, rp, mount, opts)
}

func renderRoleLeaderWorkerSet(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	mount ModelMountSpec,
	opts RenderOptions,
) (*unstructured.Unstructured, error) {
	replicas := int64(rp.DesiredReplicas)
	groupSize := int64(max(rp.PodsPerReplica, 2))
	rev := RevisionHash(svc)

	leaderTmpl, err := buildWorkerPodTemplate(
		svc, rp.Role, rp.TP, rp.PP, rp.Resources, mount, rp.ForceRDMA, MultiNodeRoleLeader, rev, opts,
	)
	if err != nil {
		return nil, err
	}
	leaderSpec, err := podTemplateToMap(leaderTmpl)
	if err != nil {
		return nil, fmt.Errorf("convert LeaderWorkerSet leader template: %w", err)
	}
	workerTmpl, err := buildWorkerPodTemplate(
		svc, rp.Role, rp.TP, rp.PP, rp.Resources, mount, rp.ForceRDMA, MultiNodeRoleWorker, rev, opts,
	)
	if err != nil {
		return nil, err
	}
	for i := range workerTmpl.Spec.Containers {
		workerTmpl.Spec.Containers[i].ReadinessProbe = nil
		workerTmpl.Spec.Containers[i].StartupProbe = nil
		workerTmpl.Spec.Containers[i].LivenessProbe = nil
	}
	workerSpec, err := podTemplateToMap(workerTmpl)
	if err != nil {
		return nil, fmt.Errorf("convert LeaderWorkerSet worker template: %w", err)
	}

	return newNamespacedUnstructured(
		"leaderworkerset.x-k8s.io/v1",
		WorkloadKindLeaderWorkerSet,
		rp.WorkloadName,
		svc.Namespace,
		workloadLabelsWithOptions(svc, rp.Role, rev, opts),
		map[string]any{
			"replicas": replicas,
			"leaderWorkerTemplate": map[string]any{
				"size":           groupSize,
				"restartPolicy":  "RecreateGroupOnPodRestart",
				"leaderTemplate": leaderSpec,
				"workerTemplate": workerSpec,
			},
		},
	), nil
}

func podTemplateToMap(tmpl corev1.PodTemplateSpec) (map[string]any, error) {
	out, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&tmpl)
	if err != nil {
		return nil, err
	}
	unstructured.RemoveNestedField(out, fieldMetadata, "creationTimestamp")
	return out, nil
}

// BuildWorkerPodTemplate constructs the PodTemplateSpec for inference engine pods.
func BuildWorkerPodTemplate(
	svc *v1.InferenceDeployment,
	role string,
	tp, pp int32,
	res v1.WorkerResources,
	mount ModelMountSpec,
	forceRDMA bool,
	mn MultiNodeRole,
) corev1.PodTemplateSpec {
	tmpl, _ := buildWorkerPodTemplate(svc, role, tp, pp, res, mount, forceRDMA, mn, RevisionHash(svc), RenderOptions{})
	return tmpl
}

const defaultShellBin = "/bin/sh"

func buildWorkerPodTemplate(
	svc *v1.InferenceDeployment,
	role string,
	tp, pp int32,
	res v1.WorkerResources,
	mount ModelMountSpec,
	forceRDMA bool,
	mn MultiNodeRole,
	rev string,
	opts RenderOptions,
) (corev1.PodTemplateSpec, error) {
	labels := buildWorkerPodLabels(svc, role, rev, mn, opts)
	cpuQty := parseQty(res.CPU, "8")
	memQty := parseQty(res.Memory, "32Gi")
	acc := ResolveAccelerator(res)
	netDev := ResolveNetworkDevice(res, forceRDMA, opts.DefaultRDMAMode)
	containerRes, podResourceClaims := buildWorkerResources(cpuQty, memQty, acc, netDev)

	mountPath := mount.MountPath
	if mountPath == "" {
		mountPath = DefaultModelMountPath
	}
	volumes, mounts, initContainers := buildWorkerVolumesAndInits(svc, memQty, res.ShmRatio, mount, mountPath, opts)
	sharedMounts := sharedAuxiliaryVolumeMounts(mounts)
	ports := buildWorkerContainerPorts(svc)
	env := buildEngineEnvWithOptions(svc, role, mountPath, EffectiveServingPort(svc), netDev, opts)
	readiness, startup, liveness := engineHTTPProbesWithRegistry(svc, opts.EngineProfiles)

	engineContainer := corev1.Container{
		Name:           "engine",
		Image:          svc.Spec.Engine.Image,
		WorkingDir:     svc.Spec.Engine.WorkingDir,
		Args:           engineArgsWithRegistry(svc, role, mountPath, tp, pp, mn, opts.EngineProfiles),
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
	if lifecycle := buildGracefulShutdownLifecycle(svc); lifecycle != nil {
		engineContainer.Lifecycle = lifecycle
	}
	if err := applyMultiNodeCommand(svc, mn, mountPath, tp, pp, opts.EngineProfiles, &engineContainer); err != nil {
		return corev1.PodTemplateSpec{}, err
	}
	containers := make([]corev1.Container, 0, 1+len(svc.Spec.Sidecars))
	containers = append(containers, engineContainer)
	for _, sc := range svc.Spec.Sidecars {
		if !sidecarMatchesRole(sc.TargetRoles, role, mn) {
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
	applySchedulingSpecWithOptions(svc, res, role, &podSpec, opts)

	annotations := propagatedAnnotationsWithOptions(svc, opts.PropagateAnnotationPrefixes)
	if netDev.Enabled && netDev.Mode == v1.RDMAModeMultus {
		annotations = mergeRDMAAnnotations(annotations, netDev.Annotations)
	}

	tmpl := corev1.PodTemplateSpec{
		ObjectMeta: metav1.ObjectMeta{
			Labels:      labels,
			Annotations: annotations,
		},
		Spec: podSpec,
	}
	ApplyGangSchedulingToPodTemplate(svc, opts.GangProvider, &tmpl)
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
) ([]corev1.Volume, []corev1.VolumeMount, []corev1.Container) {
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
			Name: DefaultModelVolumeName, MountPath: mountPath, SubPath: effectiveSubPath, ReadOnly: true,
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
	case svc.Spec.ModelSource.StorageURI != "":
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
		initContainers = append(initContainers, buildModelFetcherInitContainer(svc, mountPath, opts))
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
	return volumes, mounts, initContainers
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

func buildEngineEnvWithOptions(
	svc *v1.InferenceDeployment,
	role, mountPath string,
	servingPort int32,
	netDev ResolvedNetworkDevice,
	opts RenderOptions,
) []corev1.EnvVar {
	saltEnvVar := ""
	if profile, ok := resolveEngineProfile(svc, opts.EngineProfiles); ok {
		saltEnvVar = profile.CacheSaltEnvVar
	}
	roleEnv := roleExtraEnv(svc, role)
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
		if svc.Spec.Topology.KVTransferBackend != "" && ev.Name == "INFERENCE_KV_TRANSFER_BACKEND" {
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

	// Standardized platform context variables (user-defined values take precedence).
	defaults := []corev1.EnvVar{
		{Name: "INFERENCE_NAME", Value: svc.Name},
		{Name: "INFERENCE_NAMESPACE", Value: svc.Namespace},
		{Name: "INFERENCE_ROLE", Value: role},
		{Name: "INFERENCE_MODEL_PATH", Value: mountPath},
		{Name: "INFERENCE_SERVING_PORT", Value: strconv.Itoa(int(servingPort))},
	}
	if netDev.Enabled {
		if len(netDev.EnvOverrides) > 0 {
			keys := make([]string, 0, len(netDev.EnvOverrides))
			for k := range netDev.EnvOverrides {
				keys = append(keys, k)
			}
			slices.Sort(keys)
			for _, k := range keys {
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
			Name:  "INFERENCE_KV_TRANSFER_BACKEND",
			Value: svc.Spec.Topology.KVTransferBackend,
		})
	}
	return env
}

// isEngineWorkerRole reports whether role runs actual inference engine worker Pods
// (eligible for <name>-workers headless discovery), excluding pd-router, canary, and EPP.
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
	c.SecurityContext.AllowPrivilegeEscalation = new(false)
	c.SecurityContext.Privileged = new(false)
	if c.SecurityContext.Capabilities == nil {
		c.SecurityContext.Capabilities = &corev1.Capabilities{}
	}
	c.SecurityContext.Capabilities.Add = nil
	if !slices.Contains(c.SecurityContext.Capabilities.Drop, capDropAll) {
		c.SecurityContext.Capabilities.Drop = append(c.SecurityContext.Capabilities.Drop, capDropAll)
	}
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
// - Prefill pods NEVER accept direct user requests (PD disaggregation contract).
// - When DisaggregatedRouter is enabled, only pd-router accepts direct user requests.
// - When DisaggregatedRouter is disabled, Decode pods act as the serving entry point.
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
	out := make(map[string]string, 8+len(svc.Labels))
	for k, v := range svc.Labels {
		for _, p := range prefixes {
			if p != "" && strings.HasPrefix(k, p) {
				out[k] = v
				break
			}
		}
	}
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

func buildGracefulShutdownLifecycle(svc *v1.InferenceDeployment) *corev1.Lifecycle {
	sleepSec := DefaultPreStopSleepSeconds
	if svc.Spec.Availability != nil && svc.Spec.Availability.PreStopSleepSeconds != nil {
		sleepSec = *svc.Spec.Availability.PreStopSleepSeconds
	}
	if sleepSec <= 0 {
		return nil
	}
	return &corev1.Lifecycle{
		PreStop: &corev1.LifecycleHandler{
			Exec: &corev1.ExecAction{
				Command: []string{defaultShellBin, "-c", fmt.Sprintf("sleep %d", sleepSec)},
			},
		},
	}
}

func buildModelFetcherInitContainer(
	svc *v1.InferenceDeployment,
	mountPath string,
	opts RenderOptions,
) corev1.Container {
	img := strings.TrimSpace(svc.Spec.ModelSource.FetcherImage)
	if img == "" {
		img = strings.TrimSpace(opts.DefaultStorageInitializerImage)
	}
	if img == "" {
		img = DefaultModelFetcherImage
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
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			ReadOnlyRootFilesystem:   new(true),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
		},
	}
}

func applySchedulingSpecWithOptions(
	svc *v1.InferenceDeployment,
	res v1.WorkerResources,
	role string,
	podSpec *corev1.PodSpec,
	opts RenderOptions,
) {
	roleShape, hasRoleShape := opts.RoleFlavorShapes[role]
	if hasRoleShape && len(roleShape.NodeSelector) > 0 {
		merged := make(map[string]string, len(roleShape.NodeSelector)+len(svc.Spec.Scheduling.NodeSelector)+1)
		maps.Copy(merged, roleShape.NodeSelector)
		maps.Copy(merged, SchedulingSelector(svc, res))
		podSpec.NodeSelector = merged
	} else {
		podSpec.NodeSelector = SchedulingSelector(svc, res)
	}
	tols := buildEffectiveTolerationsWithOptions(svc, opts.SpotTolerationKey)
	if hasRoleShape && len(roleShape.Tolerations) > 0 {
		for i := range roleShape.Tolerations {
			if !containsToleration(tols, &roleShape.Tolerations[i]) {
				tols = append(tols, *roleShape.Tolerations[i].DeepCopy())
			}
		}
	}
	podSpec.Tolerations = tols
	if svc.Spec.Scheduling.Affinity != nil {
		podSpec.Affinity = svc.Spec.Scheduling.Affinity.DeepCopy()
	}
	podSpec.TopologySpreadConstraints = buildTopologySpreadConstraints(svc, role)
	if svc.Spec.Scheduling.PriorityClassName != "" {
		podSpec.PriorityClassName = svc.Spec.Scheduling.PriorityClassName
	}
	if svc.Spec.Scheduling.RuntimeClassName != nil {
		rc := *svc.Spec.Scheduling.RuntimeClassName
		podSpec.RuntimeClassName = &rc
	}
}

func buildEffectiveTolerationsWithOptions(svc *v1.InferenceDeployment, spotKey string) []corev1.Toleration {
	out := make([]corev1.Toleration, 0, len(svc.Spec.Scheduling.Tolerations)+1)
	out = append(out, svc.Spec.Scheduling.Tolerations...)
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
