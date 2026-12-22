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
	"path"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

var allowedMultusAnnotations = map[string]struct{}{
	"k8s.v1.cni.cncf.io/networks":        {},
	"k8s.v1.cni.cncf.io/default-network": {},
}

var allowedSidecarTargetRoles = []string{
	roleServing,
	rolePrefill,
	roleDecode,
	v1.LabelLWSNodeLeader,
	v1.LabelLWSNodeWorker,
}

var reservedVolumeNames = map[string]struct{}{
	DefaultShmVolumeName:         {},
	DefaultModelVolumeName:       {},
	DefaultCredentialsVolumeName: {},
}

// ValidateInferenceDeployment rejects unsafe paths, control characters, kubelet
// substitution tokens in shell arguments, malformed utilization/ports, invalid
// volumes, unsafe auxiliary container security contexts, and invalid topology specs.
func ValidateInferenceDeployment(svc *v1.InferenceDeployment) error {
	if svc == nil {
		return fmt.Errorf("InferenceDeployment must not be nil")
	}
	if err := validateFlavorRefs(svc); err != nil {
		return err
	}
	if err := validateEngineSpec(&svc.Spec.Engine); err != nil {
		return err
	}
	if err := validateExtraPorts(svc); err != nil {
		return err
	}
	if err := validateModelAndVolumes(&svc.Spec.ModelSource, svc.Spec.Volumes); err != nil {
		return err
	}
	if err := validateTopologySpec(svc); err != nil {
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

func validateTopologySpec(svc *v1.InferenceDeployment) error {
	topo := svc.Spec.Topology
	if err := validateWorkerResources("spec.topology.resourcesPerWorker", topo.ResourcesPerWorker); err != nil {
		return err
	}
	if topo.Mode == v1.TopologyDisaggregated {
		if topo.PrefillPool == nil && topo.DecodePool == nil {
			return fmt.Errorf("spec.topology.mode=Disaggregated requires at least prefillPool or decodePool")
		}
		if svc.Spec.Autoscaling != nil {
			return fmt.Errorf(
				"spec.autoscaling is not supported in Disaggregated mode; configure prefillPool/decodePool.autoscaling",
			)
		}
	}
	if topo.PrefillPool != nil {
		err := validateWorkerResources(
			"spec.topology.prefillPool.resourcesPerWorker", topo.PrefillPool.ResourcesPerWorker,
		)
		if err != nil {
			return err
		}
	}
	if topo.DecodePool != nil {
		err := validateWorkerResources(
			"spec.topology.decodePool.resourcesPerWorker", topo.DecodePool.ResourcesPerWorker,
		)
		if err != nil {
			return err
		}
	}
	return nil
}

func validateWorkerResources(fieldPath string, res v1.WorkerResources) error {
	if strings.TrimSpace(res.CPU) != "" {
		if q, err := resource.ParseQuantity(strings.TrimSpace(res.CPU)); err != nil || q.Sign() <= 0 {
			return fmt.Errorf("%s.cpu %q must be a positive Kubernetes quantity", fieldPath, res.CPU)
		}
	}
	if strings.TrimSpace(res.Memory) != "" {
		if q, err := resource.ParseQuantity(strings.TrimSpace(res.Memory)); err != nil || q.Sign() <= 0 {
			return fmt.Errorf("%s.memory %q must be a positive Kubernetes quantity", fieldPath, res.Memory)
		}
	}
	if res.ShmRatio != "" {
		if err := validateShmRatio(res.ShmRatio); err != nil {
			return fmt.Errorf("%s.shmRatio: %w", fieldPath, err)
		}
	}
	var accName string
	if res.Accelerator != nil {
		accName = strings.TrimSpace(res.Accelerator.ResourceName)
		if accName != "" && isCoreComputeResourceName(accName) {
			return fmt.Errorf("%s.accelerator.resourceName %q cannot be a core compute resource", fieldPath, accName)
		}
	}
	if nd := res.NetworkDevice; nd != nil {
		ndName := strings.TrimSpace(nd.ResourceName)
		if ndName != "" {
			if isCoreComputeResourceName(ndName) || isAcceleratorResourceName(ndName, accName) {
				return fmt.Errorf("%s.networkDevice.resourceName %q cannot target compute or accelerator resources",
					fieldPath, nd.ResourceName)
			}
		}
		for k := range nd.Annotations {
			if _, ok := allowedMultusAnnotations[k]; !ok {
				return fmt.Errorf("%s.networkDevice.annotations[%q] is not an allowed Multus annotation", fieldPath, k)
			}
		}
	}
	return nil
}

func isCoreComputeResourceName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	switch lower {
	case string(corev1.ResourceCPU), string(corev1.ResourceMemory),
		string(corev1.ResourceEphemeralStorage), string(corev1.ResourcePods),
		string(corev1.ResourceStorage):
		return true
	}
	return strings.HasPrefix(lower, "hugepages-")
}

func isAcceleratorResourceName(name, explicitAccName string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" {
		return false
	}
	if explicitAccName != "" && strings.EqualFold(lower, explicitAccName) {
		return true
	}
	for _, prefix := range []string{
		"nvidia.com/", "amd.com/", "habana.ai/", "huawei.com/", "intel.com/gpu",
		"google.com/tpu", "aws.amazon.com/neuron", "cambricon.com/", "iluvatar.ai/", "metax-tech.com/",
	} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return strings.HasSuffix(lower, "/gpu") || strings.HasSuffix(lower, "/npu") || strings.HasSuffix(lower, "/tpu")
}

func isRestrictedAuxResourceName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if isAcceleratorResourceName(lower, "") {
		return true
	}
	return strings.HasPrefix(lower, "rdma/") || strings.HasPrefix(lower, "vpc.amazonaws.com/efa")
}

func validateShmRatio(raw string) error {
	f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || !(f > 0 && f <= 1) {
		return fmt.Errorf("%q must be a number in (0, 1]", raw)
	}
	return nil
}

func validateExtraPorts(svc *v1.InferenceDeployment) error {
	seenNames := map[string]struct{}{portNameHTTP: {}}
	seenPorts := map[string]struct{}{
		fmt.Sprintf("%s:%d", corev1.ProtocolTCP, EffectiveServingPort(svc)): {},
	}
	for i, p := range svc.Spec.ExtraPorts {
		name := strings.TrimSpace(p.Name)
		if name == "" || strings.ContainsAny(name, "\x00\r\n \t") {
			return fmt.Errorf("spec.extraPorts[%d].name %q is invalid", i, p.Name)
		}
		if _, dup := seenNames[name]; dup {
			return fmt.Errorf("spec.extraPorts[%d].name %q collides with an existing port name", i, name)
		}
		seenNames[name] = struct{}{}
		if p.Port < 1 || p.Port > 65535 {
			return fmt.Errorf("spec.extraPorts[%d].port %d must be in [1, 65535]", i, p.Port)
		}
		proto := p.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		if proto != corev1.ProtocolTCP && proto != corev1.ProtocolUDP && proto != corev1.ProtocolSCTP {
			return fmt.Errorf("spec.extraPorts[%d].protocol %q is invalid", i, proto)
		}
		key := fmt.Sprintf("%s:%d", proto, p.Port)
		if _, dup := seenPorts[key]; dup {
			return fmt.Errorf("spec.extraPorts[%d] duplicates port %s", i, key)
		}
		seenPorts[key] = struct{}{}
	}
	return nil
}

func validateAuxiliaryContainers(svc *v1.InferenceDeployment) error {
	seenContainers := map[string]struct{}{
		containerNameEngine: {},
		"model-fetcher":     {},
	}
	for i, c := range svc.Spec.InitContainers {
		if err := validateAuxContainer(fmt.Sprintf("spec.initContainers[%d]", i), c, seenContainers); err != nil {
			return err
		}
	}
	for i, sc := range svc.Spec.Sidecars {
		for j, role := range sc.TargetRoles {
			r := strings.TrimSpace(role)
			if !slices.Contains(allowedSidecarTargetRoles, r) {
				return fmt.Errorf("spec.sidecars[%d].targetRoles[%d] %q must be one of %v",
					i, j, role, allowedSidecarTargetRoles)
			}
		}
		pathPrefix := fmt.Sprintf("spec.sidecars[%d].container", i)
		if err := validateAuxContainer(pathPrefix, sc.Container, seenContainers); err != nil {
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
	if err := validateAuxContainerSecurityContext(pathPrefix, c.SecurityContext); err != nil {
		return err
	}
	for i, p := range c.Ports {
		if p.HostPort != 0 || strings.TrimSpace(p.HostIP) != "" {
			return fmt.Errorf("%s.ports[%d] cannot set hostPort or hostIP", pathPrefix, i)
		}
	}
	if len(c.VolumeDevices) > 0 {
		return fmt.Errorf("%s.volumeDevices is forbidden", pathPrefix)
	}
	for rName := range c.Resources.Requests {
		if isRestrictedAuxResourceName(string(rName)) {
			return fmt.Errorf("%s.resources.requests[%q] cannot request accelerator or fabric devices", pathPrefix, rName)
		}
	}
	for rName := range c.Resources.Limits {
		if isRestrictedAuxResourceName(string(rName)) {
			return fmt.Errorf("%s.resources.limits[%q] cannot request accelerator or fabric devices", pathPrefix, rName)
		}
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
	seenPaths := make(map[string]struct{}, len(c.VolumeMounts))
	for i, vm := range c.VolumeMounts {
		if vm.Name == DefaultCredentialsVolumeName {
			return fmt.Errorf("%s.volumeMounts[%d] cannot mount reserved credentials volume %q",
				pathPrefix, i, DefaultCredentialsVolumeName)
		}
		if vm.Name == DefaultModelVolumeName && !vm.ReadOnly {
			return fmt.Errorf("%s.volumeMounts[%d] mounting %q must be readOnly",
				pathPrefix, i, DefaultModelVolumeName)
		}
		if err := validateContainerMountPath(vm.MountPath); err != nil {
			return fmt.Errorf("%s.volumeMounts[%d].mountPath: %w", pathPrefix, i, err)
		}
		cleaned := path.Clean(vm.MountPath)
		if _, dup := seenPaths[cleaned]; dup {
			return fmt.Errorf("%s.volumeMounts[%d].mountPath %q is duplicated", pathPrefix, i, vm.MountPath)
		}
		seenPaths[cleaned] = struct{}{}
		if vm.SubPath != "" {
			if err := validateVolumeSubPath(vm.SubPath); err != nil {
				return fmt.Errorf("%s.volumeMounts[%d].subPath: %w", pathPrefix, i, err)
			}
		}
	}
	return nil
}

func validateAuxContainerSecurityContext(pathPrefix string, sc *corev1.SecurityContext) error {
	if sc == nil {
		return nil
	}
	if sc.Privileged != nil && *sc.Privileged {
		return fmt.Errorf("%s.securityContext.privileged=true is forbidden", pathPrefix)
	}
	if sc.AllowPrivilegeEscalation != nil && *sc.AllowPrivilegeEscalation {
		return fmt.Errorf("%s.securityContext.allowPrivilegeEscalation=true is forbidden", pathPrefix)
	}
	if sc.Capabilities != nil && len(sc.Capabilities.Add) > 0 {
		return fmt.Errorf("%s.securityContext.capabilities.add is forbidden", pathPrefix)
	}
	if sc.SeccompProfile != nil && sc.SeccompProfile.Type == corev1.SeccompProfileTypeUnconfined {
		return fmt.Errorf("%s.securityContext.seccompProfile.type=Unconfined is forbidden", pathPrefix)
	}
	if sc.AppArmorProfile != nil && sc.AppArmorProfile.Type != corev1.AppArmorProfileTypeRuntimeDefault {
		return fmt.Errorf("%s.securityContext.appArmorProfile.type=%q is forbidden", pathPrefix, sc.AppArmorProfile.Type)
	}
	if sc.WindowsOptions != nil {
		return fmt.Errorf("%s.securityContext.windowsOptions is forbidden", pathPrefix)
	}
	if sc.ProcMount != nil && *sc.ProcMount == corev1.UnmaskedProcMount {
		return fmt.Errorf("%s.securityContext.procMount=Unmasked is forbidden", pathPrefix)
	}
	if sc.RunAsNonRoot != nil && !*sc.RunAsNonRoot {
		return fmt.Errorf("%s.securityContext.runAsNonRoot=false is forbidden", pathPrefix)
	}
	if sc.RunAsUser != nil && *sc.RunAsUser == 0 {
		return fmt.Errorf("%s.securityContext.runAsUser=0 (root) is forbidden", pathPrefix)
	}
	if sc.RunAsGroup != nil && *sc.RunAsGroup == 0 {
		return fmt.Errorf("%s.securityContext.runAsGroup=0 (root) is forbidden", pathPrefix)
	}
	if sc.SELinuxOptions != nil {
		return fmt.Errorf("%s.securityContext.seLinuxOptions is forbidden", pathPrefix)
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
	seenVolumes := make(map[string]struct{}, len(volumes))
	seenMountPaths := make(map[string]struct{}, len(volumes)+1)
	if src.OCIImage != "" || src.PVC != nil || src.ExternalRef != nil || strings.TrimSpace(src.StorageURI) != "" {
		mp := src.MountPath
		if mp == "" {
			mp = DefaultModelMountPath
		}
		seenMountPaths[path.Clean(mp)] = struct{}{}
	}
	for i, vol := range volumes {
		if err := validateInferVolume(i, vol, seenVolumes, seenMountPaths); err != nil {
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
	if err := validateAutoscalingSpec(svc.Spec.Autoscaling, "spec.autoscaling"); err != nil {
		return err
	}
	if p := svc.Spec.Topology.PrefillPool; p != nil {
		if err := validateAutoscalingSpec(p.Autoscaling, "spec.topology.prefillPool.autoscaling"); err != nil {
			return err
		}
		for i, arg := range p.ExtraArgs {
			if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
				return fmt.Errorf("spec.topology.prefillPool.extraArgs[%d] contains forbidden characters", i)
			}
		}
	}
	if d := svc.Spec.Topology.DecodePool; d != nil {
		if err := validateAutoscalingSpec(d.Autoscaling, "spec.topology.decodePool.autoscaling"); err != nil {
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

func validateAutoscalingSpec(as *v1.AutoscalingSpec, fieldPath string) error {
	if as == nil {
		return nil
	}
	if as.MinReplicas != nil && *as.MinReplicas < 0 {
		return fmt.Errorf("%s.minReplicas must be >= 0", fieldPath)
	}
	if as.MaxReplicas < 0 {
		return fmt.Errorf("%s.maxReplicas must be >= 0", fieldPath)
	}
	if as.MinReplicas != nil && as.MaxReplicas > 0 && *as.MinReplicas > as.MaxReplicas {
		return fmt.Errorf("%s.minReplicas (%d) cannot exceed maxReplicas (%d)", fieldPath, *as.MinReplicas, as.MaxReplicas)
	}
	if as.ScaleUpQueueDepthThreshold < 0 {
		return fmt.Errorf("%s.scaleUpQueueDepthThreshold must be >= 0", fieldPath)
	}
	if as.ScaleUpKVCacheThresholdPercent < 0 || as.ScaleUpKVCacheThresholdPercent > 100 {
		return fmt.Errorf("%s.scaleUpKVCacheThresholdPercent must be in [0, 100]", fieldPath)
	}
	if as.StabilizationWindowSeconds < 0 {
		return fmt.Errorf("%s.stabilizationWindowSeconds must be >= 0", fieldPath)
	}
	if strings.TrimSpace(as.PrometheusAddress) != "" {
		if err := ValidatePrometheusAddress(as.PrometheusAddress); err != nil {
			return fmt.Errorf("%s.prometheusAddress: %w", fieldPath, err)
		}
	}
	for i, sched := range as.CronSchedules {
		if sched.StartHourUTC < 0 || sched.StartHourUTC > 23 {
			return fmt.Errorf("%s.cronSchedules[%d].startHourUTC must be in [0, 23]", fieldPath, i)
		}
		if sched.EndHourUTC < 0 || sched.EndHourUTC > 23 {
			return fmt.Errorf("%s.cronSchedules[%d].endHourUTC must be in [0, 23]", fieldPath, i)
		}
		if sched.MinReplicas != nil && *sched.MinReplicas < 1 {
			return fmt.Errorf("%s.cronSchedules[%d].minReplicas must be >= 1", fieldPath, i)
		}
		if sched.MaxReplicas != nil && *sched.MaxReplicas < 1 {
			return fmt.Errorf("%s.cronSchedules[%d].maxReplicas must be >= 1", fieldPath, i)
		}
		if sched.MinReplicas != nil && sched.MaxReplicas != nil && *sched.MinReplicas > *sched.MaxReplicas {
			return fmt.Errorf("%s.cronSchedules[%d].minReplicas cannot exceed maxReplicas", fieldPath, i)
		}
		for j, dow := range sched.DaysOfWeek {
			if dow < 0 || dow > 6 {
				return fmt.Errorf("%s.cronSchedules[%d].daysOfWeek[%d] must be in [0, 6]", fieldPath, i, j)
			}
		}
	}
	return nil
}

func validateInferVolume(i int, vol v1.InferVolume, seen, seenPaths map[string]struct{}) error {
	name := strings.TrimSpace(vol.Name)
	if name == "" {
		return fmt.Errorf("spec.volumes[%d].name must not be empty", i)
	}
	if _, reserved := reservedVolumeNames[name]; reserved {
		return fmt.Errorf("spec.volumes[%d].name %q collides with a reserved built-in volume name", i, name)
	}
	if _, dup := seen[name]; dup {
		return fmt.Errorf("spec.volumes[%d].name %q is duplicated", i, name)
	}
	seen[name] = struct{}{}
	if err := validateContainerMountPath(vol.MountPath); err != nil {
		return fmt.Errorf("spec.volumes[%d].mountPath: %w", i, err)
	}
	cleanedPath := path.Clean(vol.MountPath)
	if _, dup := seenPaths[cleanedPath]; dup {
		return fmt.Errorf("spec.volumes[%d].mountPath %q collides with an existing mountPath", i, vol.MountPath)
	}
	seenPaths[cleanedPath] = struct{}{}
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
		return fmt.Errorf("must not be whitespace-only")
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

// ValidatePrometheusAddress rejects SSRF-prone URLs (non-HTTP(S), embedded credentials,
// loopback, unspecified, CGNAT/IPv6-ULA metadata, and link-local addresses).
func ValidatePrometheusAddress(raw string) error {
	return ValidateHTTPURLNoSSRF(raw)
}

func validateModelVersion(version string) error {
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

var forbiddenMountPrefixes = []string{
	"/etc",
	"/proc",
	"/sys",
	"/dev",
	"/bin",
	"/sbin",
	"/usr",
	"/lib",
	"/lib64",
	"/run",
	"/var/run/secrets",
	DefaultCredentialsMountPath,
}

func validateContainerMountPath(mountPath string) error {
	if strings.ContainsAny(mountPath, "\x00\r\n") || strings.Contains(mountPath, "$(") {
		return fmt.Errorf("must not contain control characters or $(...) substitution")
	}
	if !strings.HasPrefix(mountPath, "/") {
		return fmt.Errorf("must be an absolute path, got %q", mountPath)
	}
	cleaned := path.Clean(mountPath)
	if cleaned == "/" || cleaned == "/var/run" {
		return fmt.Errorf("cannot mount over system path %q", mountPath)
	}
	for _, prefix := range forbiddenMountPrefixes {
		if cleaned == prefix || strings.HasPrefix(cleaned, prefix+"/") {
			return fmt.Errorf("cannot mount under restricted system path %q", mountPath)
		}
	}
	return nil
}
