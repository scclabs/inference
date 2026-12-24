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

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

var reservedVolumeNames = map[string]struct{}{
	DefaultShmVolumeName:         {},
	DefaultModelVolumeName:       {},
	DefaultCredentialsVolumeName: {},
}

var reservedPodLabelPrefixes = []string{
	kueueLabelPrefix,
	"inference.scclabs.dev/",
	"app.kubernetes.io/",
	"leaderworkerset.x-k8s.io/",
}

var reservedPodAnnotationPrefixes = []string{
	kueueLabelPrefix,
	"inference.scclabs.dev/",
	"leaderworkerset.x-k8s.io/",
}

// ValidateInferenceDeployment rejects unsafe paths, control characters, kubelet
// substitution tokens in shell arguments, malformed utilization/ports, invalid
// volumes, unsafe auxiliary container specs, reserved pod labels/annotations,
// and invalid role specifications.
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
	if err := validatePodMetadata("spec", svc.Spec.PodLabels, svc.Spec.PodAnnotations); err != nil {
		return err
	}
	if err := validatePodSecurityContext(svc.Spec.SecurityContext); err != nil {
		return err
	}
	if err := validateResourceList("spec.resources", svc.Spec.Resources, false); err != nil {
		return err
	}
	if svc.Spec.ShmRatio != "" {
		if err := validateShmRatio(svc.Spec.ShmRatio); err != nil {
			return fmt.Errorf("spec.shmRatio: %w", err)
		}
	}
	if err := validateRDMAMode("spec.rdmaMode", svc.Spec.RDMAMode); err != nil {
		return err
	}
	roleNames, err := validateRoles(svc)
	if err != nil {
		return err
	}
	if err := validateDeploymentPorts(svc); err != nil {
		return err
	}
	if err := validateModelAndVolumes(&svc.Spec.ModelSource, svc.Spec.Volumes, roleNames); err != nil {
		return err
	}
	if err := validateAvailabilityAndLifecycle(svc); err != nil {
		return err
	}
	if err := validateAuxiliaryContainers(svc, roleNames); err != nil {
		return err
	}
	if err := validateNetworkPolicySpec(svc.Spec.NetworkPolicy); err != nil {
		return err
	}
	if err := ValidateServiceExposeSpec(svc.Spec.Expose); err != nil {
		return err
	}
	return validateAutoscaling(svc)
}

func validateFlavorRefs(svc *v1.InferenceDeployment) error {
	if svc.Spec.FlavorRef != nil && strings.TrimSpace(svc.Spec.FlavorRef.Name) == "" {
		return fmt.Errorf("spec.flavorRef.name must not be empty")
	}
	for i, r := range svc.Spec.Roles {
		if r.FlavorRef != nil && strings.TrimSpace(r.FlavorRef.Name) == "" {
			return fmt.Errorf("spec.roles[%d].flavorRef.name must not be empty", i)
		}
	}
	return nil
}

func validatePodMetadata(prefix string, lbls, anns map[string]string) error {
	for k := range lbls {
		for _, p := range reservedPodLabelPrefixes {
			if strings.HasPrefix(k, p) {
				return fmt.Errorf("%s.podLabels[%q] uses reserved prefix %q", prefix, k, p)
			}
		}
	}
	for k := range anns {
		for _, p := range reservedPodAnnotationPrefixes {
			if strings.HasPrefix(k, p) {
				return fmt.Errorf("%s.podAnnotations[%q] uses reserved prefix %q", prefix, k, p)
			}
		}
	}
	return nil
}

func validatePodSecurityContext(sc *v1.PodSecurityContextSpec) error {
	if sc == nil {
		return nil
	}
	if sc.RunAsUser != nil && *sc.RunAsUser < 0 {
		return fmt.Errorf("spec.securityContext.runAsUser must be >= 0")
	}
	if sc.RunAsGroup != nil && *sc.RunAsGroup < 0 {
		return fmt.Errorf("spec.securityContext.runAsGroup must be >= 0")
	}
	if sc.FSGroup != nil && *sc.FSGroup < 0 {
		return fmt.Errorf("spec.securityContext.fsGroup must be >= 0")
	}
	if sc.RunAsNonRoot != nil && *sc.RunAsNonRoot && sc.RunAsUser != nil && *sc.RunAsUser == 0 {
		return fmt.Errorf("spec.securityContext.runAsNonRoot=true conflicts with runAsUser=0")
	}
	return nil
}

func validateRDMAMode(fieldPath, mode string) error {
	switch strings.TrimSpace(mode) {
	case "", v1.RDMAModeIB, v1.RDMAModeMultus, v1.RDMAModeHostNetwork:
		return nil
	default:
		return fmt.Errorf("%s %q must be IB, Multus, or HostNetwork", fieldPath, mode)
	}
}

func validateResourceList(fieldPath string, res corev1.ResourceList, forbidAccelAndFabric bool) error {
	for name, q := range res {
		lower := strings.ToLower(strings.TrimSpace(string(name)))
		if strings.HasPrefix(lower, "hugepages-") {
			return fmt.Errorf("%s[%q] cannot request hugepages-*", fieldPath, name)
		}
		if q.Sign() <= 0 {
			return fmt.Errorf("%s[%q] must be > 0", fieldPath, name)
		}
		if forbidAccelAndFabric && isRestrictedAuxResourceName(string(name)) {
			return fmt.Errorf("%s[%q] cannot request accelerator or fabric devices", fieldPath, name)
		}
	}
	return nil
}

func validateRoles(svc *v1.InferenceDeployment) (map[string]struct{}, error) {
	if len(svc.Spec.Roles) == 0 {
		return nil, fmt.Errorf("spec.roles must define at least one role")
	}
	if len(svc.Spec.Roles) > 8 {
		return nil, fmt.Errorf("spec.roles cannot exceed 8 roles, got %d", len(svc.Spec.Roles))
	}
	seen := make(map[string]struct{}, len(svc.Spec.Roles))
	for i := range svc.Spec.Roles {
		r := &svc.Spec.Roles[i]
		p := fmt.Sprintf("spec.roles[%d]", i)
		name := strings.TrimSpace(r.Name)
		if name == "" || name == roleEPP {
			return nil, fmt.Errorf("%s.name %q is invalid or reserved", p, r.Name)
		}
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("%s.name %q is duplicated", p, name)
		}
		seen[name] = struct{}{}
		if err := validateSingleRole(p, r, svc.Spec.Engine.Image); err != nil {
			return nil, err
		}
	}
	return seen, nil
}

func validateSingleRole(p string, r *v1.RoleSpec, defaultImage string) error {
	if strings.TrimSpace(r.Image) == "" && strings.TrimSpace(defaultImage) == "" {
		return fmt.Errorf("%s.image is required when spec.engine.image is empty", p)
	}
	if r.Replicas < 0 {
		return fmt.Errorf("%s.replicas must be >= 1", p)
	}
	if err := validateRoleKindAndTopology(p, r); err != nil {
		return err
	}
	if err := validateExecFields(p, r.Command, r.Args, r.Script); err != nil {
		return err
	}
	for j, arg := range r.ExtraArgs {
		if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
			return fmt.Errorf("%s.extraArgs[%d] contains forbidden control characters or $(...) substitution", p, j)
		}
	}
	if r.WorkingDir != "" {
		if err := validateWorkingDir(p+".workingDir", r.WorkingDir); err != nil {
			return err
		}
	}
	if err := validateResourceList(p+".resources", r.Resources, false); err != nil {
		return err
	}
	if r.ShmRatio != "" {
		if err := validateShmRatio(r.ShmRatio); err != nil {
			return fmt.Errorf("%s.shmRatio: %w", p, err)
		}
	}
	if err := validateRDMAMode(p+".rdmaMode", r.RDMAMode); err != nil {
		return err
	}
	if err := validatePodMetadata(p, r.PodLabels, r.PodAnnotations); err != nil {
		return err
	}
	return validateEnvFrom(p+".envFrom", r.EnvFrom)
}

func validateRoleKindAndTopology(p string, r *v1.RoleSpec) error {
	kind := r.EffectiveKind()
	switch kind {
	case v1.RoleKindServing, v1.RoleKindPrefill, v1.RoleKindDecode, v1.RoleKindRouter, v1.RoleKindWorker:
	default:
		return fmt.Errorf("%s.kind %q is invalid", p, r.Kind)
	}
	switch r.WorkloadMode {
	case "", v1.RoleWorkloadAuto, v1.RoleWorkloadSingleNode, v1.RoleWorkloadMultiNode:
	default:
		return fmt.Errorf("%s.workloadMode %q is invalid", p, r.WorkloadMode)
	}
	if kind == v1.RoleKindRouter && r.WorkloadMode == v1.RoleWorkloadMultiNode {
		return fmt.Errorf("%s Router role cannot use workloadMode=MultiNode", p)
	}
	if r.Parallelism != nil {
		if r.Parallelism.TP < 0 || r.Parallelism.PP < 0 {
			return fmt.Errorf("%s.parallelism tp/pp must be >= 1", p)
		}
		if r.Parallelism.GroupSize != nil && *r.Parallelism.GroupSize < 2 {
			return fmt.Errorf("%s.parallelism.groupSize must be >= 2", p)
		}
	}
	return nil
}

func validateExecFields(prefix string, cmd, args []string, script string) error {
	if strings.TrimSpace(script) != "" && (len(cmd) > 0 || len(args) > 0) {
		return fmt.Errorf("%s.script is mutually exclusive with command and args", prefix)
	}
	if strings.ContainsRune(script, '\x00') {
		return fmt.Errorf("%s.script contains NUL byte", prefix)
	}
	for i, c := range cmd {
		if strings.ContainsAny(c, "\x00\r\n") || strings.Contains(c, "$(") {
			return fmt.Errorf("%s.command[%d] contains forbidden control characters or $(...) substitution", prefix, i)
		}
	}
	for i, a := range args {
		if strings.ContainsAny(a, "\x00\r\n") || strings.Contains(a, "$(") {
			return fmt.Errorf("%s.args[%d] contains forbidden control characters or $(...) substitution", prefix, i)
		}
	}
	return nil
}

func validateEnvFrom(prefix string, list []corev1.EnvFromSource) error {
	for i, ef := range list {
		hasCM := ef.ConfigMapRef != nil
		hasSec := ef.SecretRef != nil
		if hasCM == hasSec {
			return fmt.Errorf("%s[%d] must specify exactly one of configMapRef or secretRef", prefix, i)
		}
	}
	return nil
}

func validateWorkingDir(fieldPath, dir string) error {
	if strings.ContainsAny(dir, "\x00\r\n") || !strings.HasPrefix(dir, "/") {
		return fmt.Errorf("%s must be a clean absolute path, got %q", fieldPath, dir)
	}
	for seg := range strings.SplitSeq(dir, "/") {
		if seg == ".." {
			return fmt.Errorf("%s cannot contain '..' segments, got %q", fieldPath, dir)
		}
	}
	return nil
}

func isRestrictedAuxResourceName(name string) bool {
	return IsAcceleratorResourceName(name) || IsFabricResourceName(name)
}

func validateShmRatio(raw string) error {
	f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || !(f > 0 && f <= 1) {
		return fmt.Errorf("%q must be a number in (0, 1]", raw)
	}
	return nil
}

func validatePortList(
	prefix string,
	ports []v1.ContainerPortSpec,
	servingPort int32,
	forbidServingCollision bool,
) error {
	seenNames := map[string]struct{}{}
	seenPorts := map[string]struct{}{}
	if forbidServingCollision {
		seenNames[portNameHTTP] = struct{}{}
		seenPorts[fmt.Sprintf("%s:%d", corev1.ProtocolTCP, servingPort)] = struct{}{}
	}
	for i, p := range ports {
		name := strings.TrimSpace(p.Name)
		if name == "" || strings.ContainsAny(name, "\x00\r\n \t") {
			return fmt.Errorf("%s[%d].name %q is invalid", prefix, i, p.Name)
		}
		if _, dup := seenNames[name]; dup {
			return fmt.Errorf("%s[%d].name %q collides with an existing port name", prefix, i, name)
		}
		seenNames[name] = struct{}{}
		if p.ContainerPort < 1 || p.ContainerPort > 65535 {
			return fmt.Errorf("%s[%d].containerPort %d must be in [1, 65535]", prefix, i, p.ContainerPort)
		}
		proto := p.Protocol
		if proto == "" {
			proto = corev1.ProtocolTCP
		}
		if proto != corev1.ProtocolTCP && proto != corev1.ProtocolUDP && proto != corev1.ProtocolSCTP {
			return fmt.Errorf("%s[%d].protocol %q is invalid", prefix, i, proto)
		}
		if p.ExposeTarget != "" && !p.Expose {
			return fmt.Errorf("%s[%d].exposeTarget requires expose=true", prefix, i)
		}
		key := fmt.Sprintf("%s:%d", proto, p.ContainerPort)
		if _, dup := seenPorts[key]; dup {
			return fmt.Errorf("%s[%d] duplicates port %s", prefix, i, key)
		}
		seenPorts[key] = struct{}{}
	}
	return nil
}

func validateDeploymentPorts(svc *v1.InferenceDeployment) error {
	servingPort := EffectiveServingPort(svc)
	if err := validatePortList("spec.ports", svc.Spec.Ports, servingPort, true); err != nil {
		return err
	}
	for i := range svc.Spec.Roles {
		fieldPath := fmt.Sprintf("spec.roles[%d].ports", i)
		if err := validatePortList(fieldPath, svc.Spec.Roles[i].Ports, servingPort, true); err != nil {
			return err
		}
	}
	return nil
}

func validateAuxiliaryContainers(svc *v1.InferenceDeployment, roleNames map[string]struct{}) error {
	seenContainers := map[string]struct{}{
		containerNameEngine: {},
		"model-fetcher":     {},
	}
	for i := range svc.Spec.InitContainers {
		ic := &svc.Spec.InitContainers[i]
		p := fmt.Sprintf("spec.initContainers[%d]", i)
		if err := validateAuxContainerCommon(p, ic.Name, ic.Image, ic.Command, ic.Args, ic.Script,
			ic.Resources, ic.EnvFrom, ic.LeaderOnly, ic.Roles, roleNames, seenContainers); err != nil {
			return err
		}
	}
	for i := range svc.Spec.Sidecars {
		sc := &svc.Spec.Sidecars[i]
		p := fmt.Sprintf("spec.sidecars[%d]", i)
		if err := validateAuxContainerCommon(p, sc.Name, sc.Image, sc.Command, sc.Args, sc.Script,
			sc.Resources, sc.EnvFrom, sc.LeaderOnly, sc.Roles, roleNames, seenContainers); err != nil {
			return err
		}
		if err := validatePortList(p+".ports", sc.Ports, EffectiveServingPort(svc), false); err != nil {
			return err
		}
		if err := validateReadyCheck(p+".readyCheck", sc.ReadyCheck); err != nil {
			return err
		}
	}
	return nil
}

func validateAuxContainerCommon(
	prefix, name, image string,
	cmd, args []string,
	script string,
	res corev1.ResourceList,
	envFrom []corev1.EnvFromSource,
	leaderOnly bool,
	roles []string,
	roleNames map[string]struct{},
	seen map[string]struct{},
) error {
	trimmedName := strings.TrimSpace(name)
	if trimmedName == "" {
		return fmt.Errorf("%s.name must not be empty", prefix)
	}
	if _, dup := seen[trimmedName]; dup {
		return fmt.Errorf("%s.name %q collides with an existing container name", prefix, trimmedName)
	}
	seen[trimmedName] = struct{}{}
	if strings.TrimSpace(image) == "" {
		return fmt.Errorf("%s.image must not be empty", prefix)
	}
	if leaderOnly && len(roles) > 0 {
		return fmt.Errorf("%s.leaderOnly and roles are mutually exclusive", prefix)
	}
	for j, r := range roles {
		if _, ok := roleNames[strings.TrimSpace(r)]; !ok {
			return fmt.Errorf("%s.roles[%d] %q does not match any defined spec.roles[].name", prefix, j, r)
		}
	}
	if err := validateExecFields(prefix, cmd, args, script); err != nil {
		return err
	}
	if err := validateResourceList(prefix+".resources", res, true); err != nil {
		return err
	}
	return validateEnvFrom(prefix+".envFrom", envFrom)
}

func validateReadyCheck(prefix string, rc *v1.ReadyCheckSpec) error {
	if rc == nil {
		return nil
	}
	count := 0
	if rc.TCPSocket != nil {
		count++
		if rc.TCPSocket.Port < 1 || rc.TCPSocket.Port > 65535 {
			return fmt.Errorf("%s.tcpSocket.port must be in [1, 65535]", prefix)
		}
	}
	if rc.HTTPGet != nil {
		count++
		if rc.HTTPGet.Port < 1 || rc.HTTPGet.Port > 65535 {
			return fmt.Errorf("%s.httpGet.port must be in [1, 65535]", prefix)
		}
	}
	if rc.Exec != nil {
		count++
		if len(rc.Exec.Command) == 0 {
			return fmt.Errorf("%s.exec.command must not be empty", prefix)
		}
	}
	if count != 1 {
		return fmt.Errorf("%s must specify exactly one of tcpSocket, httpGet, or exec", prefix)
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
		if err := validateWorkingDir("spec.engine.workingDir", eng.WorkingDir); err != nil {
			return err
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
	if err := validateExecFields("spec.engine", eng.Command, eng.Args, eng.Script); err != nil {
		return err
	}
	for i, arg := range eng.ExtraArgs {
		if strings.ContainsAny(arg, "\x00\r\n") || strings.Contains(arg, "$(") {
			return fmt.Errorf("spec.engine.extraArgs[%d] contains forbidden control characters or $(...) substitution", i)
		}
	}
	return validateEnvFrom("spec.engine.envFrom", eng.EnvFrom)
}

func validateModelAndVolumes(src *v1.ModelSource, volumes []v1.InferVolume, roleNames map[string]struct{}) error {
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
	modelMountPath := ""
	if src.OCIImage != "" || src.PVC != nil || src.ExternalRef != nil || strings.TrimSpace(src.StorageURI) != "" {
		mp := src.MountPath
		if mp == "" {
			mp = DefaultModelMountPath
		}
		modelMountPath = path.Clean(mp)
	}
	for i, vol := range volumes {
		if err := validateInferVolume(i, vol, seenVolumes, roleNames, modelMountPath); err != nil {
			return err
		}
		for j := range i {
			if path.Clean(volumes[j].MountPath) == path.Clean(vol.MountPath) &&
				volumeRolesOverlap(volumes[j].Roles, vol.Roles) {
				return fmt.Errorf("spec.volumes[%d].mountPath %q collides with spec.volumes[%d].mountPath", i, vol.MountPath, j)
			}
		}
	}
	return nil
}

func volumeRolesOverlap(a, b []string) bool {
	if len(a) == 0 || len(b) == 0 {
		return true
	}
	for _, r := range a {
		if slices.Contains(b, r) {
			return true
		}
	}
	return false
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

func validateAutoscaling(svc *v1.InferenceDeployment) error {
	if svc.Spec.Autoscaling != nil && len(svc.Spec.Roles) > 1 {
		return fmt.Errorf(
			"spec.autoscaling is only supported for single-role deployments; configure spec.roles[].autoscaling",
		)
	}
	if err := validateAutoscalingSpec(svc.Spec.Autoscaling, "spec.autoscaling"); err != nil {
		return err
	}
	for i := range svc.Spec.Roles {
		fieldPath := fmt.Sprintf("spec.roles[%d].autoscaling", i)
		if err := validateAutoscalingSpec(svc.Spec.Roles[i].Autoscaling, fieldPath); err != nil {
			return err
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

func validateInferVolume(
	i int,
	vol v1.InferVolume,
	seen map[string]struct{},
	roleNames map[string]struct{},
	modelMountPath string,
) error {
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
	if modelMountPath != "" && path.Clean(vol.MountPath) == modelMountPath {
		return fmt.Errorf("spec.volumes[%d].mountPath %q collides with model mountPath", i, vol.MountPath)
	}
	if vol.SubPath != "" {
		if err := validateVolumeSubPath(vol.SubPath); err != nil {
			return fmt.Errorf("spec.volumes[%d].subPath: %w", i, err)
		}
	}
	for j, rn := range vol.Roles {
		if _, ok := roleNames[rn]; !ok {
			return fmt.Errorf("spec.volumes[%d].roles[%d] %q does not match any defined spec.roles[].name", i, j, rn)
		}
	}
	sources := 0
	if vol.PersistentVolumeClaim != nil {
		if strings.TrimSpace(vol.PersistentVolumeClaim.ClaimName) == "" {
			return fmt.Errorf("spec.volumes[%d].persistentVolumeClaim.claimName must not be empty", i)
		}
		sources++
	}
	if vol.EmptyDir != nil {
		if vol.EmptyDir.Medium != "" && vol.EmptyDir.Medium != corev1.StorageMediumMemory {
			return fmt.Errorf("spec.volumes[%d].emptyDir.medium %q must be empty or Memory", i, vol.EmptyDir.Medium)
		}
		sources++
	}
	if vol.ConfigMap != nil {
		if strings.TrimSpace(vol.ConfigMap.Name) == "" {
			return fmt.Errorf("spec.volumes[%d].configMap.name must not be empty", i)
		}
		sources++
	}
	if vol.Secret != nil {
		if strings.TrimSpace(vol.Secret.SecretName) == "" {
			return fmt.Errorf("spec.volumes[%d].secret.secretName must not be empty", i)
		}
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
			"spec.volumes[%d] must specify exactly one source (pvc, emptyDir, configMap, secret, or csi), got %d",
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
	if strings.HasPrefix(subPath, "/") || strings.HasSuffix(subPath, "/") || strings.Contains(subPath, "//") {
		return fmt.Errorf("must be a clean relative path, got %q", subPath)
	}
	for seg := range strings.SplitSeq(subPath, "/") {
		if seg == "." || seg == ".." {
			return fmt.Errorf("must not contain '.' or '..' traversal segments, got %q", subPath)
		}
	}
	return nil
}

var forbiddenMountPrefixes = []string{
	"/dev/shm",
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
	for seg := range strings.SplitSeq(mountPath, "/") {
		if seg == "." || seg == ".." {
			return fmt.Errorf("must not contain '.' or '..' segments, got %q", mountPath)
		}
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
