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
	DefaultShmVolumeName:       {},
	DefaultEPPConfigVolumeName: {},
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
}

// ValidateInferenceDeployment rejects unsafe paths, control characters, kubelet
// substitution tokens in non-shell arguments, invalid ports, invalid volumes,
// unsafe auxiliary container specs, reserved pod labels/annotations, and invalid roles.
func ValidateInferenceDeployment(svc *v1.InferenceDeployment) error {
	if svc == nil {
		return fmt.Errorf("InferenceDeployment must not be nil")
	}
	if err := validateServingPorts(svc.Spec.ServingPorts); err != nil {
		return err
	}
	if err := validatePodSecurityContext(svc.Spec.SecurityContext); err != nil {
		return err
	}
	roleNames, err := validateRoles(svc)
	if err != nil {
		return err
	}
	if err := validateVolumes(svc.Spec.Volumes, roleNames); err != nil {
		return err
	}
	if err := validateAuxiliaryContainers(svc, roleNames); err != nil {
		return err
	}
	if err := validateDerivedTopologyAndPorts(svc); err != nil {
		return err
	}
	if err := validateEPPSpec(svc.Spec.EPP); err != nil {
		return err
	}
	if err := validateServiceExposeSpec(svc.Spec.Expose); err != nil {
		return err
	}
	if err := validateGangScheduling(svc); err != nil {
		return err
	}
	if err := validateAvailabilityAndTTL(svc); err != nil {
		return err
	}
	return validateAutoscaling(svc)
}

func validateServingPorts(ports []v1.PortNumber) error {
	if len(ports) > 8 {
		return fmt.Errorf(
			"spec.servingPorts cannot exceed 8 ports (GAIE InferencePool targetPorts limit), got %d",
			len(ports),
		)
	}
	seen := make(map[int32]struct{}, len(ports))
	for i, raw := range ports {
		p := int32(raw)
		if p < 1 || p > 65535 {
			return fmt.Errorf("spec.servingPorts[%d] %d must be in [1, 65535]", i, p)
		}
		if _, dup := seen[p]; dup {
			return fmt.Errorf("spec.servingPorts[%d] duplicates port %d", i, p)
		}
		seen[p] = struct{}{}
	}
	return nil
}

func validatePodMetadata(prefix string, lbls, anns map[string]string) error {
	for k := range lbls {
		if k == SchedulerPluginsGroupLabel {
			return fmt.Errorf("%s.podLabels[%q] uses reserved gang scheduling label", prefix, k)
		}
		for _, p := range reservedPodLabelPrefixes {
			if strings.HasPrefix(k, p) {
				return fmt.Errorf("%s.podLabels[%q] uses reserved prefix %q", prefix, k, p)
			}
		}
	}
	for k := range anns {
		if k == VolcanoGroupAnnotation {
			return fmt.Errorf("%s.podAnnotations[%q] uses reserved gang scheduling annotation", prefix, k)
		}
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

func validateResourceList(fieldPath string, res corev1.ResourceList, forbidAccelAndFabric bool) error {
	for name, q := range res {
		lower := strings.ToLower(strings.TrimSpace(string(name)))
		if strings.HasPrefix(lower, "hugepages-") {
			return fmt.Errorf("%s[%q] cannot request hugepages-*", fieldPath, name)
		}
		if q.Sign() <= 0 {
			return fmt.Errorf("%s[%q] must be > 0", fieldPath, name)
		}
		if forbidAccelAndFabric && (IsAcceleratorResourceName(string(name)) || isFabricResourceName(string(name))) {
			return fmt.Errorf("%s[%q] cannot request accelerator or fabric devices", fieldPath, name)
		}
	}
	return nil
}

func validateRoles(svc *v1.InferenceDeployment) (map[string]struct{}, error) {
	n := len(svc.Spec.Roles)
	if n == 0 {
		return nil, fmt.Errorf("spec.roles must define at least one role")
	}
	if n > 8 {
		return nil, fmt.Errorf("spec.roles cannot exceed 8 roles, got %d", n)
	}
	seen := make(map[string]struct{}, n)
	hasIngress := false
	for i := range svc.Spec.Roles {
		r := &svc.Spec.Roles[i]
		p := fmt.Sprintf("spec.roles[%d]", i)
		name := r.Name
		if name == "" || name == roleEPP || strings.ContainsAny(name, "\x00\r\n \t") {
			return nil, fmt.Errorf("%s.name %q is invalid or reserved", p, r.Name)
		}
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("%s.name %q is duplicated", p, name)
		}
		seen[name] = struct{}{}

		if n == 1 {
			if r.Ingress != nil && !*r.Ingress {
				return nil, fmt.Errorf("spec.roles[0].ingress cannot be false on a single-role deployment")
			}
			hasIngress = true
		} else if r.Ingress != nil && *r.Ingress {
			hasIngress = true
		}

		if err := validateSingleRole(p, r); err != nil {
			return nil, err
		}
	}
	if !hasIngress {
		return nil, fmt.Errorf("spec.roles must set ingress=true on at least one role")
	}
	return seen, nil
}

func validateSingleRole(p string, r *v1.RoleSpec) error {
	if strings.TrimSpace(r.Image) == "" || strings.ContainsAny(r.Image, "\x00\r\n \t") {
		return fmt.Errorf("%s.image is required and cannot contain whitespace", p)
	}
	if r.Replicas != nil && (*r.Replicas < 1 || *r.Replicas > 256) {
		return fmt.Errorf("%s.replicas must be in [1, 256]", p)
	}
	if r.GroupSize < 0 || r.GroupSize > 128 {
		return fmt.Errorf("%s.groupSize must be in [1, 128]", p)
	}
	if err := validateExecFields(p, r.Command, r.Args, r.Script); err != nil {
		return err
	}
	if r.Worker != nil {
		if r.EffectiveGroupSize() < 2 {
			return fmt.Errorf("%s.worker requires groupSize >= 2", p)
		}
		if strings.TrimSpace(r.Worker.Script) == "" && len(r.Worker.Command) == 0 && len(r.Worker.Args) == 0 {
			return fmt.Errorf("%s.worker must specify command, args, or script", p)
		}
		if err := validateExecFields(p+".worker", r.Worker.Command, r.Worker.Args, r.Worker.Script); err != nil {
			return err
		}
	}
	if r.WorkingDir != "" {
		if err := validateWorkingDir(p+".workingDir", r.WorkingDir); err != nil {
			return err
		}
	}
	if err := validatePortList(p+".ports", r.Ports); err != nil {
		return err
	}
	if err := validateResourceList(p+".resources", r.Resources, false); err != nil {
		return err
	}
	if r.ShmRatio != "" {
		if err := validateShmRatio(r.ShmRatio); err != nil {
			return fmt.Errorf("%s.shmRatio: %w", p, err)
		}
	}
	if err := validateProbeSpec(p+".startupProbe", r.StartupProbe, true); err != nil {
		return err
	}
	if err := validateProbeSpec(p+".readinessProbe", r.ReadinessProbe, false); err != nil {
		return err
	}
	if err := validateProbeSpec(p+".livenessProbe", r.LivenessProbe, true); err != nil {
		return err
	}
	if err := validatePodMetadata(p, r.PodLabels, r.PodAnnotations); err != nil {
		return err
	}
	return validateEnvFrom(p+".envFrom", r.EnvFrom)
}

func validateExecFields(prefix string, cmd, args []string, script string) error {
	if script != "" && strings.TrimSpace(script) == "" {
		return fmt.Errorf("%s.script must not be whitespace-only", prefix)
	}
	if script != "" && (len(cmd) > 0 || len(args) > 0) {
		return fmt.Errorf("%s.script is mutually exclusive with command and args", prefix)
	}
	if strings.ContainsRune(script, '\x00') {
		return fmt.Errorf("%s.script contains NUL byte", prefix)
	}
	for i, c := range cmd {
		if strings.ContainsRune(c, '\x00') {
			return fmt.Errorf("%s.command[%d] contains NUL byte", prefix, i)
		}
	}
	for i, a := range args {
		if strings.ContainsRune(a, '\x00') {
			return fmt.Errorf("%s.args[%d] contains NUL byte", prefix, i)
		}
	}
	return nil
}

func validateRequiredRefName(fieldPath, name string) error {
	if name == "" || strings.ContainsAny(name, "\x00\r\n \t") {
		return fmt.Errorf("%s %q is invalid", fieldPath, name)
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
		if hasCM {
			refPath := fmt.Sprintf("%s[%d].configMapRef.name", prefix, i)
			if err := validateRequiredRefName(refPath, ef.ConfigMapRef.Name); err != nil {
				return err
			}
		}
		if hasSec {
			refPath := fmt.Sprintf("%s[%d].secretRef.name", prefix, i)
			if err := validateRequiredRefName(refPath, ef.SecretRef.Name); err != nil {
				return err
			}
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

func validateShmRatio(raw string) error {
	f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || !(f > 0 && f <= 1) {
		return fmt.Errorf("%q must be a number in (0, 1]", raw)
	}
	return nil
}

func validatePortList(prefix string, ports []v1.ContainerPortSpec) error {
	seenNames := make(map[string]struct{}, len(ports))
	seenPorts := make(map[string]struct{}, len(ports))
	for i, p := range ports {
		name := p.Name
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
		if p.AppProtocol != "" && !isValidAppProtocol(p.AppProtocol) {
			return fmt.Errorf("%s[%d].appProtocol %q is invalid", prefix, i, p.AppProtocol)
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

func isValidAppProtocol(raw string) bool {
	if len(raw) == 0 || len(raw) > 63 {
		return false
	}
	for i := range len(raw) {
		c := raw[i]
		isAlnum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if i == 0 || i == len(raw)-1 {
			if !isAlnum {
				return false
			}
			continue
		}
		if !isAlnum && c != '-' && c != '.' && c != '+' {
			return false
		}
	}
	return true
}

func validateAuxiliaryContainers(svc *v1.InferenceDeployment, roleNames map[string]struct{}) error {
	seenContainers := map[string]struct{}{
		containerNameEngine: {},
	}
	for i := range svc.Spec.InitContainers {
		p := fmt.Sprintf("spec.initContainers[%d]", i)
		if err := validateAuxContainerCommon(p, &svc.Spec.InitContainers[i], roleNames, seenContainers); err != nil {
			return err
		}
	}
	for i := range svc.Spec.Sidecars {
		sc := &svc.Spec.Sidecars[i]
		p := fmt.Sprintf("spec.sidecars[%d]", i)
		if err := validateAuxContainerCommon(p, &sc.AuxContainerSpec, roleNames, seenContainers); err != nil {
			return err
		}
		if err := validatePortList(p+".ports", sc.Ports); err != nil {
			return err
		}
		if sc.LeaderOnly {
			for j, pt := range sc.Ports {
				if pt.ExposeTarget == v1.PortExposeTargetAll {
					return fmt.Errorf("%s.ports[%d].exposeTarget cannot be All when leaderOnly=true", p, j)
				}
			}
		}
		if err := validateProbeSpec(p+".readyCheck", sc.ReadyCheck, true); err != nil {
			return err
		}
	}
	return nil
}

func validateAuxContainerCommon(
	prefix string,
	aux *v1.AuxContainerSpec,
	roleNames map[string]struct{},
	seen map[string]struct{},
) error {
	trimmedName := aux.Name
	if trimmedName == "" || strings.ContainsAny(trimmedName, "\x00\r\n \t") {
		return fmt.Errorf("%s.name %q is invalid", prefix, aux.Name)
	}
	if _, dup := seen[trimmedName]; dup {
		return fmt.Errorf("%s.name %q collides with an existing container name", prefix, trimmedName)
	}
	seen[trimmedName] = struct{}{}
	if strings.TrimSpace(aux.Image) == "" || strings.ContainsAny(aux.Image, "\x00\r\n \t") {
		return fmt.Errorf("%s.image is required and cannot contain whitespace", prefix)
	}
	for j, r := range aux.Roles {
		if _, ok := roleNames[strings.TrimSpace(r)]; !ok {
			return fmt.Errorf("%s.roles[%d] %q does not match any defined spec.roles[].name", prefix, j, r)
		}
	}
	if err := validateExecFields(prefix, aux.Command, aux.Args, aux.Script); err != nil {
		return err
	}
	if err := validateResourceList(prefix+".resources", aux.Resources, true); err != nil {
		return err
	}
	return validateEnvFrom(prefix+".envFrom", aux.EnvFrom)
}

func validateDerivedTopologyAndPorts(svc *v1.InferenceDeployment) error {
	baseName := strings.TrimSpace(svc.Name)
	checkLen := baseName != ""
	if baseName == "" {
		baseName = "ideploy"
	}
	isSingle := len(svc.Spec.Roles) == 1

	svcs := map[string]string{
		baseName:          "primary Service",
		EPPName(baseName): "EPP Service",
	}
	if checkLen && len(EPPName(baseName)) > 63 {
		return fmt.Errorf(
			"metadata.name %q is too long: derived EPP Service %q exceeds 63 chars",
			svc.Name, EPPName(baseName),
		)
	}
	if svc.Spec.HeadlessService {
		wName := workersHeadlessServiceName(baseName)
		if checkLen && len(wName) > 63 {
			return fmt.Errorf(
				"metadata.name %q is too long: derived headless Service %q exceeds 63 chars",
				svc.Name, wName,
			)
		}
		svcs[wName] = "headless workers Service"
	}

	registerSvc := func(name, owner string) error {
		if checkLen && len(name) > 63 {
			return fmt.Errorf("%s name %q exceeds 63 characters", owner, name)
		}
		if prev, dup := svcs[name]; dup {
			return fmt.Errorf("%s name %q collides with %s", owner, name, prev)
		}
		svcs[name] = owner
		return nil
	}

	// Reserve LeaderWorkerSet headless Service names first because the upstream
	// LWS controller always creates a headless Service matching each LWS name.
	for i := range svc.Spec.Roles {
		r := &svc.Spec.Roles[i]
		if r.EffectiveGroupSize() < 2 {
			continue
		}
		wName := roleLeaderWorkerSetName(baseName, r.Name, isSingle)
		owner := fmt.Sprintf("spec.roles[%d] LeaderWorkerSet headless Service", i)
		if err := registerSvc(wName, owner); err != nil {
			return err
		}
	}

	for i := range svc.Spec.Roles {
		r := &svc.Spec.Roles[i]
		wName := roleDeploymentName(baseName, r.Name, isSingle)
		if r.EffectiveGroupSize() >= 2 {
			wName = roleLeaderWorkerSetName(baseName, r.Name, isSingle)
		}
		if checkLen && len(wName) > 63 {
			return fmt.Errorf("spec.roles[%d] derived workload name %q exceeds 63 characters", i, wName)
		}
		if !isSingle {
			if err := registerSvc(roleServiceName(baseName, r.Name), fmt.Sprintf("spec.roles[%d] Service", i)); err != nil {
				return err
			}
		}
		if err := validateRoleExposedAndPodPorts(svc, baseName, isSingle, i, r, registerSvc); err != nil {
			return err
		}
	}
	return nil
}

func claimPodPort(
	ports, names map[string]string,
	key, portName, owner, roleName, podKind string,
) error {
	if prev, dup := ports[key]; dup {
		return fmt.Errorf("%s (%s) collides on role %q %s with %s", owner, key, roleName, podKind, prev)
	}
	if prev, dup := names[portName]; dup {
		return fmt.Errorf("%s (name %q) collides on role %q %s with %s", owner, portName, roleName, podKind, prev)
	}
	ports[key] = owner
	names[portName] = owner
	return nil
}

func validateRoleExposedAndPodPorts(
	svc *v1.InferenceDeployment,
	baseName string,
	isSingle bool,
	roleIdx int,
	r *v1.RoleSpec,
	registerSvc func(name, owner string) error,
) error {
	rawExposedName := func(portName string) string {
		if isSingle {
			return baseName + "-" + portName
		}
		return baseName + "-" + r.Name + "-" + portName
	}

	podPortsLeader := make(map[string]string, len(r.Ports)+4)
	podPortsWorker := make(map[string]string, len(r.Ports)+4)
	podNamesLeader := make(map[string]string, len(r.Ports)+4)
	podNamesWorker := make(map[string]string, len(r.Ports)+4)
	for j, p := range r.Ports {
		owner := fmt.Sprintf("spec.roles[%d].ports[%d]", roleIdx, j)
		key := portProtoKey(p)
		podPortsLeader[key] = owner
		podPortsWorker[key] = owner
		podNamesLeader[p.Name] = owner
		podNamesWorker[p.Name] = owner
		if p.Expose {
			if err := registerSvc(rawExposedName(p.Name), owner+" exposed Service"); err != nil {
				return err
			}
		}
	}

	hasWorker := r.EffectiveGroupSize() >= 2
	for si := range svc.Spec.Sidecars {
		sc := &svc.Spec.Sidecars[si]
		matchesLeader := auxMatchesRole(sc.Roles, sc.LeaderOnly, r.Name, MultiNodeRoleLeader)
		matchesWorker := hasWorker && auxMatchesRole(sc.Roles, sc.LeaderOnly, r.Name, MultiNodeRoleWorker)
		if !matchesLeader && !matchesWorker {
			continue
		}
		for pj, p := range sc.Ports {
			owner := fmt.Sprintf("spec.sidecars[%d].ports[%d]", si, pj)
			key := portProtoKey(p)
			if matchesLeader {
				if err := claimPodPort(podPortsLeader, podNamesLeader, key, p.Name, owner, r.Name, "Pod"); err != nil {
					return err
				}
			}
			if matchesWorker {
				if err := claimPodPort(podPortsWorker, podNamesWorker, key, p.Name, owner, r.Name, "worker Pod"); err != nil {
					return err
				}
			}
			if p.Expose && matchesLeader {
				if err := registerSvc(rawExposedName(p.Name), owner+" exposed Service"); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func portProtoKey(p v1.ContainerPortSpec) string {
	proto := p.Protocol
	if proto == "" {
		proto = corev1.ProtocolTCP
	}
	return fmt.Sprintf("%s:%d", proto, p.ContainerPort)
}

func validateEPPSpec(epp *v1.EPPSpec) error {
	if epp == nil {
		return nil
	}
	if epp.Replicas != nil && (*epp.Replicas < 1 || *epp.Replicas > 16) {
		return fmt.Errorf("spec.epp.replicas must be in [1, 16]")
	}
	switch epp.FailureMode {
	case "", v1.EPPFailureModeFailClose, v1.EPPFailureModeFailOpen:
	default:
		return fmt.Errorf("spec.epp.failureMode %q must be FailClose or FailOpen", epp.FailureMode)
	}
	if epp.Priority != nil && *epp.Priority < 0 {
		return fmt.Errorf("spec.epp.priority must be >= 0")
	}
	if epp.Image != "" && strings.ContainsAny(epp.Image, "\x00\r\n \t") {
		return fmt.Errorf("spec.epp.image contains forbidden whitespace or control characters")
	}
	if epp.ConfigMapRef != nil {
		if err := validateRequiredRefName("spec.epp.configMapRef.name", epp.ConfigMapRef.Name); err != nil {
			return err
		}
	}
	for i, a := range epp.Args {
		if strings.ContainsAny(a, "\x00\r\n") || strings.Contains(a, "$(") {
			return fmt.Errorf("spec.epp.args[%d] contains forbidden control characters or $(...) substitution", i)
		}
	}
	return validateResourceList("spec.epp.resources", epp.Resources, true)
}

func validateVolumes(volumes []v1.VolumeSpec, roleNames map[string]struct{}) error {
	seenVolumes := make(map[string]struct{}, len(volumes))
	for i, vol := range volumes {
		if err := validateSingleVolume(i, vol, seenVolumes, roleNames); err != nil {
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

func validateSingleVolume(
	i int,
	vol v1.VolumeSpec,
	seen map[string]struct{},
	roleNames map[string]struct{},
) error {
	name := vol.Name
	if name == "" || strings.ContainsAny(name, "\x00\r\n \t") {
		return fmt.Errorf("spec.volumes[%d].name %q is invalid", i, vol.Name)
	}
	if _, reserved := reservedVolumeNames[name]; reserved {
		return fmt.Errorf("spec.volumes[%d].name %q collides with a reserved operator volume name", i, name)
	}
	if _, dup := seen[name]; dup {
		return fmt.Errorf("spec.volumes[%d].name %q is duplicated", i, name)
	}
	seen[name] = struct{}{}
	if err := validateContainerMountPath(vol.MountPath); err != nil {
		return fmt.Errorf("spec.volumes[%d].mountPath: %w", i, err)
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
	if vol.Image != nil {
		ref := strings.TrimSpace(vol.Image.Reference)
		if ref == "" || strings.ContainsAny(ref, "\x00\r\n \t") {
			return fmt.Errorf("spec.volumes[%d].image.reference is required and cannot contain whitespace", i)
		}
		sources++
	}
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
			"spec.volumes[%d] must specify exactly one source "+
				"(image, persistentVolumeClaim, emptyDir, configMap, secret, or csi), got %d",
			i, sources,
		)
	}
	return nil
}

func validateAvailabilityAndTTL(svc *v1.InferenceDeployment) error {
	if av := svc.Spec.Availability; av != nil {
		if ro := av.Rollout; ro != nil {
			if ro.MaxSurge < 0 || ro.MaxUnavailable < 0 {
				return fmt.Errorf("spec.availability.rollout maxSurge and maxUnavailable must be >= 0")
			}
			if ro.MaxSurge == 0 && ro.MaxUnavailable == 0 {
				return fmt.Errorf("spec.availability.rollout must set maxSurge > 0 or maxUnavailable > 0")
			}
		}
		if err := validatePDBSpec(av.PDB); err != nil {
			return err
		}
		if av.TerminationGracePeriodSeconds != nil &&
			(*av.TerminationGracePeriodSeconds < 0 || *av.TerminationGracePeriodSeconds > 3600) {
			return fmt.Errorf("spec.availability.terminationGracePeriodSeconds must be in [0, 3600]")
		}
		if av.PreStopSleepSeconds != nil && (*av.PreStopSleepSeconds < 0 || *av.PreStopSleepSeconds > 600) {
			return fmt.Errorf("spec.availability.preStopSleepSeconds must be in [0, 600]")
		}
		if h := av.HardwareFaultHealing; h != nil {
			for i, cond := range h.UnhealthyNodeConditions {
				if strings.TrimSpace(cond) == "" || strings.ContainsAny(cond, "\x00\r\n") {
					return fmt.Errorf("spec.availability.hardwareFaultHealing.unhealthyNodeConditions[%d] is invalid", i)
				}
			}
		}
	}
	if svc.Spec.TTLSecondsAfterReady != nil && *svc.Spec.TTLSecondsAfterReady < 1 {
		return fmt.Errorf("spec.ttlSecondsAfterReady must be >= 1")
	}
	return nil
}

func validateAutoscaling(svc *v1.InferenceDeployment) error {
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
	if as.MaxReplicas < 1 {
		return fmt.Errorf("%s.maxReplicas must be >= 1", fieldPath)
	}
	if as.MinReplicas != nil && *as.MinReplicas > as.MaxReplicas {
		return fmt.Errorf("%s.minReplicas (%d) cannot exceed maxReplicas (%d)", fieldPath, *as.MinReplicas, as.MaxReplicas)
	}
	if as.PollingInterval != nil && *as.PollingInterval < 1 {
		return fmt.Errorf("%s.pollingInterval must be >= 1", fieldPath)
	}
	if as.CooldownPeriod != nil && *as.CooldownPeriod < 1 {
		return fmt.Errorf("%s.cooldownPeriod must be >= 1", fieldPath)
	}
	if as.ScaleDownStabilizationSeconds != nil && *as.ScaleDownStabilizationSeconds < 0 {
		return fmt.Errorf("%s.scaleDownStabilizationSeconds must be >= 0", fieldPath)
	}
	if as.MaxScaleDownPods != nil && *as.MaxScaleDownPods < 1 {
		return fmt.Errorf("%s.maxScaleDownPods must be >= 1", fieldPath)
	}
	if len(as.Triggers) == 0 {
		return fmt.Errorf("%s.triggers must specify at least one trigger", fieldPath)
	}
	for i, tr := range as.Triggers {
		tp := fmt.Sprintf("%s.triggers[%d]", fieldPath, i)
		if err := validateKEDATrigger(tr, tp); err != nil {
			return err
		}
	}
	return nil
}

func validateKEDATrigger(tr v1.KEDATriggerSpec, tp string) error {
	if strings.TrimSpace(tr.Type) == "" || strings.ContainsAny(tr.Type, "\x00\r\n \t") {
		return fmt.Errorf("%s.type %q is invalid", tp, tr.Type)
	}
	if len(tr.Metadata) == 0 {
		return fmt.Errorf("%s.metadata must not be empty", tp)
	}
	if tr.AuthenticationRef != nil {
		if err := validateRequiredRefName(tp+".authenticationRef.name", tr.AuthenticationRef.Name); err != nil {
			return err
		}
	}
	for k, v := range tr.Metadata {
		if strings.TrimSpace(k) == "" || strings.ContainsAny(k, "\x00\r\n") || strings.ContainsRune(v, '\x00') {
			return fmt.Errorf("%s.metadata[%q] contains invalid characters", tp, k)
		}
	}
	if isPrometheusTriggerType(tr.Type) {
		for k, v := range tr.Metadata {
			if !isPrometheusServerAddressKey(k) {
				continue
			}
			if k != "serverAddress" {
				return fmt.Errorf("%s.metadata[%q] must use canonical key name \"serverAddress\"", tp, k)
			}
			if addr := strings.TrimSpace(v); addr != "" {
				if err := ValidateHTTPURLNoSSRF(addr); err != nil {
					return fmt.Errorf("%s.metadata.serverAddress: %w", tp, err)
				}
			}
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
