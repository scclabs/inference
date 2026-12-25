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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const defaultAuxNonRootID int64 = 65532

func buildWorkerVolumesAndInits(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	memQty resource.Quantity,
	hasMem bool,
	mn MultiNodeRole,
	opts RenderOptions,
) ([]corev1.Volume, []corev1.VolumeMount, []corev1.Container) {
	var shmSizeLimit *resource.Quantity
	if hasMem && memQty.Sign() > 0 {
		shmBytes := int64(float64(memQty.Value()) * parseShmRatio(rp.ShmRatio))
		shmSizeLimit = resource.NewQuantity(shmBytes, resource.BinarySI)
	} else {
		fallback := strings.TrimSpace(opts.DefaultShmSize)
		if fallback == "" {
			fallback = DefaultFallbackShmSize
		}
		q := parseQty(fallback, DefaultFallbackShmSize)
		shmSizeLimit = &q
	}

	volumes := []corev1.Volume{{
		Name: DefaultShmVolumeName,
		VolumeSource: corev1.VolumeSource{
			EmptyDir: &corev1.EmptyDirVolumeSource{
				Medium:    corev1.StorageMediumMemory,
				SizeLimit: shmSizeLimit,
			},
		},
	}}
	mounts := []corev1.VolumeMount{{Name: DefaultShmVolumeName, MountPath: "/dev/shm"}}

	for _, ev := range svc.Spec.Volumes {
		if len(ev.Roles) > 0 && !slices.Contains(ev.Roles, rp.Role) {
			continue
		}
		vol, vm := buildVolumeAndMount(ev)
		volumes = append(volumes, vol)
		mounts = append(mounts, vm)
	}
	sharedMounts := sharedAuxiliaryVolumeMounts(mounts)

	var initContainers []corev1.Container
	for i := range svc.Spec.InitContainers {
		ic := &svc.Spec.InitContainers[i]
		if !auxMatchesRole(ic.Roles, ic.LeaderOnly, rp.Role, mn) {
			continue
		}
		initContainers = append(initContainers, renderInitContainer(ic, sharedMounts, svc.Spec.SecurityContext))
	}
	for i := range svc.Spec.Sidecars {
		sc := &svc.Spec.Sidecars[i]
		if !auxMatchesRole(sc.Roles, sc.LeaderOnly, rp.Role, mn) {
			continue
		}
		initContainers = append(initContainers, renderNativeSidecar(sc, sharedMounts, svc.Spec.SecurityContext))
	}
	return volumes, mounts, initContainers
}

func renderAuxContainer(
	aux *v1.AuxContainerSpec,
	sharedMounts []corev1.VolumeMount,
	podSC *v1.PodSecurityContextSpec,
) corev1.Container {
	shareVol := aux.ShareVolumes == nil || *aux.ShareVolumes
	cmd, args := resolveExecSpec(aux.Command, aux.Args, aux.Script)
	c := corev1.Container{
		Name:            aux.Name,
		Image:           aux.Image,
		Command:         cmd,
		Args:            args,
		Env:             slices.Clone(aux.Env),
		EnvFrom:         slices.Clone(aux.EnvFrom),
		Resources:       buildAuxResourceRequirements(aux.Resources),
		SecurityContext: hardenedAuxSecurityContext(podSC),
	}
	if shareVol && len(sharedMounts) > 0 {
		c.VolumeMounts = slices.Clone(sharedMounts)
	}
	return c
}

func renderInitContainer(
	ic *v1.InitContainerSpec,
	sharedMounts []corev1.VolumeMount,
	podSC *v1.PodSecurityContextSpec,
) corev1.Container {
	return renderAuxContainer(ic, sharedMounts, podSC)
}

func renderNativeSidecar(
	sc *v1.SidecarSpec,
	sharedMounts []corev1.VolumeMount,
	podSC *v1.PodSecurityContextSpec,
) corev1.Container {
	c := renderAuxContainer(&sc.AuxContainerSpec, sharedMounts, podSC)
	restartAlways := corev1.ContainerRestartPolicyAlways
	c.Ports = buildContainerPortsFromSpec(sc.Ports)
	c.RestartPolicy = &restartAlways
	c.StartupProbe = buildProbe(sc.ReadyCheck)
	return c
}

func resolveExecSpec(command, args []string, script string) ([]string, []string) {
	if script != "" {
		return []string{defaultShellBin, "-c"}, []string{script}
	}
	return slices.Clone(command), slices.Clone(args)
}

func buildAuxResourceRequirements(res corev1.ResourceList) corev1.ResourceRequirements {
	if len(res) == 0 {
		return corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:    defaultAuxCPU.DeepCopy(),
				corev1.ResourceMemory: defaultAuxMem.DeepCopy(),
			},
			Limits: corev1.ResourceList{
				corev1.ResourceCPU:    defaultAuxCPU.DeepCopy(),
				corev1.ResourceMemory: defaultAuxMem.DeepCopy(),
			},
		}
	}
	req := make(corev1.ResourceList, len(res))
	lim := make(corev1.ResourceList, len(res))
	for k, q := range res {
		req[k] = q.DeepCopy()
		lim[k] = q.DeepCopy()
	}
	return corev1.ResourceRequirements{Requests: req, Limits: lim}
}

func hardenedAuxSecurityContext(podSC *v1.PodSecurityContextSpec) *corev1.SecurityContext {
	defaultProcMount := corev1.DefaultProcMount
	sc := &corev1.SecurityContext{
		AllowPrivilegeEscalation: new(false),
		Privileged:               new(false),
		RunAsNonRoot:             new(true),
		ProcMount:                &defaultProcMount,
		SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
	}
	if podSC == nil || podSC.RunAsUser == nil || *podSC.RunAsUser == 0 {
		uid := defaultAuxNonRootID
		sc.RunAsUser = &uid
		if podSC == nil || podSC.RunAsGroup == nil || *podSC.RunAsGroup == 0 {
			gid := defaultAuxNonRootID
			sc.RunAsGroup = &gid
		}
	}
	return sc
}

func buildVolumeAndMount(ev v1.VolumeSpec) (corev1.Volume, corev1.VolumeMount) {
	vol := corev1.Volume{Name: ev.Name}
	readOnly := ev.ReadOnly
	switch {
	case ev.Image != nil:
		readOnly = true
		img := ev.Image.DeepCopy()
		if img.PullPolicy == "" {
			img.PullPolicy = corev1.PullIfNotPresent
		}
		vol.VolumeSource = corev1.VolumeSource{Image: img}
	case ev.PersistentVolumeClaim != nil:
		pvc := ev.PersistentVolumeClaim.DeepCopy()
		if readOnly || pvc.ReadOnly {
			readOnly = true
			pvc.ReadOnly = true
		}
		vol.VolumeSource = corev1.VolumeSource{PersistentVolumeClaim: pvc}
	case ev.EmptyDir != nil:
		vol.VolumeSource = corev1.VolumeSource{EmptyDir: ev.EmptyDir.DeepCopy()}
	case ev.ConfigMap != nil:
		readOnly = true
		vol.VolumeSource = corev1.VolumeSource{ConfigMap: ev.ConfigMap.DeepCopy()}
	case ev.Secret != nil:
		readOnly = true
		sec := ev.Secret.DeepCopy()
		if sec.DefaultMode == nil {
			mode := int32(0o400)
			sec.DefaultMode = &mode
		}
		vol.VolumeSource = corev1.VolumeSource{Secret: sec}
	case ev.CSI != nil:
		vol.VolumeSource = corev1.VolumeSource{CSI: ev.CSI.DeepCopy()}
	}
	vm := corev1.VolumeMount{
		Name:      ev.Name,
		MountPath: ev.MountPath,
		SubPath:   ev.SubPath,
		ReadOnly:  readOnly,
	}
	return vol, vm
}

func auxMatchesRole(roles []string, leaderOnly bool, roleName string, mn MultiNodeRole) bool {
	if leaderOnly && mn == MultiNodeRoleWorker {
		return false
	}
	if len(roles) == 0 {
		return true
	}
	for _, r := range roles {
		if strings.TrimSpace(r) == roleName {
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
