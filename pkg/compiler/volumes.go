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
	mount ModelMountSpec,
	mountPath string,
	mn MultiNodeRole,
	opts RenderOptions,
) ([]corev1.Volume, []corev1.VolumeMount, []corev1.Container, error) {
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
		if len(ev.Roles) > 0 && !slices.Contains(ev.Roles, rp.Role) {
			continue
		}
		vol, vm := buildExtraVolume(ev)
		volumes = append(volumes, vol)
		mounts = append(mounts, vm)
	}
	sharedMounts := sharedAuxiliaryVolumeMounts(mounts)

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
	return volumes, mounts, initContainers, nil
}

func renderAuxContainer(
	aux *v1.AuxContainerSpec,
	sharedMounts []corev1.VolumeMount,
	podSC *v1.PodSecurityContextSpec,
) corev1.Container {
	shareVol := aux.ShareModelVolume == nil || *aux.ShareModelVolume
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
	c.StartupProbe = buildReadyCheckProbe(sc.ReadyCheck)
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
	// When the Pod does not specify a non-zero runAsUser, assign a concrete non-root UID/GID
	// so root-default helper images (busybox, alpine, python) never fail kubelet's runAsNonRoot
	// check with CreateContainerConfigError.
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
		if vm.Name == DefaultShmVolumeName || vm.Name == DefaultCredentialsVolumeName {
			continue
		}
		if vm.Name == DefaultModelVolumeName {
			vm.ReadOnly = true
		}
		out = append(out, vm)
	}
	return out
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
		SecurityContext: func() *corev1.SecurityContext {
			sc := hardenedAuxSecurityContext(svc.Spec.SecurityContext)
			sc.ReadOnlyRootFilesystem = new(true)
			return sc
		}(),
	}, nil
}
