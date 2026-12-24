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
	"maps"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// LeaderWorkerSetName returns the primary MultiNode workload name for svc.
func LeaderWorkerSetName(svcName string) string {
	return svcName + "-lws"
}

func renderWorkloadsFromPlans(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	mount ModelMountSpec,
	rev string,
	opts RenderOptions,
	enableLWS bool,
	enableKEDA bool,
	existingAutoscaled map[string]bool,
) ([]*appsv1.Deployment, []*LeaderWorkerSet, error) {
	var deps []*appsv1.Deployment
	var lwsList []*LeaderWorkerSet

	for _, rp := range plans {
		omitReplicas := enableKEDA && rp.Autoscaling != nil && existingAutoscaled[rp.WorkloadName]
		if !rp.IsEngineWorker {
			deps = append(deps, renderRouterDeployment(svc, rp, plans, rev, opts, omitReplicas))
			continue
		}
		if rp.WorkloadKind == WorkloadKindLeaderWorkerSet {
			if !enableLWS {
				continue
			}
			lws, err := renderRoleLeaderWorkerSet(svc, rp, mount, rev, opts, omitReplicas)
			if err != nil {
				return nil, nil, err
			}
			lwsList = append(lwsList, lws)
			continue
		}
		dep, err := renderRoleDeployment(svc, rp, mount, rev, opts, omitReplicas)
		if err != nil {
			return nil, nil, err
		}
		deps = append(deps, dep)
	}
	return deps, lwsList, nil
}

func renderRouterDeployment(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	allPlans []RolePlan,
	rev string,
	opts RenderOptions,
	omitReplicas bool,
) *appsv1.Deployment {
	var replicasPtr *int32
	if !omitReplicas {
		r := rp.DesiredReplicas
		replicasPtr = &r
	}
	img := rp.Image
	if img == "" {
		img = svc.Spec.Engine.Image
	}
	port := EffectiveServingPort(svc)
	baseLabels := workloadLabelsWithOptions(svc, rp.Role, rp.Kind, rev, opts)
	baseLabels[v1.LabelServing] = v1.LabelServingValue

	podLabels := maps.Clone(rp.PodLabels)
	if podLabels == nil {
		podLabels = make(map[string]string, len(baseLabels))
	}
	maps.Copy(podLabels, baseLabels)

	env := make([]corev1.EnvVar, 0, len(rp.Env)+10)
	userNames := make(map[string]struct{}, len(rp.Env))
	for _, ev := range rp.Env {
		userNames[ev.Name] = struct{}{}
		env = append(env, ev)
	}
	addDefaultEnv := func(name, val string) {
		if _, exists := userNames[name]; !exists {
			userNames[name] = struct{}{}
			env = append(env, corev1.EnvVar{Name: name, Value: val})
		}
	}
	addDefaultEnv(envInferenceName, svc.Name)
	addDefaultEnv(envInferenceNamespace, svc.Namespace)
	addDefaultEnv(envInferenceRole, rp.Role)
	addDefaultEnv(envInferenceRoleKind, strings.ToLower(string(rp.Kind)))
	addDefaultEnv(envInferenceServingPort, strconv.Itoa(int(port)))

	var prefillURL, decodeURL string
	for _, peer := range allPlans {
		if !peer.IsEngineWorker {
			continue
		}
		url := fmt.Sprintf("http://%s.%s.svc:%d", peer.ServiceName, svc.Namespace, port)
		if peer.Kind == v1.RoleKindPrefill && prefillURL == "" {
			prefillURL = url
		}
		if peer.Kind == v1.RoleKindDecode && decodeURL == "" {
			decodeURL = url
		}
		envPrefix := strings.ToUpper(strings.ReplaceAll(peer.Role, "-", "_"))
		addDefaultEnv(envPrefix+"_SERVICE_URL", url)
	}
	if prefillURL != "" {
		addDefaultEnv("PREFILL_SERVICE_URL", prefillURL)
	}
	if decodeURL != "" {
		addDefaultEnv("DECODE_SERVICE_URL", decodeURL)
	}
	if svc.Spec.KVTransferBackend != "" {
		addDefaultEnv("KV_TRANSFER_BACKEND", svc.Spec.KVTransferBackend)
		addDefaultEnv(envInferenceKVTransferBackend, svc.Spec.KVTransferBackend)
	}
	if isNonRootSecurityContext(svc.Spec.SecurityContext) {
		addDefaultEnv("USER", "inference")
		addDefaultEnv("HOME", "/tmp")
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
	if len(rp.Resources) > 0 {
		req := make(corev1.ResourceList, len(rp.Resources))
		lim := make(corev1.ResourceList, len(rp.Resources))
		for k, q := range rp.Resources {
			req[k] = q.DeepCopy()
			lim[k] = q.DeepCopy()
		}
		res = corev1.ResourceRequirements{Requests: req, Limits: lim}
	}

	cmd, args := resolveExecSpec(rp.Command, rp.Args, rp.Script)
	if rp.Script == "" && len(rp.ExtraArgs) > 0 {
		args = append(args, rp.ExtraArgs...)
	}

	volumes, volumeMounts, initContainers := buildRouterVolumesAndAux(svc, rp.Role)

	readiness, startup, liveness := engineHTTPProbesWithRegistry(svc, opts.EngineProfiles)
	ports := buildWorkerContainerPorts(svc, rp)
	container := corev1.Container{
		Name:            rp.Role,
		Image:           img,
		ImagePullPolicy: svc.Spec.Engine.ImagePullPolicy,
		Command:         cmd,
		Args:            args,
		WorkingDir:      rp.WorkingDir,
		Env:             env,
		EnvFrom:         slices.Clone(rp.EnvFrom),
		Resources:       res,
		VolumeMounts:    volumeMounts,
		ReadinessProbe:  readiness,
		StartupProbe:    startup,
		LivenessProbe:   liveness,
		Ports:           ports,
		SecurityContext: &corev1.SecurityContext{
			AllowPrivilegeEscalation: new(false),
			Capabilities:             &corev1.Capabilities{Drop: []corev1.Capability{capDropAll}},
		},
	}
	if lifecycle := buildGracefulShutdownLifecycle(svc, opts); lifecycle != nil {
		container.Lifecycle = lifecycle
	}

	podSpec := corev1.PodSpec{
		AutomountServiceAccountToken:  new(false),
		ImagePullSecrets:              svc.Spec.Engine.ImagePullSecrets,
		TerminationGracePeriodSeconds: resolveTerminationGracePeriod(svc),
		SecurityContext:               buildPodSecurityContext(svc.Spec.SecurityContext),
		InitContainers:                initContainers,
		Containers:                    []corev1.Container{container},
		Volumes:                       volumes,
	}
	if len(rp.NodeSelector) > 0 {
		podSpec.NodeSelector = rp.NodeSelector
	}
	if len(rp.Tolerations) > 0 {
		podSpec.Tolerations = rp.Tolerations
	}
	if svc.Spec.Scheduling.PriorityClassName != "" {
		podSpec.PriorityClassName = svc.Spec.Scheduling.PriorityClassName
	}

	annotations := mergeStringMaps(
		rp.PodAnnotations,
		propagatedAnnotationsWithOptions(svc, opts.PropagateAnnotationPrefixes),
	)

	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      rp.WorkloadName,
			Namespace: svc.Namespace,
			Labels:    baseLabels,
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: replicasPtr,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					v1.LabelDeployment: svc.Name,
					v1.LabelRole:       rp.Role,
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      podLabels,
					Annotations: annotations,
				},
				Spec: podSpec,
			},
		},
	}
}

func buildRouterVolumesAndAux(
	svc *v1.InferenceDeployment,
	roleName string,
) ([]corev1.Volume, []corev1.VolumeMount, []corev1.Container) {
	var volumes []corev1.Volume
	var volumeMounts []corev1.VolumeMount
	for _, ev := range svc.Spec.Volumes {
		if len(ev.Roles) == 0 || !slices.Contains(ev.Roles, roleName) {
			continue
		}
		vol, vm := buildExtraVolume(ev)
		volumes = append(volumes, vol)
		volumeMounts = append(volumeMounts, vm)
	}
	sharedMounts := sharedAuxiliaryVolumeMounts(volumeMounts)
	var initContainers []corev1.Container
	for i := range svc.Spec.InitContainers {
		ic := &svc.Spec.InitContainers[i]
		if len(ic.Roles) == 0 || !auxMatchesRole(ic.Roles, ic.LeaderOnly, roleName, "") {
			continue
		}
		initContainers = append(initContainers, renderInitContainer(ic, sharedMounts, svc.Spec.SecurityContext))
	}
	for i := range svc.Spec.Sidecars {
		sc := &svc.Spec.Sidecars[i]
		if len(sc.Roles) == 0 || !auxMatchesRole(sc.Roles, sc.LeaderOnly, roleName, "") {
			continue
		}
		initContainers = append(initContainers, renderNativeSidecar(sc, sharedMounts, svc.Spec.SecurityContext))
	}
	return volumes, volumeMounts, initContainers
}

func renderRoleDeployment(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	mount ModelMountSpec,
	rev string,
	opts RenderOptions,
	omitReplicas bool,
) (*appsv1.Deployment, error) {
	labels := workloadLabelsWithOptions(svc, rp.Role, rp.Kind, rev, opts)
	podTemplate, err := buildWorkerPodTemplate(svc, rp, mount, "", rev, opts)
	if err != nil {
		return nil, err
	}

	var replicasPtr *int32
	if !omitReplicas {
		r := rp.DesiredReplicas
		replicasPtr = &r
	}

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
			Replicas: replicasPtr,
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

func renderRoleLeaderWorkerSet(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	mount ModelMountSpec,
	rev string,
	opts RenderOptions,
	omitReplicas bool,
) (*LeaderWorkerSet, error) {
	groupSize := max(rp.PodsPerReplica, 2)

	leaderTmpl, err := buildWorkerPodTemplate(svc, rp, mount, MultiNodeRoleLeader, rev, opts)
	if err != nil {
		return nil, err
	}
	workerTmpl, err := buildWorkerPodTemplate(svc, rp, mount, MultiNodeRoleWorker, rev, opts)
	if err != nil {
		return nil, err
	}
	// Only strip HTTP serving probes from the headless engine container; preserve native sidecar startupProbes.
	for i := range workerTmpl.Spec.Containers {
		if workerTmpl.Spec.Containers[i].Name == containerNameEngine {
			workerTmpl.Spec.Containers[i].ReadinessProbe = nil
			workerTmpl.Spec.Containers[i].StartupProbe = nil
			workerTmpl.Spec.Containers[i].LivenessProbe = nil
		}
	}

	var replicasPtr *int32
	if !omitReplicas {
		r := rp.DesiredReplicas
		replicasPtr = &r
	}

	return &LeaderWorkerSet{
		TypeMeta: metav1.TypeMeta{
			APIVersion: LeaderWorkerSetGVK.GroupVersion().String(),
			Kind:       LeaderWorkerSetGVK.Kind,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      rp.WorkloadName,
			Namespace: svc.Namespace,
			Labels:    workloadLabelsWithOptions(svc, rp.Role, rp.Kind, rev, opts),
		},
		Spec: LeaderWorkerSetSpec{
			Replicas: replicasPtr,
			LeaderWorkerTemplate: LeaderWorkerTemplate{
				Size:           groupSize,
				RestartPolicy:  "RecreateGroupOnPodRestart",
				LeaderTemplate: leaderTmpl,
				WorkerTemplate: workerTmpl,
			},
		},
	}, nil
}
