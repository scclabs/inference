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

// LeaderWorkerSetName returns the MultiNode workload name for svc.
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
			deps = append(deps, renderPDRouterDeployment(svc, rp, rev, opts))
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

func renderPDRouterDeployment(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	rev string,
	opts RenderOptions,
) *appsv1.Deployment {
	routerCfg := svc.Spec.Topology.DisaggregatedRouter
	replicas := rp.DesiredReplicas
	img := strings.TrimSpace(routerCfg.Image)
	if img == "" {
		img = svc.Spec.Engine.Image
	}
	port := EffectiveServingPort(svc)
	labels := workloadLabelsWithOptions(svc, rolePDRouter, rev, opts)
	labels[v1.LabelServing] = v1.LabelServingValue

	prefillURL := fmt.Sprintf("http://%s.%s.svc:%d", PrefillServiceName(svc.Name), svc.Namespace, port)
	decodeURL := fmt.Sprintf("http://%s.%s.svc:%d", DecodeServiceName(svc.Name), svc.Namespace, port)
	env := []corev1.EnvVar{
		{Name: envInferenceName, Value: svc.Name},
		{Name: envInferenceNamespace, Value: svc.Namespace},
		{Name: envInferenceRole, Value: rolePDRouter},
		{Name: envInferenceServingPort, Value: strconv.Itoa(int(port))},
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
	if lifecycle := buildGracefulShutdownLifecycle(svc, opts); lifecycle != nil {
		container.Lifecycle = lifecycle
	}

	podSpec := corev1.PodSpec{
		AutomountServiceAccountToken:  new(false),
		ImagePullSecrets:              svc.Spec.Engine.ImagePullSecrets,
		TerminationGracePeriodSeconds: resolveTerminationGracePeriod(svc),
		SecurityContext: &corev1.PodSecurityContext{
			SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
		},
		Containers: []corev1.Container{container},
	}
	if svc.Spec.Scheduling.PriorityClassName != "" {
		podSpec.PriorityClassName = svc.Spec.Scheduling.PriorityClassName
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
				ObjectMeta: metav1.ObjectMeta{
					Labels:      labels,
					Annotations: propagatedAnnotationsWithOptions(svc, opts.PropagateAnnotationPrefixes),
				},
				Spec: podSpec,
			},
		},
	}
}

func renderRoleDeployment(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	mount ModelMountSpec,
	rev string,
	opts RenderOptions,
	omitReplicas bool,
) (*appsv1.Deployment, error) {
	labels := workloadLabelsWithOptions(svc, rp.Role, rev, opts)
	podTemplate, err := buildWorkerPodTemplate(svc, rp, mount, "", rev, opts)
	if err != nil {
		return nil, err
	}
	if rp.Role != roleServing {
		podTemplate.Labels[v1.LabelRole] = rp.Role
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
	// Only strip HTTP serving probes from the headless engine container; preserve user sidecar probes.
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
			Labels:    workloadLabelsWithOptions(svc, rp.Role, rev, opts),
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
