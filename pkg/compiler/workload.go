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
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const (
	defaultDeploymentProgressDeadlineSeconds  = int32(600)
	deploymentProgressDeadlineHeadroomSeconds = int64(120)
	maxDeploymentProgressDeadlineSeconds      = int32(86400)
)

// deploymentProgressDeadlineSeconds derives Deployment.spec.progressDeadlineSeconds from
// rendered StartupProbes (native sidecars in initContainers run sequentially before
// regular containers, which run in parallel). Returns nil when the computed deadline does
// not exceed Kubernetes' 600s default so existing Deployments keep zero spec diff.
func deploymentProgressDeadlineSeconds(podSpec corev1.PodSpec) *int32 {
	var initBudget int64
	for i := range podSpec.InitContainers {
		initBudget += probeStartupBudgetSeconds(podSpec.InitContainers[i].StartupProbe)
		if initBudget >= int64(maxDeploymentProgressDeadlineSeconds) {
			return new(maxDeploymentProgressDeadlineSeconds)
		}
	}

	var containerBudget int64
	for i := range podSpec.Containers {
		b := probeStartupBudgetSeconds(podSpec.Containers[i].StartupProbe)
		containerBudget = max(containerBudget, b)
	}

	totalBudget := initBudget + containerBudget
	if totalBudget <= 0 {
		return nil
	}
	deadline := totalBudget + deploymentProgressDeadlineHeadroomSeconds
	if deadline <= int64(defaultDeploymentProgressDeadlineSeconds) {
		return nil
	}
	if deadline > int64(maxDeploymentProgressDeadlineSeconds) {
		return new(maxDeploymentProgressDeadlineSeconds)
	}
	return new(int32(deadline))
}

func leaderWorkerSetName(svcName string) string {
	return svcName + "-lws"
}

func resolveRolloutBounds(svc *v1.InferenceDeployment) *v1.RolloutSpec {
	if svc == nil || svc.Spec.Availability == nil || svc.Spec.Availability.Rollout == nil {
		return nil
	}
	ro := svc.Spec.Availability.Rollout
	if ro.MaxSurge <= 0 && ro.MaxUnavailable <= 0 {
		return nil
	}
	return ro
}

func renderWorkloadsFromPlans(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	rev string,
	opts RenderOptions,
	enableLWS bool,
	enableKEDA bool,
	existingAutoscaled map[string]bool,
) ([]*appsv1.Deployment, []*LeaderWorkerSet) {
	var deps []*appsv1.Deployment
	var lwsList []*LeaderWorkerSet

	for _, rp := range plans {
		omitReplicas := enableKEDA && rp.Autoscaling != nil && existingAutoscaled[rp.WorkloadName]
		if rp.WorkloadKind == WorkloadKindLeaderWorkerSet {
			if !enableLWS {
				continue
			}
			lwsList = append(lwsList, renderRoleLeaderWorkerSet(svc, rp, rev, opts, omitReplicas))
			continue
		}
		deps = append(deps, renderRoleDeployment(svc, rp, rev, opts, omitReplicas))
	}
	return deps, lwsList
}

func renderRoleDeployment(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	rev string,
	opts RenderOptions,
	omitReplicas bool,
) *appsv1.Deployment {
	labels := workloadLabelsWithOptions(svc, rp.Role, rev, opts)
	podTemplate := buildWorkerPodTemplate(svc, rp, "", rev, opts)

	var replicasPtr *int32
	if !omitReplicas {
		r := rp.DesiredReplicas
		replicasPtr = &r
	}

	var strategy appsv1.DeploymentStrategy
	if ro := resolveRolloutBounds(svc); ro != nil {
		strategy = appsv1.DeploymentStrategy{
			Type: appsv1.RollingUpdateDeploymentStrategyType,
			RollingUpdate: &appsv1.RollingUpdateDeployment{
				MaxSurge:       &intstr.IntOrString{Type: intstr.Int, IntVal: ro.MaxSurge},
				MaxUnavailable: &intstr.IntOrString{Type: intstr.Int, IntVal: ro.MaxUnavailable},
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
			Replicas:                replicasPtr,
			ProgressDeadlineSeconds: deploymentProgressDeadlineSeconds(podTemplate.Spec),
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					v1.LabelDeployment: svc.Name,
					v1.LabelRole:       rp.Role,
				},
			},
			Strategy: strategy,
			Template: podTemplate,
		},
	}
}

func renderRoleLeaderWorkerSet(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	rev string,
	opts RenderOptions,
	omitReplicas bool,
) *LeaderWorkerSet {
	groupSize := max(rp.PodsPerReplica, 2)
	leaderTmpl := buildWorkerPodTemplate(svc, rp, MultiNodeRoleLeader, rev, opts)
	workerTmpl := buildWorkerPodTemplate(svc, rp, MultiNodeRoleWorker, rev, opts)

	var replicasPtr *int32
	if !omitReplicas {
		r := rp.DesiredReplicas
		replicasPtr = &r
	}

	var rolloutStrategy *LWSRolloutStrategy
	if ro := resolveRolloutBounds(svc); ro != nil {
		rolloutStrategy = &LWSRolloutStrategy{
			Type: "RollingUpdate",
			RollingUpdateConfiguration: &LWSRollingUpdateConfig{
				MaxUnavailable: intstr.FromInt32(ro.MaxUnavailable),
				MaxSurge:       intstr.FromInt32(ro.MaxSurge),
			},
		}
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
			Replicas:        replicasPtr,
			RolloutStrategy: rolloutStrategy,
			LeaderWorkerTemplate: LeaderWorkerTemplate{
				Size:           groupSize,
				RestartPolicy:  "RecreateGroupOnPodRestart",
				LeaderTemplate: leaderTmpl,
				WorkerTemplate: workerTmpl,
			},
		},
	}
}
