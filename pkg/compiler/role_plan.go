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
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const (
	// WorkloadKindDeployment identifies a standard Kubernetes apps/v1 Deployment role workload.
	WorkloadKindDeployment = "Deployment"
	// WorkloadKindLeaderWorkerSet identifies a multi-node LeaderWorkerSet role workload.
	WorkloadKindLeaderWorkerSet = "LeaderWorkerSet"
)

// MultiNodeRole identifies whether a MultiNode Pod template represents the group
// leader or a headless worker.
type MultiNodeRole string

const (
	// MultiNodeRoleLeader marks the LWS leader Pod template.
	MultiNodeRoleLeader MultiNodeRole = v1.LabelLWSNodeLeader
	// MultiNodeRoleWorker marks LWS worker Pod templates.
	MultiNodeRoleWorker MultiNodeRole = v1.LabelLWSNodeWorker
)

// LeaderWorkerSetGVK identifies LeaderWorkerSet v1 resources.
var LeaderWorkerSetGVK = schema.GroupVersionKind{
	Group:   "leaderworkerset.x-k8s.io",
	Version: "v1",
	Kind:    WorkloadKindLeaderWorkerSet,
}

// RolePlan is the normalized internal representation of one role in spec.roles[].
// It serves as the single source of truth for workload rendering, Gang minResources,
// KEDA targets, desired replica/pod counts, Services, and PDBs.
type RolePlan struct {
	Role                      string
	IsPrimarySingle           bool
	ServesTraffic             bool
	GroupSize                 int32
	WorkloadKind              string
	WorkloadName              string
	ServiceName               string
	Image                     string
	ImagePullPolicy           corev1.PullPolicy
	Command                   []string
	Args                      []string
	Script                    string
	Worker                    *v1.WorkerExecSpec
	WorkingDir                string
	MinReplicas               int32
	DesiredReplicas           int32
	MaxReplicas               int32
	PodsPerReplica            int32
	ResourceClaimTemplateName string
	ShmRatio                  string
	Resources                 corev1.ResourceList
	StartupProbe              *v1.ProbeSpec
	ReadinessProbe            *v1.ProbeSpec
	LivenessProbe             *v1.ProbeSpec
	PodLabels                 map[string]string
	PodAnnotations            map[string]string
	NodeSelector              map[string]string
	Tolerations               []corev1.Toleration
	RuntimeClassName          string
	HostNetwork               bool
	Ports                     []v1.ContainerPortSpec
	Env                       []corev1.EnvVar
	EnvFrom                   []corev1.EnvFromSource
	Autoscaling               *v1.AutoscalingSpec
}

func roleDeploymentName(svcName, roleName string, isPrimarySingle bool) string {
	if isPrimarySingle {
		return svcName
	}
	return svcName + "-" + roleName
}

func roleLeaderWorkerSetName(svcName, roleName string, isPrimarySingle bool) string {
	if isPrimarySingle {
		return leaderWorkerSetName(svcName)
	}
	return svcName + "-" + roleName + "-lws"
}

func roleServiceName(svcName, roleName string) string {
	return svcName + "-" + roleName
}

func effectiveQueueName(svc *v1.InferenceDeployment) string {
	if svc == nil || len(svc.Labels) == 0 {
		return ""
	}
	q := strings.TrimSpace(svc.Labels[v1.LabelQueueName])
	if q == "" || strings.EqualFold(q, "none") {
		return ""
	}
	return q
}

// BuildRolePlans normalizes svc.Spec.Roles into an ordered slice of RolePlans.
func BuildRolePlans(svc *v1.InferenceDeployment) []RolePlan {
	return BuildRolePlansWithState(svc, false)
}

// BuildRolePlansWithState normalizes svc.Spec.Roles into RolePlans without mutating svc.
func BuildRolePlansWithState(svc *v1.InferenceDeployment, effectiveStopped bool) []RolePlan {
	if svc == nil || len(svc.Spec.Roles) == 0 {
		return nil
	}
	stopped := effectiveStopped || svc.Spec.Suspend
	single := len(svc.Spec.Roles) == 1

	plans := make([]RolePlan, 0, len(svc.Spec.Roles))
	for i := range svc.Spec.Roles {
		plans = append(plans, buildSingleRolePlan(svc, svc.Spec.Roles[i], single, stopped))
	}
	return plans
}

func resolveRoleReplicaBounds(role v1.RoleSpec, as *v1.AutoscalingSpec, stopped bool) (minRep, desired, maxRep int32) {
	desired = int32(1)
	if role.Replicas != nil {
		desired = max(*role.Replicas, 1)
	}
	if as != nil && as.MinReplicas != nil {
		desired = max(*as.MinReplicas, 0)
	}
	minRep, maxRep = desired, desired
	if as != nil {
		minRep, maxRep = resolveScalingBounds(as)
		desired = min(max(desired, minRep), maxRep)
	}
	if stopped {
		desired = 0
	}
	return minRep, desired, maxRep
}

func buildSingleRolePlan(
	svc *v1.InferenceDeployment,
	role v1.RoleSpec,
	isPrimarySingle, stopped bool,
) RolePlan {
	servesTraffic := false
	if isPrimarySingle {
		servesTraffic = role.Ingress == nil || *role.Ingress
	} else if role.Ingress != nil {
		servesTraffic = *role.Ingress
	}

	groupSize := role.EffectiveGroupSize()
	workloadKind := WorkloadKindDeployment
	workloadName := roleDeploymentName(svc.Name, role.Name, isPrimarySingle)
	if groupSize >= 2 {
		workloadKind = WorkloadKindLeaderWorkerSet
		workloadName = roleLeaderWorkerSetName(svc.Name, role.Name, isPrimarySingle)
	}

	var res corev1.ResourceList
	if len(role.Resources) > 0 {
		res = make(corev1.ResourceList, len(role.Resources))
		for k, q := range role.Resources {
			res[k] = q.DeepCopy()
		}
	}

	minRep, desired, maxRep := resolveRoleReplicaBounds(role, role.Autoscaling, stopped)

	runtimeClassName := ""
	if role.RuntimeClassName != nil {
		runtimeClassName = strings.TrimSpace(*role.RuntimeClassName)
	}

	serviceName := svc.Name
	if !isPrimarySingle {
		serviceName = roleServiceName(svc.Name, role.Name)
	}

	var workerCopy *v1.WorkerExecSpec
	if role.Worker != nil {
		workerCopy = &v1.WorkerExecSpec{
			Command: slices.Clone(role.Worker.Command),
			Args:    slices.Clone(role.Worker.Args),
			Script:  role.Worker.Script,
		}
	}

	var tols []corev1.Toleration
	if len(role.Tolerations) > 0 {
		tols = make([]corev1.Toleration, len(role.Tolerations))
		for i := range role.Tolerations {
			role.Tolerations[i].DeepCopyInto(&tols[i])
		}
	}

	return RolePlan{
		Role:                      role.Name,
		IsPrimarySingle:           isPrimarySingle,
		ServesTraffic:             servesTraffic,
		GroupSize:                 groupSize,
		WorkloadKind:              workloadKind,
		WorkloadName:              workloadName,
		ServiceName:               serviceName,
		Image:                     strings.TrimSpace(role.Image),
		ImagePullPolicy:           role.ImagePullPolicy,
		Command:                   slices.Clone(role.Command),
		Args:                      slices.Clone(role.Args),
		Script:                    role.Script,
		Worker:                    workerCopy,
		WorkingDir:                strings.TrimSpace(role.WorkingDir),
		MinReplicas:               minRep,
		DesiredReplicas:           desired,
		MaxReplicas:               maxRep,
		PodsPerReplica:            groupSize,
		ResourceClaimTemplateName: strings.TrimSpace(role.ResourceClaimTemplateName),
		ShmRatio:                  strings.TrimSpace(role.ShmRatio),
		Resources:                 res,
		StartupProbe:              role.StartupProbe,
		ReadinessProbe:            role.ReadinessProbe,
		LivenessProbe:             role.LivenessProbe,
		PodLabels:                 maps.Clone(role.PodLabels),
		PodAnnotations:            maps.Clone(role.PodAnnotations),
		NodeSelector:              maps.Clone(role.NodeSelector),
		Tolerations:               tols,
		RuntimeClassName:          runtimeClassName,
		HostNetwork:               role.HostNetwork,
		Ports:                     slices.Clone(role.Ports),
		Env:                       slices.Clone(role.Env),
		EnvFrom:                   slices.Clone(role.EnvFrom),
		Autoscaling:               role.Autoscaling,
	}
}

// ComputeDesiredPodsFromPlans returns desired workload Pod count across all roles.
func ComputeDesiredPodsFromPlans(plans []RolePlan) int32 {
	var total int32
	for _, rp := range plans {
		total += rp.DesiredReplicas * rp.PodsPerReplica
	}
	return total
}
