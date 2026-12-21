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
	"time"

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

// LeaderWorkerSetGVK identifies LeaderWorkerSet v1 resources.
var LeaderWorkerSetGVK = schema.GroupVersionKind{
	Group:   "leaderworkerset.x-k8s.io",
	Version: "v1",
	Kind:    WorkloadKindLeaderWorkerSet,
}

// RolePlan is the normalized internal representation of one workload role within an
// InferenceDeployment. SingleNode/MultiNode normalize to a single "serving" RolePlan,
// while Disaggregated normalizes to "prefill", "decode", and optional "pd-router" RolePlans.
type RolePlan struct {
	Role              string
	IsEngineWorker    bool
	EffectiveTopology v1.TopologyMode
	WorkloadKind      string
	WorkloadName      string
	FlavorName        string
	MinReplicas       int32
	DesiredReplicas   int32
	MaxReplicas       int32
	PodsPerReplica    int32
	TP                int32
	PP                int32
	ForceRDMA         bool
	Resources         v1.WorkerResources
	RouterResources   *corev1.ResourceRequirements
	ExtraArgs         []string
	Env               []corev1.EnvVar
	Autoscaling       *v1.AutoscalingSpec
}

// RoleGroupSize returns the number of Pods in one MultiNode LeaderWorkerSet replica group.
func RoleGroupSize(tp, pp, accPerPod int32) int32 {
	tp = max(tp, 1)
	pp = max(pp, 1)
	groupSize := max(pp, 2)
	if accPerPod > 0 {
		neededNodes := (tp*pp + accPerPod - 1) / accPerPod
		if neededNodes > groupSize {
			groupSize = neededNodes
		}
	}
	return groupSize
}

// IsDisaggRoleMultiNode reports whether a Disaggregated prefill/decode role requires
// a multi-node LeaderWorkerSet because TP * PP exceeds its per-worker accelerator count.
func IsDisaggRoleMultiNode(pool *v1.InferDisaggRoleSpec) bool {
	if pool == nil {
		return false
	}
	tp := max(pool.TensorParallelSize, 1)
	pp := max(pool.PipelineParallelSize, 1)
	acc := ResolveAccelerator(pool.ResourcesPerWorker).Count
	return acc > 0 && tp*pp > acc
}

// RoleLeaderWorkerSetName returns the deterministic LeaderWorkerSet name for a role.
func RoleLeaderWorkerSetName(svcName, role string) string {
	switch role {
	case rolePrefill:
		return svcName + "-prefill-lws"
	case roleDecode:
		return svcName + "-decode-lws"
	default:
		return LeaderWorkerSetName(svcName)
	}
}

// RoleDeploymentName returns the deterministic Deployment name for a role.
func RoleDeploymentName(svcName, role string) string {
	switch role {
	case rolePrefill:
		return svcName + "-prefill"
	case roleDecode:
		return svcName + "-decode"
	case rolePDRouter:
		return PDRouterName(svcName)
	default:
		return svcName
	}
}

// RoleFlavorName returns the effective flavor name for role, preferring role-level
// flavorRef overrides over top-level spec.flavorRef.
func RoleFlavorName(svc *v1.InferenceDeployment, role string) string {
	if svc == nil {
		return ""
	}
	switch role {
	case rolePrefill:
		if p := svc.Spec.Topology.PrefillPool; p != nil && p.FlavorRef != nil {
			if n := strings.TrimSpace(p.FlavorRef.Name); n != "" {
				return n
			}
		}
	case roleDecode:
		if d := svc.Spec.Topology.DecodePool; d != nil && d.FlavorRef != nil {
			if n := strings.TrimSpace(d.FlavorRef.Name); n != "" {
				return n
			}
		}
	}
	if svc.Spec.FlavorRef != nil {
		return strings.TrimSpace(svc.Spec.FlavorRef.Name)
	}
	return ""
}

// BuildRolePlans normalizes svc's topology into an ordered slice of RolePlans.
func BuildRolePlans(svc *v1.InferenceDeployment) []RolePlan {
	if svc == nil {
		return nil
	}
	topo := EffectiveTopology(svc.Spec.Topology)
	stopped := svc.Spec.DesiredState == v1.DesiredStateStopped

	if topo != v1.TopologyDisaggregated {
		tp := max(svc.Spec.Topology.TensorParallelSize, 1)
		pp := max(svc.Spec.Topology.PipelineParallelSize, 1)
		res := svc.Spec.Topology.ResourcesPerWorker
		accCount := ResolveAccelerator(res).Count

		desired := max(svc.Spec.Topology.Replicas, 1)
		if svc.Spec.Autoscaling != nil && svc.Spec.Autoscaling.MinReplicas != nil {
			desired = max(*svc.Spec.Autoscaling.MinReplicas, 0)
		}
		minRep, maxRep := desired, desired
		if svc.Spec.Autoscaling != nil {
			minRep, maxRep = ResolveScalingBounds(svc.Spec.Autoscaling, time.Time{})
		}
		if stopped {
			desired = 0
		}

		rp := RolePlan{
			Role:              roleServing,
			IsEngineWorker:    true,
			EffectiveTopology: v1.TopologySingleNode,
			WorkloadKind:      WorkloadKindDeployment,
			WorkloadName:      RoleDeploymentName(svc.Name, roleServing),
			FlavorName:        RoleFlavorName(svc, roleServing),
			MinReplicas:       minRep,
			DesiredReplicas:   desired,
			MaxReplicas:       maxRep,
			PodsPerReplica:    1,
			TP:                tp,
			PP:                pp,
			ForceRDMA:         topo == v1.TopologyMultiNode,
			Resources:         res,
			Autoscaling:       svc.Spec.Autoscaling,
		}
		if topo == v1.TopologyMultiNode {
			rp.EffectiveTopology = v1.TopologyMultiNode
			rp.WorkloadKind = WorkloadKindLeaderWorkerSet
			rp.WorkloadName = RoleLeaderWorkerSetName(svc.Name, roleServing)
			rp.PodsPerReplica = RoleGroupSize(tp, pp, accCount)
		}
		return []RolePlan{rp}
	}

	var plans []RolePlan
	addDisaggPool := func(role string, pool *v1.InferDisaggRoleSpec) {
		if pool == nil {
			return
		}
		tp := max(pool.TensorParallelSize, 1)
		pp := max(pool.PipelineParallelSize, 1)
		res := pool.ResourcesPerWorker
		accCount := ResolveAccelerator(res).Count
		desired := max(pool.Replicas, 1)
		if pool.Autoscaling != nil && pool.Autoscaling.MinReplicas != nil {
			desired = max(*pool.Autoscaling.MinReplicas, 0)
		}
		minRep, maxRep := desired, desired
		if pool.Autoscaling != nil {
			minRep, maxRep = ResolveScalingBounds(pool.Autoscaling, time.Time{})
		}
		if stopped {
			desired = 0
		}
		rp := RolePlan{
			Role:              role,
			IsEngineWorker:    true,
			EffectiveTopology: v1.TopologySingleNode,
			WorkloadKind:      WorkloadKindDeployment,
			WorkloadName:      RoleDeploymentName(svc.Name, role),
			FlavorName:        RoleFlavorName(svc, role),
			MinReplicas:       minRep,
			DesiredReplicas:   desired,
			MaxReplicas:       maxRep,
			PodsPerReplica:    1,
			TP:                tp,
			PP:                pp,
			ForceRDMA:         true,
			Resources:         res,
			ExtraArgs:         slices.Clone(pool.ExtraArgs),
			Env:               slices.Clone(pool.Env),
			Autoscaling:       pool.Autoscaling,
		}
		if IsDisaggRoleMultiNode(pool) {
			rp.EffectiveTopology = v1.TopologyMultiNode
			rp.WorkloadKind = WorkloadKindLeaderWorkerSet
			rp.WorkloadName = RoleLeaderWorkerSetName(svc.Name, role)
			rp.PodsPerReplica = RoleGroupSize(tp, pp, accCount)
		}
		plans = append(plans, rp)
	}

	addDisaggPool(rolePrefill, svc.Spec.Topology.PrefillPool)
	addDisaggPool(roleDecode, svc.Spec.Topology.DecodePool)

	if IsDisaggregatedRouterEnabled(svc) {
		routerCfg := svc.Spec.Topology.DisaggregatedRouter
		desired := max(routerCfg.Replicas, 1)
		minRep, maxRep := desired, desired
		if stopped {
			desired = 0
		}
		var routerRes *corev1.ResourceRequirements
		if routerCfg.Resources != nil {
			routerRes = routerCfg.Resources.DeepCopy()
		}
		plans = append(plans, RolePlan{
			Role:              rolePDRouter,
			IsEngineWorker:    false,
			EffectiveTopology: v1.TopologySingleNode,
			WorkloadKind:      WorkloadKindDeployment,
			WorkloadName:      RoleDeploymentName(svc.Name, rolePDRouter),
			MinReplicas:       minRep,
			DesiredReplicas:   desired,
			MaxReplicas:       maxRep,
			PodsPerReplica:    1,
			RouterResources:   routerRes,
			ExtraArgs:         slices.Clone(routerCfg.ExtraArgs),
		})
	}
	return plans
}
