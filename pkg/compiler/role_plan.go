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
// It serves as the single source of truth for workload rendering, Gang minResources,
// KEDA targets, desired replica/pod counts, and CalculateResourceBill.
type RolePlan struct {
	Role              string
	IsEngineWorker    bool
	EffectiveTopology v1.TopologyMode
	WorkloadKind      string
	WorkloadName      string
	FlavorName        string
	FlavorRef         *v1.TypedObjectRef
	MinReplicas       int32
	DesiredReplicas   int32
	MaxReplicas       int32
	PodsPerReplica    int32
	TP                int32
	PP                int32
	ForceRDMA         bool
	Resources         v1.WorkerResources
	NodeSelector      map[string]string
	Tolerations       []corev1.Toleration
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

// RoleFlavorRef returns the effective flavor TypedObjectRef for role, preferring
// role-level flavorRef overrides over top-level spec.flavorRef.
func RoleFlavorRef(svc *v1.InferenceDeployment, role string) *v1.TypedObjectRef {
	if svc == nil {
		return nil
	}
	switch role {
	case rolePrefill:
		if p := svc.Spec.Topology.PrefillPool; p != nil && p.FlavorRef != nil && strings.TrimSpace(p.FlavorRef.Name) != "" {
			return p.FlavorRef
		}
	case roleDecode:
		if d := svc.Spec.Topology.DecodePool; d != nil && d.FlavorRef != nil && strings.TrimSpace(d.FlavorRef.Name) != "" {
			return d.FlavorRef
		}
	}
	if svc.Spec.FlavorRef != nil && strings.TrimSpace(svc.Spec.FlavorRef.Name) != "" {
		return svc.Spec.FlavorRef
	}
	return nil
}

// RoleFlavorName returns the effective flavor name for role.
func RoleFlavorName(svc *v1.InferenceDeployment, role string) string {
	if ref := RoleFlavorRef(svc, role); ref != nil {
		return strings.TrimSpace(ref.Name)
	}
	return ""
}

// EffectiveTopology resolves Auto topology to SingleNode or MultiNode using resolved
// accelerator count when flavors are supplied.
func EffectiveTopology(spec v1.InferTopologySpec) v1.TopologyMode {
	return effectiveTopologyWithResources(spec, spec.ResourcesPerWorker)
}

func effectiveTopologyWithResources(spec v1.InferTopologySpec, res v1.WorkerResources) v1.TopologyMode {
	if spec.Mode != "" && spec.Mode != v1.TopologyAuto {
		return spec.Mode
	}
	tp := max(spec.TensorParallelSize, 1)
	pp := max(spec.PipelineParallelSize, 1)
	accPerWorker := max(ResolveAccelerator(res).Count, 1)
	if tp*pp > accPerWorker {
		return v1.TopologyMultiNode
	}
	return v1.TopologySingleNode
}

// BuildRolePlans normalizes svc's topology into an ordered slice of RolePlans
// without external flavor expansion.
func BuildRolePlans(svc *v1.InferenceDeployment) []RolePlan {
	return BuildRolePlansWithFlavors(svc, nil, false)
}

// BuildRolePlansWithFlavors normalizes svc's topology into RolePlans while applying
// resolved flavors purely in memory (never mutating svc). Role-level flavorRef takes
// full precedence over top-level spec.flavorRef for both resources and node placement.
func BuildRolePlansWithFlavors(
	svc *v1.InferenceDeployment,
	flavors map[string]FlavorSpec,
	effectiveStopped bool,
) []RolePlan {
	if svc == nil {
		return nil
	}
	stopped := effectiveStopped || svc.Spec.DesiredState == v1.DesiredStateStopped

	lookupFlavor := func(ref *v1.TypedObjectRef) *FlavorSpec {
		if ref == nil || len(flavors) == 0 {
			return nil
		}
		if f, ok := flavors[strings.TrimSpace(ref.Name)]; ok {
			return &f
		}
		return nil
	}

	topRef := RoleFlavorRef(svc, roleServing)
	topFlavor := lookupFlavor(topRef)

	if svc.Spec.Topology.Mode != v1.TopologyDisaggregated {
		res := mergeWorkerResourcesWithFlavor(svc.Spec.Topology.ResourcesPerWorker, topFlavor)
		topo := effectiveTopologyWithResources(svc.Spec.Topology, res)
		tp := max(svc.Spec.Topology.TensorParallelSize, 1)
		pp := max(svc.Spec.Topology.PipelineParallelSize, 1)
		accCount := ResolveAccelerator(res).Count

		desired := max(svc.Spec.Topology.Replicas, 1)
		if svc.Spec.Autoscaling != nil && svc.Spec.Autoscaling.MinReplicas != nil {
			desired = max(*svc.Spec.Autoscaling.MinReplicas, 0)
		}
		minRep, maxRep := desired, desired
		if svc.Spec.Autoscaling != nil {
			minRep, maxRep = ResolveScalingBounds(svc.Spec.Autoscaling)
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
			FlavorRef:         topRef,
			MinReplicas:       minRep,
			DesiredReplicas:   desired,
			MaxReplicas:       maxRep,
			PodsPerReplica:    1,
			TP:                tp,
			PP:                pp,
			ForceRDMA:         topo == v1.TopologyMultiNode,
			Resources:         res,
			NodeSelector:      mergeRoleNodeSelector(svc.Spec.Scheduling.NodeSelector, topFlavor, res),
			Tolerations:       mergeRoleTolerations(svc.Spec.Scheduling.Tolerations, topFlavor),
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

	plans := make([]RolePlan, 0, 3)
	addDisaggPool := func(role string, pool *v1.InferDisaggRoleSpec) {
		if pool == nil {
			return
		}
		roleRef := RoleFlavorRef(svc, role)
		roleFlavor := lookupFlavor(roleRef)
		hasExplicitRoleFlavor := pool.FlavorRef != nil && strings.TrimSpace(pool.FlavorRef.Name) != ""

		var res v1.WorkerResources
		if hasExplicitRoleFlavor || isEmptyWorkerResources(pool.ResourcesPerWorker) {
			res = mergeWorkerResourcesWithFlavor(pool.ResourcesPerWorker, roleFlavor)
		} else {
			res = *pool.ResourcesPerWorker.DeepCopy()
			if roleFlavor != nil && roleFlavor.NetworkDevice != nil && res.NetworkDevice == nil {
				res.NetworkDevice = roleFlavor.NetworkDevice.DeepCopy()
			}
		}

		tp := max(pool.TensorParallelSize, 1)
		pp := max(pool.PipelineParallelSize, 1)
		accCount := ResolveAccelerator(res).Count
		desired := max(pool.Replicas, 1)
		if pool.Autoscaling != nil && pool.Autoscaling.MinReplicas != nil {
			desired = max(*pool.Autoscaling.MinReplicas, 0)
		}
		minRep, maxRep := desired, desired
		if pool.Autoscaling != nil {
			minRep, maxRep = ResolveScalingBounds(pool.Autoscaling)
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
			FlavorRef:         roleRef,
			MinReplicas:       minRep,
			DesiredReplicas:   desired,
			MaxReplicas:       maxRep,
			PodsPerReplica:    1,
			TP:                tp,
			PP:                pp,
			ForceRDMA:         true,
			Resources:         res,
			NodeSelector:      mergeRoleNodeSelector(svc.Spec.Scheduling.NodeSelector, roleFlavor, res),
			Tolerations:       mergeRoleTolerations(svc.Spec.Scheduling.Tolerations, roleFlavor),
			ExtraArgs:         slices.Clone(pool.ExtraArgs),
			Env:               slices.Clone(pool.Env),
			Autoscaling:       pool.Autoscaling,
		}
		if accCount > 0 && tp*pp > accCount {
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

func isEmptyWorkerResources(res v1.WorkerResources) bool {
	if res.Accelerator != nil || res.NetworkDevice != nil {
		return false
	}
	gpuDefault := res.GPUs == nil || *res.GPUs == 1
	cpuDefault := strings.TrimSpace(res.CPU) == "" || strings.TrimSpace(res.CPU) == "8"
	memDefault := strings.TrimSpace(res.Memory) == "" || strings.TrimSpace(res.Memory) == "32Gi"
	shmDefault := strings.TrimSpace(res.ShmRatio) == "" || strings.TrimSpace(res.ShmRatio) == "0.5"
	return gpuDefault && cpuDefault && memDefault && shmDefault
}

// ComputeDesiredReplicasFromPlans returns desired engine replicas (LWS groups or Deployment replicas).
func ComputeDesiredReplicasFromPlans(plans []RolePlan) int32 {
	var total int32
	for _, rp := range plans {
		if rp.IsEngineWorker {
			total += rp.DesiredReplicas
		}
	}
	return total
}

// ComputeDesiredPodsFromPlans returns desired engine worker Pod count across all roles.
func ComputeDesiredPodsFromPlans(plans []RolePlan) int32 {
	var total int32
	for _, rp := range plans {
		if rp.IsEngineWorker {
			total += rp.DesiredReplicas * rp.PodsPerReplica
		}
	}
	return total
}

// ComputeDesiredReplicas calculates desired engine replicas from svc.
func ComputeDesiredReplicas(svc *v1.InferenceDeployment) int32 {
	return ComputeDesiredReplicasFromPlans(BuildRolePlans(svc))
}

// ComputeDesiredPods calculates desired engine worker Pods from svc.
func ComputeDesiredPods(svc *v1.InferenceDeployment) int32 {
	return ComputeDesiredPodsFromPlans(BuildRolePlans(svc))
}

// LeaderWorkerGroupSize returns the Pods in one MultiNode group for top-level topology.
func LeaderWorkerGroupSize(svc *v1.InferenceDeployment) int32 {
	acc := ResolveAccelerator(svc.Spec.Topology.ResourcesPerWorker).Count
	return RoleGroupSize(svc.Spec.Topology.TensorParallelSize, svc.Spec.Topology.PipelineParallelSize, acc)
}
