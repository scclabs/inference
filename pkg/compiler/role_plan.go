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
	"math"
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

// RolePlan is the normalized internal representation of one role in spec.roles[].
// It serves as the single source of truth for workload rendering, Gang minResources,
// KEDA targets, desired replica/pod counts, Services, PDBs, and CalculateResourceBill.
type RolePlan struct {
	Role                      string
	Kind                      v1.RoleKind
	IsPrimarySingle           bool
	IsEngineWorker            bool
	ServesTraffic             bool
	EffectiveTopology         v1.TopologyMode
	WorkloadKind              string
	WorkloadName              string
	ServiceName               string
	FlavorName                string
	FlavorRef                 *v1.TypedObjectRef
	Image                     string
	Command                   []string
	Args                      []string
	Script                    string
	ExtraArgs                 []string
	WorkingDir                string
	MinReplicas               int32
	DesiredReplicas           int32
	MaxReplicas               int32
	PodsPerReplica            int32
	TP                        int32
	PP                        int32
	ExpertParallel            bool
	ForceRDMA                 bool
	RDMAExplicit              *bool
	RDMAMode                  string
	ResourceClaimTemplateName string
	ShmRatio                  string
	Resources                 corev1.ResourceList
	PodLabels                 map[string]string
	PodAnnotations            map[string]string
	FlavorEnvOverrides        map[string]string
	NodeSelector              map[string]string
	Tolerations               []corev1.Toleration
	RuntimeClassName          string
	Ports                     []v1.ContainerPortSpec
	Env                       []corev1.EnvVar
	EnvFrom                   []corev1.EnvFromSource
	Autoscaling               *v1.AutoscalingSpec
}

// RoleGroupSize returns the number of Pods in one MultiNode LeaderWorkerSet replica group.
func RoleGroupSize(tp, pp, accPerPod int32) int32 {
	tp64 := max(int64(tp), 1)
	pp64 := max(int64(pp), 1)
	groupSize := max(pp64, 2)
	if accPerPod > 0 {
		acc64 := int64(accPerPod)
		neededNodes := (tp64*pp64 + acc64 - 1) / acc64
		if neededNodes > groupSize {
			groupSize = neededNodes
		}
	}
	if groupSize > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(groupSize)
}

// IsPrimarySingleRole reports whether svc has a single Serving role that owns the primary workload name.
func IsPrimarySingleRole(svc *v1.InferenceDeployment, role v1.RoleSpec) bool {
	return svc != nil && len(svc.Spec.Roles) == 1 && role.EffectiveKind() == v1.RoleKindServing
}

// IsDisaggregatedDeployment reports whether svc declares any Prefill, Decode, or Router roles.
func IsDisaggregatedDeployment(svc *v1.InferenceDeployment) bool {
	if svc == nil {
		return false
	}
	for i := range svc.Spec.Roles {
		switch svc.Spec.Roles[i].EffectiveKind() {
		case v1.RoleKindPrefill, v1.RoleKindDecode, v1.RoleKindRouter:
			return true
		}
	}
	return false
}

// HasRouterRole reports whether svc defines at least one Router role.
func HasRouterRole(svc *v1.InferenceDeployment) bool {
	if svc == nil {
		return false
	}
	for i := range svc.Spec.Roles {
		if svc.Spec.Roles[i].EffectiveKind() == v1.RoleKindRouter {
			return true
		}
	}
	return false
}

// RoleDeploymentName returns the deterministic Deployment name for a role.
func RoleDeploymentName(svcName, roleName string, isPrimarySingle bool) string {
	if isPrimarySingle {
		return svcName
	}
	return svcName + "-" + roleName
}

// RoleLeaderWorkerSetName returns the deterministic LeaderWorkerSet name for a role.
func RoleLeaderWorkerSetName(svcName, roleName string, isPrimarySingle bool) string {
	if isPrimarySingle {
		return LeaderWorkerSetName(svcName)
	}
	return svcName + "-" + roleName + "-lws"
}

// RoleServiceName returns the deterministic internal ClusterIP Service name for a non-primary role.
func RoleServiceName(svcName, roleName string) string {
	return svcName + "-" + roleName
}

// RoleFlavorRef returns the effective flavor TypedObjectRef for a RoleSpec, preferring
// role-level flavorRef overrides over top-level spec.flavorRef.
func RoleFlavorRef(svc *v1.InferenceDeployment, role v1.RoleSpec) *v1.TypedObjectRef {
	if role.FlavorRef != nil && strings.TrimSpace(role.FlavorRef.Name) != "" {
		return role.FlavorRef
	}
	if svc != nil && svc.Spec.FlavorRef != nil && strings.TrimSpace(svc.Spec.FlavorRef.Name) != "" {
		return svc.Spec.FlavorRef
	}
	return nil
}

// RoleFlavorName returns the effective flavor name for a RoleSpec.
func RoleFlavorName(svc *v1.InferenceDeployment, role v1.RoleSpec) string {
	if ref := RoleFlavorRef(svc, role); ref != nil {
		return strings.TrimSpace(ref.Name)
	}
	return ""
}

// RoleFlavorNameByName looks up the effective flavor name by role name.
func RoleFlavorNameByName(svc *v1.InferenceDeployment, roleName string) string {
	if svc == nil {
		return ""
	}
	for i := range svc.Spec.Roles {
		if svc.Spec.Roles[i].Name == roleName {
			return RoleFlavorName(svc, svc.Spec.Roles[i])
		}
	}
	if svc.Spec.FlavorRef != nil {
		return strings.TrimSpace(svc.Spec.FlavorRef.Name)
	}
	return ""
}

// EffectiveTopology summarizes the deployment's aggregate TopologyMode from its RolePlans.
func EffectiveTopology(svc *v1.InferenceDeployment) v1.TopologyMode {
	return EffectiveTopologyFromPlans(svc, BuildRolePlans(svc))
}

// EffectiveTopologyFromPlans derives the aggregate TopologyMode from precomputed RolePlans.
func EffectiveTopologyFromPlans(svc *v1.InferenceDeployment, plans []RolePlan) v1.TopologyMode {
	if IsDisaggregatedDeployment(svc) {
		return v1.TopologyDisaggregated
	}
	for _, rp := range plans {
		if rp.EffectiveTopology == v1.TopologyMultiNode {
			return v1.TopologyMultiNode
		}
	}
	return v1.TopologySingleNode
}

// EffectiveQueueName reads the standard Kueue queue label from metadata.labels,
// returning empty string when unset or explicitly opted out with "none".
func EffectiveQueueName(svc *v1.InferenceDeployment) string {
	if svc == nil || len(svc.Labels) == 0 {
		return ""
	}
	q := strings.TrimSpace(svc.Labels[v1.LabelQueueName])
	if q == "" || strings.EqualFold(q, "none") {
		return ""
	}
	return q
}

// BuildRolePlans normalizes svc.Spec.Roles into an ordered slice of RolePlans
// without external flavor expansion.
func BuildRolePlans(svc *v1.InferenceDeployment) []RolePlan {
	return BuildRolePlansWithFlavors(svc, nil, false)
}

// BuildRolePlansWithFlavors normalizes svc.Spec.Roles into RolePlans while applying
// resolved flavors purely in memory (never mutating svc).
func BuildRolePlansWithFlavors(
	svc *v1.InferenceDeployment,
	flavors map[string]FlavorSpec,
	effectiveStopped bool,
) []RolePlan {
	if svc == nil || len(svc.Spec.Roles) == 0 {
		return nil
	}
	stopped := effectiveStopped || svc.Spec.Suspend
	hasRouter := HasRouterRole(svc)
	disagg := IsDisaggregatedDeployment(svc)

	plans := make([]RolePlan, 0, len(svc.Spec.Roles))
	for i := range svc.Spec.Roles {
		plans = append(plans, buildSingleRolePlan(
			svc, svc.Spec.Roles[i], flavors, stopped, hasRouter, disagg,
		))
	}
	return plans
}

func lookupFlavorSpec(flavors map[string]FlavorSpec, ref *v1.TypedObjectRef) *FlavorSpec {
	if ref == nil || len(flavors) == 0 {
		return nil
	}
	if f, ok := flavors[strings.TrimSpace(ref.Name)]; ok {
		return &f
	}
	return nil
}

func resolveRoleReplicaBounds(role v1.RoleSpec, as *v1.AutoscalingSpec, stopped bool) (minRep, desired, maxRep int32) {
	desired = max(role.Replicas, 1)
	if as != nil && as.MinReplicas != nil {
		desired = max(*as.MinReplicas, 0)
	}
	minRep, maxRep = desired, desired
	if as != nil {
		minRep, maxRep = ResolveScalingBounds(as)
		desired = min(max(desired, minRep), maxRep)
	}
	if stopped {
		desired = 0
	}
	return minRep, desired, maxRep
}

func resolveRoleTopologyAndName(
	svcName string,
	role v1.RoleSpec,
	isPrimary, isEngine bool,
	tp, pp, accCount int32,
	explicitGroupSize *int32,
) (v1.TopologyMode, string, string, int32) {
	if !isEngine || !shouldUseLeaderWorkerSet(role.WorkloadMode, tp, pp, accCount) {
		return v1.TopologySingleNode, WorkloadKindDeployment, RoleDeploymentName(svcName, role.Name, isPrimary), 1
	}
	podsPerReplica := RoleGroupSize(tp, pp, accCount)
	if explicitGroupSize != nil && *explicitGroupSize >= 2 {
		podsPerReplica = *explicitGroupSize
	}
	return v1.TopologyMultiNode, WorkloadKindLeaderWorkerSet,
		RoleLeaderWorkerSetName(svcName, role.Name, isPrimary), podsPerReplica
}

func firstNonEmptyTrimmed(values ...string) string {
	for _, v := range values {
		if t := strings.TrimSpace(v); t != "" {
			return t
		}
	}
	return ""
}

func buildSingleRolePlan(
	svc *v1.InferenceDeployment,
	role v1.RoleSpec,
	flavors map[string]FlavorSpec,
	stopped, hasRouter, disagg bool,
) RolePlan {
	kind := role.EffectiveKind()
	isPrimary := IsPrimarySingleRole(svc, role)
	isEngine := kind != v1.RoleKindRouter
	servesTraffic := roleKindServesTraffic(kind, hasRouter)

	var roleRef *v1.TypedObjectRef
	var roleFlavor *FlavorSpec
	var res corev1.ResourceList
	if isEngine {
		roleRef = RoleFlavorRef(svc, role)
		roleFlavor = lookupFlavorSpec(flavors, roleRef)
		res = mergeRoleResourcesWithFlavor(svc.Spec.Resources, role.Resources, roleFlavor)
	} else if len(role.Resources) > 0 {
		res = make(corev1.ResourceList, len(role.Resources))
		for k, q := range role.Resources {
			res[k] = q.DeepCopy()
		}
	}

	tp, pp := int32(1), int32(1)
	expertParallel := false
	var explicitGroupSize *int32
	if role.Parallelism != nil {
		tp = max(role.Parallelism.TP, 1)
		pp = max(role.Parallelism.PP, 1)
		expertParallel = role.Parallelism.ExpertParallel
		explicitGroupSize = role.Parallelism.GroupSize
	}

	_, accCount := PrimaryAccelerator(res)
	effTopo, workloadKind, workloadName, podsPerReplica := resolveRoleTopologyAndName(
		svc.Name, role, isPrimary, isEngine, tp, pp, accCount, explicitGroupSize,
	)

	as := role.Autoscaling
	if as == nil && isPrimary {
		as = svc.Spec.Autoscaling
	}
	minRep, desired, maxRep := resolveRoleReplicaBounds(role, as, stopped)

	var flavorClaimTpl, flavorShmRatio, flavorRDMAMode, flavorRuntimeClass string
	var flavorEnvOverrides map[string]string
	podLabels := mergeStringMaps(svc.Spec.PodLabels, role.PodLabels)
	podAnnotations := mergeStringMaps(svc.Spec.PodAnnotations, role.PodAnnotations)
	if roleFlavor != nil {
		flavorClaimTpl = roleFlavor.ResourceClaimTemplateName
		flavorShmRatio = roleFlavor.ShmRatio
		flavorRDMAMode = roleFlavor.RDMAMode
		flavorRuntimeClass = roleFlavor.RuntimeClassName
		// Cluster flavor annotations (e.g. Multus CNI) take precedence over user annotations.
		podAnnotations = mergeStringMaps(podAnnotations, roleFlavor.PodAnnotations)
		flavorEnvOverrides = maps.Clone(roleFlavor.EnvOverrides)
	}
	specRuntimeClass := ""
	if svc.Spec.Scheduling.RuntimeClassName != nil {
		specRuntimeClass = strings.TrimSpace(*svc.Spec.Scheduling.RuntimeClassName)
	}
	runtimeClassName := firstNonEmptyTrimmed(specRuntimeClass, flavorRuntimeClass)

	rdmaExplicit := role.RDMA
	if rdmaExplicit == nil {
		rdmaExplicit = svc.Spec.RDMA
	}

	var ports []v1.ContainerPortSpec
	if isEngine {
		ports = mergeRolePorts(svc.Spec.Ports, role.Ports)
	} else {
		ports = slices.Clone(role.Ports)
	}

	serviceName := svc.Name
	if !isPrimary {
		serviceName = RoleServiceName(svc.Name, role.Name)
	}

	return RolePlan{
		Role:              role.Name,
		Kind:              kind,
		IsPrimarySingle:   isPrimary,
		IsEngineWorker:    isEngine,
		ServesTraffic:     servesTraffic,
		EffectiveTopology: effTopo,
		WorkloadKind:      workloadKind,
		WorkloadName:      workloadName,
		ServiceName:       serviceName,
		FlavorName:        RoleFlavorName(svc, role),
		FlavorRef:         roleRef,
		Image:             firstNonEmptyTrimmed(role.Image, svc.Spec.Engine.Image),
		Command:           slices.Clone(role.Command),
		Args:              slices.Clone(role.Args),
		Script:            role.Script,
		ExtraArgs:         slices.Clone(role.ExtraArgs),
		WorkingDir:        strings.TrimSpace(role.WorkingDir),
		MinReplicas:       minRep,
		DesiredReplicas:   desired,
		MaxReplicas:       maxRep,
		PodsPerReplica:    podsPerReplica,
		TP:                tp,
		PP:                pp,
		ExpertParallel:    expertParallel,
		ForceRDMA:         isEngine && (effTopo == v1.TopologyMultiNode || disagg),
		RDMAExplicit:      rdmaExplicit,
		RDMAMode:          firstNonEmptyTrimmed(flavorRDMAMode, role.RDMAMode, svc.Spec.RDMAMode),
		ResourceClaimTemplateName: firstNonEmptyTrimmed(
			flavorClaimTpl, role.ResourceClaimTemplateName, svc.Spec.ResourceClaimTemplateName,
		),
		ShmRatio:           firstNonEmptyTrimmed(flavorShmRatio, role.ShmRatio, svc.Spec.ShmRatio),
		Resources:          res,
		PodLabels:          podLabels,
		PodAnnotations:     podAnnotations,
		FlavorEnvOverrides: flavorEnvOverrides,
		NodeSelector:       mergeRoleNodeSelector(svc.Spec.Scheduling.NodeSelector, role.NodeSelector, roleFlavor),
		Tolerations:        mergeRoleTolerations(svc.Spec.Scheduling.Tolerations, role.Tolerations, roleFlavor),
		RuntimeClassName:   runtimeClassName,
		Ports:              ports,
		Env:                slices.Clone(role.Env),
		EnvFrom:            slices.Clone(role.EnvFrom),
		Autoscaling:        as,
	}
}

func roleKindServesTraffic(kind v1.RoleKind, hasRouter bool) bool {
	switch kind {
	case v1.RoleKindServing, v1.RoleKindRouter:
		return true
	case v1.RoleKindDecode:
		return !hasRouter
	default:
		return false
	}
}

func shouldUseLeaderWorkerSet(mode v1.RoleWorkloadMode, tp, pp, accCount int32) bool {
	switch mode {
	case v1.RoleWorkloadMultiNode:
		return true
	case v1.RoleWorkloadSingleNode:
		return false
	default:
		if accCount > 0 {
			return int64(tp)*int64(pp) > int64(accCount)
		}
		return pp > 1
	}
}

func mergeRolePorts(specPorts, rolePorts []v1.ContainerPortSpec) []v1.ContainerPortSpec {
	if len(specPorts) == 0 {
		return slices.Clone(rolePorts)
	}
	if len(rolePorts) == 0 {
		return slices.Clone(specPorts)
	}
	out := make([]v1.ContainerPortSpec, 0, len(specPorts)+len(rolePorts))
	byName := make(map[string]int, len(specPorts)+len(rolePorts))
	for _, p := range specPorts {
		byName[p.Name] = len(out)
		out = append(out, p)
	}
	for _, p := range rolePorts {
		if idx, exists := byName[p.Name]; exists {
			out[idx] = p
		} else {
			byName[p.Name] = len(out)
			out = append(out, p)
		}
	}
	return out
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

// LeaderWorkerGroupSize returns the Pods in one MultiNode group for the first role.
func LeaderWorkerGroupSize(svc *v1.InferenceDeployment) int32 {
	plans := BuildRolePlans(svc)
	for _, rp := range plans {
		if rp.WorkloadKind == WorkloadKindLeaderWorkerSet {
			return rp.PodsPerReplica
		}
	}
	if len(svc.Spec.Roles) > 0 {
		r := svc.Spec.Roles[0]
		tp, pp := int32(1), int32(1)
		if r.Parallelism != nil {
			tp = max(r.Parallelism.TP, 1)
			pp = max(r.Parallelism.PP, 1)
			if r.Parallelism.GroupSize != nil && *r.Parallelism.GroupSize >= 2 {
				return *r.Parallelism.GroupSize
			}
		}
		_, acc := PrimaryAccelerator(mergeRoleResourcesWithFlavor(svc.Spec.Resources, r.Resources, nil))
		return RoleGroupSize(tp, pp, acc)
	}
	return 2
}
