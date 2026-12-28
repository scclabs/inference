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
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const (
	// GangProviderAuto prefers Volcano when installed, then scheduler-plugins.
	GangProviderAuto = "auto"
	// GangProviderVolcano targets scheduling.volcano.sh/v1beta1 PodGroups.
	GangProviderVolcano = "volcano"
	// GangProviderSchedulerPlugins targets scheduling.x-k8s.io/v1alpha1 PodGroups.
	GangProviderSchedulerPlugins = "scheduler-plugins"

	// VolcanoSchedulerName is the standard Volcano scheduler name stamped on gang Pods.
	VolcanoSchedulerName = "volcano"
	// VolcanoGroupAnnotation binds Pods to a Volcano PodGroup.
	VolcanoGroupAnnotation = "scheduling.k8s.io/group-name"
	// SchedulerPluginsGroupLabel binds Pods to a scheduler-plugins PodGroup.
	SchedulerPluginsGroupLabel = "pod-group.scheduling.sigs.k8s.io"
)

var (
	// VolcanoPodGroupGVK identifies Volcano PodGroup resources.
	VolcanoPodGroupGVK = schema.GroupVersionKind{
		Group: "scheduling.volcano.sh", Version: "v1beta1", Kind: "PodGroup",
	}
	// SchedulerPluginsPodGroupGVK identifies Kubernetes scheduler-plugins PodGroup resources.
	SchedulerPluginsPodGroupGVK = schema.GroupVersionKind{
		Group: "scheduling.x-k8s.io", Version: apiVersionV1Alpha1, Kind: "PodGroup",
	}
)

// PodGroupName returns the deterministic gang PodGroup name for svc.
func PodGroupName(svcName string) string {
	return svcName + "-pg"
}

// IsGangSchedulingEnabled reports whether svc requests gang co-scheduling while running.
func IsGangSchedulingEnabled(svc *v1.InferenceDeployment) bool {
	return svc != nil && !svc.Spec.Suspend && svc.Spec.GangScheduling != nil
}

// EffectiveGangProvider resolves the provider requested by spec.gangScheduling.
func EffectiveGangProvider(svc *v1.InferenceDeployment, detectedProvider string) string {
	if svc == nil || svc.Spec.GangScheduling == nil {
		return ""
	}
	p := strings.ToLower(strings.TrimSpace(svc.Spec.GangScheduling.Provider))
	if p == GangProviderVolcano || p == GangProviderSchedulerPlugins {
		return p
	}
	if detectedProvider == GangProviderVolcano || detectedProvider == GangProviderSchedulerPlugins {
		return detectedProvider
	}
	return GangProviderVolcano
}

// EffectiveGangMinMemberFromPlans calculates the minimum co-scheduled Pod count
// across all roles using minReplicas (when autoscaled) or static replicas.
func EffectiveGangMinMemberFromPlans(svc *v1.InferenceDeployment, plans []RolePlan) int32 {
	if gs := svc.Spec.GangScheduling; gs != nil && gs.MinMember > 0 {
		return gs.MinMember
	}
	var total int32
	for _, rp := range plans {
		baseRep := max(rp.MinReplicas, 1)
		total += baseRep * max(rp.PodsPerReplica, 1)
	}
	return max(total, 1)
}

func effectiveGangMinResourcesFromPlans(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	opts RenderOptions,
) corev1.ResourceList {
	if gs := svc.Spec.GangScheduling; gs != nil && len(gs.MinResources) > 0 {
		out := make(corev1.ResourceList, len(gs.MinResources))
		for k, q := range gs.MinResources {
			out[k] = q.DeepCopy()
		}
		return out
	}
	out := corev1.ResourceList{}
	if len(plans) == 0 {
		return out
	}
	var totalMilliCPU int64
	var totalMemBytes int64
	explicitMin := int32(0)
	if gs := svc.Spec.GangScheduling; gs != nil && gs.MinMember > 0 {
		explicitMin = gs.MinMember
	}

	if explicitMin > 0 && len(plans) == 1 {
		accumulateSingleRoleExplicitMembers(svc, out, plans[0], int64(explicitMin), opts, &totalMilliCPU, &totalMemBytes)
	} else {
		for _, rp := range plans {
			accumulateRolePlanResources(svc, out, rp, opts, &totalMilliCPU, &totalMemBytes)
		}
	}
	if totalMilliCPU > 0 || !opts.OmitDefaultResources {
		out[corev1.ResourceCPU] = *resource.NewMilliQuantity(totalMilliCPU, resource.DecimalSI)
	}
	if totalMemBytes > 0 || !opts.OmitDefaultResources {
		out[corev1.ResourceMemory] = *resource.NewQuantity(totalMemBytes, resource.BinarySI)
	}
	return out
}

func accumulateSingleRoleExplicitMembers(
	svc *v1.InferenceDeployment,
	out corev1.ResourceList,
	rp RolePlan,
	explicitMembers int64,
	opts RenderOptions,
	totalMilliCPU, totalMemBytes *int64,
) {
	if rp.WorkloadKind == WorkloadKindLeaderWorkerSet && rp.PodsPerReplica >= 2 {
		groupSz := int64(rp.PodsPerReplica)
		leaders := min(max((explicitMembers+groupSz-1)/groupSz, 1), explicitMembers)
		workers := max(explicitMembers-leaders, 0)
		accumulateTemplateMembers(svc, out, rp, MultiNodeRoleLeader, leaders, opts, totalMilliCPU, totalMemBytes)
		if workers > 0 {
			accumulateTemplateMembers(svc, out, rp, MultiNodeRoleWorker, workers, opts, totalMilliCPU, totalMemBytes)
		}
		return
	}
	accumulateTemplateMembers(svc, out, rp, "", explicitMembers, opts, totalMilliCPU, totalMemBytes)
}

func accumulateRolePlanResources(
	svc *v1.InferenceDeployment,
	out corev1.ResourceList,
	rp RolePlan,
	opts RenderOptions,
	totalMilliCPU, totalMemBytes *int64,
) {
	baseRep := int64(max(rp.MinReplicas, 1))
	if rp.WorkloadKind == WorkloadKindLeaderWorkerSet && rp.PodsPerReplica >= 2 {
		workers := baseRep * int64(rp.PodsPerReplica-1)
		accumulateTemplateMembers(svc, out, rp, MultiNodeRoleLeader, baseRep, opts, totalMilliCPU, totalMemBytes)
		accumulateTemplateMembers(svc, out, rp, MultiNodeRoleWorker, workers, opts, totalMilliCPU, totalMemBytes)
		return
	}
	members := baseRep * int64(max(rp.PodsPerReplica, 1))
	accumulateTemplateMembers(svc, out, rp, "", members, opts, totalMilliCPU, totalMemBytes)
}

func accumulateTemplateMembers(
	svc *v1.InferenceDeployment,
	out corev1.ResourceList,
	rp RolePlan,
	mn MultiNodeRole,
	members int64,
	opts RenderOptions,
	totalMilliCPU, totalMemBytes *int64,
) {
	if members <= 0 {
		return
	}
	rb := roleEffectivePodResourcesWithOptions(svc, rp, mn, opts)
	*totalMilliCPU += rb.CPUPerPod.MilliValue() * members
	*totalMemBytes += rb.MemoryPerPod.Value() * members
	for devName, perPod := range rb.DeviceRequests {
		if perPod <= 0 {
			continue
		}
		prev := out[devName]
		prev.Add(*resource.NewQuantity(perPod*members, resource.DecimalSI))
		out[devName] = prev
	}
}

func validateGangScheduling(svc *v1.InferenceDeployment) error {
	gs := svc.Spec.GangScheduling
	if gs == nil {
		return nil
	}
	switch strings.ToLower(strings.TrimSpace(gs.Provider)) {
	case "", GangProviderAuto, GangProviderVolcano, GangProviderSchedulerPlugins:
	default:
		return fmt.Errorf("spec.gangScheduling.provider %q must be auto, volcano, or scheduler-plugins", gs.Provider)
	}
	if gs.MinMember < 0 {
		return fmt.Errorf("spec.gangScheduling.minMember must be non-negative")
	}
	if strings.ContainsAny(gs.Queue, "\x00\r\n \t") {
		return fmt.Errorf("spec.gangScheduling.queue %q is invalid", gs.Queue)
	}
	if strings.ContainsAny(gs.SchedulerName, "\x00\r\n \t") {
		return fmt.Errorf("spec.gangScheduling.schedulerName %q is invalid", gs.SchedulerName)
	}
	if err := validateResourceList("spec.gangScheduling.minResources", gs.MinResources, false); err != nil {
		return err
	}
	for i := range svc.Spec.Roles {
		as := svc.Spec.Roles[i].Autoscaling
		if as != nil && as.MinReplicas != nil && *as.MinReplicas == 0 {
			return fmt.Errorf("spec.gangScheduling cannot be combined with spec.roles[%d].autoscaling.minReplicas=0", i)
		}
	}
	return nil
}

func renderPodGroupFromPlans(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	rev string,
	opts RenderOptions,
	effectiveStopped bool,
) *unstructured.Unstructured {
	if effectiveStopped || !IsGangSchedulingEnabled(svc) {
		return nil
	}
	provider := EffectiveGangProvider(svc, opts.GangProvider)
	minMember := int64(EffectiveGangMinMemberFromPlans(svc, plans))
	minRes := resourceListToMap(effectiveGangMinResourcesFromPlans(svc, plans, opts))
	primaryRole := primaryRoleLabel(svc)
	labels := workloadLabelsWithOptions(svc, primaryRole, rev, opts)

	switch provider {
	case GangProviderSchedulerPlugins:
		specMap := map[string]any{
			"minMember":    minMember,
			"minResources": minRes,
		}
		return newNamespacedUnstructured(
			SchedulerPluginsPodGroupGVK.GroupVersion().String(),
			SchedulerPluginsPodGroupGVK.Kind,
			PodGroupName(svc.Name),
			svc.Namespace,
			labels,
			specMap,
		)
	default:
		queue := strings.TrimSpace(svc.Spec.GangScheduling.Queue)
		if queue == "" {
			queue = "default"
		}
		specMap := map[string]any{
			"minMember":    minMember,
			"queue":        queue,
			"minResources": minRes,
		}
		if svc.Spec.PriorityClassName != "" {
			specMap["priorityClassName"] = svc.Spec.PriorityClassName
		}
		return newNamespacedUnstructured(
			VolcanoPodGroupGVK.GroupVersion().String(),
			VolcanoPodGroupGVK.Kind,
			PodGroupName(svc.Name),
			svc.Namespace,
			labels,
			specMap,
		)
	}
}

func applyGangSchedulingToPodTemplate(
	svc *v1.InferenceDeployment,
	detectedProvider string,
	tmpl *corev1.PodTemplateSpec,
) {
	if !IsGangSchedulingEnabled(svc) || tmpl == nil || detectedProvider == "" {
		return
	}
	provider := EffectiveGangProvider(svc, detectedProvider)
	pgName := PodGroupName(svc.Name)
	explicitSched := strings.TrimSpace(svc.Spec.GangScheduling.SchedulerName)
	switch provider {
	case GangProviderSchedulerPlugins:
		if explicitSched != "" && tmpl.Spec.SchedulerName == "" {
			tmpl.Spec.SchedulerName = explicitSched
		}
		if tmpl.Labels == nil {
			tmpl.Labels = map[string]string{}
		}
		tmpl.Labels[SchedulerPluginsGroupLabel] = pgName
	default:
		if tmpl.Spec.SchedulerName == "" {
			if explicitSched != "" {
				tmpl.Spec.SchedulerName = explicitSched
			} else {
				tmpl.Spec.SchedulerName = VolcanoSchedulerName
			}
		}
		if tmpl.Annotations == nil {
			tmpl.Annotations = map[string]string{}
		}
		tmpl.Annotations[VolcanoGroupAnnotation] = pgName
	}
}

func resourceListToMap(list corev1.ResourceList) map[string]any {
	out := make(map[string]any, len(list))
	for k, v := range list {
		out[string(k)] = v.String()
	}
	return out
}
