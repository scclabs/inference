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
	return !svc.Spec.Suspend &&
		svc.Spec.Scheduling.GangScheduling != nil &&
		svc.Spec.Scheduling.GangScheduling.Enabled
}

// EffectiveGangProvider resolves the provider requested by spec.scheduling.gangScheduling.
// When spec specifies "auto" or empty, detectedProvider (discovered from cluster RESTMapper)
// is used, falling back to Volcano.
func EffectiveGangProvider(svc *v1.InferenceDeployment, detectedProvider string) string {
	if svc.Spec.Scheduling.GangScheduling == nil {
		return ""
	}
	p := strings.ToLower(strings.TrimSpace(svc.Spec.Scheduling.GangScheduling.Provider))
	if p == GangProviderVolcano || p == GangProviderSchedulerPlugins {
		return p
	}
	if detectedProvider == GangProviderVolcano || detectedProvider == GangProviderSchedulerPlugins {
		return detectedProvider
	}
	return GangProviderVolcano
}

// EffectiveGangMinMemberFromPlans calculates the minimum co-scheduled Pod count
// directly from normalized RolePlans so multi-replica LWS and heterogeneous P/D
// pools never deadlock on partial groups.
func EffectiveGangMinMemberFromPlans(svc *v1.InferenceDeployment, plans []RolePlan) int32 {
	if gs := svc.Spec.Scheduling.GangScheduling; gs != nil && gs.MinMember > 0 {
		return gs.MinMember
	}
	var total int32
	for _, rp := range plans {
		if !rp.IsEngineWorker {
			continue
		}
		total += max(rp.DesiredReplicas, 1) * max(rp.PodsPerReplica, 1)
	}
	return max(total, 1)
}

// EffectiveGangMinMember calculates the minimum co-scheduled Pod count for a PodGroup.
func EffectiveGangMinMember(svc *v1.InferenceDeployment) int32 {
	return EffectiveGangMinMemberFromPlans(svc, BuildRolePlans(svc))
}

// EffectiveGangMinResourcesFromPlans computes the aggregate resource request for the
// PodGroup directly from the same RolePlans used by CalculateResourceBill, ensuring
// 100% parity between quota preflight and scheduler reservation (including MultiNode RDMA).
func EffectiveGangMinResourcesFromPlans(svc *v1.InferenceDeployment, plans []RolePlan) corev1.ResourceList {
	if gs := svc.Spec.Scheduling.GangScheduling; gs != nil && len(gs.MinResources) > 0 {
		out := make(corev1.ResourceList, len(gs.MinResources))
		for k, q := range gs.MinResources {
			out[k] = q.DeepCopy()
		}
		return out
	}
	out := corev1.ResourceList{}
	var totalMilliCPU int64
	var totalMemBytes int64
	explicitMin := int32(0)
	if gs := svc.Spec.Scheduling.GangScheduling; gs != nil && gs.MinMember > 0 {
		explicitMin = gs.MinMember
	}

	var enginePlans []RolePlan
	for _, rp := range plans {
		if rp.IsEngineWorker {
			enginePlans = append(enginePlans, rp)
		}
	}
	if len(enginePlans) == 0 {
		return out
	}

	if explicitMin > 0 && len(enginePlans) == 1 {
		rp := enginePlans[0]
		members := int64(explicitMin)
		accumulateRoleResources(svc, out, rp, members, &totalMilliCPU, &totalMemBytes)
	} else {
		for _, rp := range enginePlans {
			members := int64(max(rp.DesiredReplicas, 1)) * int64(max(rp.PodsPerReplica, 1))
			accumulateRoleResources(svc, out, rp, members, &totalMilliCPU, &totalMemBytes)
		}
	}
	out[corev1.ResourceCPU] = *resource.NewMilliQuantity(totalMilliCPU, resource.DecimalSI)
	out[corev1.ResourceMemory] = *resource.NewQuantity(totalMemBytes, resource.BinarySI)
	return out
}

func accumulateRoleResources(
	svc *v1.InferenceDeployment,
	out corev1.ResourceList,
	rp RolePlan,
	members int64,
	totalMilliCPU, totalMemBytes *int64,
) {
	rb := buildRoleResourceBillForService(svc, rp)
	*totalMilliCPU += rb.CPUPerPod.MilliValue() * members
	*totalMemBytes += rb.MemoryPerPod.Value() * members
	if rb.AcceleratorsPerPod > 0 && rb.AcceleratorName != "" {
		prev := out[rb.AcceleratorName]
		prev.Add(*resource.NewQuantity(int64(rb.AcceleratorsPerPod)*members, resource.DecimalSI))
		out[rb.AcceleratorName] = prev
	}
	if rb.NetworkDevicesPerPod > 0 && rb.NetworkDeviceName != "" {
		prev := out[rb.NetworkDeviceName]
		prev.Add(*resource.NewQuantity(int64(rb.NetworkDevicesPerPod)*members, resource.DecimalSI))
		out[rb.NetworkDeviceName] = prev
	}
}

// EffectiveGangMinResources returns the aggregate resource request for the PodGroup.
func EffectiveGangMinResources(svc *v1.InferenceDeployment) corev1.ResourceList {
	return EffectiveGangMinResourcesFromPlans(svc, BuildRolePlans(svc))
}

// ValidateGangScheduling validates spec.scheduling.gangScheduling fields.
func ValidateGangScheduling(gs *v1.InferGangSchedulingSpec) error {
	if gs == nil {
		return nil
	}
	switch strings.ToLower(strings.TrimSpace(gs.Provider)) {
	case "", GangProviderAuto, GangProviderVolcano, GangProviderSchedulerPlugins:
	default:
		return fmt.Errorf(
			"spec.scheduling.gangScheduling.provider %q must be auto, volcano, or scheduler-plugins", gs.Provider,
		)
	}
	if gs.MinMember < 0 {
		return fmt.Errorf("spec.scheduling.gangScheduling.minMember must be non-negative")
	}
	if strings.ContainsAny(gs.SchedulerName, "\x00\r\n \t") {
		return fmt.Errorf("spec.scheduling.gangScheduling.schedulerName %q is invalid", gs.SchedulerName)
	}
	return nil
}

func renderPodGroupFromPlans(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	detectedProvider string,
	effectiveStopped bool,
) *unstructured.Unstructured {
	if effectiveStopped || !IsGangSchedulingEnabled(svc) {
		return nil
	}
	provider := EffectiveGangProvider(svc, detectedProvider)
	minMember := int64(EffectiveGangMinMemberFromPlans(svc, plans))
	minRes := resourceListToMap(EffectiveGangMinResourcesFromPlans(svc, plans))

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
			WorkloadLabels(svc, roleServing),
			specMap,
		)
	default:
		queue := strings.TrimSpace(svc.Spec.Scheduling.GangScheduling.Queue)
		if queue == "" {
			queue = EffectiveQueueName(svc)
		}
		if queue == "" {
			queue = "default"
		}
		specMap := map[string]any{
			"minMember":    minMember,
			"queue":        queue,
			"minResources": minRes,
		}
		if svc.Spec.Scheduling.PriorityClassName != "" {
			specMap["priorityClassName"] = svc.Spec.Scheduling.PriorityClassName
		}
		return newNamespacedUnstructured(
			VolcanoPodGroupGVK.GroupVersion().String(),
			VolcanoPodGroupGVK.Kind,
			PodGroupName(svc.Name),
			svc.Namespace,
			WorkloadLabels(svc, roleServing),
			specMap,
		)
	}
}

// applyGangSchedulingToPodTemplate attaches schedulerName and group annotations/labels
// required by Volcano or scheduler-plugins PodGroups when detectedProvider is non-empty.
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
	explicitSched := strings.TrimSpace(svc.Spec.Scheduling.GangScheduling.SchedulerName)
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
