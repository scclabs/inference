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
	return svc.Spec.DesiredState != v1.DesiredStateStopped &&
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

// EffectiveGangMinMember calculates the minimum co-scheduled Pod count for a PodGroup.
func EffectiveGangMinMember(svc *v1.InferenceDeployment) int32 {
	if gs := svc.Spec.Scheduling.GangScheduling; gs != nil && gs.MinMember > 0 {
		return gs.MinMember
	}
	switch EffectiveTopology(svc.Spec.Topology) {
	case v1.TopologyMultiNode:
		return LeaderWorkerGroupSize(svc)
	case v1.TopologyDisaggregated:
		return max(ComputeDesiredPods(svc), 2)
	default:
		return max(ComputeDesiredPods(svc), 1)
	}
}

// EffectiveGangMinResources returns the aggregate resource request for the PodGroup
// across all co-scheduled roles (including heterogeneous P/D roles and multi-node LWS groups).
func EffectiveGangMinResources(svc *v1.InferenceDeployment) corev1.ResourceList {
	if gs := svc.Spec.Scheduling.GangScheduling; gs != nil && len(gs.MinResources) > 0 {
		return gs.MinResources.DeepCopy()
	}
	if EffectiveTopology(svc.Spec.Topology) == v1.TopologyDisaggregated &&
		(svc.Spec.Scheduling.GangScheduling == nil || svc.Spec.Scheduling.GangScheduling.MinMember == 0) {
		plans := BuildRolePlans(svc)
		out := corev1.ResourceList{}
		var totalMilliCPU int64
		var totalMemBytes int64
		var anyEngine bool
		for _, rp := range plans {
			if !rp.IsEngineWorker {
				continue
			}
			anyEngine = true
			members := int64(max(rp.DesiredReplicas, 1)) * int64(max(rp.PodsPerReplica, 1))
			cpuQty := parseQty(rp.Resources.CPU, "8")
			memQty := parseQty(rp.Resources.Memory, "32Gi")
			totalMilliCPU += cpuQty.MilliValue() * members
			totalMemBytes += memQty.Value() * members

			acc := ResolveAccelerator(rp.Resources)
			if acc.Count > 0 && acc.ResourceClaimTemplateName == "" {
				prev := out[acc.ResourceName]
				prev.Add(*resource.NewQuantity(int64(acc.Count)*members, resource.DecimalSI))
				out[acc.ResourceName] = prev
			}
			netDev := ResolveNetworkDevice(rp.Resources, rp.ForceRDMA, "")
			if netDev.Enabled {
				prev := out[netDev.ResourceName]
				prev.Add(*resource.NewQuantity(int64(netDev.Count)*members, resource.DecimalSI))
				out[netDev.ResourceName] = prev
			}
		}
		if anyEngine {
			out[corev1.ResourceCPU] = *resource.NewMilliQuantity(totalMilliCPU, resource.DecimalSI)
			out[corev1.ResourceMemory] = *resource.NewQuantity(totalMemBytes, resource.BinarySI)
			return out
		}
	}

	minMember := int64(EffectiveGangMinMember(svc))
	res := svc.Spec.Topology.ResourcesPerWorker
	cpuQty := parseQty(res.CPU, "8")
	memQty := parseQty(res.Memory, "32Gi")

	out := corev1.ResourceList{
		corev1.ResourceCPU:    *resource.NewMilliQuantity(cpuQty.MilliValue()*minMember, resource.DecimalSI),
		corev1.ResourceMemory: *resource.NewQuantity(memQty.Value()*minMember, resource.BinarySI),
	}
	acc := ResolveAccelerator(res)
	if acc.Count > 0 && acc.ResourceClaimTemplateName == "" {
		out[acc.ResourceName] = *resource.NewQuantity(int64(acc.Count)*minMember, resource.DecimalSI)
	}
	netDev := ResolveNetworkDevice(res, false, "")
	if netDev.Enabled {
		out[netDev.ResourceName] = *resource.NewQuantity(int64(netDev.Count)*minMember, resource.DecimalSI)
	}
	return out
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
	return nil
}

// RenderPodGroup compiles spec.scheduling.gangScheduling into a Volcano or
// scheduler-plugins PodGroup unstructured object.
func RenderPodGroup(svc *v1.InferenceDeployment, detectedProvider string) *unstructured.Unstructured {
	if !IsGangSchedulingEnabled(svc) {
		return nil
	}
	provider := EffectiveGangProvider(svc, detectedProvider)
	minMember := int64(EffectiveGangMinMember(svc))
	minRes := resourceListToMap(EffectiveGangMinResources(svc))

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
			queue = strings.TrimSpace(svc.Spec.QueueName)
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

// ApplyGangSchedulingToPodTemplate attaches schedulerName and group annotations/labels
// required by Volcano or scheduler-plugins PodGroups.
func ApplyGangSchedulingToPodTemplate(
	svc *v1.InferenceDeployment,
	detectedProvider string,
	tmpl *corev1.PodTemplateSpec,
) {
	if !IsGangSchedulingEnabled(svc) || tmpl == nil {
		return
	}
	provider := EffectiveGangProvider(svc, detectedProvider)
	pgName := PodGroupName(svc.Name)
	switch provider {
	case GangProviderSchedulerPlugins:
		if tmpl.Labels == nil {
			tmpl.Labels = map[string]string{}
		}
		tmpl.Labels[SchedulerPluginsGroupLabel] = pgName
	default:
		if tmpl.Spec.SchedulerName == "" {
			tmpl.Spec.SchedulerName = VolcanoSchedulerName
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
