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

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// DefaultPrometheusAddress is the fallback Prometheus URL used by KEDA triggers
// when neither the manager flag nor spec.autoscaling.prometheusAddress overrides it.
const DefaultPrometheusAddress = "http://prometheus-operated.monitoring.svc:9090"

// ResolveScalingBounds computes static min/max replica bounds for KEDA ScaledObjects.
// CronSchedules are compiled natively into KEDA cron triggers rather than mutating
// ScaledObject bounds on controller ticks, ensuring time-invariant compilation.
func ResolveScalingBounds(spec *v1.AutoscalingSpec) (int32, int32) {
	if spec == nil {
		return 1, 1
	}
	minRep := int32(1)
	if spec.MinReplicas != nil {
		minRep = max(*spec.MinReplicas, 0)
	}
	maxRep := max(spec.MaxReplicas, max(minRep, 1))
	for _, sched := range spec.CronSchedules {
		if sched.MaxReplicas != nil && *sched.MaxReplicas > maxRep {
			maxRep = *sched.MaxReplicas
		}
		if sched.MinReplicas != nil && *sched.MinReplicas > maxRep {
			maxRep = *sched.MinReplicas
		}
	}
	return minRep, maxRep
}

func scaledObjectNameForRole(svcName, role string) string {
	if role == "" || role == roleServing {
		return svcName + "-keda"
	}
	return svcName + "-" + role + "-keda"
}

// renderScaledObjectsFromPlans compiles per-role KEDA ScaledObjects from normalized
// RolePlans, targeting Deployments or LeaderWorkerSets accurately across SingleNode,
// MultiNode, and Disaggregated (including multi-node P/D LWS) topologies.
func renderScaledObjectsFromPlans(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	defaultPromAddr string,
	reg *EngineProfileRegistry,
	effectiveStopped bool,
) []*unstructured.Unstructured {
	if effectiveStopped || svc.Spec.DesiredState == v1.DesiredStateStopped {
		return nil
	}
	var out []*unstructured.Unstructured
	for _, rp := range plans {
		if !rp.IsEngineWorker || rp.Autoscaling == nil {
			continue
		}
		so := renderScaledObject(
			svc, rp, scaledObjectNameForRole(svc.Name, rp.Role), rp.Autoscaling, defaultPromAddr, reg,
		)
		if so != nil {
			out = append(out, so)
		}
	}
	return out
}

func renderScaledObject(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	objectName string,
	as *v1.AutoscalingSpec,
	defaultPromAddr string,
	reg *EngineProfileRegistry,
) *unstructured.Unstructured {
	if as == nil {
		return nil
	}
	minRep, maxRep := ResolveScalingBounds(as)
	triggers := buildKEDATriggers(svc, rp, as, defaultPromAddr, reg)
	if len(triggers) == 0 {
		return nil
	}
	targetRef := map[string]any{
		fieldName: rp.WorkloadName,
	}
	if rp.WorkloadKind == WorkloadKindLeaderWorkerSet {
		targetRef["apiVersion"] = LeaderWorkerSetGVK.GroupVersion().String()
		targetRef[fieldKind] = WorkloadKindLeaderWorkerSet
	}
	specMap := map[string]any{
		"scaleTargetRef":  targetRef,
		"minReplicaCount": int64(minRep),
		"maxReplicaCount": int64(maxRep),
		"triggers":        triggers,
	}
	if as.StabilizationWindowSeconds > 0 {
		specMap["cooldownPeriod"] = int64(as.StabilizationWindowSeconds)
	}
	return newNamespacedUnstructured(
		"keda.sh/v1alpha1",
		"ScaledObject",
		objectName,
		svc.Namespace,
		WorkloadLabels(svc, rp.Role),
		specMap,
	)
}

// IsScaleToZeroEnabled reports whether svc enables scale-to-zero via minReplicas == 0.
func IsScaleToZeroEnabled(svc *v1.InferenceDeployment) bool {
	return svc.Spec.Autoscaling != nil &&
		svc.Spec.Autoscaling.MinReplicas != nil &&
		*svc.Spec.Autoscaling.MinReplicas == 0
}

// HTTPScaledObjectName returns the deterministic KEDA HTTP add-on object name.
func HTTPScaledObjectName(svcName string) string {
	return svcName + "-http-keda"
}

func renderHTTPScaledObject(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	effectiveStopped bool,
) *unstructured.Unstructured {
	if !IsScaleToZeroEnabled(svc) || effectiveStopped || svc.Spec.DesiredState == v1.DesiredStateStopped {
		return nil
	}
	as := svc.Spec.Autoscaling
	minRep, maxRep := ResolveScalingBounds(as)
	if minRep > 0 {
		return nil
	}
	targetName := svc.Name
	targetKind := ""
	targetAPIVersion := ""
	for _, rp := range plans {
		if rp.Role == roleServing {
			targetName = rp.WorkloadName
			if rp.WorkloadKind == WorkloadKindLeaderWorkerSet {
				targetKind = WorkloadKindLeaderWorkerSet
				targetAPIVersion = LeaderWorkerSetGVK.GroupVersion().String()
			}
			break
		}
	}
	cooldown := as.IdleTimeoutSeconds
	if cooldown <= 0 {
		cooldown = as.StabilizationWindowSeconds
	}
	if cooldown <= 0 {
		cooldown = 300
	}
	targetRef := map[string]any{
		fieldName: targetName,
		"service": svc.Name,
		fieldPort: int64(EffectiveServingPort(svc)),
	}
	if targetKind != "" {
		targetRef["apiVersion"] = targetAPIVersion
		targetRef[fieldKind] = targetKind
	}
	specMap := map[string]any{
		"hosts":          []any{fmt.Sprintf("%s.%s.svc", svc.Name, svc.Namespace)},
		"scaleTargetRef": targetRef,
		"replicas": map[string]any{
			"min": int64(0),
			"max": int64(maxRep),
		},
		"scaledownPeriod": int64(cooldown),
	}
	if as.ScaleToZeroActivatorService != "" {
		specMap["interceptor"] = map[string]any{
			"service": as.ScaleToZeroActivatorService,
		}
	}
	return newNamespacedUnstructured(
		"http.keda.sh/v1alpha1",
		"HTTPScaledObject",
		HTTPScaledObjectName(svc.Name),
		svc.Namespace,
		WorkloadLabels(svc, roleServing),
		specMap,
	)
}

func buildKEDATriggers(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	as *v1.AutoscalingSpec,
	defaultPromAddr string,
	reg *EngineProfileRegistry,
) []any {
	promAddr := strings.TrimSpace(as.PrometheusAddress)
	if promAddr == "" {
		promAddr = strings.TrimSpace(defaultPromAddr)
	}
	if promAddr == "" {
		promAddr = DefaultPrometheusAddress
	}

	var triggers []any
	if as.ScaleUpQueueDepthThreshold > 0 {
		query := as.CustomMetricQueries["queueDepth"]
		if strings.TrimSpace(query) == "" {
			query = fmt.Sprintf(
				`avg(inference_pool_per_pod_queue_size{name=%q,namespace=%q})`,
				InferencePoolName(svc.Name), svc.Namespace)
		}
		triggers = append(triggers, map[string]any{
			fieldType: "prometheus",
			fieldMetadata: map[string]any{
				"serverAddress": promAddr,
				"metricName":    "epp_queue_depth",
				"query":         query,
				"threshold":     strconv.Itoa(int(as.ScaleUpQueueDepthThreshold)),
			},
		})
	}
	if as.ScaleUpKVCacheThresholdPercent > 0 {
		query := strings.TrimSpace(as.CustomMetricQueries["kvCache"])
		if query == "" {
			query = defaultKVCacheQuery(svc, rp.Role, reg)
		}
		if query != "" {
			triggers = append(triggers, map[string]any{
				fieldType: "prometheus",
				fieldMetadata: map[string]any{
					"serverAddress": promAddr,
					"metricName":    "engine_kv_cache_usage",
					"query":         query,
					"threshold":     strconv.Itoa(int(as.ScaleUpKVCacheThresholdPercent)),
				},
			})
		}
	}
	baseMin := int32(1)
	if as.MinReplicas != nil {
		baseMin = max(*as.MinReplicas, 1)
	}
	for _, sched := range as.CronSchedules {
		triggers = append(triggers, buildKEDACronTriggers(sched, baseMin)...)
	}
	return triggers
}

// buildKEDACronTriggers compiles an InferCronSchedule into one (same-day) or two
// (overnight, startHourUTC > endHourUTC or full-day shifted startHourUTC == endHourUTC > 0)
// valid KEDA cron triggers so KEDA never sees end < start.
func buildKEDACronTriggers(sched v1.InferCronSchedule, fallbackReplicas int32) []any {
	desired := max(fallbackReplicas, 1)
	if sched.MinReplicas != nil {
		desired = max(*sched.MinReplicas, 1)
	}
	desiredStr := strconv.Itoa(int(desired))
	dow := formatCronDaysOfWeek(sched.DaysOfWeek)

	makeTrigger := func(startExpr, endExpr string) map[string]any {
		return map[string]any{
			fieldType: "cron",
			fieldMetadata: map[string]any{
				"timezone":        "UTC",
				"start":           startExpr,
				"end":             endExpr,
				"desiredReplicas": desiredStr,
			},
		}
	}

	nextDOW := func() string {
		nextDays := make([]int32, 0, len(sched.DaysOfWeek))
		for _, d := range sched.DaysOfWeek {
			if d >= 0 && d <= 6 {
				nextDays = append(nextDays, (d+1)%7)
			}
		}
		return formatCronDaysOfWeek(nextDays)
	}

	if sched.StartHourUTC == sched.EndHourUTC {
		if sched.StartHourUTC == 0 {
			return []any{makeTrigger(
				fmt.Sprintf("0 0 * * %s", dow),
				fmt.Sprintf("59 23 * * %s", dow),
			)}
		}
		nd := nextDOW()
		return []any{
			makeTrigger(
				fmt.Sprintf("0 %d * * %s", sched.StartHourUTC, dow),
				fmt.Sprintf("59 23 * * %s", dow),
			),
			makeTrigger(
				fmt.Sprintf("0 0 * * %s", nd),
				fmt.Sprintf("59 %d * * %s", sched.StartHourUTC-1, nd),
			),
		}
	}
	if sched.StartHourUTC < sched.EndHourUTC {
		return []any{makeTrigger(
			fmt.Sprintf("0 %d * * %s", sched.StartHourUTC, dow),
			fmt.Sprintf("0 %d * * %s", sched.EndHourUTC, dow),
		)}
	}
	// Overnight window: split into [startHourUTC:00 .. 23:59] on dow and [00:00 .. endHourUTC:00] on next-day dow.
	nd := nextDOW()
	out := []any{makeTrigger(
		fmt.Sprintf("0 %d * * %s", sched.StartHourUTC, dow),
		fmt.Sprintf("59 23 * * %s", dow),
	)}
	if sched.EndHourUTC > 0 {
		out = append(out, makeTrigger(
			fmt.Sprintf("0 0 * * %s", nd),
			fmt.Sprintf("0 %d * * %s", sched.EndHourUTC, nd),
		))
	}
	return out
}

func formatCronDaysOfWeek(days []int32) string {
	if len(days) == 0 {
		return "*"
	}
	sorted := make([]int32, 0, len(days))
	for _, d := range days {
		if d >= 0 && d <= 6 && !slices.Contains(sorted, d) {
			sorted = append(sorted, d)
		}
	}
	if len(sorted) == 0 {
		return "*"
	}
	slices.Sort(sorted)
	parts := make([]string, len(sorted))
	for i, d := range sorted {
		parts[i] = strconv.Itoa(int(d))
	}
	return strings.Join(parts, ",")
}

func defaultKVCacheQuery(svc *v1.InferenceDeployment, role string, reg *EngineProfileRegistry) string {
	svcName := svc.Name
	switch role {
	case rolePrefill:
		svcName = PrefillServiceName(svc.Name)
	case roleDecode:
		svcName = DecodeServiceName(svc.Name)
	}
	if profile, ok := resolveEngineProfile(svc, reg); ok && profile.DefaultKVCachePromQL != nil {
		return profile.DefaultKVCachePromQL(svcName, svc.Namespace)
	}
	return ""
}
