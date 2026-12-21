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
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// DefaultPrometheusAddress is the fallback Prometheus URL used by KEDA triggers
// when neither the manager flag nor spec.autoscaling.prometheusAddress overrides it.
const DefaultPrometheusAddress = "http://prometheus-operated.monitoring.svc:9090"

// ResolveScalingBounds computes static min/max replica bounds for KEDA ScaledObjects.
// CronSchedules are compiled natively into KEDA cron triggers rather than mutating
// ScaledObject bounds on controller ticks, ensuring time-invariant compilation.
func ResolveScalingBounds(spec *v1.AutoscalingSpec, _ time.Time) (int32, int32) {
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

// RenderScaledObject compiles an AutoscalingSpec into a KEDA ScaledObject
// targeting targetName with a configurable default Prometheus server address.
func RenderScaledObject(
	svc *v1.InferenceDeployment,
	targetName string,
	objectName string,
	as *v1.AutoscalingSpec,
	defaultPromAddr string,
	now time.Time,
) *unstructured.Unstructured {
	return RenderScaledObjectWithRegistry(svc, targetName, objectName, as, defaultPromAddr, now, nil)
}

// RenderScaledObjectWithRegistry compiles an AutoscalingSpec into a KEDA ScaledObject
// using reg to resolve engine-specific KV cache PromQL queries.
// The now parameter is accepted for API compatibility and ignored so output is deterministic.
func RenderScaledObjectWithRegistry(
	svc *v1.InferenceDeployment,
	targetName string,
	objectName string,
	as *v1.AutoscalingSpec,
	defaultPromAddr string,
	now time.Time,
	reg *EngineProfileRegistry,
) *unstructured.Unstructured {
	if as == nil || svc.Spec.DesiredState == v1.DesiredStateStopped {
		return nil
	}
	minRep, maxRep := ResolveScalingBounds(as, now)
	triggers := buildKEDATriggers(svc, as, defaultPromAddr, reg)
	if len(triggers) == 0 {
		return nil
	}
	specMap := map[string]any{
		"scaleTargetRef": map[string]any{
			fieldName: targetName,
		},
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
		WorkloadLabels(svc, roleServing),
		specMap,
	)
}

// RenderDisaggregatedScaledObjects renders independent KEDA ScaledObjects for
// prefill and decode pools when each pool configures its own autoscaling.
func RenderDisaggregatedScaledObjects(
	svc *v1.InferenceDeployment,
	defaultPromAddr string,
	now time.Time,
) []*unstructured.Unstructured {
	return RenderDisaggregatedScaledObjectsWithRegistry(svc, defaultPromAddr, now, nil)
}

// RenderDisaggregatedScaledObjectsWithRegistry renders independent KEDA ScaledObjects
// for prefill and decode pools using reg for engine-specific KV cache PromQL.
func RenderDisaggregatedScaledObjectsWithRegistry(
	svc *v1.InferenceDeployment,
	defaultPromAddr string,
	now time.Time,
	reg *EngineProfileRegistry,
) []*unstructured.Unstructured {
	if svc.Spec.DesiredState == v1.DesiredStateStopped ||
		EffectiveTopology(svc.Spec.Topology) != v1.TopologyDisaggregated {
		return nil
	}
	renderPool := func(role string, pool *v1.InferDisaggRoleSpec) *unstructured.Unstructured {
		if pool == nil || pool.Autoscaling == nil {
			return nil
		}
		targetName := RoleDeploymentName(svc.Name, role)
		multiNode := IsDisaggRoleMultiNode(pool)
		if multiNode {
			targetName = RoleLeaderWorkerSetName(svc.Name, role)
		}
		so := RenderScaledObjectWithRegistry(
			svc, targetName, svc.Name+"-"+role+"-keda", pool.Autoscaling, defaultPromAddr, now, reg,
		)
		if so != nil && multiNode {
			_ = unstructured.SetNestedField(so.Object, "leaderworkerset.x-k8s.io/v1", "spec", "scaleTargetRef", "apiVersion")
			_ = unstructured.SetNestedField(so.Object, WorkloadKindLeaderWorkerSet, "spec", "scaleTargetRef", "kind")
		}
		return so
	}
	var out []*unstructured.Unstructured
	if so := renderPool(rolePrefill, svc.Spec.Topology.PrefillPool); so != nil {
		out = append(out, so)
	}
	if so := renderPool(roleDecode, svc.Spec.Topology.DecodePool); so != nil {
		out = append(out, so)
	}
	return out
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

// RenderHTTPScaledObject compiles a KEDA HTTP add-on HTTPScaledObject when scale-to-zero
// (minReplicas: 0) is enabled, enabling request buffering and cold-start wake-up.
func RenderHTTPScaledObject(
	svc *v1.InferenceDeployment,
	targetName string,
	now time.Time,
) *unstructured.Unstructured {
	if !IsScaleToZeroEnabled(svc) || svc.Spec.DesiredState == v1.DesiredStateStopped {
		return nil
	}
	as := svc.Spec.Autoscaling
	minRep, maxRep := ResolveScalingBounds(as, now)
	if minRep > 0 {
		return nil
	}
	cooldown := as.IdleTimeoutSeconds
	if cooldown <= 0 {
		cooldown = as.StabilizationWindowSeconds
	}
	if cooldown <= 0 {
		cooldown = 300
	}
	specMap := map[string]any{
		"hosts": []any{fmt.Sprintf("%s.%s.svc", svc.Name, svc.Namespace)},
		"scaleTargetRef": map[string]any{
			fieldName: targetName,
			"service": svc.Name,
			fieldPort: int64(EffectiveServingPort(svc)),
		},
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
		query := as.CustomMetricQueries["kvCache"]
		if strings.TrimSpace(query) == "" {
			query = defaultKVCacheQuery(svc, reg)
		}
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
	baseMin := int32(1)
	if as.MinReplicas != nil {
		baseMin = max(*as.MinReplicas, 1)
	}
	for _, sched := range as.CronSchedules {
		triggers = append(triggers, buildKEDACronTrigger(sched, baseMin))
	}
	return triggers
}

func buildKEDACronTrigger(sched v1.InferCronSchedule, fallbackReplicas int32) map[string]any {
	dow := formatCronDaysOfWeek(sched.DaysOfWeek)
	startExpr := fmt.Sprintf("0 %d * * %s", sched.StartHourUTC, dow)
	endExpr := fmt.Sprintf("0 %d * * %s", sched.EndHourUTC, dow)
	if sched.StartHourUTC == sched.EndHourUTC {
		endExpr = fmt.Sprintf("59 %d * * %s", (sched.StartHourUTC+23)%24, dow)
	}
	desired := fallbackReplicas
	if sched.MinReplicas != nil {
		desired = max(*sched.MinReplicas, 0)
	} else if sched.MaxReplicas != nil {
		desired = max(*sched.MaxReplicas, 1)
	}
	return map[string]any{
		fieldType: "cron",
		fieldMetadata: map[string]any{
			"timezone":        "UTC",
			"start":           startExpr,
			"end":             endExpr,
			"desiredReplicas": strconv.Itoa(int(desired)),
		},
	}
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

func defaultKVCacheQuery(svc *v1.InferenceDeployment, reg *EngineProfileRegistry) string {
	if profile, ok := resolveEngineProfile(svc, reg); ok && profile.DefaultKVCachePromQL != nil {
		return profile.DefaultKVCachePromQL(svc.Name, svc.Namespace)
	}
	return vllmKVCachePromQL(svc.Name, svc.Namespace)
}
