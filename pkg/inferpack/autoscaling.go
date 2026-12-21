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

package inferpack

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// DefaultPrometheusAddress is the fallback Prometheus URL used by KEDA triggers
// when neither the manager flag nor spec.autoscaling.prometheusAddress overrides it.
const DefaultPrometheusAddress = "http://prometheus-operated.monitoring.svc:9090"

// ResolveScalingBounds computes effective min/max replicas considering CronSchedules at now.
func ResolveScalingBounds(spec *v1.AutoscalingSpec, now time.Time) (int32, int32) {
	if spec == nil {
		return 1, 1
	}
	minRep := int32(1)
	if spec.MinReplicas != nil {
		minRep = max(*spec.MinReplicas, 0)
	}
	maxRep := max(spec.MaxReplicas, max(minRep, 1))

	utcNow := now.UTC()
	hour := int32(utcNow.Hour())
	weekday := int32(utcNow.Weekday())

	for _, sched := range spec.CronSchedules {
		if len(sched.DaysOfWeek) > 0 && !slices.Contains(sched.DaysOfWeek, weekday) {
			continue
		}
		if !hourInWindow(hour, sched.StartHourUTC, sched.EndHourUTC) {
			continue
		}
		if sched.MinReplicas != nil {
			minRep = max(*sched.MinReplicas, 0)
		}
		if sched.MaxReplicas != nil {
			maxRep = max(*sched.MaxReplicas, max(minRep, 1))
		}
	}
	if maxRep < minRep {
		maxRep = minRep
	}
	return minRep, maxRep
}

// NextCronTransition returns the duration until the next UTC hour boundary where
// any CronSchedule window starts or ends. Returns (0, false) when no CronSchedules exist.
func NextCronTransition(spec *v1.AutoscalingSpec, now time.Time) (time.Duration, bool) {
	if spec == nil || len(spec.CronSchedules) == 0 {
		return 0, false
	}
	utcNow := now.UTC()
	nextHour := utcNow.Truncate(time.Hour).Add(time.Hour)
	for i := range 24 * 7 {
		candidate := nextHour.Add(time.Duration(i) * time.Hour)
		h := int32(candidate.Hour())
		wd := int32(candidate.Weekday())
		for _, sched := range spec.CronSchedules {
			if len(sched.DaysOfWeek) > 0 && !slices.Contains(sched.DaysOfWeek, wd) {
				continue
			}
			if h == sched.StartHourUTC || h == sched.EndHourUTC {
				return candidate.Sub(utcNow), true
			}
		}
	}
	return time.Hour, true
}

func hourInWindow(hour, start, end int32) bool {
	if start == end {
		return true
	}
	if start < end {
		return hour >= start && hour < end
	}
	return hour >= start || hour < end
}

// RenderScaledObject compiles an AutoscalingSpec into a KEDA ScaledObject
// targeting targetName with a configurable default Prometheus server address.
func RenderScaledObject(
	svc *v1.InferenceService,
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
func RenderScaledObjectWithRegistry(
	svc *v1.InferenceService,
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
	svc *v1.InferenceService,
	defaultPromAddr string,
	now time.Time,
) []*unstructured.Unstructured {
	return RenderDisaggregatedScaledObjectsWithRegistry(svc, defaultPromAddr, now, nil)
}

// RenderDisaggregatedScaledObjectsWithRegistry renders independent KEDA ScaledObjects
// for prefill and decode pools using reg for engine-specific KV cache PromQL.
func RenderDisaggregatedScaledObjectsWithRegistry(
	svc *v1.InferenceService,
	defaultPromAddr string,
	now time.Time,
	reg *EngineProfileRegistry,
) []*unstructured.Unstructured {
	if svc.Spec.DesiredState == v1.DesiredStateStopped ||
		EffectiveTopology(svc.Spec.Topology) != v1.TopologyDisaggregated {
		return nil
	}
	var out []*unstructured.Unstructured
	if p := svc.Spec.Topology.PrefillPool; p != nil && p.Autoscaling != nil {
		so := RenderScaledObjectWithRegistry(
			svc, svc.Name+"-prefill", svc.Name+"-prefill-keda", p.Autoscaling, defaultPromAddr, now, reg,
		)
		if so != nil {
			out = append(out, so)
		}
	}
	if d := svc.Spec.Topology.DecodePool; d != nil && d.Autoscaling != nil {
		so := RenderScaledObjectWithRegistry(
			svc, svc.Name+"-decode", svc.Name+"-decode-keda", d.Autoscaling, defaultPromAddr, now, reg,
		)
		if so != nil {
			out = append(out, so)
		}
	}
	return out
}

// IsScaleToZeroEnabled reports whether svc enables scale-to-zero via minReplicas == 0.
func IsScaleToZeroEnabled(svc *v1.InferenceService) bool {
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
	svc *v1.InferenceService,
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
	svc *v1.InferenceService,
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
	return triggers
}

func defaultKVCacheQuery(svc *v1.InferenceService, reg *EngineProfileRegistry) string {
	if profile, ok := resolveEngineProfile(svc, reg); ok && profile.DefaultKVCachePromQL != nil {
		return profile.DefaultKVCachePromQL(svc.Name, svc.Namespace)
	}
	return vllmKVCachePromQL(svc.Name, svc.Namespace)
}
