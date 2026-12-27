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
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// DefaultPrometheusAddress is the fallback Prometheus URL injected into KEDA prometheus
// triggers when metadata.serverAddress is omitted.
const DefaultPrometheusAddress = "http://prometheus-operated.monitoring.svc:9090"

func resolveScalingBounds(spec *v1.AutoscalingSpec) (int32, int32) {
	if spec == nil {
		return 1, 1
	}
	minRep := int32(1)
	if spec.MinReplicas != nil {
		minRep = max(*spec.MinReplicas, 0)
	}
	maxRep := max(spec.MaxReplicas, max(minRep, 1))
	return minRep, maxRep
}

func scaledObjectNameForPlan(svcName string, rp RolePlan) string {
	if rp.IsPrimarySingle {
		return svcName + "-keda"
	}
	return svcName + "-" + rp.Role + "-keda"
}

// IsScaleToZeroEnabled reports whether any role on svc configures autoscaling.minReplicas == 0.
func IsScaleToZeroEnabled(svc *v1.InferenceDeployment) bool {
	if svc == nil {
		return false
	}
	for i := range svc.Spec.Roles {
		as := svc.Spec.Roles[i].Autoscaling
		if as != nil && as.MinReplicas != nil && *as.MinReplicas == 0 {
			return true
		}
	}
	return false
}

func renderScaledObjectsFromPlans(
	svc *v1.InferenceDeployment,
	plans []RolePlan,
	rev string,
	opts RenderOptions,
	defaultPromAddr string,
	effectiveStopped bool,
) []*unstructured.Unstructured {
	if effectiveStopped || svc.Spec.Suspend {
		return nil
	}
	var out []*unstructured.Unstructured
	for _, rp := range plans {
		if rp.Autoscaling == nil {
			continue
		}
		objName := scaledObjectNameForPlan(svc.Name, rp)
		if so := renderScaledObject(svc, rp, objName, rp.Autoscaling, rev, opts, defaultPromAddr); so != nil {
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
	rev string,
	opts RenderOptions,
	defaultPromAddr string,
) *unstructured.Unstructured {
	if as == nil || len(as.Triggers) == 0 {
		return nil
	}
	minRep, maxRep := resolveScalingBounds(as)
	triggers := buildKEDATriggers(as.Triggers, defaultPromAddr)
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
	if as.PollingInterval != nil && *as.PollingInterval > 0 {
		specMap["pollingInterval"] = int64(*as.PollingInterval)
	}
	if as.CooldownPeriod != nil && *as.CooldownPeriod > 0 {
		specMap["cooldownPeriod"] = int64(*as.CooldownPeriod)
	}

	if as.ScaleDownStabilizationSeconds != nil || (as.MaxScaleDownPods != nil && *as.MaxScaleDownPods > 0) {
		scaleDown := map[string]any{}
		if as.ScaleDownStabilizationSeconds != nil && *as.ScaleDownStabilizationSeconds >= 0 {
			scaleDown["stabilizationWindowSeconds"] = int64(*as.ScaleDownStabilizationSeconds)
		}
		if as.MaxScaleDownPods != nil && *as.MaxScaleDownPods > 0 {
			scaleDown["policies"] = []any{
				map[string]any{
					fieldType:       "Pods",
					fieldValue:      int64(*as.MaxScaleDownPods),
					"periodSeconds": int64(60),
				},
			}
		}
		if len(scaleDown) > 0 {
			specMap["advanced"] = map[string]any{
				"horizontalPodAutoscalerConfig": map[string]any{
					"behavior": map[string]any{
						"scaleDown": scaleDown,
					},
				},
			}
		}
	}

	return newNamespacedUnstructured(
		"keda.sh/v1alpha1",
		"ScaledObject",
		objectName,
		svc.Namespace,
		workloadLabelsWithOptions(svc, rp.Role, rev, opts),
		specMap,
	)
}

func isPrometheusTriggerType(raw string) bool {
	return strings.EqualFold(strings.TrimSpace(raw), KEDATriggerTypePrometheus)
}

func isPrometheusServerAddressKey(key string) bool {
	return strings.EqualFold(strings.TrimSpace(key), "serverAddress")
}

func buildKEDATriggers(specs []v1.KEDATriggerSpec, defaultPromAddr string) []any {
	promAddr := strings.TrimSpace(defaultPromAddr)
	if promAddr == "" {
		promAddr = DefaultPrometheusAddress
	}
	out := make([]any, 0, len(specs))
	for _, tr := range specs {
		metaMap := make(map[string]any, len(tr.Metadata)+1)
		isProm := isPrometheusTriggerType(tr.Type)
		hasServerAddr := false
		for k, v := range tr.Metadata {
			if isProm && isPrometheusServerAddressKey(k) {
				if strings.TrimSpace(v) == "" {
					continue
				}
				hasServerAddr = true
				metaMap["serverAddress"] = strings.TrimSpace(v)
				continue
			}
			metaMap[k] = v
		}
		if isProm && !hasServerAddr {
			metaMap["serverAddress"] = promAddr
		}
		item := map[string]any{
			fieldType:     tr.Type,
			fieldMetadata: metaMap,
		}
		if name := strings.TrimSpace(tr.Name); name != "" {
			item[fieldName] = name
		}
		if tr.AuthenticationRef != nil && strings.TrimSpace(tr.AuthenticationRef.Name) != "" {
			item["authenticationRef"] = map[string]any{
				fieldName: strings.TrimSpace(tr.AuthenticationRef.Name),
			}
		}
		if tr.UseCachedMetrics {
			item["useCachedMetrics"] = true
		}
		out = append(out, item)
	}
	return out
}
