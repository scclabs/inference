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
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func baseService() *v1.InferenceDeployment {
	minRep := int32(1)
	return &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen3-32b",
			Namespace: "infer-shared",
			Labels: map[string]string{
				"kueue.x-k8s.io/priority-class": "high",
				v1.LabelQueueName:               "infer-queue",
			},
		},
		Spec: v1.InferenceDeploymentSpec{
			ModelSource: v1.ModelSource{
				PVC: &v1.PVCModelSource{
					ClaimName: "model-cache-pvc",
					SubPath:   "sha256/abc",
				},
				MountPath: "/models",
			},
			Engine: v1.InferEngineSpec{
				Type:                 v1.EngineVLLM,
				Image:                "vllm/vllm-openai:v0.9.2",
				MaxModelLen:          32768,
				GPUMemoryUtilization: "0.90",
			},
			Roles: []v1.RoleSpec{{
				Name:         roleServing,
				Kind:         v1.RoleKindServing,
				WorkloadMode: v1.RoleWorkloadAuto,
				Parallelism:  &v1.ParallelismSpec{TP: 2},
				ShmRatio:     "0.5",
				Resources: testResourceList(
					"cpu", "16",
					"memory", "64Gi",
					"nvidia.com/gpu", "2",
				),
				Autoscaling: &v1.AutoscalingSpec{
					MinReplicas:                    &minRep,
					MaxReplicas:                    8,
					ScaleUpQueueDepthThreshold:     12,
					ScaleUpKVCacheThresholdPercent: 82,
					StabilizationWindowSeconds:     180,
				},
			}},
			RoutingAndCache: v1.RoutingAndCacheSpec{
				KVCacheRoutingMode:     v1.KVCacheRoutingPreciseEvents,
				EnforceTenantCacheSalt: true,
				CPUOffloadGiB:          32,
				TargetTTFTMilliseconds: 800,
				TargetTPOTMilliseconds: 40,
			},
		},
	}
}

func TestSingleNodeRollingUpdateAndLLMD(t *testing.T) {
	svc := baseService()
	svc.Spec.FlavorRef = &v1.TypedObjectRef{Name: "gpu.h800.2x"}
	minRep := int32(2)
	svc.Spec.Roles[0].Autoscaling.MinReplicas = &minRep
	svc.Spec.Rollout = &v1.RolloutSpec{MaxSurge: 1, MaxUnavailable: 0}

	if got := EffectiveTopologyFromPlans(svc, BuildRolePlans(svc)); got != v1.TopologySingleNode {
		t.Fatalf("EffectiveTopologyFromPlans = %q, want SingleNode", got)
	}
	deps := testCompileDeployments(t, svc, ModelMountSpec{
		PVCName:   "model-cache-pvc",
		SubPath:   "sha256/abc",
		MountPath: "/models",
	}, RenderOptions{})
	if len(deps) != 1 {
		t.Fatalf("deployments = %d, want 1", len(deps))
	}
	primary := deps[0]
	if *primary.Spec.Replicas != 2 {
		t.Fatalf("replicas = %d, want 2", *primary.Spec.Replicas)
	}
	c := primary.Spec.Template.Spec.Containers[0]
	for _, want := range []string{`--kv-events-config={"enable_kv_cache_events":true}`, "--cpu-offload-gb=32"} {
		if !slices.Contains(c.Args, want) {
			t.Errorf("args %v miss %q", c.Args, want)
		}
	}
	if primary.Labels[v1.LabelFlavor] != "gpu.h800.2x" || primary.Labels[v1.LabelQueueName] != "infer-queue" {
		t.Errorf("labels = %+v", primary.Labels)
	}
	pool := testRenderInferencePool(svc, v1.EPPModeDedicated)
	if pool.GetName() != "ipool-qwen3-32b" || EPPServiceEndpoint(svc, v1.EPPModeDedicated) != "qwen3-32b-epp.infer-shared.svc:9002" {
		t.Errorf("unexpected llmd objects: %s / %s", pool.GetName(), EPPServiceEndpoint(svc, v1.EPPModeDedicated))
	}
}

func TestMultiNodeAutoAndDisaggregatedTopologies(t *testing.T) {
	svc := baseService()
	svc.Spec.Roles[0].Parallelism = &v1.ParallelismSpec{TP: 4, PP: 2}
	svc.Spec.Roles[0].Resources["nvidia.com/gpu"] = resource.MustParse("4")
	if got := EffectiveTopologyFromPlans(svc, BuildRolePlans(svc)); got != v1.TopologyMultiNode {
		t.Fatalf("EffectiveTopologyFromPlans = %q, want MultiNode", got)
	}
	lws := testCompileLWS(t, svc, ModelMountSpec{})
	if lws.GetKind() != "LeaderWorkerSet" {
		t.Fatalf("kind = %q", lws.GetKind())
	}

	svc.Spec.KVTransferBackend = "nixl-rdma"
	svc.Spec.Roles = []v1.RoleSpec{
		{
			Name:        "prefill",
			Kind:        v1.RoleKindPrefill,
			Replicas:    4,
			Parallelism: &v1.ParallelismSpec{TP: 2},
			Resources: testResourceList(
				"cpu", "16",
				"memory", "64Gi",
				"nvidia.com/gpu", "2",
				"rdma/hca", "1",
			),
		},
		{
			Name:        "decode",
			Kind:        v1.RoleKindDecode,
			Replicas:    2,
			Parallelism: &v1.ParallelismSpec{TP: 4},
			Resources: testResourceList(
				"cpu", "32",
				"memory", "128Gi",
				"nvidia.com/gpu", "4",
				"rdma/hca", "1",
			),
		},
	}
	disagg := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})
	if len(disagg) != 2 || disagg[0].Name != "qwen3-32b-prefill" || disagg[1].Name != "qwen3-32b-decode" {
		t.Fatalf("unexpected disaggregated deployments: %+v", disagg)
	}
	// Secure by default (SEC-01): undeclared rdmaMode uses IB (requests rdma/hca without hostNetwork).
	if disagg[0].Spec.Template.Spec.HostNetwork {
		t.Error("expected HostNetwork disabled by default for undeclared rdmaMode (IB default)")
	}
	if _, hasRDMA := disagg[0].Spec.Template.Spec.Containers[0].Resources.Requests["rdma/hca"]; !hasRDMA {
		t.Error("expected rdma/hca resource request on RDMA prefill deployment")
	}
	// Explicit HostNetwork mode enables host networking when requested.
	svc.Spec.Roles[0].RDMAMode = v1.RDMAModeHostNetwork
	disaggHostNet := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})
	if !disaggHostNet[0].Spec.Template.Spec.HostNetwork {
		t.Error("expected HostNetwork enabled when rdmaMode=HostNetwork is explicitly set")
	}
}

func TestAutoscalingOvernightCronAndGateway(t *testing.T) {
	svc := baseService()
	peakMin := int32(4)
	svc.Spec.Roles[0].Autoscaling.CronSchedules = []v1.InferCronSchedule{{
		Name: "peak-window", StartHourUTC: 22, EndHourUTC: 6, MinReplicas: &peakMin, DaysOfWeek: []int32{1, 3, 5},
	}}
	plan, err := Compile(svc, CompileInput{
		DefaultEPPMode:           v1.EPPModeDisabled,
		DefaultPrometheusAddress: DefaultPrometheusAddress,
		IncludeWorkloads:         true,
		EnableKEDA:               true,
	})
	if err != nil || len(plan.ScaledObjects) != 1 {
		t.Fatalf("Compile ScaledObject err=%v count=%d", err, len(plan.ScaledObjects))
	}
	so := plan.ScaledObjects[0]
	triggers, _, _ := unstructured.NestedSlice(so.Object, "spec", "triggers")
	var cronMeta []map[string]any
	for _, raw := range triggers {
		tr := raw.(map[string]any)
		if tr["type"] == "cron" {
			cronMeta = append(cronMeta, tr["metadata"].(map[string]any))
		}
	}
	// Overnight window (22 -> 06 on Mon/Wed/Fri) MUST split into two valid KEDA cron triggers:
	// evening (22:00-23:59 on 1,3,5) and morning (00:00-06:00 on 2,4,6).
	if len(cronMeta) != 2 {
		t.Fatalf("expected 2 split cron triggers for overnight window, got %+v", cronMeta)
	}
	if cronMeta[0]["start"] != "0 22 * * 1,3,5" || cronMeta[0]["end"] != "59 23 * * 1,3,5" || cronMeta[0]["desiredReplicas"] != "4" {
		t.Errorf("unexpected evening cron trigger metadata: %+v", cronMeta[0])
	}
	if cronMeta[1]["start"] != "0 0 * * 2,4,6" || cronMeta[1]["end"] != "0 6 * * 2,4,6" || cronMeta[1]["desiredReplicas"] != "4" {
		t.Errorf("unexpected morning cron trigger metadata: %+v", cronMeta[1])
	}

	route := RenderHTTPRoute(&v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen", Namespace: "infer-public"},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"Qwen/Qwen3-32B"},
			Backends: []v1.RouteBackend{
				{DeploymentRef: v1.ObjectRef{Name: "prod-v1"}, Weight: 90},
				{DeploymentRef: v1.ObjectRef{Name: "canary-v2"}, Weight: 10},
			},
			FallbackDeploymentRef: &v1.ObjectRef{Name: "backup"},
		},
	}, HTTPRouteOptions{DefaultGatewayName: "ai-gw"})
	if route == nil || route.GetKind() != "HTTPRoute" || route.GetName() != "iroute-qwen" {
		t.Fatalf("unexpected HTTPRoute: %+v", route)
	}
}

func TestRenderInferencePoolUsesServedV1Schema(t *testing.T) {
	svc := baseService()
	pool := testRenderInferencePool(svc, v1.EPPModeDedicated)

	if got := pool.GetAPIVersion(); got != "inference.networking.k8s.io/v1" {
		t.Fatalf("apiVersion = %q, want inference.networking.k8s.io/v1", got)
	}
	if pool.GetKind() != "InferencePool" || pool.GetName() != InferencePoolName(svc.Name) || pool.GetNamespace() != svc.Namespace {
		t.Fatalf("identity = %s %s/%s", pool.GetKind(), pool.GetNamespace(), pool.GetName())
	}

	matchLabels, found, err := unstructured.NestedStringMap(pool.Object, "spec", "selector", "matchLabels")
	if err != nil || !found {
		t.Fatalf("spec.selector.matchLabels missing: found=%v err=%v", found, err)
	}
	if matchLabels[v1.LabelDeployment] != svc.Name || matchLabels[v1.LabelServing] != v1.LabelServingValue || len(matchLabels) != 2 {
		t.Errorf("selector.matchLabels = %v", matchLabels)
	}

	ports, _, _ := unstructured.NestedSlice(pool.Object, "spec", "targetPorts")
	if len(ports) != 1 || ports[0].(map[string]any)["number"] != int64(DefaultServingPort) {
		t.Errorf("spec.targetPorts = %v, want [{number: %d}]", ports, DefaultServingPort)
	}

	epp, found, err := unstructured.NestedMap(pool.Object, "spec", "endpointPickerRef")
	if err != nil || !found {
		t.Fatalf("spec.endpointPickerRef missing: found=%v err=%v", found, err)
	}
	if epp["name"] != EPPName(svc.Name) || epp["kind"] != "Service" {
		t.Errorf("endpointPickerRef name/kind = %v/%v", epp["name"], epp["kind"])
	}
	if port, _ := epp["port"].(map[string]any); port["number"] != int64(DefaultEPPPort) {
		t.Errorf("endpointPickerRef.port = %v, want number %d", epp["port"], DefaultEPPPort)
	}

	// v1alpha2-only fields must not leak into the v1 object.
	for _, legacy := range []string{"extensionRef", "targetPortNumber"} {
		if _, ok := pool.Object["spec"].(map[string]any)[legacy]; ok {
			t.Errorf("spec.%s is a v1alpha2 field and must not be rendered", legacy)
		}
	}
}
