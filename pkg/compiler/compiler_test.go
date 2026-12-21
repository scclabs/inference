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
	"time"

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
			},
		},
		Spec: v1.InferenceDeploymentSpec{
			DesiredState: v1.DesiredStateRunning,
			QueueName:    "infer-queue",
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
			Topology: v1.InferTopologySpec{
				Mode:               v1.TopologyAuto,
				TensorParallelSize: 2,
				ResourcesPerWorker: v1.WorkerResources{
					GPUs:     2,
					CPU:      "16",
					Memory:   "64Gi",
					ShmRatio: "0.5",
				},
			},
			RoutingAndCache: v1.RoutingAndCacheSpec{
				KVCacheRoutingMode:     v1.KVCacheRoutingPreciseEvents,
				EnforceTenantCacheSalt: true,
				CPUOffloadGiB:          32,
				TargetTTFTMilliseconds: 800,
				TargetTPOTMilliseconds: 40,
			},
			Autoscaling: &v1.AutoscalingSpec{
				MinReplicas:                    &minRep,
				MaxReplicas:                    8,
				ScaleUpQueueDepthThreshold:     12,
				ScaleUpKVCacheThresholdPercent: 82,
				StabilizationWindowSeconds:     180,
			},
		},
	}
}

func TestSingleNodeRollingUpdateAndLLMD(t *testing.T) {
	svc := baseService()
	svc.Spec.FlavorRef = &v1.TypedObjectRef{Name: "gpu.h800.2x"}
	minRep := int32(2)
	svc.Spec.Autoscaling.MinReplicas = &minRep
	svc.Spec.Rollout = &v1.RolloutSpec{MaxSurge: 1, MaxUnavailable: 0}

	if got := EffectiveTopology(svc.Spec.Topology); got != v1.TopologySingleNode {
		t.Fatalf("EffectiveTopology = %q, want SingleNode", got)
	}
	deps := RenderDeployments(svc, ModelMountSpec{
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
	pool := RenderInferencePool(svc, v1.EPPModeDedicated, nil)
	if pool.GetName() != "ipool-qwen3-32b" || EPPServiceEndpoint(svc, v1.EPPModeDedicated, nil) != "qwen3-32b-epp.infer-shared.svc:9002" {
		t.Errorf("unexpected llmd objects: %s / %s", pool.GetName(), EPPServiceEndpoint(svc, v1.EPPModeDedicated, nil))
	}
}

func TestMultiNodeAutoAndDisaggregatedTopologies(t *testing.T) {
	svc := baseService()
	svc.Spec.Topology.TensorParallelSize = 4
	svc.Spec.Topology.PipelineParallelSize = 2
	svc.Spec.Topology.ResourcesPerWorker.GPUs = 4
	if got := EffectiveTopology(svc.Spec.Topology); got != v1.TopologyMultiNode {
		t.Fatalf("EffectiveTopology = %q, want MultiNode", got)
	}
	lws := mustRenderLeaderWorkerSet(t, svc, ModelMountSpec{})
	if lws.GetKind() != "LeaderWorkerSet" {
		t.Fatalf("kind = %q", lws.GetKind())
	}

	svc.Spec.Topology.Mode = v1.TopologyDisaggregated
	svc.Spec.Topology.KVTransferBackend = "nixl-rdma"
	svc.Spec.Topology.PrefillPool = &v1.InferDisaggRoleSpec{
		Replicas: 4, TensorParallelSize: 2,
		ResourcesPerWorker: v1.WorkerResources{
			GPUs: 2, CPU: "16", Memory: "64Gi",
			NetworkDevice: &v1.NetworkDeviceSpec{ResourceName: "rdma/hca", Count: 1},
		},
	}
	svc.Spec.Topology.DecodePool = &v1.InferDisaggRoleSpec{
		Replicas: 2, TensorParallelSize: 4,
		ResourcesPerWorker: v1.WorkerResources{
			GPUs: 4, CPU: "32", Memory: "128Gi",
			NetworkDevice: &v1.NetworkDeviceSpec{ResourceName: "rdma/hca", Count: 1},
		},
	}
	disagg := RenderDeployments(svc, ModelMountSpec{}, RenderOptions{})
	if len(disagg) != 2 || disagg[0].Name != "qwen3-32b-prefill" || disagg[1].Name != "qwen3-32b-decode" {
		t.Fatalf("unexpected disaggregated deployments: %+v", disagg)
	}
	// Secure by default (SEC-01): undeclared NetworkDevice.Mode uses IB (requests rdma/hca without hostNetwork).
	if disagg[0].Spec.Template.Spec.HostNetwork {
		t.Error("expected HostNetwork disabled by default for undeclared NetworkDevice.Mode (IB default)")
	}
	if _, hasRDMA := disagg[0].Spec.Template.Spec.Containers[0].Resources.Requests["rdma/hca"]; !hasRDMA {
		t.Error("expected rdma/hca resource request on RDMA prefill deployment")
	}
	// Explicit HostNetwork mode enables host networking when requested.
	svc.Spec.Topology.PrefillPool.ResourcesPerWorker.NetworkDevice.Mode = v1.RDMAModeHostNetwork
	disaggHostNet := RenderDeployments(svc, ModelMountSpec{}, RenderOptions{})
	if !disaggHostNet[0].Spec.Template.Spec.HostNetwork {
		t.Error("expected HostNetwork enabled when NetworkDevice.Mode=HostNetwork is explicitly set")
	}
}

func TestAutoscalingCronAndGateway(t *testing.T) {
	svc := baseService()
	peakMin := int32(4)
	svc.Spec.Autoscaling.CronSchedules = []v1.InferCronSchedule{{
		Name: "peak-window", StartHourUTC: 22, EndHourUTC: 6, MinReplicas: &peakMin, DaysOfWeek: []int32{1, 3, 5},
	}}
	so := RenderScaledObject(
		svc, svc.Name, svc.Name+"-keda", svc.Spec.Autoscaling, DefaultPrometheusAddress,
		time.Date(2026, 11, 29, 23, 0, 0, 0, time.UTC),
	)
	if so == nil {
		t.Fatalf("expected ScaledObject")
	}
	triggers, _, _ := unstructured.NestedSlice(so.Object, "spec", "triggers")
	cronFound := false
	for _, raw := range triggers {
		tr := raw.(map[string]any)
		if tr["type"] == "cron" {
			cronFound = true
			meta := tr["metadata"].(map[string]any)
			if meta["start"] != "0 22 * * 1,3,5" || meta["end"] != "0 6 * * 1,3,5" || meta["desiredReplicas"] != "4" {
				t.Errorf("unexpected cron trigger metadata: %+v", meta)
			}
		}
	}
	if !cronFound {
		t.Fatalf("expected native KEDA cron trigger in %+v", triggers)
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

// The InferencePool CRD in the cluster serves only inference.networking.k8s.io/v1,
// whose spec differs from v1alpha2 (selector.matchLabels, targetPorts[],
// endpointPickerRef). Rendering v1alpha2 makes apply fail with no kind match.
func TestRenderInferencePoolUsesServedV1Schema(t *testing.T) {
	svc := baseService()
	pool := RenderInferencePool(svc, v1.EPPModeDedicated, nil)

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
