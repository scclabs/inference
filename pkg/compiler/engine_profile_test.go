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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestHeterogeneousAMDAndEFAWithCustomTRTLLMProfile(t *testing.T) {
	reg := DefaultEngineProfileRegistry()
	reg.Register(EngineProfile{
		Name:                 "trtllm",
		DefaultCommand:       []string{"trtllm-serve"},
		DefaultReadinessPath: "/health/ready",
		DefaultLivenessPath:  "/health/live",
		DefaultKVCachePromQL: func(svcName, namespace string) string {
			return fmt.Sprintf(`avg(trtllm_kv_cache_util{service=%q,namespace=%q}) * 100`, svcName, namespace)
		},
		Capabilities: EngineCapabilities{MaxModelLen: true},
		BuildArgs: func(ctx EngineRenderContext) []string {
			args := []string{ctx.ModelPath, "--port", strconv.Itoa(int(ctx.ServingPort)), "--tp_size", strconv.Itoa(int(ctx.TP))}
			if ctx.Service.Spec.Engine.MaxModelLen > 0 {
				args = append(args, "--max_seq_len", strconv.Itoa(int(ctx.Service.Spec.Engine.MaxModelLen)))
			}
			return args
		},
	})

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "amd-trt-svc", Namespace: "ai"},
		Spec: v1.InferenceDeploymentSpec{
			DesiredState: v1.DesiredStateRunning,
			ModelSource:  v1.ModelSource{PVC: &v1.PVCModelSource{ClaimName: "models-pvc"}, MountPath: "/models"},
			Engine: v1.InferEngineSpec{
				Type:        v1.EngineType("trtllm"),
				Image:       "ghcr.io/example/trtllm:v1",
				MaxModelLen: 16384,
			},
			Topology: v1.InferTopologySpec{
				Mode:               v1.TopologySingleNode,
				Replicas:           2,
				TensorParallelSize: 4,
				ResourcesPerWorker: v1.WorkerResources{
					CPU:    "32",
					Memory: "256Gi",
					Accelerator: &v1.AcceleratorSpec{
						ResourceName:      "amd.com/gpu",
						Count:             4,
						ProductLabelKey:   "amd.com/gpu.product",
						ProductLabelValue: "MI300X",
					},
					NetworkDevice: &v1.NetworkDeviceSpec{
						ResourceName: "vpc.amazonaws.com/efa",
						Count:        2,
						Mode:         v1.RDMAModeIB,
						EnvOverrides: map[string]string{
							"FI_PROVIDER": "efa",
						},
					},
				},
			},
			Scheduling: v1.InferSchedulingSpec{
				GangScheduling: &v1.InferGangSchedulingSpec{Enabled: true, Provider: "volcano"},
			},
			Autoscaling: &v1.AutoscalingSpec{
				MaxReplicas:                    4,
				ScaleUpKVCacheThresholdPercent: 75,
			},
		},
	}

	if err := ValidateInferenceDeploymentWithOptions(svc, SecurityPolicy{DenyTenantHostNetwork: true}, reg); err != nil {
		t.Fatalf("ValidateInferenceDeploymentWithOptions: %v", err)
	}

	plan, err := Compile(svc, CompileInput{
		ModelMount:       ModelMountSpec{PVCName: "models-pvc", MountPath: "/models"},
		RenderOptions:    RenderOptions{GangProvider: GangProviderVolcano, EngineProfiles: reg},
		DefaultEPPMode:   v1.EPPModeDisabled,
		IncludeWorkloads: true,
		EnableGang:       true,
		EnableKEDA:       true,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	dep := plan.Deployments[0]
	c := dep.Spec.Template.Spec.Containers[0]
	if !slices.Equal(c.Command, []string{"trtllm-serve"}) {
		t.Errorf("command = %v, want [trtllm-serve]", c.Command)
	}
	if !slices.Contains(c.Args, "--max_seq_len") || !slices.Contains(c.Args, "16384") {
		t.Errorf("args = %v, want --max_seq_len 16384", c.Args)
	}
	if c.ReadinessProbe == nil || c.ReadinessProbe.HTTPGet.Path != "/health/ready" {
		t.Errorf("readiness probe = %+v, want /health/ready", c.ReadinessProbe)
	}
	if _, hasNVIDIA := c.Resources.Requests[corev1.ResourceName("nvidia.com/gpu")]; hasNVIDIA {
		t.Fatalf("must not request nvidia.com/gpu when amd.com/gpu is configured: %+v", c.Resources.Requests)
	}
	if _, hasRDMA := c.Resources.Requests[corev1.ResourceName("rdma/hca")]; hasRDMA {
		t.Fatalf("must not request rdma/hca when EFA is configured: %+v", c.Resources.Requests)
	}
	if qty := c.Resources.Requests[corev1.ResourceName("amd.com/gpu")]; qty.Value() != 4 {
		t.Errorf("amd.com/gpu request = %v, want 4", qty)
	}
	if qty := c.Resources.Requests[corev1.ResourceName("vpc.amazonaws.com/efa")]; qty.Value() != 2 {
		t.Errorf("vpc.amazonaws.com/efa request = %v, want 2", qty)
	}
	if dep.Spec.Template.Spec.NodeSelector["amd.com/gpu.product"] != "MI300X" {
		t.Errorf("nodeSelector = %+v, want amd.com/gpu.product=MI300X", dep.Spec.Template.Spec.NodeSelector)
	}

	envMap := map[string]string{}
	for _, ev := range c.Env {
		envMap[ev.Name] = ev.Value
	}
	if envMap["FI_PROVIDER"] != "efa" {
		t.Errorf("expected FI_PROVIDER=efa in env, got %+v", envMap)
	}
	if _, hasNCCL := envMap["NCCL_IB_DISABLE"]; hasNCCL {
		t.Errorf("must not inject NCCL_IB_DISABLE when custom EFA EnvOverrides are supplied: %+v", envMap)
	}

	// Verify PodGroup minResources uses amd.com/gpu and vpc.amazonaws.com/efa.
	minRes, _, _ := unstructured.NestedStringMap(plan.PodGroup.Object, "spec", "minResources")
	if minRes["amd.com/gpu"] != "8" || minRes["vpc.amazonaws.com/efa"] != "4" {
		t.Errorf("PodGroup minResources = %+v, want amd.com/gpu=8 and vpc.amazonaws.com/efa=4", minRes)
	}
	if _, leaked := minRes["nvidia.com/gpu"]; leaked {
		t.Errorf("PodGroup minResources leaked nvidia.com/gpu: %+v", minRes)
	}

	// Verify KEDA ScaledObject uses trtllm KV cache PromQL.
	triggers, _, _ := unstructured.NestedSlice(plan.ScaledObjects[0].Object, "spec", "triggers")
	query := triggers[0].(map[string]any)["metadata"].(map[string]any)["query"].(string)
	if !strings.Contains(query, "trtllm_kv_cache_util") {
		t.Errorf("KEDA PromQL = %q, want trtllm_kv_cache_util", query)
	}
}

func TestVLLMMPMultiNodeProfileAndDRAClaimAndCapabilityRejection(t *testing.T) {
	t.Run("vllm-mp renders native mp multi-node args without Ray", func(t *testing.T) {
		svc := multiNodeService()
		svc.Spec.Engine.Type = v1.EngineVLLMMP
		lws := testCompileLWS(t, svc, ModelMountSpec{PVCName: "models"})
		leaderArgs := containerArgs(t, lwsContainers(t, lws, "leaderTemplate")[0])
		workerArgs := containerArgs(t, lwsContainers(t, lws, "workerTemplate")[0])
		if !slices.Contains(leaderArgs, "--distributed-executor-backend=mp") ||
			!slices.Contains(leaderArgs, "--master-addr=$(LWS_LEADER_ADDRESS)") {
			t.Errorf("leader args = %v, want mp multi-node flags", leaderArgs)
		}
		if !slices.Contains(workerArgs, "--headless") {
			t.Errorf("worker args = %v, want --headless", workerArgs)
		}
	})

	t.Run("DRA ResourceClaimTemplateName wires podSpec.resourceClaims instead of extended resource", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Topology.ResourcesPerWorker.Accelerator = &v1.AcceleratorSpec{
			ResourceName:              "nvidia.com/gpu",
			Count:                     8,
			ResourceClaimTemplateName: "nvl72-gpu-claim-tpl",
		}
		dep := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0]
		podSpec := dep.Spec.Template.Spec
		if len(podSpec.ResourceClaims) != 1 || *podSpec.ResourceClaims[0].ResourceClaimTemplateName != "nvl72-gpu-claim-tpl" {
			t.Fatalf("podSpec.ResourceClaims = %+v, want nvl72-gpu-claim-tpl", podSpec.ResourceClaims)
		}
		c := podSpec.Containers[0]
		if len(c.Resources.Claims) != 1 || c.Resources.Claims[0].Name != "accelerator" {
			t.Fatalf("container resource claims = %+v", c.Resources.Claims)
		}
		if _, hasExt := c.Resources.Requests[corev1.ResourceName("nvidia.com/gpu")]; hasExt {
			t.Fatalf("DRA claim must not also request legacy extended resource nvidia.com/gpu")
		}
	})

	t.Run("unsupported capability fails validation explicitly when args not overridden", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Autoscaling = nil
		svc.Spec.Engine.Type = v1.EngineTriton
		svc.Spec.Engine.Args = nil
		svc.Spec.RoutingAndCache.CPUOffloadGiB = 16
		if err := ValidateInferenceDeploymentWithOptions(svc, SecurityPolicy{}, nil); err == nil {
			t.Fatal("expected triton profile to reject unsupported cpuOffloadGiB")
		}
		// Overriding args explicitly bypasses profile capability rejection.
		svc.Spec.Engine.Args = []string{"--model-repository=/models"}
		if err := ValidateInferenceDeploymentWithOptions(svc, SecurityPolicy{}, nil); err != nil {
			t.Fatalf("expected explicit args override to pass validation, got: %v", err)
		}
		// Triton has no built-in KV cache PromQL, so kvCache autoscaling requires customMetricQueries["kvCache"].
		svc.Spec.Autoscaling = &v1.AutoscalingSpec{
			MaxReplicas:                    4,
			ScaleUpKVCacheThresholdPercent: 80,
		}
		if err := ValidateInferenceDeploymentWithOptions(svc, SecurityPolicy{}, nil); err == nil {
			t.Fatal("expected triton profile to reject scaleUpKVCacheThresholdPercent without customMetricQueries[kvCache]")
		}
	})

	t.Run("DenyTenantHostNetwork blocks networkDevice.mode=HostNetwork", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Topology.ResourcesPerWorker.NetworkDevice = &v1.NetworkDeviceSpec{
			ResourceName: "rdma/hca",
			Count:        1,
			Mode:         v1.RDMAModeHostNetwork,
		}
		if err := ValidateInferenceDeploymentWithOptions(svc, SecurityPolicy{DenyTenantHostNetwork: true}, nil); err == nil {
			t.Fatal("expected DenyTenantHostNetwork to block networkDevice.mode=HostNetwork")
		}
	})
}
