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
	"reflect"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestHeterogeneousDisaggregatedMultiNodeLWSAndRoleOverrides(t *testing.T) {
	prefillFlavor := &v1.ClusterInferenceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-l20-8x"},
		Spec: v1.ClusterInferenceFlavorSpec{
			CPU:    "32",
			Memory: "256Gi",
			Accelerator: &v1.AcceleratorSpec{
				ResourceName:      "nvidia.com/gpu",
				Count:             8,
				ProductLabelKey:   "nvidia.com/gpu.product",
				ProductLabelValue: "NVIDIA-L20",
			},
			NetworkDevice: &v1.NetworkDeviceSpec{
				ResourceName: "rdma/hca",
				Count:        1,
				Mode:         v1.RDMAModeIB,
			},
			NodeSelector: map[string]string{"pool": "prefill-l20"},
			Tolerations:  []corev1.Toleration{{Key: "l20", Operator: corev1.TolerationOpExists}},
		},
	}
	decodeFlavor := &v1.ClusterInferenceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: "amd-mi300x-8x"},
		Spec: v1.ClusterInferenceFlavorSpec{
			CPU:    "64",
			Memory: "512Gi",
			Accelerator: &v1.AcceleratorSpec{
				ResourceName:      "amd.com/gpu",
				Count:             8,
				ProductLabelKey:   "amd.com/gpu.product",
				ProductLabelValue: "MI300X",
			},
			NetworkDevice: &v1.NetworkDeviceSpec{
				ResourceName: "rdma/hca",
				Count:        2,
				Mode:         v1.RDMAModeIB,
			},
			NodeSelector: map[string]string{"pool": "decode-mi300x"},
			Tolerations:  []corev1.Toleration{{Key: "mi300x", Operator: corev1.TolerationOpExists}},
		},
	}

	pFlavor, err := FlavorFromClusterInferenceFlavor(prefillFlavor)
	if err != nil {
		t.Fatalf("prefill flavor: %v", err)
	}
	dFlavor, err := FlavorFromClusterInferenceFlavor(decodeFlavor)
	if err != nil {
		t.Fatalf("decode flavor: %v", err)
	}

	userSpec := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "deepseek-v3", Namespace: "ai-prod"},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{
				Type:  v1.EngineSGLang,
				Image: "lmsysorg/sglang:v0.4.5",
				Env: []corev1.EnvVar{
					{Name: "SHARED_ENV", Value: "from-engine"},
					{Name: "ROLE_OVERRIDE", Value: "base"},
				},
			},
			ModelSource: ModelSourceFixture("models-pvc", "deepseek-v3"),
			Discovery:   &v1.InferDiscoverySpec{HeadlessService: true},
			Topology: v1.InferTopologySpec{
				Mode:              v1.TopologyDisaggregated,
				KVTransferBackend: "nixl-rdma",
				PrefillPool: &v1.InferDisaggRoleSpec{
					Replicas:           1,
					TensorParallelSize: 8,
					FlavorRef:          &v1.TypedObjectRef{Name: "gpu-l20-8x"},
					ExtraArgs:          []string{"--disaggregation-mode=prefill"},
					Env:                []corev1.EnvVar{{Name: "ROLE_OVERRIDE", Value: "prefill-val"}},
				},
				DecodePool: &v1.InferDisaggRoleSpec{
					Replicas:             2,
					TensorParallelSize:   8,
					PipelineParallelSize: 2, // 16 accelerators > 8 per node -> 2-node LeaderWorkerSet!
					FlavorRef:            &v1.TypedObjectRef{Name: "amd-mi300x-8x"},
					ExtraArgs:            []string{"--disaggregation-mode=decode"},
					Env:                  []corev1.EnvVar{{Name: "ROLE_OVERRIDE", Value: "decode-val"}},
					Autoscaling: &v1.AutoscalingSpec{
						MaxReplicas:                4,
						ScaleUpQueueDepthThreshold: 10,
					},
				},
				DisaggregatedRouter: &v1.InferDisaggRouterSpec{
					Enabled:  new(true),
					Replicas: 2,
				},
			},
			Scheduling: v1.InferSchedulingSpec{
				GangScheduling: &v1.InferGangSchedulingSpec{
					Enabled:  true,
					Provider: GangProviderVolcano,
				},
			},
		},
	}
	origCopy := userSpec.DeepCopy()

	// Verify CalculateResourceBill and Compile do NOT mutate userSpec and expand flavors purely in memory.
	flavors := map[string]FlavorSpec{
		"gpu-l20-8x":    pFlavor,
		"amd-mi300x-8x": dFlavor,
	}
	bill, err := CalculateResourceBill(userSpec, flavors)
	if err != nil {
		t.Fatalf("CalculateResourceBill: %v", err)
	}
	if !reflect.DeepEqual(userSpec, origCopy) {
		t.Fatal("CalculateResourceBill mutated caller's InferenceDeployment")
	}
	// Desired engine Pods: 1*1 (prefill) + 2*2 (decode LWS) = 5; DesiredTotalPods includes 2 pd-router = 7.
	if bill.DesiredPods != 5 || bill.DesiredTotalPods != 7 {
		t.Fatalf("DesiredPods=%d DesiredTotalPods=%d, want 5 and 7", bill.DesiredPods, bill.DesiredTotalPods)
	}
	if bill.DesiredAccelerators["nvidia.com/gpu"] != 8 || bill.DesiredAccelerators["amd.com/gpu"] != 32 {
		t.Fatalf("DesiredAccelerators = %+v, want 8 nvidia + 32 amd", bill.DesiredAccelerators)
	}
	// Decode maxReplicas=4 * 2 pods/group * 8 GPUs = 64 amd.com/gpu.
	if bill.MaxAccelerators["amd.com/gpu"] != 64 || bill.MaxAccelerators["nvidia.com/gpu"] != 8 {
		t.Fatalf("MaxAccelerators = %+v, want 8 nvidia + 64 amd", bill.MaxAccelerators)
	}
	// Network devices: 1*1 + 4*2 = 9 rdma/hca.
	if bill.DesiredNetworkDevices["rdma/hca"] != 9 {
		t.Fatalf("DesiredNetworkDevices = %+v, want 9 rdma/hca", bill.DesiredNetworkDevices)
	}

	plan, err := Compile(userSpec, CompileInput{
		Flavors:          flavors,
		ModelMount:       ModelMountSpec{PVCName: "models-pvc", SubPath: "deepseek-v3", MountPath: "/models"},
		RenderOptions:    RenderOptions{GangProvider: GangProviderVolcano},
		IncludeWorkloads: true,
		EnableGang:       true,
		EnableLWS:        true,
		EnableGateway:    true,
		EnableKEDA:       true,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if !reflect.DeepEqual(userSpec, origCopy) {
		t.Fatal("Compile mutated caller's InferenceDeployment")
	}

	// Prefill (Deployment) + PDRouter (Deployment) = 2 Deployments; Decode = 1 LWS.
	if len(plan.Deployments) != 2 {
		t.Fatalf("Deployments = %d, want 2 (prefill + pd-router)", len(plan.Deployments))
	}
	if len(plan.LeaderWorkerSets) != 1 || plan.LeaderWorkerSets[0].GetName() != "deepseek-v3-decode-lws" {
		t.Fatalf("LeaderWorkerSets = %+v, want [deepseek-v3-decode-lws]", plan.LeaderWorkerSets)
	}

	prefillDep := plan.Deployments[0]
	if prefillDep.Name != "deepseek-v3-prefill" {
		t.Fatalf("prefill deployment name = %q", prefillDep.Name)
	}
	if _, serving := prefillDep.Spec.Template.Labels[v1.LabelServing]; serving {
		t.Fatal("prefill Pod must never carry inference.scclabs.dev/serving=true")
	}
	if prefillDep.Spec.Template.Labels[v1.LabelFlavor] != "gpu-l20-8x" {
		t.Errorf("prefill flavor label = %q, want gpu-l20-8x", prefillDep.Spec.Template.Labels[v1.LabelFlavor])
	}
	if prefillDep.Spec.Template.Spec.NodeSelector["pool"] != "prefill-l20" ||
		prefillDep.Spec.Template.Spec.NodeSelector["nvidia.com/gpu.product"] != "NVIDIA-L20" {
		t.Errorf("prefill nodeSelector = %v", prefillDep.Spec.Template.Spec.NodeSelector)
	}
	if !slices.Contains(prefillDep.Spec.Template.Spec.Containers[0].Args, "--disaggregation-mode=prefill") {
		t.Errorf("prefill args missing role extraArgs: %v", prefillDep.Spec.Template.Spec.Containers[0].Args)
	}
	prefillEnv := envSliceToMap(prefillDep.Spec.Template.Spec.Containers[0].Env)
	if prefillEnv["ROLE_OVERRIDE"] != "prefill-val" || prefillEnv["SHARED_ENV"] != "from-engine" {
		t.Errorf("prefill env = %v", prefillEnv)
	}

	// Decode LWS verification directly on typed struct.
	decodeLWS := plan.LeaderWorkerSets[0]
	leaderLabels := decodeLWS.Spec.LeaderWorkerTemplate.LeaderTemplate.Labels
	workerLabels := decodeLWS.Spec.LeaderWorkerTemplate.WorkerTemplate.Labels
	if leaderLabels[v1.LabelFlavor] != "amd-mi300x-8x" ||
		leaderLabels[v1.LabelPDRole] != v1.LabelPDRoleDecode ||
		leaderLabels[v1.LabelEngineWorker] != v1.LabelEngineWorkerValue {
		t.Errorf("decode leader labels = %v", leaderLabels)
	}
	if _, serving := leaderLabels[v1.LabelServing]; serving {
		t.Error("decode leader must not carry serving=true when disaggregatedRouter is enabled")
	}
	if workerLabels[v1.LabelEngineWorker] != v1.LabelEngineWorkerValue {
		t.Errorf("decode worker must carry engine-worker=true for <name>-workers headless discovery: %v", workerLabels)
	}
	decodeSel := decodeLWS.Spec.LeaderWorkerTemplate.LeaderTemplate.Spec.NodeSelector
	if decodeSel["pool"] != "decode-mi300x" || decodeSel["amd.com/gpu.product"] != "MI300X" {
		t.Errorf("decode nodeSelector = %v (must not collide with prefill-l20)", decodeSel)
	}

	// KEDA ScaledObject for multi-node decode targets LeaderWorkerSet.
	if len(plan.ScaledObjects) != 1 {
		t.Fatalf("ScaledObjects = %d, want 1", len(plan.ScaledObjects))
	}
	targetKind, _, _ := unstructured.NestedString(plan.ScaledObjects[0].Object, "spec", "scaleTargetRef", "kind")
	targetName, _, _ := unstructured.NestedString(plan.ScaledObjects[0].Object, "spec", "scaleTargetRef", "name")
	if targetKind != WorkloadKindLeaderWorkerSet || targetName != "deepseek-v3-decode-lws" {
		t.Errorf("decode KEDA scaleTargetRef = %s/%s, want LeaderWorkerSet/deepseek-v3-decode-lws", targetKind, targetName)
	}

	// PodGroup minMember = 5, minResources aggregates both heterogeneous GPU kinds.
	minMember, _, _ := unstructured.NestedInt64(plan.PodGroup.Object, "spec", "minMember")
	minRes, _, _ := unstructured.NestedStringMap(plan.PodGroup.Object, "spec", "minResources")
	if minMember != 5 || minRes["nvidia.com/gpu"] != "8" || minRes["amd.com/gpu"] != "32" || minRes["rdma/hca"] != "9" {
		t.Errorf("PodGroup minMember=%d minResources=%v", minMember, minRes)
	}
}

func TestCalculateResourceBillStoppedAndEngineDescriptors(t *testing.T) {
	dep := baseService()
	dep.Spec.DesiredState = v1.DesiredStateStopped
	bill, err := CalculateResourceBill(dep, nil)
	if err != nil {
		t.Fatalf("CalculateResourceBill stopped: %v", err)
	}
	if bill.DesiredPods != 0 || len(bill.DesiredAccelerators) != 0 || !bill.DesiredCPU.IsZero() {
		t.Fatalf("stopped bill should have zero desired resources, got %+v", bill)
	}

	reg := DefaultEngineProfileRegistry()
	descs := reg.ListDescriptors()
	if len(descs) < 5 {
		t.Fatalf("ListDescriptors = %d, want >= 5 built-in profiles", len(descs))
	}
	names := make([]string, 0, len(descs))
	for _, d := range descs {
		names = append(names, d.Name)
	}
	if !slices.IsSorted(names) || !slices.Contains(names, "vllm") || !slices.Contains(names, "sglang") {
		t.Fatalf("unexpected descriptors: %v", names)
	}

	// Regression: top-level flavorRef propagates cleanly into Disaggregated pools purely in memory
	// without mutating openapiDefaulted.Spec.
	openapiDefaulted := &v1.InferenceDeployment{
		Spec: v1.InferenceDeploymentSpec{
			FlavorRef: &v1.TypedObjectRef{Name: "gpu-2x"},
			Topology: v1.InferTopologySpec{
				Mode:               v1.TopologyDisaggregated,
				ResourcesPerWorker: v1.WorkerResources{GPUs: new(int32(1)), CPU: "8", Memory: "32Gi", ShmRatio: "0.5"},
				PrefillPool: &v1.InferDisaggRoleSpec{
					ResourcesPerWorker: v1.WorkerResources{GPUs: new(int32(1)), CPU: "8", Memory: "32Gi", ShmRatio: "0.5"},
				},
			},
		},
	}
	plans := BuildRolePlansWithFlavors(openapiDefaulted, map[string]FlavorSpec{
		"gpu-2x": {CPU: "16", Memory: "64Gi", Accelerator: &v1.AcceleratorSpec{Count: 2}},
	}, false)
	if len(plans) != 1 || plans[0].Resources.CPU != "16" || ResolveAccelerator(plans[0].Resources).Count != 2 {
		t.Fatalf("expected OpenAPI-defaulted PrefillPool to inherit top-level flavor in memory, got %+v", plans)
	}
	if openapiDefaulted.Spec.Topology.PrefillPool.ResourcesPerWorker.CPU != "8" {
		t.Fatal("BuildRolePlansWithFlavors must never mutate input InferenceDeployment spec")
	}
}

func ModelSourceFixture(claim, subPath string) v1.ModelSource {
	return v1.ModelSource{
		PVC: &v1.PVCModelSource{ClaimName: claim, SubPath: subPath},
	}
}

func envSliceToMap(envs []corev1.EnvVar) map[string]string {
	out := make(map[string]string, len(envs))
	for _, e := range envs {
		out[e.Name] = e.Value
	}
	return out
}
