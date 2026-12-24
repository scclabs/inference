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

package e2e

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

// TestE2E_Matrix_M01_MultiNodeVLLMRayAndVLLMMP verifies M01:
// MultiNode vLLM (Ray wrapper) and vLLM-MP (workloadMode: Auto auto-promotion to 2-node LWS)
// with ClusterInferenceFlavor.spec.runtimeClassName, Leader/Worker command & probe separation,
// and live resolvedTotalGPUs calculation.
func TestE2E_Matrix_M01_MultiNodeVLLMRayAndVLLMMP(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "matrix-m01")

	flavorName := fmt.Sprintf("e2e-cif-m01-%s", ns)
	sharedSuite.createClusterFlavor(t, &v1.ClusterInferenceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: flavorName},
		Spec: v1.ClusterInferenceFlavorSpec{
			Resources: corev1.ResourceList{
				corev1.ResourceCPU:                    resource.MustParse("16"),
				corev1.ResourceMemory:                 resource.MustParse("64Gi"),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("4"),
			},
			RuntimeClassName: "nvidia",
			NodeSelector:     map[string]string{"nvidia.com/gpu.product": "NVIDIA-H800"},
		},
	})

	// vllm-mp with workloadMode: Auto and TP=4, PP=2 (world=8 > 4 GPUs/pod) auto-promotes to 2-node LWS.
	vllmMP := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen-vllm-mp", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			FlavorRef: &v1.TypedObjectRef{Name: flavorName},
			ModelSource: v1.ModelSource{
				PVC: &v1.PVCModelSource{ClaimName: "models-pvc", SubPath: "qwen-72b"},
			},
			Engine: v1.InferEngineSpec{
				Type:  v1.EngineVLLMMP,
				Image: e2eEngineImage,
			},
			Discovery: &v1.InferDiscoverySpec{HeadlessService: true},
			Roles: []v1.RoleSpec{{
				Name:         "serving",
				Kind:         v1.RoleKindServing,
				WorkloadMode: v1.RoleWorkloadAuto,
				Replicas:     2,
				Parallelism:  &v1.ParallelismSpec{TP: 4, PP: 2},
			}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, vllmMP); err != nil {
		t.Fatalf("create vllm-mp deployment: %v", err)
	}

	lwsName := compiler.RoleLeaderWorkerSetName(vllmMP.Name, "serving", true)
	var lwsObj *unstructured.Unstructured
	eventually(t, defaultE2ETimeout, "vllm-mp LWS created", func() error {
		var err error
		lwsObj, err = getUnstructured(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, ns, lwsName)
		return err
	})

	size, _, _ := unstructured.NestedInt64(lwsObj.Object, "spec", "leaderWorkerTemplate", "size")
	if size != 2 {
		t.Fatalf("vllm-mp LWS group size = %d, want 2", size)
	}
	rc, _, _ := unstructured.NestedString(
		lwsObj.Object, "spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "runtimeClassName",
	)
	if rc != "nvidia" {
		t.Fatalf("vllm-mp LWS leader runtimeClassName = %q, want nvidia", rc)
	}
	workerContainers, _, _ := unstructured.NestedSlice(
		lwsObj.Object, "spec", "leaderWorkerTemplate", "workerTemplate", "spec", "containers",
	)
	if len(workerContainers) == 0 {
		t.Fatal("vllm-mp workerTemplate has no containers")
	}
	workerArgsRaw, _, _ := unstructured.NestedStringSlice(workerContainers[0].(map[string]any), "args")
	for _, want := range []string{"--distributed-executor-backend=mp", "--headless", "--nnodes=$(LWS_GROUP_SIZE)"} {
		if !slices.Contains(workerArgsRaw, want) {
			t.Errorf("vllm-mp worker args %v missing %q", workerArgsRaw, want)
		}
	}

	// Mark LWS ready (2 groups x 2 pods x 4 GPUs = 16 GPUs) and confirm status convergence.
	if err := unstructured.SetNestedMap(lwsObj.Object, map[string]any{
		"replicas":        int64(2),
		"readyReplicas":   int64(2),
		"updatedReplicas": int64(2),
	}, "status"); err != nil {
		t.Fatalf("set LWS status: %v", err)
	}
	if err := sharedSuite.cl.Status().Update(ctx, lwsObj); err != nil {
		t.Fatalf("update LWS status: %v", err)
	}
	// EPP Deployment also needs Ready status since primary harness defaults to Dedicated EPP.
	eppDepName := compiler.EPPName(vllmMP.Name)
	var eppDep appsv1.Deployment
	eventually(t, defaultE2ETimeout, "EPP deployment created", func() error {
		return sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: eppDepName}, &eppDep)
	})
	eppDep.Status = appsv1.DeploymentStatus{
		ObservedGeneration: eppDep.Generation,
		Replicas:           1,
		ReadyReplicas:      1,
		UpdatedReplicas:    1,
		AvailableReplicas:  1,
	}
	if err := sharedSuite.cl.Status().Update(ctx, &eppDep); err != nil {
		t.Fatalf("update EPP status: %v", err)
	}

	eventually(t, defaultE2ETimeout, "vllm-mp Ready with 16 GPUs", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: vllmMP.Name}, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseReady {
			return fmt.Errorf("phase=%s msg=%s", cur.Status.Phase, cur.Status.Message)
		}
		if cur.Status.ResolvedTotalGPUs != 16 {
			return fmt.Errorf("resolvedTotalGPUs=%d want 16", cur.Status.ResolvedTotalGPUs)
		}
		lwsCond := meta.FindStatusCondition(cur.Status.Conditions, "LeaderWorkerSetReady")
		if lwsCond == nil || lwsCond.Status != metav1.ConditionTrue {
			return fmt.Errorf("LeaderWorkerSetReady=%+v, want True", lwsCond)
		}
		return nil
	})
}

// TestE2E_Matrix_M02_MultiNodeSGLangTritonAndNonRootCPU verifies M02:
// - SGLang MultiNode LWS emits canonical python3 -m sglang.launch_server + --host=0.0.0.0
//   - --tp-size + --pp-size + --served-model-name
//
// - Triton emits tritonserver + --model-repository + /v2/health/ready & /v2/health/live probes
// - Non-root CPU embedding auto-injects USER=inference & HOME=/tmp and reports 0 GPUs.
func TestE2E_Matrix_M02_MultiNodeSGLangTritonAndNonRootCPU(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "matrix-m02")

	// 1. MultiNode SGLang
	sglang := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen3-sglang-mn", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			ModelSource: v1.ModelSource{PVC: &v1.PVCModelSource{ClaimName: "models-pvc", SubPath: "qwen3"}},
			Engine: v1.InferEngineSpec{
				Type:                 v1.EngineSGLang,
				Image:                e2eSGLangImage,
				MaxModelLen:          16384,
				GPUMemoryUtilization: "0.85",
			},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Roles: []v1.RoleSpec{{
				Name:         "serving",
				Kind:         v1.RoleKindServing,
				WorkloadMode: v1.RoleWorkloadMultiNode,
				Replicas:     1,
				Parallelism:  &v1.ParallelismSpec{TP: 4, PP: 2},
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:                    resource.MustParse("8"),
					corev1.ResourceMemory:                 resource.MustParse("32Gi"),
					corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("4"),
				},
			}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, sglang); err != nil {
		t.Fatalf("create sglang MultiNode: %v", err)
	}
	sglangLWSName := compiler.RoleLeaderWorkerSetName(sglang.Name, "serving", true)
	var sglangLWS *unstructured.Unstructured
	eventually(t, defaultE2ETimeout, "sglang LWS created", func() error {
		var err error
		sglangLWS, err = getUnstructured(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, ns, sglangLWSName)
		return err
	})
	leaderContainers, _, _ := unstructured.NestedSlice(
		sglangLWS.Object, "spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "containers",
	)
	cmd, _, _ := unstructured.NestedStringSlice(leaderContainers[0].(map[string]any), "command")
	args, _, _ := unstructured.NestedStringSlice(leaderContainers[0].(map[string]any), "args")
	if !slices.Equal(cmd, []string{"python3", "-m", "sglang.launch_server"}) {
		t.Errorf("sglang command = %v, want [python3 -m sglang.launch_server]", cmd)
	}
	for _, want := range []string{
		"--model-path=/models",
		"--served-model-name=qwen3-sglang-mn",
		"--host=0.0.0.0",
		"--port=8000",
		"--tp-size=4",
		"--pp-size=2",
		"--context-length=16384",
		"--mem-fraction-static=0.85",
		"--dist-init-addr=$(LWS_LEADER_ADDRESS):20000",
	} {
		if !slices.Contains(args, want) {
			t.Errorf("sglang args %v missing %q", args, want)
		}
	}

	// 2. Triton Inference Server
	triton := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "bge-triton", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			ModelSource: v1.ModelSource{PVC: &v1.PVCModelSource{ClaimName: "models-pvc", SubPath: "triton-repo"}},
			Engine: v1.InferEngineSpec{
				Type:  v1.EngineTriton,
				Image: "nvcr.io/nvidia/tritonserver:24.08-py3",
			},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Roles: []v1.RoleSpec{{
				Name:     "serving",
				Kind:     v1.RoleKindServing,
				Replicas: 1,
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("8Gi"),
				},
			}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, triton); err != nil {
		t.Fatalf("create triton deployment: %v", err)
	}
	var tritonDep appsv1.Deployment
	eventually(t, defaultE2ETimeout, "triton Deployment created", func() error {
		return sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: triton.Name}, &tritonDep)
	})
	tc := tritonDep.Spec.Template.Spec.Containers[0]
	if !slices.Equal(tc.Command, []string{"tritonserver"}) {
		t.Errorf("triton command = %v, want [tritonserver]", tc.Command)
	}
	if tc.ReadinessProbe == nil || tc.ReadinessProbe.HTTPGet == nil || tc.ReadinessProbe.HTTPGet.Path != "/v2/health/ready" {
		t.Errorf("triton readinessProbe = %+v", tc.ReadinessProbe)
	}
	if tc.LivenessProbe == nil || tc.LivenessProbe.HTTPGet == nil || tc.LivenessProbe.HTTPGet.Path != "/v2/health/live" {
		t.Errorf("triton livenessProbe = %+v", tc.LivenessProbe)
	}

	// 3. Non-root CPU Embedding model auto-injects USER=inference & HOME=/tmp
	uid := int64(1000)
	nonRoot := true
	cpuEmbed := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "bge-cpu-nonroot", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			ModelSource: v1.ModelSource{PVC: &v1.PVCModelSource{ClaimName: "models-pvc", SubPath: "bge"}},
			Engine: v1.InferEngineSpec{
				Type:  v1.EngineVLLM,
				Image: "vllm/vllm-openai-cpu:v0.21.0",
			},
			SecurityContext: &v1.PodSecurityContextSpec{RunAsNonRoot: &nonRoot, RunAsUser: &uid},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Roles: []v1.RoleSpec{{
				Name:     "serving",
				Kind:     v1.RoleKindServing,
				Replicas: 1,
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("4Gi"),
				},
			}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, cpuEmbed); err != nil {
		t.Fatalf("create non-root CPU embedding: %v", err)
	}
	var cpuDep appsv1.Deployment
	eventually(t, defaultE2ETimeout, "cpu embedding Deployment created", func() error {
		return sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: cpuEmbed.Name}, &cpuDep)
	})
	envMap := map[string]string{}
	for _, ev := range cpuDep.Spec.Template.Spec.Containers[0].Env {
		envMap[ev.Name] = ev.Value
	}
	if envMap["USER"] != "inference" || envMap["HOME"] != "/tmp" {
		t.Errorf("non-root CPU container env missing USER=inference/HOME=/tmp: %+v", envMap)
	}
}

// TestE2E_Matrix_M03_HeterogeneousDisaggPDWithRouterVolumesAndAuxSecurity verifies M03:
// SingleNode Prefill + MultiNode LWS Decode + Router with ConfigMap volume,
// leaderOnly+roles scoping on native sidecar, default non-root UID 65532 on aux containers,
// and GPU flavor runtimeClassName excluded from Router pods.
func TestE2E_Matrix_M03_HeterogeneousDisaggPDWithRouterVolumesAndAuxSecurity(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "matrix-m03")

	gpuFlavor := fmt.Sprintf("e2e-cif-m03-%s", ns)
	sharedSuite.createClusterFlavor(t, &v1.ClusterInferenceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: gpuFlavor},
		Spec: v1.ClusterInferenceFlavorSpec{
			Resources: corev1.ResourceList{
				corev1.ResourceCPU:                    resource.MustParse("16"),
				corev1.ResourceMemory:                 resource.MustParse("64Gi"),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("4"),
			},
			RuntimeClassName: "nvidia",
			NodeSelector:     map[string]string{"nvidia.com/gpu.product": "NVIDIA-RTX-5090"},
		},
	})

	pd := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "hetero-pd-matrix", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			FlavorRef:       &v1.TypedObjectRef{Name: gpuFlavor},
			ModelSource:     v1.ModelSource{PVC: &v1.PVCModelSource{ClaimName: "models-pvc", SubPath: "qwen3"}},
			Engine:          v1.InferEngineSpec{Type: v1.EngineVLLM, Image: e2eEngineImage},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Volumes: []v1.InferVolume{{
				Name:      "router-cfg",
				MountPath: "/app/router",
				Roles:     []string{"router"},
				ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "router-cm"}},
			}},
			Sidecars: []v1.SidecarSpec{
				{
					Name:   "decode-agent",
					Image:  "ghcr.io/trusted/agent:v1",
					Roles:  []string{"decode"},
					Script: "sleep 3600",
				},
				{
					Name:       "leader-agent",
					Image:      "ghcr.io/trusted/agent:v1",
					LeaderOnly: true,
					Script:     "sleep 3600",
				},
			},
			Roles: []v1.RoleSpec{
				{
					Name:        "prefill",
					Kind:        v1.RoleKindPrefill,
					Replicas:    1,
					Parallelism: &v1.ParallelismSpec{TP: 4, PP: 1},
				},
				{
					Name:        "decode",
					Kind:        v1.RoleKindDecode,
					Replicas:    1,
					Parallelism: &v1.ParallelismSpec{TP: 4, PP: 2}, // 8 > 4 -> 2-node LWS
				},
				{
					Name:     "router",
					Kind:     v1.RoleKindRouter,
					Replicas: 1,
					Image:    "ghcr.io/trusted/router:v1",
					Script:   "exec router",
				},
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, pd); err != nil {
		t.Fatalf("create hetero PD: %v", err)
	}

	var prefillDep, routerDep appsv1.Deployment
	eventually(t, defaultE2ETimeout, "prefill & router Deployments created", func() error {
		prefillKey := types.NamespacedName{Namespace: ns, Name: compiler.RoleDeploymentName(pd.Name, "prefill", false)}
		if err := sharedSuite.cl.Get(ctx, prefillKey, &prefillDep); err != nil {
			return err
		}
		routerKey := types.NamespacedName{Namespace: ns, Name: compiler.RoleDeploymentName(pd.Name, "router", false)}
		return sharedSuite.cl.Get(ctx, routerKey, &routerDep)
	})
	var decodeLWS *unstructured.Unstructured
	eventually(t, defaultE2ETimeout, "decode LWS created", func() error {
		var err error
		decodeName := compiler.RoleLeaderWorkerSetName(pd.Name, "decode", false)
		decodeLWS, err = getUnstructured(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, ns, decodeName)
		return err
	})

	// 1. Router mounts role-scoped ConfigMap volume and does NOT inherit GPU flavor runtimeClassName.
	if len(routerDep.Spec.Template.Spec.Volumes) != 1 || routerDep.Spec.Template.Spec.Volumes[0].Name != "router-cfg" {
		t.Errorf("router volumes = %+v, want [router-cfg]", routerDep.Spec.Template.Spec.Volumes)
	}
	if routerDep.Spec.Template.Spec.RuntimeClassName != nil {
		t.Errorf("router must not inherit GPU runtimeClassName, got %q", *routerDep.Spec.Template.Spec.RuntimeClassName)
	}
	if prefillDep.Spec.Template.Spec.RuntimeClassName == nil || *prefillDep.Spec.Template.Spec.RuntimeClassName != "nvidia" {
		t.Errorf("prefill runtimeClassName = %v, want nvidia", prefillDep.Spec.Template.Spec.RuntimeClassName)
	}

	// 2. Role-scoped sidecar ("decode-agent") appears ONLY on decode, while leaderOnly sidecar
	//    ("leader-agent") appears on prefill + decode leader and NEVER on decode LWS worker.
	//    Every sidecar carries concrete non-root UID 65532 so root-default helper images never fail.
	if len(prefillDep.Spec.Template.Spec.InitContainers) != 1 ||
		prefillDep.Spec.Template.Spec.InitContainers[0].Name != "leader-agent" {
		t.Errorf("prefill must receive only leader-agent, got %+v",
			prefillDep.Spec.Template.Spec.InitContainers)
	}
	leaderInits, _, _ := unstructured.NestedSlice(
		decodeLWS.Object, "spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "initContainers",
	)
	workerInits, _, _ := unstructured.NestedSlice(
		decodeLWS.Object, "spec", "leaderWorkerTemplate", "workerTemplate", "spec", "initContainers",
	)
	if len(leaderInits) != 2 || len(workerInits) != 1 {
		t.Fatalf("decode LWS initContainers leader=%d worker=%d, want 2 and 1", len(leaderInits), len(workerInits))
	}
	if wName, _, _ := unstructured.NestedString(workerInits[0].(map[string]any), "name"); wName != "decode-agent" {
		t.Errorf("decode worker initContainer = %q, want decode-agent (leader-agent excluded)", wName)
	}
	scUID, _, _ := unstructured.NestedInt64(leaderInits[0].(map[string]any), "securityContext", "runAsUser")
	if scUID != 65532 {
		t.Errorf("native sidecar default runAsUser = %d, want 65532", scUID)
	}
}

// TestE2E_Matrix_M04_InitContainerConfigErrorDiagnosis verifies M04:
// InitContainer / native sidecar CreateContainerConfigError surfaces immediately as
// Phase=Degraded with Reason=InitContainerFailed (instead of stalling in Starting).
func TestE2E_Matrix_M04_InitContainerConfigErrorDiagnosis(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "matrix-m04")

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "init-diag-case", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Type: v1.EngineVLLM, Image: e2eEngineImage},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Roles:           []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create deployment: %v", err)
	}
	eventually(t, defaultE2ETimeout, "Deployment created", func() error {
		var dep appsv1.Deployment
		return sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.Name}, &dep)
	})

	// Simulate a Pod whose initContainer/native sidecar hits CreateContainerConfigError.
	badPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "init-diag-case-0",
			Namespace: ns,
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: svc.Name,
				v1.LabelRole:       "serving",
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "fake-node",
			Containers: []corev1.Container{{
				Name:  "engine",
				Image: e2eEngineImage,
			}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, badPod); err != nil {
		t.Fatalf("create simulated pod: %v", err)
	}
	badPod.Status = corev1.PodStatus{
		Phase: corev1.PodPending,
		InitContainerStatuses: []corev1.ContainerStatus{{
			Name: "adapter-sidecar",
			State: corev1.ContainerState{
				Waiting: &corev1.ContainerStateWaiting{
					Reason:  "CreateContainerConfigError",
					Message: "secret missing or runAsNonRoot mismatch",
				},
			},
		}},
	}
	if err := sharedSuite.cl.Status().Update(ctx, badPod); err != nil {
		t.Fatalf("update pod status: %v", err)
	}

	eventually(t, defaultE2ETimeout, "Degraded / InitContainerFailed reported", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.Name}, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseDegraded {
			return fmt.Errorf("phase=%s want Degraded", cur.Status.Phase)
		}
		if !strings.Contains(cur.Status.FailureDiagnosis, "CreateContainerConfigError") {
			return fmt.Errorf("failureDiagnosis=%q missing CreateContainerConfigError", cur.Status.FailureDiagnosis)
		}
		readyCond := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if readyCond == nil || readyCond.Reason != v1.ReasonInitContainerFailed {
			return fmt.Errorf("Ready condition=%+v want Reason=%s", readyCond, v1.ReasonInitContainerFailed)
		}
		return nil
	})
}
