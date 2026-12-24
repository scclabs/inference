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
	"encoding/json"
	"reflect"
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestUnifiedRolesSingleMultiDisaggregatedAndCustomWorker(t *testing.T) {
	t.Run("single Serving role with custom name owns primary workload", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Roles = []v1.RoleSpec{{
			Name:      "main",
			Replicas:  2, // Kind omitted -> defaults to Serving
			Resources: testResourceList("cpu", "8", "memory", "32Gi", "nvidia.com/gpu", "1"),
		}}
		svc.Spec.Autoscaling = nil

		if err := ValidateInferenceDeployment(svc); err != nil {
			t.Fatalf("ValidateInferenceDeployment: %v", err)
		}
		plan, err := Compile(svc, CompileInput{IncludeWorkloads: true, DefaultEPPMode: v1.EPPModeDisabled})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if plan.Topology != v1.TopologySingleNode || len(plan.Deployments) != 1 {
			t.Fatalf("topology=%s deployments=%d, want SingleNode/1", plan.Topology, len(plan.Deployments))
		}
		dep := plan.Deployments[0]
		if dep.Name != svc.Name {
			t.Errorf("deployment name = %q, want %q", dep.Name, svc.Name)
		}
		lbls := dep.Spec.Template.Labels
		if lbls[v1.LabelRole] != "main" || lbls[v1.LabelRoleKind] != "serving" ||
			lbls[v1.LabelServing] != v1.LabelServingValue || lbls[v1.LabelEngineWorker] != v1.LabelEngineWorkerValue {
			t.Errorf("unexpected pod labels: %+v", lbls)
		}
	})

	t.Run("Auto, MultiNode, SingleNode workloadMode and GroupSize override", func(t *testing.T) {
		// Auto with PP>1 and no GPUs -> MultiNode LWS with size=PP.
		autoNoGPU := baseService()
		autoNoGPU.Spec.Autoscaling = nil
		autoNoGPU.Spec.Roles = []v1.RoleSpec{{
			Name:        "serving",
			Parallelism: &v1.ParallelismSpec{TP: 1, PP: 3},
			Resources:   testResourceList("cpu", "8", "memory", "32Gi"),
		}}
		plans := BuildRolePlans(autoNoGPU)
		if plans[0].WorkloadKind != WorkloadKindLeaderWorkerSet || plans[0].PodsPerReplica != 3 {
			t.Fatalf("auto PP=3 plan = %+v, want LWS size 3", plans[0])
		}

		// Explicit MultiNode with GroupSize=4 (e.g. external webhook injects GPUs).
		explicitMN := baseService()
		explicitMN.Spec.Autoscaling = nil
		explicitMN.Spec.Roles = []v1.RoleSpec{{
			Name:         "serving",
			WorkloadMode: v1.RoleWorkloadMultiNode,
			Parallelism:  &v1.ParallelismSpec{TP: 8, PP: 1, GroupSize: new(int32(4))},
		}}
		mnPlan, err := Compile(explicitMN, CompileInput{
			IncludeWorkloads: true,
			EnableLWS:        true,
			DefaultEPPMode:   v1.EPPModeDisabled,
		})
		if err != nil {
			t.Fatalf("Compile explicit MultiNode: %v", err)
		}
		if len(mnPlan.LeaderWorkerSets) != 1 || mnPlan.LeaderWorkerSets[0].Spec.LeaderWorkerTemplate.Size != 4 {
			t.Fatalf("LWS group size = %+v, want 4", mnPlan.LeaderWorkerSets)
		}

		// Explicit SingleNode forces Deployment even when TP*PP > GPUs.
		forcedSN := baseService()
		forcedSN.Spec.Autoscaling = nil
		forcedSN.Spec.Roles = []v1.RoleSpec{{
			Name:         "serving",
			WorkloadMode: v1.RoleWorkloadSingleNode,
			Parallelism:  &v1.ParallelismSpec{TP: 4, PP: 2},
			Resources:    testResourceList("nvidia.com/gpu", "2"),
		}}
		snPlans := BuildRolePlans(forcedSN)
		if snPlans[0].WorkloadKind != WorkloadKindDeployment || EffectiveTopology(forcedSN) != v1.TopologySingleNode {
			t.Fatalf("forced SingleNode plan = %+v, want Deployment", snPlans[0])
		}
	})

	t.Run("Disaggregated Prefill+Decode+Worker+Router arbitrary names and env discovery", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Autoscaling = nil
		svc.Spec.Engine.Image = "" // Every role supplies its own image.
		svc.Spec.KVTransferBackend = "mooncake-rdma"
		svc.Spec.Discovery = &v1.InferDiscoverySpec{HeadlessService: true}
		svc.Spec.Roles = []v1.RoleSpec{
			{
				Name:      "vision-enc",
				Kind:      v1.RoleKindWorker,
				Image:     "ghcr.io/example/encoder:v1",
				Replicas:  1,
				Resources: testResourceList("cpu", "8", "memory", "32Gi", "nvidia.com/gpu", "1"),
			},
			{
				Name:        "prefill",
				Kind:        v1.RoleKindPrefill,
				Image:       "ghcr.io/example/vllm:v1",
				Replicas:    2,
				Parallelism: &v1.ParallelismSpec{TP: 2},
				Resources:   testResourceList("cpu", "16", "memory", "64Gi", "nvidia.com/gpu", "2"),
			},
			{
				Name:        "decode",
				Kind:        v1.RoleKindDecode,
				Image:       "ghcr.io/example/vllm:v1",
				Replicas:    1,
				Parallelism: &v1.ParallelismSpec{TP: 4},
				Resources:   testResourceList("cpu", "32", "memory", "128Gi", "nvidia.com/gpu", "4"),
			},
			{
				Name:      "pd-router",
				Kind:      v1.RoleKindRouter,
				Image:     "ghcr.io/example/router:v1",
				Replicas:  2,
				Command:   []string{"router"},
				Args:      []string{"--listen=:8000"},
				ExtraArgs: []string{"--verbose"},
				Resources: testResourceList("cpu", "1", "memory", "1Gi"),
			},
		}

		if err := ValidateInferenceDeployment(svc); err != nil {
			t.Fatalf("ValidateInferenceDeployment: %v", err)
		}
		plan, err := Compile(svc, CompileInput{
			IncludeWorkloads: true,
			EnableGateway:    true,
			DefaultEPPMode:   v1.EPPModeDedicated,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if plan.Topology != v1.TopologyDisaggregated {
			t.Errorf("topology = %s, want Disaggregated", plan.Topology)
		}
		if len(plan.Deployments) != 4 {
			t.Fatalf("deployments = %d, want 4", len(plan.Deployments))
		}

		// Custom Worker role carries engine-worker=true and role-kind=worker, never serving=true.
		enc := plan.Deployments[0]
		if enc.Name != svc.Name+"-vision-enc" {
			t.Errorf("worker deployment name = %q", enc.Name)
		}
		if enc.Spec.Template.Labels[v1.LabelEngineWorker] != v1.LabelEngineWorkerValue ||
			enc.Spec.Template.Labels[v1.LabelRoleKind] != "worker" ||
			enc.Spec.Template.Labels[v1.LabelServing] != "" {
			t.Errorf("unexpected worker role labels: %+v", enc.Spec.Template.Labels)
		}

		// Router receives peer service URLs (including custom worker role), KV transfer backend, custom resources, and ExtraArgs.
		router := plan.Deployments[3]
		rc := router.Spec.Template.Spec.Containers[0]
		if rc.Name != "pd-router" || !slices.Equal(rc.Command, []string{"router"}) ||
			!slices.Equal(rc.Args, []string{"--listen=:8000", "--verbose"}) {
			t.Errorf("unexpected router container exec: name=%s cmd=%v args=%v", rc.Name, rc.Command, rc.Args)
		}
		if qty := rc.Resources.Requests[corev1.ResourceCPU]; qty.Value() != 1 {
			t.Errorf("router cpu = %s, want 1", qty.String())
		}
		rEnv := envSliceToMap(rc.Env)
		for k, want := range map[string]string{
			"VISION_ENC_SERVICE_URL":        "http://qwen3-32b-vision-enc.infer-shared.svc:8000",
			"PREFILL_SERVICE_URL":           "http://qwen3-32b-prefill.infer-shared.svc:8000",
			"DECODE_SERVICE_URL":            "http://qwen3-32b-decode.infer-shared.svc:8000",
			"KV_TRANSFER_BACKEND":           "mooncake-rdma",
			"INFERENCE_KV_TRANSFER_BACKEND": "mooncake-rdma",
		} {
			if rEnv[k] != want {
				t.Errorf("router env[%s] = %q, want %q", k, rEnv[k], want)
			}
		}

		// InferencePool disaggregated annotations reference prefill, decode, router, and KV backend.
		poolAnn := plan.InferencePool.GetAnnotations()
		if poolAnn["inference.scclabs.dev/disaggregated"] != "true" ||
			poolAnn["inference.scclabs.dev/prefill-service"] != svc.Name+"-prefill" ||
			poolAnn["inference.scclabs.dev/decode-service"] != svc.Name+"-decode" ||
			poolAnn["inference.scclabs.dev/pd-router"] != svc.Name+"-pd-router" ||
			poolAnn["inference.scclabs.dev/kv-transfer-backend"] != "mooncake-rdma" {
			t.Errorf("unexpected disaggregated InferencePool annotations: %+v", poolAnn)
		}

		// KeepDeployments & KeepServices include every role + EPP + headless workers.
		for _, wantDep := range []string{
			svc.Name + "-vision-enc", svc.Name + "-prefill", svc.Name + "-decode", svc.Name + "-pd-router", EPPName(svc.Name),
		} {
			if _, ok := plan.KeepDeployments[wantDep]; !ok {
				t.Errorf("KeepDeployments missing %q: %+v", wantDep, plan.KeepDeployments)
			}
		}
		for _, wantSvc := range []string{
			svc.Name, WorkersHeadlessServiceName(svc.Name), svc.Name + "-vision-enc", svc.Name + "-prefill", svc.Name + "-decode", EPPName(svc.Name),
		} {
			if _, ok := plan.KeepServices[wantSvc]; !ok {
				t.Errorf("KeepServices missing %q: %+v", wantSvc, plan.KeepServices)
			}
		}
	})

	t.Run("standalone Worker role is not primary single serving", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Autoscaling = nil
		svc.Spec.Roles = []v1.RoleSpec{{Name: "draft", Kind: v1.RoleKindWorker, Replicas: 1}}
		plans := BuildRolePlans(svc)
		if plans[0].IsPrimarySingle || plans[0].ServesTraffic || plans[0].WorkloadName != svc.Name+"-draft" {
			t.Fatalf("unexpected standalone Worker RolePlan: %+v", plans[0])
		}
	})

	t.Run("role validation catches structural errors", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(*v1.InferenceDeployment)
		}{
			{"empty roles", func(s *v1.InferenceDeployment) { s.Spec.Roles = nil }},
			{"exceeds 8 roles", func(s *v1.InferenceDeployment) {
				s.Spec.Autoscaling = nil
				s.Spec.Roles = make([]v1.RoleSpec, 9)
				for i := range 9 {
					s.Spec.Roles[i] = v1.RoleSpec{Name: "r" + string(rune('a'+i))}
				}
			}},
			{"reserved role name epp", func(s *v1.InferenceDeployment) { s.Spec.Roles[0].Name = roleEPP }},
			{"duplicate role names", func(s *v1.InferenceDeployment) {
				s.Spec.Autoscaling = nil
				s.Spec.Roles = []v1.RoleSpec{{Name: "dup"}, {Name: "dup"}}
			}},
			{"missing image on role when engine.image empty", func(s *v1.InferenceDeployment) {
				s.Spec.Engine.Image = ""
				s.Spec.Roles[0].Image = ""
			}},
			{"router with MultiNode", func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0] = v1.RoleSpec{Name: "router", Kind: v1.RoleKindRouter, WorkloadMode: v1.RoleWorkloadMultiNode}
			}},
			{"top-level autoscaling on multi-role", func(s *v1.InferenceDeployment) {
				s.Spec.Roles = []v1.RoleSpec{
					{Name: "prefill", Kind: v1.RoleKindPrefill},
					{Name: "decode", Kind: v1.RoleKindDecode},
				}
			}},
			{"groupSize < 2", func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Parallelism = &v1.ParallelismSpec{GroupSize: new(int32(1))}
			}},
			{"invalid role kind", func(s *v1.InferenceDeployment) { s.Spec.Roles[0].Kind = "Unknown" }},
			{"invalid workloadMode", func(s *v1.InferenceDeployment) { s.Spec.Roles[0].WorkloadMode = "BadMode" }},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				s := baseService()
				tc.mutate(s)
				if err := ValidateInferenceDeployment(s); err == nil {
					t.Fatalf("expected validation error for %s", tc.name)
				}
			})
		}
	})
}

func TestResourceListOmitDefaultsFlavorMergeAndImmutability(t *testing.T) {
	t.Run("OmitDefaultResources omits CPU/Memory defaults and uses DefaultShmSize fallback", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Resources = nil
		svc.Spec.Roles[0].Resources = nil
		svc.Spec.Roles[0].Parallelism = &v1.ParallelismSpec{TP: 1}

		dep := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{
			OmitDefaultResources: true,
			DefaultShmSize:       "12Gi",
		})[0]
		c := dep.Spec.Template.Spec.Containers[0]
		if len(c.Resources.Requests) != 0 || len(c.Resources.Limits) != 0 {
			t.Fatalf("expected empty resource requests/limits with OmitDefaultResources=true, got %+v", c.Resources)
		}
		shmVol := dep.Spec.Template.Spec.Volumes[0]
		if shmVol.EmptyDir == nil || shmVol.EmptyDir.SizeLimit == nil || shmVol.EmptyDir.SizeLimit.String() != "12Gi" {
			t.Fatalf("expected /dev/shm fallback size 12Gi, got %+v", shmVol.EmptyDir)
		}

		// DefaultShmSize empty -> DefaultFallbackShmSize ("8Gi").
		depDefaultShm := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{
			OmitDefaultResources: true,
		})[0]
		if got := depDefaultShm.Spec.Template.Spec.Volumes[0].EmptyDir.SizeLimit.String(); got != DefaultFallbackShmSize {
			t.Errorf("fallback shm = %q, want %q", got, DefaultFallbackShmSize)
		}
	})

	t.Run("DefaultWorkerCPU and DefaultWorkerMemory override built-in defaults", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Resources = nil
		svc.Spec.Roles[0].Resources = nil

		dep := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{
			DefaultWorkerCPU:    "12",
			DefaultWorkerMemory: "48Gi",
		})[0]
		req := dep.Spec.Template.Spec.Containers[0].Resources.Requests
		if req.Cpu().Value() != 12 || req.Memory().String() != "48Gi" {
			t.Fatalf("default worker resources = cpu=%s mem=%s, want 12/48Gi", req.Cpu().String(), req.Memory().String())
		}
		// ShmRatio is 0.5 of 48Gi = 24Gi.
		if got := dep.Spec.Template.Spec.Volumes[0].EmptyDir.SizeLimit.String(); got != "24Gi" {
			t.Errorf("dshm size = %q, want 24Gi", got)
		}
	})

	t.Run("spec.resources + role.resources + ClusterInferenceFlavor merge without mutating input", func(t *testing.T) {
		cif := &v1.ClusterInferenceFlavor{
			ObjectMeta: metav1.ObjectMeta{Name: "h100-4x-multus"},
			Spec: v1.ClusterInferenceFlavorSpec{
				Resources: testResourceList(
					"cpu", "48",
					"memory", "384Gi",
					"nvidia.com/gpu", "4",
					"rdma/hca", "2",
				),
				ShmRatio:       "0.25",
				RDMAMode:       v1.RDMAModeMultus,
				PodAnnotations: map[string]string{"k8s.v1.cni.cncf.io/networks": "kube-system/rdma-net"},
				EnvOverrides: map[string]string{
					"NCCL_IB_HCA":     "mlx5_0,mlx5_1",
					"INFERENCE_NAME":  "must-be-ignored-reserved",
					"VLLM_CACHE_SALT": "must-be-ignored-reserved",
				},
				NodeSelector: map[string]string{"gpu-tier": "h100", "zone": "flavor-zone"},
				Tolerations:  []corev1.Toleration{{Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule}},
			},
		}
		flavor, err := FlavorFromClusterInferenceFlavor(cif)
		if err != nil {
			t.Fatalf("FlavorFromClusterInferenceFlavor: %v", err)
		}

		svc := baseService()
		svc.Spec.FlavorRef = &v1.TypedObjectRef{Name: cif.Name}
		svc.Spec.Resources = testResourceList("cpu", "4", "ephemeral-storage", "100Gi")
		svc.Spec.Roles[0].Resources = testResourceList("cpu", "8", "memory", "32Gi")
		svc.Spec.Scheduling.NodeSelector = map[string]string{"zone": "spec-zone"}
		svc.Spec.Roles[0].NodeSelector = map[string]string{"rack": "r1"}

		beforeJSON, _ := json.Marshal(svc)
		origCopy := svc.DeepCopy()

		flavors := map[string]FlavorSpec{cif.Name: flavor}
		bill, err := CalculateResourceBill(svc, flavors)
		if err != nil {
			t.Fatalf("CalculateResourceBill: %v", err)
		}
		plan, err := Compile(svc, CompileInput{
			Flavors:          flavors,
			IncludeWorkloads: true,
			DefaultEPPMode:   v1.EPPModeDisabled,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}

		afterJSON, _ := json.Marshal(svc)
		if string(beforeJSON) != string(afterJSON) || !reflect.DeepEqual(svc, origCopy) {
			t.Fatal("input InferenceDeployment was mutated during flavor expansion")
		}

		c := plan.Deployments[0].Spec.Template.Spec.Containers[0]
		req := c.Resources.Requests
		gpuQty := req["nvidia.com/gpu"]
		rdmaQty := req["rdma/hca"]
		ephQty := req[corev1.ResourceEphemeralStorage]
		if req.Cpu().Value() != 48 || req.Memory().String() != "384Gi" ||
			gpuQty.Value() != 4 || rdmaQty.Value() != 2 ||
			ephQty.String() != "100Gi" {
			t.Errorf("merged requests = %+v", req)
		}
		// Requests == Limits (Guaranteed QoS).
		if !reflect.DeepEqual(c.Resources.Requests, c.Resources.Limits) {
			t.Errorf("expected symmetric Requests == Limits, got req=%v lim=%v", c.Resources.Requests, c.Resources.Limits)
		}
		if bill.DesiredAccelerators["nvidia.com/gpu"] != 4 || bill.DesiredNetworkDevices["rdma/hca"] != 2 {
			t.Errorf("unexpected bill: %+v", bill)
		}

		// Flavor EnvOverrides applied (skipping reserved INFERENCE_NAME / VLLM_CACHE_SALT).
		envMap := envSliceToMap(c.Env)
		if envMap["NCCL_IB_HCA"] != "mlx5_0,mlx5_1" {
			t.Errorf("expected NCCL_IB_HCA from flavor EnvOverrides, got %+v", envMap)
		}
		if envMap["INFERENCE_NAME"] != svc.Name || envMap["VLLM_CACHE_SALT"] != svc.Namespace {
			t.Errorf("flavor EnvOverrides must not overwrite reserved env vars: %+v", envMap)
		}

		// NodeSelector precedence: role > spec > flavor.
		sel := plan.Deployments[0].Spec.Template.Spec.NodeSelector
		if sel["gpu-tier"] != "h100" || sel["zone"] != "spec-zone" || sel["rack"] != "r1" {
			t.Errorf("nodeSelector = %+v, want gpu-tier=h100 zone=spec-zone rack=r1", sel)
		}
		if plan.Deployments[0].Spec.Template.Annotations["k8s.v1.cni.cncf.io/networks"] != "kube-system/rdma-net" {
			t.Errorf("flavor PodAnnotations missing: %+v", plan.Deployments[0].Spec.Template.Annotations)
		}
	})

	t.Run("ClusterInferenceFlavor validation rejects bad resources, shmRatio, and rdmaMode", func(t *testing.T) {
		if _, err := FlavorFromClusterInferenceFlavor(nil); err == nil {
			t.Error("expected nil ClusterInferenceFlavor to fail")
		}
		badSpecs := []v1.ClusterInferenceFlavorSpec{
			{Resources: testResourceList("hugepages-2Mi", "2Gi")},
			{Resources: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("0")}},
			{ShmRatio: "1.5"},
			{RDMAMode: "InvalidMode"},
		}
		for i, sp := range badSpecs {
			if _, err := FlavorFromClusterInferenceFlavor(&v1.ClusterInferenceFlavor{
				ObjectMeta: metav1.ObjectMeta{Name: "bad"},
				Spec:       sp,
			}); err == nil {
				t.Errorf("case %d: expected FlavorFromClusterInferenceFlavor to reject %+v", i, sp)
			}
		}
	})

	t.Run("explicit RDMA bool toggle forces or disables fabric attachment", func(t *testing.T) {
		// Force RDMA=true on 1-GPU single-node role -> attaches rdma/hca=1.
		forceOn := baseService()
		forceOn.Spec.RDMA = new(true)
		depOn := testCompileDeployments(t, forceOn, ModelMountSpec{}, RenderOptions{})[0]
		if qty := depOn.Spec.Template.Spec.Containers[0].Resources.Requests["rdma/hca"]; qty.Value() != 1 {
			t.Errorf("expected rdma/hca=1 when spec.rdma=true, got %v", qty)
		}

		// Force RDMA=false on 8-GPU multi-node role -> suppresses auto-RDMA.
		forceOff := multiNodeService()
		forceOff.Spec.Roles[0].RDMA = new(false)
		plans := BuildRolePlans(forceOff)
		if netDev := ResolveRoleFabric(plans[0], ""); netDev.Enabled {
			t.Errorf("expected role.rdma=false to suppress auto-RDMA, got %+v", netDev)
		}
	})
}

func TestPodLabelsAnnotationsPassthroughAndReservedPrefixes(t *testing.T) {
	svc := baseService()
	svc.Annotations = map[string]string{"kueue.x-k8s.io/workload-priority": "p0"}
	svc.Spec.PodLabels = map[string]string{
		"team.example.com/owner": "ml-infra",
		"tier":                   "from-spec",
	}
	svc.Spec.PodAnnotations = map[string]string{
		"app.kubernetes.io/note":      "allowed-annotation",
		"k8s.v1.cni.cncf.io/networks": "spec-net",
		"prometheus.io/scrape":        "true",
	}
	svc.Spec.Roles[0].PodLabels = map[string]string{
		"tier": "from-role",
	}
	svc.Spec.Roles[0].PodAnnotations = map[string]string{
		"k8s.v1.cni.cncf.io/networks": "role-net",
	}

	if err := ValidateInferenceDeployment(svc); err != nil {
		t.Fatalf("ValidateInferenceDeployment unexpected error: %v", err)
	}
	dep := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0]
	lbls := dep.Spec.Template.Labels
	if lbls["team.example.com/owner"] != "ml-infra" || lbls["tier"] != "from-role" {
		t.Errorf("podLabels merge failed: %+v", lbls)
	}
	if lbls[v1.LabelManagedBy] != v1.ManagedBy || lbls[v1.LabelDeployment] != svc.Name {
		t.Errorf("operator labels overwritten: %+v", lbls)
	}
	anns := dep.Spec.Template.Annotations
	if anns["k8s.v1.cni.cncf.io/networks"] != "role-net" ||
		anns["prometheus.io/scrape"] != "true" ||
		anns["app.kubernetes.io/note"] != "allowed-annotation" ||
		anns["kueue.x-k8s.io/workload-priority"] != "p0" {
		t.Errorf("podAnnotations merge failed: %+v", anns)
	}

	// Reserved label prefixes rejected on both spec and role.
	for _, badKey := range []string{
		"kueue.x-k8s.io/queue-name",
		"inference.scclabs.dev/deployment",
		"app.kubernetes.io/managed-by",
		"leaderworkerset.x-k8s.io/size",
	} {
		s1 := baseService()
		s1.Spec.PodLabels = map[string]string{badKey: "x"}
		if err := ValidateInferenceDeployment(s1); err == nil {
			t.Errorf("expected spec.podLabels[%q] to be rejected", badKey)
		}
		s2 := baseService()
		s2.Spec.Roles[0].PodLabels = map[string]string{badKey: "x"}
		if err := ValidateInferenceDeployment(s2); err == nil {
			t.Errorf("expected role.podLabels[%q] to be rejected", badKey)
		}
	}
	// Reserved annotation prefixes rejected on both spec and role.
	for _, badKey := range []string{
		"kueue.x-k8s.io/foo",
		"inference.scclabs.dev/spec-hash",
		"leaderworkerset.x-k8s.io/exclusive-topology",
	} {
		s1 := baseService()
		s1.Spec.PodAnnotations = map[string]string{badKey: "x"}
		if err := ValidateInferenceDeployment(s1); err == nil {
			t.Errorf("expected spec.podAnnotations[%q] to be rejected", badKey)
		}
		s2 := baseService()
		s2.Spec.Roles[0].PodAnnotations = map[string]string{badKey: "x"}
		if err := ValidateInferenceDeployment(s2); err == nil {
			t.Errorf("expected role.podAnnotations[%q] to be rejected", badKey)
		}
	}
}

func TestPodSecurityContextAndRequireNonRootPolicy(t *testing.T) {
	svc := baseService()
	svc.Spec.Autoscaling = nil
	svc.Spec.SecurityContext = &v1.PodSecurityContextSpec{
		RunAsUser:    new(int64(1000)),
		RunAsGroup:   new(int64(1000)),
		FSGroup:      new(int64(2000)),
		RunAsNonRoot: new(true),
	}
	svc.Spec.Roles = []v1.RoleSpec{
		{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 1},
		{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 1},
		{Name: "router", Kind: v1.RoleKindRouter, Replicas: 1},
	}

	policy := SecurityPolicy{RequireNonRoot: true}
	if err := ValidateInferenceDeploymentWithOptions(svc, policy, nil); err != nil {
		t.Fatalf("expected non-root SecurityContext to pass policy, got: %v", err)
	}
	deps := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})
	for _, dep := range deps {
		psc := dep.Spec.Template.Spec.SecurityContext
		if psc == nil || psc.SeccompProfile == nil || psc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
			t.Errorf("%s missing RuntimeDefault seccompProfile: %+v", dep.Name, psc)
		}
		if psc.RunAsUser == nil || *psc.RunAsUser != 1000 ||
			psc.RunAsGroup == nil || *psc.RunAsGroup != 1000 ||
			psc.FSGroup == nil || *psc.FSGroup != 2000 ||
			psc.RunAsNonRoot == nil || !*psc.RunAsNonRoot {
			t.Errorf("%s securityContext = %+v, want uid=1000 gid=1000 fsGroup=2000 nonRoot=true", dep.Name, psc)
		}
	}

	// Policy RequireNonRoot allows omitted SecurityContext (no explicit root override).
	nilSC := baseService()
	nilSC.Spec.SecurityContext = nil
	if err := ValidateInferenceDeploymentWithOptions(nilSC, policy, nil); err != nil {
		t.Fatalf("expected nil SecurityContext to pass RequireNonRoot policy, got: %v", err)
	}
}

func TestScriptVsCommandArgsMutualExclusivityAndRendering(t *testing.T) {
	t.Run("engine, role, initContainer, and sidecar scripts render /bin/sh -c", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Autoscaling = nil
		svc.Spec.Engine.Script = "exec python3 -m my_engine"
		svc.Spec.Roles = []v1.RoleSpec{
			{Name: "prefill", Kind: v1.RoleKindPrefill},
			{Name: "decode", Kind: v1.RoleKindDecode, Script: "exec python3 -m decode_engine"},
			{Name: "router", Kind: v1.RoleKindRouter, Script: "exec router --port=8000"},
		}
		svc.Spec.InitContainers = []v1.InitContainerSpec{{
			Name:   "prep",
			Image:  "busybox:1.36",
			Script: "echo preparing",
		}}
		svc.Spec.Sidecars = []v1.SidecarSpec{{
			Name:   "watcher",
			Image:  "busybox:1.36",
			Script: "while true; do sleep 5; done",
		}}
		if err := ValidateInferenceDeployment(svc); err != nil {
			t.Fatalf("ValidateInferenceDeployment: %v", err)
		}
		deps := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})
		if len(deps) != 3 {
			t.Fatalf("deployments = %d, want 3", len(deps))
		}
		checkScript := func(who string, c corev1.Container, want string) {
			t.Helper()
			if !slices.Equal(c.Command, []string{"/bin/sh", "-c"}) || !slices.Equal(c.Args, []string{want}) {
				t.Errorf("%s exec = cmd=%v args=%v, want [/bin/sh -c] [%s]", who, c.Command, c.Args, want)
			}
		}
		checkScript("prefill engine", deps[0].Spec.Template.Spec.Containers[0], "exec python3 -m my_engine")
		checkScript("decode engine", deps[1].Spec.Template.Spec.Containers[0], "exec python3 -m decode_engine")
		checkScript("router", deps[2].Spec.Template.Spec.Containers[0], "exec router --port=8000")
		checkScript("initContainer", deps[0].Spec.Template.Spec.InitContainers[0], "echo preparing")
		checkScript("native sidecar", deps[0].Spec.Template.Spec.InitContainers[1], "while true; do sleep 5; done")
	})

	t.Run("role.script overrides spec.engine.args cleanly", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Engine.Args = []string{"--default-arg"}
		svc.Spec.Roles[0].Script = "exec custom-launch"
		if err := ValidateInferenceDeployment(svc); err != nil {
			t.Fatalf("ValidateInferenceDeployment: %v", err)
		}
		c := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0].Spec.Template.Spec.Containers[0]
		if !slices.Equal(c.Command, []string{"/bin/sh", "-c"}) || !slices.Equal(c.Args, []string{"exec custom-launch"}) {
			t.Errorf("role.script did not override engine.args: cmd=%v args=%v", c.Command, c.Args)
		}
	})

	t.Run("mutual exclusivity and NUL bytes rejected across all container specs", func(t *testing.T) {
		cases := []struct {
			name   string
			mutate func(*v1.InferenceDeployment)
		}{
			{"engine script + command", func(s *v1.InferenceDeployment) {
				s.Spec.Engine.Script = "echo hi"
				s.Spec.Engine.Command = []string{"echo"}
			}},
			{"engine script + args", func(s *v1.InferenceDeployment) {
				s.Spec.Engine.Script = "echo hi"
				s.Spec.Engine.Args = []string{"hi"}
			}},
			{"engine script NUL", func(s *v1.InferenceDeployment) {
				s.Spec.Engine.Script = "echo \x00"
			}},
			{"role script + command", func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Script = "echo hi"
				s.Spec.Roles[0].Command = []string{"echo"}
			}},
			{"role script + args", func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Script = "echo hi"
				s.Spec.Roles[0].Args = []string{"hi"}
			}},
			{"initContainer script + command", func(s *v1.InferenceDeployment) {
				s.Spec.InitContainers = []v1.InitContainerSpec{{
					Name: "i1", Image: "img", Script: "echo hi", Command: []string{"echo"},
				}}
			}},
			{"sidecar script + args", func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.SidecarSpec{{
					Name: "s1", Image: "img", Script: "echo hi", Args: []string{"hi"},
				}}
			}},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				s := baseService()
				tc.mutate(s)
				if err := ValidateInferenceDeployment(s); err == nil {
					t.Fatalf("expected validation error for %s", tc.name)
				}
			})
		}
	})
}

func TestRoleScopedVolumesAllSourcesAndValidation(t *testing.T) {
	svc := baseService()
	svc.Spec.Autoscaling = nil
	svc.Spec.Roles = []v1.RoleSpec{
		{Name: "prefill", Kind: v1.RoleKindPrefill},
		{Name: "decode", Kind: v1.RoleKindDecode},
	}
	memLimit := resource.MustParse("4Gi")
	customMode := int32(0o440)
	svc.Spec.Volumes = []v1.InferVolume{
		{
			Name:                  "shared-pvc",
			MountPath:             "/shared",
			ReadOnly:              true,
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "shared-data"},
		},
		{
			Name:      "prefill-scratch",
			MountPath: "/scratch",
			Roles:     []string{"prefill"},
			EmptyDir:  &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory, SizeLimit: &memLimit},
		},
		{
			Name:      "decode-scratch",
			MountPath: "/scratch", // Same mountPath allowed on disjoint role!
			Roles:     []string{"decode"},
			EmptyDir:  &corev1.EmptyDirVolumeSource{},
		},
		{
			Name:      "api-secret",
			MountPath: "/secrets/api",
			Roles:     []string{"decode"},
			Secret:    &corev1.SecretVolumeSource{SecretName: "api-token"},
		},
		{
			Name:      "custom-mode-secret",
			MountPath: "/secrets/custom",
			Roles:     []string{"prefill"},
			Secret:    &corev1.SecretVolumeSource{SecretName: "tls-cert", DefaultMode: &customMode},
		},
		{
			Name:      "cfg",
			MountPath: "/config",
			ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "engine-cm"}},
		},
		{
			Name:      "csi-vol",
			MountPath: "/csi-data",
			Roles:     []string{"prefill"},
			CSI:       &corev1.CSIVolumeSource{Driver: "juicefs.csi.io", VolumeAttributes: map[string]string{"bucket": "b1"}},
		},
	}

	if err := ValidateInferenceDeployment(svc); err != nil {
		t.Fatalf("ValidateInferenceDeployment: %v", err)
	}
	deps := testCompileDeployments(t, svc, ModelMountSpec{PVCName: "models", MountPath: "/models"}, RenderOptions{})
	prefillSpec := deps[0].Spec.Template.Spec
	decodeSpec := deps[1].Spec.Template.Spec

	volNames := func(vols []corev1.Volume) []string {
		out := make([]string, len(vols))
		for i, v := range vols {
			out[i] = v.Name
		}
		return out
	}
	pVols := volNames(prefillSpec.Volumes)
	dVols := volNames(decodeSpec.Volumes)
	for _, want := range []string{"shared-pvc", "prefill-scratch", "custom-mode-secret", "cfg", "csi-vol"} {
		if !slices.Contains(pVols, want) {
			t.Errorf("prefill missing volume %q: %v", want, pVols)
		}
	}
	for _, forbid := range []string{"decode-scratch", "api-secret"} {
		if slices.Contains(pVols, forbid) {
			t.Errorf("prefill must not mount decode-only volume %q: %v", forbid, pVols)
		}
	}
	for _, want := range []string{"shared-pvc", "decode-scratch", "api-secret", "cfg"} {
		if !slices.Contains(dVols, want) {
			t.Errorf("decode missing volume %q: %v", want, dVols)
		}
	}
	for _, forbid := range []string{"prefill-scratch", "custom-mode-secret", "csi-vol"} {
		if slices.Contains(dVols, forbid) {
			t.Errorf("decode must not mount prefill-only volume %q: %v", forbid, dVols)
		}
	}

	// Verify Secret defaultMode=0400 (and customMode preserved), and ConfigMap/Secret forced ReadOnly.
	for _, vol := range decodeSpec.Volumes {
		if vol.Name == "api-secret" {
			if vol.Secret == nil || vol.Secret.DefaultMode == nil || *vol.Secret.DefaultMode != 0o400 {
				t.Errorf("api-secret defaultMode = %+v, want 0400", vol.Secret)
			}
		}
	}
	for _, vol := range prefillSpec.Volumes {
		if vol.Name == "custom-mode-secret" {
			if vol.Secret == nil || vol.Secret.DefaultMode == nil || *vol.Secret.DefaultMode != 0o440 {
				t.Errorf("custom-mode-secret defaultMode = %+v, want 0440", vol.Secret)
			}
		}
	}
	for _, vm := range decodeSpec.Containers[0].VolumeMounts {
		if (vm.Name == "cfg" || vm.Name == "api-secret") && !vm.ReadOnly {
			t.Errorf("volumeMount %q must be forced ReadOnly", vm.Name)
		}
	}

	// Validation rejects overlapping mountPath on shared roles, unknown role, 0 or 2 sources, bad emptyDir medium.
	badVolCases := []struct {
		name string
		vols []v1.InferVolume
	}{
		{"overlapping mountPath across global and role-scoped", []v1.InferVolume{
			{Name: "v1", MountPath: "/dup", EmptyDir: &corev1.EmptyDirVolumeSource{}},
			{Name: "v2", MountPath: "/dup", Roles: []string{"prefill"}, EmptyDir: &corev1.EmptyDirVolumeSource{}},
		}},
		{"unknown role name", []v1.InferVolume{
			{Name: "v1", MountPath: "/x", Roles: []string{"ghost"}, EmptyDir: &corev1.EmptyDirVolumeSource{}},
		}},
		{"no source set", []v1.InferVolume{{Name: "v1", MountPath: "/x"}}},
		{"two sources set", []v1.InferVolume{{
			Name:      "v1",
			MountPath: "/x",
			EmptyDir:  &corev1.EmptyDirVolumeSource{},
			Secret:    &corev1.SecretVolumeSource{SecretName: "s"},
		}}},
		{"invalid emptyDir medium", []v1.InferVolume{{
			Name:      "v1",
			MountPath: "/x",
			EmptyDir:  &corev1.EmptyDirVolumeSource{Medium: "HugePages-2Mi"},
		}}},
		{"collides with model mountPath", []v1.InferVolume{{
			Name:      "v1",
			MountPath: "/models",
			EmptyDir:  &corev1.EmptyDirVolumeSource{},
		}}},
	}
	for _, tc := range badVolCases {
		t.Run(tc.name, func(t *testing.T) {
			s := svc.DeepCopy()
			s.Spec.Volumes = tc.vols
			if err := ValidateInferenceDeployment(s); err == nil {
				t.Fatalf("expected volume validation error for %s", tc.name)
			}
		})
	}
}

func TestContainerPortsExposeTargetAppProtocolAndEndpoints(t *testing.T) {
	t.Run("MultiNode LWS ExposeTarget Leader vs All and AppProtocol endpoints", func(t *testing.T) {
		svc := multiNodeService()
		svc.Spec.Discovery = &v1.InferDiscoverySpec{HeadlessService: true}
		svc.Spec.Ports = []v1.ContainerPortSpec{
			{
				Name:          "ctrl",
				ContainerPort: 9100,
				AppProtocol:   "grpc",
				Expose:        true, // Default ExposeTarget = Leader
			},
			{
				Name:          "sync",
				ContainerPort: 9200,
				Protocol:      corev1.ProtocolUDP,
				Expose:        true,
				ExposeTarget:  v1.PortExposeTargetAll,
			},
			{
				Name:          "internal-only",
				ContainerPort: 9300,
				Expose:        false,
			},
		}
		svc.Spec.Sidecars = []v1.SidecarSpec{{
			Name:  "lora-syncer",
			Image: "ghcr.io/example/lora:v1",
			Ports: []v1.ContainerPortSpec{{
				Name:          "lora-api",
				ContainerPort: 9400,
				AppProtocol:   "http",
				Expose:        true,
			}},
		}}

		if err := ValidateInferenceDeployment(svc); err != nil {
			t.Fatalf("ValidateInferenceDeployment: %v", err)
		}
		plan, err := Compile(svc, CompileInput{
			IncludeWorkloads: true,
			EnableLWS:        true,
			EnableGateway:    true,
			DefaultEPPMode:   v1.EPPModeDedicated,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}

		svcsByName := map[string]*corev1.Service{}
		for _, s := range plan.Services {
			svcsByName[s.Name] = s
		}
		// Exposed port "ctrl" (default Leader) selects leader only and sets AppProtocol="grpc".
		ctrlSvc := svcsByName[svc.Name+"-ctrl"]
		if ctrlSvc == nil {
			t.Fatalf("missing exposed port service %s-ctrl; got %v", svc.Name, svcsByName)
		}
		if ctrlSvc.Spec.Selector[v1.LabelLWSNode] != v1.LabelLWSNodeLeader {
			t.Errorf("ctrl Service selector = %+v, want lws-node=leader", ctrlSvc.Spec.Selector)
		}
		if ctrlSvc.Spec.Ports[0].AppProtocol == nil || *ctrlSvc.Spec.Ports[0].AppProtocol != "grpc" {
			t.Errorf("ctrl Service AppProtocol = %v, want grpc", ctrlSvc.Spec.Ports[0].AppProtocol)
		}

		// Exposed port "sync" (ExposeTarget=All) omits lws-node selector and preserves UDP.
		syncSvc := svcsByName[svc.Name+"-sync"]
		if syncSvc == nil {
			t.Fatalf("missing exposed port service %s-sync", svc.Name)
		}
		if syncSvc.Spec.Selector[v1.LabelLWSNode] != "" || syncSvc.Spec.Ports[0].Protocol != corev1.ProtocolUDP {
			t.Errorf("sync Service = selector=%+v port=%+v, want all-pods UDP", syncSvc.Spec.Selector, syncSvc.Spec.Ports[0])
		}

		// Unexposed port creates no dedicated Service.
		if _, exists := svcsByName[svc.Name+"-internal-only"]; exists {
			t.Errorf("unexposed port must not create dedicated Service")
		}

		// Sidecar exposed port creates dedicated Service.
		if _, exists := svcsByName[svc.Name+"-lora-api"]; !exists {
			t.Errorf("sidecar exposed port service %s-lora-api missing", svc.Name)
		}

		// Verify CompiledPlan.Endpoints URLs and schemes.
		epByName := map[string]v1.ServiceEndpoint{}
		for _, ep := range plan.Endpoints {
			epByName[ep.Name] = ep
		}
		for name, wantURL := range map[string]string{
			"http":     "http://qwen3-32b.infer-shared.svc:8000",
			"workers":  "http://qwen3-32b-workers.infer-shared.svc:8000",
			"epp":      "grpc://qwen3-32b-epp.infer-shared.svc:9002",
			"ctrl":     "grpc://qwen3-32b-ctrl.infer-shared.svc:9100",
			"sync":     "udp://qwen3-32b-sync.infer-shared.svc:9200",
			"lora-api": "http://qwen3-32b-lora-api.infer-shared.svc:9400",
		} {
			got, ok := epByName[name]
			if !ok || got.URL != wantURL {
				t.Errorf("endpoint[%q] = %+v, want URL %q", name, got, wantURL)
			}
		}

		// Suspended deployment clears CompiledPlan.Endpoints.
		svc.Spec.Suspend = true
		stoppedPlan, err := Compile(svc, CompileInput{EnableGateway: true, DefaultEPPMode: v1.EPPModeDedicated})
		if err != nil {
			t.Fatalf("Compile suspended: %v", err)
		}
		if len(stoppedPlan.Endpoints) != 0 {
			t.Errorf("expected empty Endpoints when suspended, got %+v", stoppedPlan.Endpoints)
		}
	})

	t.Run("port validation rejects exposeTarget without expose and collisions", func(t *testing.T) {
		badCases := []struct {
			name  string
			ports []v1.ContainerPortSpec
		}{
			{"exposeTarget without expose", []v1.ContainerPortSpec{{Name: "p1", ContainerPort: 9000, ExposeTarget: v1.PortExposeTargetAll}}},
			{"collides with serving port", []v1.ContainerPortSpec{{Name: "p1", ContainerPort: DefaultServingPort}}},
			{"collides with http name", []v1.ContainerPortSpec{{Name: "http", ContainerPort: 9000}}},
			{"duplicate port number", []v1.ContainerPortSpec{
				{Name: "p1", ContainerPort: 9000},
				{Name: "p2", ContainerPort: 9000},
			}},
			{"invalid protocol", []v1.ContainerPortSpec{{Name: "p1", ContainerPort: 9000, Protocol: "QUIC"}}},
		}
		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				s := baseService()
				s.Spec.Ports = tc.ports
				if err := ValidateInferenceDeployment(s); err == nil {
					t.Fatalf("expected port validation error for %s", tc.name)
				}
			})
		}
	})
}

func TestNativeSidecarReadyChecksLeaderOnlyAndMultiNodePreservation(t *testing.T) {
	svc := multiNodeService()
	svc.Spec.Sidecars = []v1.SidecarSpec{
		{
			Name:       "tcp-sidecar",
			Image:      "ghcr.io/example/tcp:v1",
			LeaderOnly: true,
			ReadyCheck: &v1.ReadyCheckSpec{
				TCPSocket:           &v1.TCPSocketProbeSpec{Port: 9101},
				InitialDelaySeconds: 3,
				PeriodSeconds:       2,
				TimeoutSeconds:      1,
				FailureThreshold:    10,
			},
		},
		{
			Name:  "http-sidecar",
			Image: "ghcr.io/example/http:v1",
			ReadyCheck: &v1.ReadyCheckSpec{
				HTTPGet: &v1.HTTPGetProbeSpec{Port: 9102, Scheme: corev1.URISchemeHTTPS}, // empty path defaults to "/"
			},
		},
		{
			Name:  "exec-sidecar",
			Image: "ghcr.io/example/exec:v1",
			ReadyCheck: &v1.ReadyCheckSpec{
				Exec: &v1.ExecProbeSpec{Command: []string{"/bin/check", "--ready"}},
			},
		},
	}
	svc.Spec.InitContainers = []v1.InitContainerSpec{{
		Name:       "leader-init",
		Image:      "ghcr.io/example/init:v1",
		LeaderOnly: true,
	}}

	if err := ValidateInferenceDeployment(svc); err != nil {
		t.Fatalf("ValidateInferenceDeployment: %v", err)
	}
	plan, err := Compile(svc, CompileInput{
		ModelMount:       multiNodeMount(),
		IncludeWorkloads: true,
		EnableLWS:        true,
		DefaultEPPMode:   v1.EPPModeDisabled,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	lws := plan.LeaderWorkerSets[0]
	leaderSpec := lws.Spec.LeaderWorkerTemplate.LeaderTemplate.Spec
	workerSpec := lws.Spec.LeaderWorkerTemplate.WorkerTemplate.Spec

	// Main containers slice contains ONLY engine on both leader and worker.
	if len(leaderSpec.Containers) != 1 || len(workerSpec.Containers) != 1 {
		t.Fatalf("expected only 1 regular container (engine), got leader=%d worker=%d",
			len(leaderSpec.Containers), len(workerSpec.Containers))
	}

	// Leader gets leader-init + all 3 native sidecars in InitContainers.
	if got := containerNames(leaderSpec.InitContainers); !slices.Equal(got, []string{"leader-init", "tcp-sidecar", "http-sidecar", "exec-sidecar"}) {
		t.Fatalf("leader initContainers = %v", got)
	}
	// Worker skips LeaderOnly init & sidecar, keeping only http-sidecar & exec-sidecar.
	if got := containerNames(workerSpec.InitContainers); !slices.Equal(got, []string{"http-sidecar", "exec-sidecar"}) {
		t.Fatalf("worker initContainers = %v", got)
	}

	// Check RestartPolicy=Always and StartupProbe mappings on all 3 readyCheck kinds.
	tcpSC := leaderSpec.InitContainers[1]
	if tcpSC.RestartPolicy == nil || *tcpSC.RestartPolicy != corev1.ContainerRestartPolicyAlways {
		t.Errorf("tcp-sidecar missing RestartPolicy=Always")
	}
	if tcpSC.StartupProbe == nil || tcpSC.StartupProbe.TCPSocket == nil ||
		tcpSC.StartupProbe.TCPSocket.Port.IntVal != 9101 ||
		tcpSC.StartupProbe.InitialDelaySeconds != 3 ||
		tcpSC.StartupProbe.PeriodSeconds != 2 ||
		tcpSC.StartupProbe.TimeoutSeconds != 1 ||
		tcpSC.StartupProbe.FailureThreshold != 10 {
		t.Errorf("unexpected tcp-sidecar startupProbe: %+v", tcpSC.StartupProbe)
	}

	httpSC := leaderSpec.InitContainers[2]
	if httpSC.StartupProbe == nil || httpSC.StartupProbe.HTTPGet == nil ||
		httpSC.StartupProbe.HTTPGet.Path != "/" ||
		httpSC.StartupProbe.HTTPGet.Port.IntVal != 9102 ||
		httpSC.StartupProbe.HTTPGet.Scheme != corev1.URISchemeHTTPS ||
		httpSC.StartupProbe.PeriodSeconds != 5 ||
		httpSC.StartupProbe.TimeoutSeconds != 5 ||
		httpSC.StartupProbe.FailureThreshold != 30 {
		t.Errorf("unexpected http-sidecar startupProbe: %+v", httpSC.StartupProbe)
	}

	execSC := leaderSpec.InitContainers[3]
	if execSC.StartupProbe == nil || execSC.StartupProbe.Exec == nil ||
		!slices.Equal(execSC.StartupProbe.Exec.Command, []string{"/bin/check", "--ready"}) {
		t.Errorf("unexpected exec-sidecar startupProbe: %+v", execSC.StartupProbe)
	}

	// Worker preserves native sidecar StartupProbes even though engine HTTP probes are stripped!
	if workerSpec.Containers[0].StartupProbe != nil || workerSpec.Containers[0].ReadinessProbe != nil {
		t.Errorf("worker engine container should have HTTP probes stripped")
	}
	if workerSpec.InitContainers[0].StartupProbe == nil || workerSpec.InitContainers[1].StartupProbe == nil {
		t.Errorf("worker native sidecar StartupProbes must be preserved: %+v", workerSpec.InitContainers)
	}

	// Verify SecretNamesReferencedByService collects env/envFrom across engine, roles, initContainers, and sidecars.
	secSvc := baseService()
	secSvc.Spec.Engine.EnvFrom = []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "eng-sec"}}}}
	secSvc.Spec.Roles[0].Env = []corev1.EnvVar{{
		Name: "TOK",
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "role-sec"}, Key: "k"},
		},
	}}
	secSvc.Spec.InitContainers = []v1.InitContainerSpec{{
		Name:    "i1",
		Image:   "img",
		EnvFrom: []corev1.EnvFromSource{{SecretRef: &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "init-sec"}}}},
	}}
	secSvc.Spec.Sidecars = []v1.SidecarSpec{{
		Name:  "s1",
		Image: "img",
		Env: []corev1.EnvVar{{
			Name: "SC_TOK",
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "sidecar-sec"}, Key: "k"},
			},
		}},
	}}
	refs := SecretNamesReferencedByService(secSvc)
	for _, want := range []string{"eng-sec", "role-sec", "init-sec", "sidecar-sec"} {
		if !slices.Contains(refs, want) {
			t.Errorf("SecretNamesReferencedByService = %v, missing %q", refs, want)
		}
	}

	// EnvFrom validation rejects entries with both or neither configMapRef and secretRef.
	badEnvFrom := baseService()
	badEnvFrom.Spec.Roles[0].EnvFrom = []corev1.EnvFromSource{{}}
	if err := ValidateInferenceDeployment(badEnvFrom); err == nil {
		t.Error("expected empty envFrom entry to be rejected")
	}
	badEnvFrom.Spec.Roles[0].EnvFrom = []corev1.EnvFromSource{{
		ConfigMapRef: &corev1.ConfigMapEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "cm"}},
		SecretRef:    &corev1.SecretEnvSource{LocalObjectReference: corev1.LocalObjectReference{Name: "sec"}},
	}}
	if err := ValidateInferenceDeployment(badEnvFrom); err == nil {
		t.Error("expected envFrom entry with both configMapRef and secretRef to be rejected")
	}

	// Verify Unstructured conversion keeps native sidecar restartPolicy=Always.
	u, err := lws.ToUnstructured()
	if err != nil {
		t.Fatalf("ToUnstructured: %v", err)
	}
	inits, found, err := unstructured.NestedSlice(u.Object, "spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "initContainers")
	if err != nil || !found || len(inits) != 4 {
		t.Fatalf("unstructured leader initContainers: found=%v err=%v len=%d", found, err, len(inits))
	}
	if inits[1].(map[string]any)["restartPolicy"] != "Always" {
		t.Errorf("unstructured native sidecar restartPolicy = %v, want Always", inits[1].(map[string]any)["restartPolicy"])
	}
}

func TestFlavorResourceMergePreventsCrossKeyDeviceSmuggling(t *testing.T) {
	flavor := &FlavorSpec{
		Resources: testResourceList(
			"cpu", "16",
			"memory", "64Gi",
			"nvidia.com/gpu", "1",
			"vpc.amazonaws.com/efa", "1",
		),
	}
	specRes := testResourceList(
		"amd.com/gpu", "8",
		"rdma/hca", "8",
	)
	roleRes := testResourceList(
		"huawei.com/Ascend910", "4",
		"custom.io/roce", "2",
	)

	merged := mergeRoleResourcesWithFlavor(specRes, roleRes, flavor)
	if _, leaked := merged["amd.com/gpu"]; leaked {
		t.Errorf("tenant amd.com/gpu leaked alongside flavor nvidia.com/gpu: %v", merged)
	}
	if _, leaked := merged["huawei.com/Ascend910"]; leaked {
		t.Errorf("tenant huawei.com/Ascend910 leaked alongside flavor nvidia.com/gpu: %v", merged)
	}
	if _, leaked := merged["rdma/hca"]; leaked {
		t.Errorf("tenant rdma/hca leaked alongside flavor EFA: %v", merged)
	}
	if _, leaked := merged["custom.io/roce"]; leaked {
		t.Errorf("tenant custom.io/roce leaked alongside flavor EFA: %v", merged)
	}

	accName, accCount := PrimaryAccelerator(merged)
	if accName != "nvidia.com/gpu" || accCount != 1 {
		t.Errorf("PrimaryAccelerator = %s/%d, want nvidia.com/gpu/1", accName, accCount)
	}
	fabName, fabCount := PrimaryFabric(merged)
	if fabName != "vpc.amazonaws.com/efa" || fabCount != 1 {
		t.Errorf("PrimaryFabric = %s/%d, want vpc.amazonaws.com/efa/1", fabName, fabCount)
	}

	// DRA flavor (ResourceClaimTemplateName) must also strip tenant accelerator requests.
	draFlavor := &FlavorSpec{
		ResourceClaimTemplateName: "gpu-dra-tpl",
		Resources:                 testResourceList("cpu", "16", "memory", "64Gi"),
	}
	mergedDRA := mergeRoleResourcesWithFlavor(specRes, nil, draFlavor)
	if acc, cnt := PrimaryAccelerator(mergedDRA); acc != "" || cnt != 0 {
		t.Errorf("DRA flavor must strip tenant accelerator keys, got %s/%d (%v)", acc, cnt, mergedDRA)
	}
}

func TestLiveClusterFixRegressions(t *testing.T) {
	t.Run("non-root securityContext injects default USER and HOME without overriding user env", func(t *testing.T) {
		svc := baseService()
		uid := int64(1000)
		nonRoot := true
		svc.Spec.SecurityContext = &v1.PodSecurityContextSpec{
			RunAsNonRoot: &nonRoot,
			RunAsUser:    &uid,
		}
		dep := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0]
		env := envSliceToMap(dep.Spec.Template.Spec.Containers[0].Env)
		if env["USER"] != "inference" || env["HOME"] != "/tmp" {
			t.Errorf("expected default USER=inference HOME=/tmp for non-root, got USER=%q HOME=%q", env["USER"], env["HOME"])
		}

		// User explicit HOME/USER takes precedence.
		svc.Spec.Engine.Env = []corev1.EnvVar{
			{Name: "USER", Value: "custom-user"},
			{Name: "HOME", Value: "/work"},
		}
		dep2 := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0]
		env2 := envSliceToMap(dep2.Spec.Template.Spec.Containers[0].Env)
		if env2["USER"] != "custom-user" || env2["HOME"] != "/work" {
			t.Errorf("user env must override non-root defaults, got USER=%q HOME=%q", env2["USER"], env2["HOME"])
		}
	})

	t.Run("auxMatchesRole respects both leaderOnly and roles filters", func(t *testing.T) {
		if auxMatchesRole([]string{"decode"}, true, "prefill", MultiNodeRoleLeader) {
			t.Error("leaderOnly=true with roles=[decode] must not match prefill role")
		}
		if !auxMatchesRole([]string{"decode"}, true, "decode", MultiNodeRoleLeader) {
			t.Error("leaderOnly=true with roles=[decode] must match decode leader")
		}
		if auxMatchesRole([]string{"decode"}, true, "decode", MultiNodeRoleWorker) {
			t.Error("leaderOnly=true with roles=[decode] must not match decode worker")
		}
	})

	t.Run("Router role mounts role-targeted volumes, initContainers, and native sidecars", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Autoscaling = nil
		svc.Spec.Roles = []v1.RoleSpec{
			{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 1},
			{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 1},
			{Name: "router", Kind: v1.RoleKindRouter, Replicas: 1, Script: "exec router"},
		}
		svc.Spec.Volumes = []v1.InferVolume{
			{Name: "engine-global", MountPath: "/cache", EmptyDir: &corev1.EmptyDirVolumeSource{}},
			{
				Name:      "router-cfg",
				MountPath: "/etc/router",
				Roles:     []string{"router"},
				ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "router-cm"}},
			},
		}
		svc.Spec.InitContainers = []v1.InitContainerSpec{{
			Name:   "router-init",
			Image:  "busybox:1.36",
			Roles:  []string{"router"},
			Script: "echo init",
		}}
		svc.Spec.Sidecars = []v1.SidecarSpec{{
			Name:   "router-sidecar",
			Image:  "busybox:1.36",
			Roles:  []string{"router"},
			Script: "sleep 3600",
		}}
		deps := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})
		var routerDep *appsv1.Deployment
		for _, d := range deps {
			if d.Name == svc.Name+"-router" {
				routerDep = d
			}
		}
		if routerDep == nil {
			t.Fatalf("router deployment missing")
		}
		if len(routerDep.Spec.Template.Spec.Volumes) != 1 || routerDep.Spec.Template.Spec.Volumes[0].Name != "router-cfg" {
			t.Errorf("router volumes = %+v, want only [router-cfg]", routerDep.Spec.Template.Spec.Volumes)
		}
		if len(routerDep.Spec.Template.Spec.InitContainers) != 2 ||
			routerDep.Spec.Template.Spec.InitContainers[0].Name != "router-init" ||
			routerDep.Spec.Template.Spec.InitContainers[1].Name != "router-sidecar" ||
			routerDep.Spec.Template.Spec.InitContainers[1].RestartPolicy == nil ||
			*routerDep.Spec.Template.Spec.InitContainers[1].RestartPolicy != corev1.ContainerRestartPolicyAlways {
			t.Errorf("router initContainers = %+v", routerDep.Spec.Template.Spec.InitContainers)
		}
	})

	t.Run("SGLang and Triton profiles emit canonical commands and flags", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Engine.Type = v1.EngineSGLang
		svc.Spec.Engine.Image = "lmsysorg/sglang:v0.5.17"
		svc.Spec.Roles[0].Parallelism = &v1.ParallelismSpec{TP: 2, PP: 1}
		dep := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0]
		c := dep.Spec.Template.Spec.Containers[0]
		if !slices.Equal(c.Command, []string{"python3", "-m", "sglang.launch_server"}) {
			t.Errorf("sglang command = %v", c.Command)
		}
		for _, want := range []string{
			"--model-path=/models",
			"--served-model-name=" + svc.Name,
			"--host=0.0.0.0",
			"--port=8000",
			"--tp-size=2",
			"--pp-size=1",
		} {
			if !slices.Contains(c.Args, want) {
				t.Errorf("sglang args %v missing %q", c.Args, want)
			}
		}
	})

	t.Run("ClusterInferenceFlavor runtimeClassName applies to engine roles but not CPU routers", func(t *testing.T) {
		f, err := FlavorFromClusterInferenceFlavor(&v1.ClusterInferenceFlavor{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-nvidia"},
			Spec: v1.ClusterInferenceFlavorSpec{
				Resources:        testResourceList("cpu", "4", "memory", "16Gi", "nvidia.com/gpu", "1"),
				RuntimeClassName: "nvidia",
			},
		})
		if err != nil {
			t.Fatalf("FlavorFromClusterInferenceFlavor: %v", err)
		}
		svc := baseService()
		svc.Spec.Autoscaling = nil
		svc.Spec.FlavorRef = &v1.TypedObjectRef{Name: "gpu-nvidia"}
		svc.Spec.Roles = []v1.RoleSpec{
			{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 1},
			{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 1},
			{Name: "router", Kind: v1.RoleKindRouter, Replicas: 1, Script: "exec router"},
		}
		plan, err := Compile(svc, CompileInput{
			Flavors:          map[string]FlavorSpec{"gpu-nvidia": f},
			IncludeWorkloads: true,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		for _, d := range plan.Deployments {
			rc := d.Spec.Template.Spec.RuntimeClassName
			if d.Name == svc.Name+"-router" {
				if rc != nil {
					t.Errorf("router must not inherit GPU flavor runtimeClassName, got %q", *rc)
				}
			} else if rc == nil || *rc != "nvidia" {
				t.Errorf("engine deployment %s runtimeClassName = %v, want nvidia", d.Name, rc)
			}
		}
	})

	t.Run("auxiliary init/sidecar/fetcher containers receive default non-root UID 65532 when Pod runAsUser is unset", func(t *testing.T) {
		svc := baseService()
		svc.Spec.ModelSource = v1.ModelSource{
			StorageURI:   "s3://bucket/model",
			FetcherImage: "ghcr.io/example/fetcher:v1",
		}
		svc.Spec.InitContainers = []v1.InitContainerSpec{{Name: "prep", Image: "busybox:1.36", Script: "echo ok"}}
		svc.Spec.Sidecars = []v1.SidecarSpec{{Name: "sc", Image: "busybox:1.36", Script: "sleep 3600"}}

		dep := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0]
		if len(dep.Spec.Template.Spec.InitContainers) != 3 {
			t.Fatalf("expected 3 initContainers (fetcher+init+sidecar), got %d", len(dep.Spec.Template.Spec.InitContainers))
		}
		for _, ic := range dep.Spec.Template.Spec.InitContainers {
			if ic.SecurityContext == nil || ic.SecurityContext.RunAsUser == nil || *ic.SecurityContext.RunAsUser != defaultAuxNonRootID {
				t.Errorf("initContainer %s RunAsUser = %+v, want %d", ic.Name, ic.SecurityContext, defaultAuxNonRootID)
			}
		}

		// When Pod specifies non-zero runAsUser, aux containers inherit Pod UID instead of overriding.
		uid := int64(2000)
		svc.Spec.SecurityContext = &v1.PodSecurityContextSpec{RunAsUser: &uid}
		dep2 := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0]
		for _, ic := range dep2.Spec.Template.Spec.InitContainers {
			if ic.SecurityContext.RunAsUser != nil {
				t.Errorf("initContainer %s should inherit Pod runAsUser=2000, got explicit %d", ic.Name, *ic.SecurityContext.RunAsUser)
			}
		}
	})

	t.Run("extraArgs overrides deduplicate default --model, --model-path, and --served-model-name flags", func(t *testing.T) {
		vllmSvc := baseService()
		vllmSvc.Spec.Engine.ExtraArgs = []string{"--model=/dynamic-models", "--served-model-name=shared-chat"}
		vllmArgs := testCompileDeployments(t, vllmSvc, ModelMountSpec{}, RenderOptions{})[0].Spec.Template.Spec.Containers[0].Args
		if slices.Contains(vllmArgs, "--model=/models") {
			t.Errorf("vllm args should omit default --model=/models when overridden in extraArgs: %v", vllmArgs)
		}
		if slices.Contains(vllmArgs, "--served-model-name="+vllmSvc.Name) {
			t.Errorf("vllm args should omit default --served-model-name when overridden in extraArgs: %v", vllmArgs)
		}
		if !slices.Contains(vllmArgs, "--model=/dynamic-models") || !slices.Contains(vllmArgs, "--served-model-name=shared-chat") {
			t.Errorf("vllm args missing explicit overrides: %v", vllmArgs)
		}

		sglangSvc := baseService()
		sglangSvc.Spec.Engine.Type = v1.EngineSGLang
		sglangSvc.Spec.Engine.ExtraArgs = []string{"--model-path=/custom", "--served-model-name=shared-chat"}
		sglangArgs := testCompileDeployments(t, sglangSvc, ModelMountSpec{}, RenderOptions{})[0].Spec.Template.Spec.Containers[0].Args
		if slices.Contains(sglangArgs, "--model-path=/models") || slices.Contains(sglangArgs, "--served-model-name="+sglangSvc.Name) {
			t.Errorf("sglang args should deduplicate overridden flags: %v", sglangArgs)
		}
	})
}
