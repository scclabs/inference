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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestSidecarsInitContainersHardeningAndRoleFiltering(t *testing.T) {
	svc := baseService()
	svc.Spec.Roles = []v1.RoleSpec{
		{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 1},
		{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 1},
	}
	svc.Spec.Volumes = []v1.InferVolume{
		{
			Name:                  "loras",
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "loras-pvc", ReadOnly: true},
			MountPath:             "/loras",
			ReadOnly:              true,
		},
	}
	svc.Spec.InitContainers = []v1.InitContainerSpec{
		{
			Name:  "warm-cache",
			Image: "ghcr.io/llm-d/warmer:v1",
		},
	}
	noShare := false
	svc.Spec.Sidecars = []v1.SidecarSpec{
		{
			AuxContainerSpec: v1.AuxContainerSpec{
				Name:  "lora-syncer",
				Image: "ghcr.io/llm-d/lora-sidecar:v0.2.0",
				Roles: []string{"decode"},
			},
			ReadyCheck: &v1.ReadyCheckSpec{
				HTTPGet: &v1.HTTPGetProbeSpec{Path: "/ready", Port: 9095},
			},
		},
		{
			AuxContainerSpec: v1.AuxContainerSpec{
				Name:             "metrics-agent",
				Image:            "ghcr.io/llm-d/metrics:v1",
				ShareModelVolume: &noShare,
			},
		},
	}

	if err := ValidateInferenceDeployment(svc); err != nil {
		t.Fatalf("ValidateInferenceDeployment unexpected error: %v", err)
	}
	// InitContainer requesting accelerator must be rejected at validation time (SEC-02).
	gpuInitSvc := svc.DeepCopy()
	gpuInitSvc.Spec.InitContainers[0].Resources = testResourceList("nvidia.com/gpu", "1")
	if err := ValidateInferenceDeployment(gpuInitSvc); err == nil {
		t.Fatal("expected initContainer requesting GPU to be rejected by ValidateInferenceDeployment")
	}

	policy := SecurityPolicy{AllowedSidecarImagePrefixes: []string{"ghcr.io/llm-d/"}}
	if err := ValidateInferenceDeploymentWithOptions(svc, policy, nil); err != nil {
		t.Fatalf("ValidateInferenceDeploymentWithOptions allowed prefix error: %v", err)
	}
	strictPolicy := SecurityPolicy{AllowedSidecarImagePrefixes: []string{"ghcr.io/trusted-only/"}}
	if err := ValidateInferenceDeploymentWithOptions(svc, strictPolicy, nil); err == nil {
		t.Fatal("expected disallowed sidecar image prefix to be rejected")
	}

	deps := testCompileDeployments(t, svc, ModelMountSpec{PVCName: "models-pvc", MountPath: "/models"}, RenderOptions{})
	if len(deps) != 2 {
		t.Fatalf("expected 2 disaggregated deployments, got %d", len(deps))
	}
	prefill, decode := deps[0], deps[1]

	// Engine pods keep only the engine container in spec.containers; sidecars are rendered as native sidecars in initContainers.
	if names := containerNames(prefill.Spec.Template.Spec.Containers); !slices.Equal(names, []string{containerNameEngine}) {
		t.Fatalf("prefill containers = %v, want [engine]", names)
	}
	if names := containerNames(decode.Spec.Template.Spec.Containers); !slices.Equal(names, []string{containerNameEngine}) {
		t.Fatalf("decode containers = %v, want [engine]", names)
	}

	// Prefill gets warm-cache (init) + metrics-agent (native sidecar, not decode-only lora-syncer).
	prefillInits := prefill.Spec.Template.Spec.InitContainers
	if names := containerNames(prefillInits); !slices.Equal(names, []string{"warm-cache", "metrics-agent"}) {
		t.Fatalf("prefill initContainers = %v, want [warm-cache, metrics-agent]", names)
	}
	ic := prefillInits[0]
	if ic.SecurityContext == nil || *ic.SecurityContext.Privileged || *ic.SecurityContext.AllowPrivilegeEscalation ||
		ic.SecurityContext.RunAsNonRoot == nil || !*ic.SecurityContext.RunAsNonRoot {
		t.Fatalf("initContainer was not hardened: %+v", ic.SecurityContext)
	}
	if ic.RestartPolicy != nil {
		t.Errorf("regular initContainer must not set restartPolicy, got %v", *ic.RestartPolicy)
	}
	metricsAgent := prefillInits[1]
	if metricsAgent.RestartPolicy == nil || *metricsAgent.RestartPolicy != corev1.ContainerRestartPolicyAlways {
		t.Errorf("native sidecar metrics-agent must set restartPolicy=Always, got %v", metricsAgent.RestartPolicy)
	}
	if len(metricsAgent.VolumeMounts) != 0 {
		t.Errorf("metrics-agent with shareModelVolume=false should not auto-mount volumes, got %+v",
			metricsAgent.VolumeMounts)
	}

	// Decode gets warm-cache + lora-syncer (with shared /models + /loras mounts and startupProbe) + metrics-agent.
	decodeInits := decode.Spec.Template.Spec.InitContainers
	if names := containerNames(decodeInits); !slices.Equal(names, []string{"warm-cache", "lora-syncer", "metrics-agent"}) {
		t.Fatalf("decode initContainers = %v, want [warm-cache, lora-syncer, metrics-agent]", names)
	}
	syncer := decodeInits[1]
	if syncer.RestartPolicy == nil || *syncer.RestartPolicy != corev1.ContainerRestartPolicyAlways {
		t.Fatalf("lora-syncer must set restartPolicy=Always, got %v", syncer.RestartPolicy)
	}
	if syncer.StartupProbe == nil || syncer.StartupProbe.HTTPGet == nil ||
		syncer.StartupProbe.HTTPGet.Path != "/ready" || syncer.StartupProbe.HTTPGet.Port.IntVal != 9095 {
		t.Fatalf("lora-syncer startupProbe = %+v, want HTTPGet /ready:9095", syncer.StartupProbe)
	}
	mountPaths := make([]string, 0, len(syncer.VolumeMounts))
	for _, vm := range syncer.VolumeMounts {
		mountPaths = append(mountPaths, vm.MountPath)
	}
	if !slices.Contains(mountPaths, "/models") || !slices.Contains(mountPaths, "/loras") {
		t.Errorf("lora-syncer missing shared mounts /models & /loras: %v", mountPaths)
	}
}

func TestWorkersHeadlessDiscoveryAcrossAllTopologies(t *testing.T) {
	t.Run("MultiNode LWS stamps engine-worker on both leader and worker", func(t *testing.T) {
		svc := multiNodeService()
		svc.Spec.Roles[0].Ports = []v1.ContainerPortSpec{{Name: "rl-ctrl", ContainerPort: 19000}}
		svc.Spec.Discovery = &v1.InferDiscoverySpec{
			HeadlessService:          true,
			PublishNotReadyAddresses: true,
		}
		plan, err := Compile(svc, CompileInput{
			IncludeWorkloads: true,
			EnableLWS:        true,
			DefaultEPPMode:   v1.EPPModeDisabled,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		var workersSvc *corev1.Service
		for _, s := range plan.Services {
			if s.Name == workersHeadlessServiceName(svc.Name) {
				workersSvc = s
			}
		}
		if workersSvc == nil {
			t.Fatalf("expected headless workers Service %s", workersHeadlessServiceName(svc.Name))
		}
		if workersSvc.Spec.ClusterIP != corev1.ClusterIPNone || !workersSvc.Spec.PublishNotReadyAddresses {
			t.Errorf("unexpected headless service spec: %+v", workersSvc.Spec)
		}
		if workersSvc.Spec.Selector[v1.LabelEngineWorker] != v1.LabelEngineWorkerValue {
			t.Errorf("workers Service selector = %+v, want %s=%s",
				workersSvc.Spec.Selector, v1.LabelEngineWorker, v1.LabelEngineWorkerValue)
		}
		if len(workersSvc.Spec.Ports) != 2 || workersSvc.Spec.Ports[1].Port != 19000 {
			t.Errorf("workers Service ports = %+v, want serving + extraPort 19000", workersSvc.Spec.Ports)
		}

		if len(plan.LeaderWorkerSets) != 1 {
			t.Fatalf("expected 1 LeaderWorkerSet, got %d", len(plan.LeaderWorkerSets))
		}
		lwsObj, err := plan.LeaderWorkerSets[0].ToUnstructured()
		if err != nil {
			t.Fatalf("ToUnstructured: %v", err)
		}
		leaderLabels, _, _ := unstructured.NestedStringMap(lwsObj.Object,
			"spec", "leaderWorkerTemplate", "leaderTemplate", "metadata", "labels")
		workerLabels, _, _ := unstructured.NestedStringMap(lwsObj.Object,
			"spec", "leaderWorkerTemplate", "workerTemplate", "metadata", "labels")
		if leaderLabels[v1.LabelEngineWorker] != v1.LabelEngineWorkerValue ||
			workerLabels[v1.LabelEngineWorker] != v1.LabelEngineWorkerValue {
			t.Errorf("LWS leader=%v worker=%v must both carry %s=%s",
				leaderLabels, workerLabels, v1.LabelEngineWorker, v1.LabelEngineWorkerValue)
		}
	})

	t.Run("Disaggregated stamps engine-worker on prefill+decode and excludes pd-router and epp", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Roles = []v1.RoleSpec{
			{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 1},
			{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 1},
			{Name: "pd-router", Kind: v1.RoleKindRouter, Replicas: 1},
		}
		svc.Spec.Discovery = &v1.InferDiscoverySpec{HeadlessService: true}

		deps := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})
		if len(deps) != 3 {
			t.Fatalf("expected 3 deployments, got %d", len(deps))
		}
		prefill, decode, router := deps[0], deps[1], deps[2]
		if prefill.Spec.Template.Labels[v1.LabelEngineWorker] != v1.LabelEngineWorkerValue {
			t.Errorf("prefill missing engine-worker label")
		}
		if decode.Spec.Template.Labels[v1.LabelEngineWorker] != v1.LabelEngineWorkerValue {
			t.Errorf("decode missing engine-worker label")
		}
		if router.Spec.Template.Labels[v1.LabelEngineWorker] != "" {
			t.Errorf("pd-router MUST NOT carry engine-worker label: %+v", router.Spec.Template.Labels)
		}
		eppDep := testRenderEPPDeployment(svc)
		if eppDep.Spec.Template.Labels[v1.LabelEngineWorker] != "" {
			t.Errorf("EPP MUST NOT carry engine-worker label: %+v", eppDep.Spec.Template.Labels)
		}
	})

	t.Run("Disabling headlessService excludes workers service from KeepServices", func(t *testing.T) {
		svc := baseService()
		plan, err := Compile(svc, CompileInput{DefaultEPPMode: v1.EPPModeDisabled})
		if err != nil {
			t.Fatal(err)
		}
		if _, kept := plan.KeepServices[workersHeadlessServiceName(svc.Name)]; kept {
			t.Errorf("expected %s excluded from KeepServices, got %v", workersHeadlessServiceName(svc.Name), plan.KeepServices)
		}
	})
}

func TestNetworkPolicyExtraIngressRulesIsolateExtraPorts(t *testing.T) {
	svc := baseService()
	svc.Spec.Roles[0].Ports = []v1.ContainerPortSpec{
		{Name: "rl-ctrl", ContainerPort: 19000},
		{Name: "nixl-rdzv", ContainerPort: 29500},
	}
	svc.Spec.NetworkPolicy = &v1.InferNetworkPolicySpec{
		Enabled:                  true,
		AllowedIngressNamespaces: []string{"gateway-system"},
		ExtraIngressRules: []v1.InferNetworkPeerRule{
			{
				Namespace:       "rl-trainer",
				PodSelector:     &metav1.LabelSelector{MatchLabels: map[string]string{"app": "verl"}},
				AllowExtraPorts: true,
			},
		},
	}

	if err := ValidateInferenceDeployment(svc); err != nil {
		t.Fatalf("ValidateInferenceDeployment unexpected error: %v", err)
	}
	np := testRenderNetworkPolicy(svc)
	if np == nil || len(np.Spec.Ingress) != 4 {
		t.Fatalf("expected 4 ingress rules (intra-deploy, same-ns serving, allowedNS, extraPeer), got %+v", np)
	}

	// Same-namespace unrelated pods and ordinary allowedIngressNamespaces strictly expose only servingPort (8000).
	if len(np.Spec.Ingress[1].Ports) != 1 || np.Spec.Ingress[1].Ports[0].Port.IntVal != 8000 {
		t.Errorf("same-namespace ports = %+v, want only 8000", np.Spec.Ingress[1].Ports)
	}
	if len(np.Spec.Ingress[2].Ports) != 1 || np.Spec.Ingress[2].Ports[0].Port.IntVal != 8000 {
		t.Errorf("allowedIngressNamespaces ports = %+v, want only 8000", np.Spec.Ingress[2].Ports)
	}

	// ExtraIngressRule exposes servingPort + extraPorts only to rl-trainer + podSelector app=verl.
	peerRule := np.Spec.Ingress[3]
	if len(peerRule.From) != 1 ||
		peerRule.From[0].NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "rl-trainer" ||
		peerRule.From[0].PodSelector.MatchLabels["app"] != "verl" {
		t.Errorf("unexpected peer selector: %+v", peerRule.From)
	}
	ports := make([]int32, 0, len(peerRule.Ports))
	for _, p := range peerRule.Ports {
		ports = append(ports, p.Port.IntVal)
	}
	if !slices.Equal(ports, []int32{8000, 19000, 29500}) {
		t.Errorf("peer rule ports = %v, want [8000 19000 29500]", ports)
	}
}

func containerNames(cs []corev1.Container) []string {
	out := make([]string, len(cs))
	for i, c := range cs {
		out[i] = c.Name
	}
	return out
}
