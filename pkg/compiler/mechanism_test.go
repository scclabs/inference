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
	svc.Spec.Autoscaling = nil
	svc.Spec.Topology.Mode = v1.TopologyDisaggregated
	svc.Spec.Topology.PrefillPool = &v1.InferDisaggRoleSpec{Replicas: 1}
	svc.Spec.Topology.DecodePool = &v1.InferDisaggRoleSpec{Replicas: 1}
	svc.Spec.Volumes = []v1.InferVolume{
		{Name: "loras", ClaimName: "loras-pvc", MountPath: "/loras", ReadOnly: true},
	}
	svc.Spec.InitContainers = []corev1.Container{
		{
			Name:  "warm-cache",
			Image: "ghcr.io/llm-d/warmer:v1",
		},
	}
	noShare := false
	svc.Spec.Sidecars = []v1.InferSidecarSpec{
		{
			Container: corev1.Container{
				Name:  "lora-syncer",
				Image: "ghcr.io/llm-d/lora-sidecar:v0.2.0",
			},
			TargetRoles: []string{"decode"},
		},
		{
			Container: corev1.Container{
				Name:  "metrics-agent",
				Image: "ghcr.io/llm-d/metrics:v1",
			},
			ShareModelVolume: &noShare,
		},
	}

	if err := ValidateInferenceDeployment(svc); err != nil {
		t.Fatalf("ValidateInferenceDeployment unexpected error: %v", err)
	}
	// Privileged initContainer must be rejected at validation time (SEC-02).
	privSvc := svc.DeepCopy()
	privSvc.Spec.InitContainers[0].SecurityContext = &corev1.SecurityContext{Privileged: new(true)}
	if err := ValidateInferenceDeployment(privSvc); err == nil {
		t.Fatal("expected privileged initContainer to be rejected by ValidateInferenceDeployment")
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

	// InitContainer hardened and inherits shared volumes.
	if len(prefill.Spec.Template.Spec.InitContainers) != 1 {
		t.Fatalf("prefill initContainers = %d, want 1", len(prefill.Spec.Template.Spec.InitContainers))
	}
	ic := prefill.Spec.Template.Spec.InitContainers[0]
	if ic.SecurityContext == nil || *ic.SecurityContext.Privileged || *ic.SecurityContext.AllowPrivilegeEscalation {
		t.Fatalf("initContainer was not hardened: %+v", ic.SecurityContext)
	}

	// Prefill only gets metrics-agent (not decode-only lora-syncer).
	if len(prefill.Spec.Template.Spec.Containers) != 2 || prefill.Spec.Template.Spec.Containers[1].Name != "metrics-agent" {
		t.Fatalf("prefill containers = %v, want [engine, metrics-agent]", containerNames(prefill.Spec.Template.Spec.Containers))
	}
	if len(prefill.Spec.Template.Spec.Containers[1].VolumeMounts) != 0 {
		t.Errorf("metrics-agent with shareModelVolume=false should not auto-mount volumes, got %+v",
			prefill.Spec.Template.Spec.Containers[1].VolumeMounts)
	}

	// Decode gets both lora-syncer (with shared /models + /loras mounts) and metrics-agent.
	if len(decode.Spec.Template.Spec.Containers) != 3 {
		t.Fatalf("decode containers = %v, want [engine, lora-syncer, metrics-agent]", containerNames(decode.Spec.Template.Spec.Containers))
	}
	syncer := decode.Spec.Template.Spec.Containers[1]
	if syncer.Name != "lora-syncer" {
		t.Fatalf("expected lora-syncer at index 1, got %s", syncer.Name)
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
		svc.Spec.ExtraPorts = []v1.InferPort{{Name: "rl-ctrl", Port: 19000}}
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
			if s.Name == WorkersHeadlessServiceName(svc.Name) {
				workersSvc = s
			}
		}
		if workersSvc == nil {
			t.Fatalf("expected headless workers Service %s", WorkersHeadlessServiceName(svc.Name))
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
		svc.Spec.Topology.Mode = v1.TopologyDisaggregated
		svc.Spec.Topology.PrefillPool = &v1.InferDisaggRoleSpec{Replicas: 1}
		svc.Spec.Topology.DecodePool = &v1.InferDisaggRoleSpec{Replicas: 1}
		svc.Spec.Topology.DisaggregatedRouter = &v1.InferDisaggRouterSpec{Replicas: 1}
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

	t.Run("Disabling headlessService adds workers service to prune list", func(t *testing.T) {
		svc := baseService()
		plan, err := Compile(svc, CompileInput{DefaultEPPMode: v1.EPPModeDisabled})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(plan.PruneServices, WorkersHeadlessServiceName(svc.Name)) {
			t.Errorf("expected %s in PruneServices, got %v", WorkersHeadlessServiceName(svc.Name), plan.PruneServices)
		}
	})
}

func TestNetworkPolicyExtraIngressRulesIsolateExtraPorts(t *testing.T) {
	svc := baseService()
	svc.Spec.ExtraPorts = []v1.InferPort{
		{Name: "rl-ctrl", Port: 19000},
		{Name: "nixl-rdzv", Port: 29500},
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
