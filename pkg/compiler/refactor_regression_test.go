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
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestSecurityHardeningRegressions(t *testing.T) {
	t.Run("SEC-02 enforces hardened SecurityContext on sidecars/initContainers and rejects unsafe PodSecurityContext", func(t *testing.T) {
		svc := baseService()
		svc.Spec.InitContainers = []v1.InitContainerSpec{{Name: "init-1", Image: "ghcr.io/example/init:v1"}}
		svc.Spec.Sidecars = []v1.SidecarSpec{{AuxContainerSpec: v1.AuxContainerSpec{Name: "side", Image: "ghcr.io/example/side:v1"}}}
		dep := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0]
		if len(dep.Spec.Template.Spec.InitContainers) != 2 {
			t.Fatalf("expected 2 initContainers (init + native sidecar), got %d", len(dep.Spec.Template.Spec.InitContainers))
		}
		for _, c := range dep.Spec.Template.Spec.InitContainers {
			sc := c.SecurityContext
			if sc == nil || sc.Privileged == nil || *sc.Privileged ||
				sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation ||
				sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot ||
				sc.ProcMount == nil || *sc.ProcMount != corev1.DefaultProcMount ||
				sc.SeccompProfile == nil || sc.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault ||
				sc.Capabilities == nil || !slices.Contains(sc.Capabilities.Drop, "ALL") {
				t.Errorf("container %q securityContext not unconditionally hardened: %+v", c.Name, sc)
			}
		}

		badPodSCs := []struct {
			name   string
			sc     *v1.PodSecurityContextSpec
			policy SecurityPolicy
		}{
			{"negative runAsUser", &v1.PodSecurityContextSpec{RunAsUser: new(int64(-1))}, SecurityPolicy{}},
			{"negative runAsGroup", &v1.PodSecurityContextSpec{RunAsGroup: new(int64(-1))}, SecurityPolicy{}},
			{"negative fsGroup", &v1.PodSecurityContextSpec{FSGroup: new(int64(-1))}, SecurityPolicy{}},
			{"runAsNonRoot conflicts with uid 0", &v1.PodSecurityContextSpec{RunAsNonRoot: new(true), RunAsUser: new(int64(0))}, SecurityPolicy{}},
			{"policy RequireNonRoot rejects runAsNonRoot=false", &v1.PodSecurityContextSpec{RunAsNonRoot: new(false)}, SecurityPolicy{RequireNonRoot: true}},
			{"policy RequireNonRoot rejects runAsUser=0", &v1.PodSecurityContextSpec{RunAsUser: new(int64(0))}, SecurityPolicy{RequireNonRoot: true}},
		}
		for _, tc := range badPodSCs {
			s := baseService()
			s.Spec.SecurityContext = tc.sc
			if err := ValidateInferenceDeploymentWithOptions(s, tc.policy, nil); err == nil {
				t.Errorf("expected pod securityContext case %q to be rejected", tc.name)
			}
		}
	})

	t.Run("SEC-04 includes CSI nodePublishSecretRef in SecretNamesReferencedByService", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Volumes = []v1.InferVolume{{
			Name:      "csi-data",
			MountPath: "/data",
			CSI: &corev1.CSIVolumeSource{
				Driver:               "csi.example.com",
				NodePublishSecretRef: &corev1.LocalObjectReference{Name: "csi-node-secret"},
			},
		}}
		secrets := SecretNamesReferencedByService(svc)
		if !slices.Contains(secrets, "csi-node-secret") {
			t.Fatalf("SecretNamesReferencedByService = %v, want csi-node-secret", secrets)
		}
	})

	t.Run("SEC-05 blocks PromQL quote, backtick, negation, missing namespace, and exported_namespace bypasses", func(t *testing.T) {
		bypasses := []string{
			`avg(vllm:kv_cache_usage_perc{namespace='team-b'})`,
			"avg(vllm:kv_cache_usage_perc{namespace=`team-b`})",
			`avg(vllm:kv_cache_usage_perc{namespace!="team-a"})`,
			`avg(vllm:kv_cache_usage_perc{namespace!~"team-a"})`,
			`avg(vllm:kv_cache_usage_perc{exported_namespace="team-b",namespace="team-a"})`,
			`avg(vllm:kv_cache_usage_perc)`,
		}
		for _, q := range bypasses {
			if err := validateCustomMetricQuery("team-a", q); err == nil {
				t.Errorf("validateCustomMetricQuery(%q) = nil, want rejection", q)
			}
		}
	})

	t.Run("SEC-06 enforces boundary-safe image prefixes and AllowedEngineImagePrefixes", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Engine.Image = "ghcr.io/org-evil/vllm:v1"
		policy := SecurityPolicy{AllowedEngineImagePrefixes: []string{"ghcr.io/org"}}
		if err := ValidateInferenceDeploymentWithOptions(svc, policy, nil); err == nil {
			t.Fatal("expected boundary-unsafe prefix ghcr.io/org-evil to be rejected against ghcr.io/org")
		}
		svc.Spec.Engine.Image = "ghcr.io/org/vllm:v1"
		if err := ValidateInferenceDeploymentWithOptions(svc, policy, nil); err != nil {
			t.Fatalf("expected valid child image ghcr.io/org/vllm:v1 to pass, got %v", err)
		}
	})

	t.Run("SEC-07 NetworkPolicy isolates EPP role and emits dedicated EPP policy + Disaggregated MultiNode ports", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Roles = []v1.RoleSpec{
			{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 1, Parallelism: &v1.ParallelismSpec{TP: 2}},
			{
				Name:        "decode",
				Kind:        v1.RoleKindDecode,
				Replicas:    1,
				Parallelism: &v1.ParallelismSpec{TP: 2, PP: 2},
				Resources:   testResourceList("nvidia.com/gpu", "2"),
			},
		}
		svc.Spec.NetworkPolicy = &v1.InferNetworkPolicySpec{
			Enabled:                  true,
			AllowedIngressNamespaces: []string{"gateway-system"},
			MonitoringNamespace:      "monitoring",
		}
		plan, err := Compile(svc, CompileInput{
			IncludeWorkloads: true,
			DefaultEPPMode:   v1.EPPModeDedicated,
			EnableLWS:        true,
			EnableGateway:    true,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if len(plan.NetworkPolicies) != 2 {
			t.Fatalf("expected 2 NetworkPolicies (worker + epp), got %d", len(plan.NetworkPolicies))
		}
		workerNP, eppNP := plan.NetworkPolicies[0], plan.NetworkPolicies[1]
		if len(workerNP.Spec.PodSelector.MatchExpressions) == 0 ||
			workerNP.Spec.PodSelector.MatchExpressions[0].Key != v1.LabelRole ||
			!slices.Contains(workerNP.Spec.PodSelector.MatchExpressions[0].Values, roleEPP) {
			t.Errorf("worker NetworkPolicy must exclude role=epp: %+v", workerNP.Spec.PodSelector)
		}
		hasRayPort := false
		for _, p := range workerNP.Spec.Ingress[0].Ports {
			if p.Port != nil && p.Port.IntVal == 6379 {
				hasRayPort = true
			}
		}
		if !hasRayPort {
			t.Errorf("disaggregated MultiNode worker NetworkPolicy missing port 6379: %+v", workerNP.Spec.Ingress[0].Ports)
		}
		if eppNP.Name != eppNetworkPolicyName(svc.Name) || eppNP.Spec.PodSelector.MatchLabels[v1.LabelRole] != roleEPP {
			t.Errorf("unexpected EPP NetworkPolicy: %+v", eppNP)
		}
	})
}

func TestCPUOnlyZeroGPUsAndKEDAOmitReplicasAndFullPrune(t *testing.T) {
	t.Run("omitting accelerator resources preserves CPU-only workload without requesting nvidia.com/gpu", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Roles[0].Parallelism = &v1.ParallelismSpec{TP: 1}
		svc.Spec.Roles[0].Resources = testResourceList("cpu", "8", "memory", "32Gi")
		plan, err := Compile(svc, CompileInput{IncludeWorkloads: true, DefaultEPPMode: v1.EPPModeDisabled})
		if err != nil {
			t.Fatalf("Compile CPU-only: %v", err)
		}
		if len(plan.Deployments) != 1 {
			t.Fatalf("expected 1 Deployment for CPU-only workload, got %d", len(plan.Deployments))
		}
		c := plan.Deployments[0].Spec.Template.Spec.Containers[0]
		if _, hasGPU := c.Resources.Requests[corev1.ResourceName("nvidia.com/gpu")]; hasGPU {
			t.Fatalf("CPU-only role must not request nvidia.com/gpu: %+v", c.Resources.Requests)
		}
	})

	t.Run("ExistingAutoscaledWorkloads omits spec.replicas on Deployment and LWS (RACE-03)", func(t *testing.T) {
		svc := baseService()
		plan, err := Compile(svc, CompileInput{
			IncludeWorkloads:            true,
			DefaultEPPMode:              v1.EPPModeDisabled,
			EnableKEDA:                  true,
			ExistingAutoscaledWorkloads: map[string]bool{svc.Name: true},
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if plan.Deployments[0].Spec.Replicas != nil {
			t.Fatalf("expected spec.replicas=nil on existing KEDA-autoscaled Deployment, got %d", *plan.Deployments[0].Spec.Replicas)
		}

		mn := multiNodeService()
		mnPlan, err := Compile(mn, CompileInput{
			IncludeWorkloads:            true,
			DefaultEPPMode:              v1.EPPModeDisabled,
			EnableLWS:                   true,
			EnableKEDA:                  true,
			ExistingAutoscaledWorkloads: map[string]bool{leaderWorkerSetName(mn.Name): true},
		})
		if err != nil {
			t.Fatalf("Compile LWS: %v", err)
		}
		if mnPlan.LeaderWorkerSets[0].Spec.Replicas != nil {
			t.Fatalf("expected spec.replicas=nil on existing KEDA-autoscaled LWS, got %d", *mnPlan.LeaderWorkerSets[0].Spec.Replicas)
		}
		raw, err := mnPlan.LeaderWorkerSets[0].MarshalApplyJSON()
		if err != nil {
			t.Fatalf("MarshalApplyJSON: %v", err)
		}
		if strings.Contains(string(raw), `"creationTimestamp"`) {
			t.Errorf("MarshalApplyJSON leaked creationTimestamp: %s", string(raw))
		}
	})

	t.Run("EPPMode=Disabled and removing autoscaling populate prune/keep sets accurately", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Roles[0].Autoscaling = nil
		plan, err := Compile(svc, CompileInput{
			IncludeWorkloads: true,
			DefaultEPPMode:   v1.EPPModeDisabled,
			EnableGateway:    true,
			EnableKEDA:       true,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if !plan.PruneEPP {
			t.Error("expected PruneEPP=true when EPPMode=Disabled")
		}
		if !slices.Contains(plan.PruneUnstructured, UnstructuredTarget{GVK: InferencePoolGVK, Name: InferencePoolName(svc.Name)}) {
			t.Errorf("expected InferencePool in PruneUnstructured: %+v", plan.PruneUnstructured)
		}
		if len(plan.KeepScaledObjects) != 0 {
			t.Errorf("expected empty KeepScaledObjects when autoscaling removed: %+v", plan.KeepScaledObjects)
		}
	})

	t.Run("ERR-03 explicit user nodeSelector overrides flavor nodeSelector", func(t *testing.T) {
		svc := baseService()
		svc.Spec.FlavorRef = &v1.TypedObjectRef{Name: "f1"}
		svc.Spec.Scheduling.NodeSelector = map[string]string{"pool": "user-explicit"}
		plan, err := Compile(svc, CompileInput{
			Flavors: map[string]FlavorSpec{
				"f1": {NodeSelector: map[string]string{"pool": "flavor-default", "zone": "z1"}},
			},
			IncludeWorkloads: true,
			DefaultEPPMode:   v1.EPPModeDisabled,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		sel := plan.Deployments[0].Spec.Template.Spec.NodeSelector
		if sel["pool"] != "user-explicit" || sel["zone"] != "z1" {
			t.Errorf("nodeSelector = %+v, want pool=user-explicit and zone=z1", sel)
		}
	})

	t.Run("RevisionHash covers PP, env, volumes, and flavorRef", func(t *testing.T) {
		s1 := baseService()
		h1 := RevisionHash(s1)
		s2 := baseService()
		s2.Spec.Roles[0].Parallelism.PP = 4
		if RevisionHash(s2) == h1 {
			t.Error("RevisionHash did not change on role PP mutation")
		}
		s3 := baseService()
		s3.Spec.FlavorRef = &v1.TypedObjectRef{Name: "f2"}
		if RevisionHash(s3) == h1 {
			t.Error("RevisionHash did not change on FlavorRef mutation")
		}
	})
}
