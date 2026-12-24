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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestSecurityPolicyEnforcementCoversAllVectors(t *testing.T) {
	t.Run("SEC-01 blocks explicit tenant HostNetwork even when flavorRef is attached", func(t *testing.T) {
		svc := baseService()
		svc.Spec.RDMAMode = v1.RDMAModeHostNetwork
		policy := SecurityPolicy{DenyTenantHostNetwork: true}
		if err := ValidateInferenceDeploymentWithOptions(svc, policy, nil); err == nil {
			t.Fatal("expected DenyTenantHostNetwork to reject direct tenant HostNetwork")
		}
		// Attaching flavorRef MUST NOT let a tenant smuggle explicit HostNetwork in spec.
		svc.Spec.FlavorRef = &v1.TypedObjectRef{Name: "h800-8x-rdma"}
		if err := ValidateInferenceDeploymentWithOptions(svc, policy, nil); err == nil {
			t.Fatal("expected DenyTenantHostNetwork to still reject explicit tenant HostNetwork when flavorRef is set")
		}
		svc.Spec.RDMAMode = ""
		svc.Spec.Roles[0].RDMAMode = v1.RDMAModeHostNetwork
		if err := ValidateInferenceDeploymentWithOptions(svc, policy, nil); err == nil {
			t.Fatal("expected DenyTenantHostNetwork to reject role-level HostNetwork even when flavorRef is set")
		}
		// When tenant leaves rdmaMode unset, cluster-curated flavor expands HostNetwork cleanly in memory.
		svc.Spec.Roles[0].RDMAMode = ""
		if err := ValidateInferenceDeploymentWithOptions(svc, policy, nil); err != nil {
			t.Fatalf("expected clean spec with flavorRef to pass HostNetwork policy, got: %v", err)
		}
		plan, err := Compile(svc, CompileInput{
			Flavors: map[string]FlavorSpec{
				"h800-8x-rdma": {
					Resources: testResourceList("rdma/hca", "1"),
					RDMAMode:  v1.RDMAModeHostNetwork,
				},
			},
			IncludeWorkloads: true,
			DefaultEPPMode:   v1.EPPModeDisabled,
		})
		if err != nil || len(plan.Deployments) != 1 || !plan.Deployments[0].Spec.Template.Spec.HostNetwork {
			t.Fatalf("expected cluster flavor to grant HostNetwork in memory: err=%v plan=%+v", err, plan)
		}
	})

	t.Run("SEC-02 blocks SSRF IPv4-mapped IPv6, userinfo, and cross-namespace PromQL", func(t *testing.T) {
		for _, bad := range []string{
			"http://[::ffff:169.254.169.254]/latest/meta-data/",
			"http://[::ffff:127.0.0.1]:9090",
			"http://user:pass@prom.monitoring.svc:9090",
			"http://metadata.google.internal/computeMetadata/v1/",
		} {
			if err := ValidatePrometheusAddress(bad); err == nil {
				t.Errorf("ValidatePrometheusAddress(%q) = nil, want error", bad)
			}
		}
		if err := ValidateCustomMetricQuery("team-a", `avg(vllm:kv_cache_usage_perc{namespace="team-b"})`); err == nil {
			t.Fatal("expected cross-namespace PromQL query to be rejected")
		}
		if err := ValidateCustomMetricQuery("team-a", `avg(vllm:kv_cache_usage_perc{namespace=~".*"})`); err == nil {
			t.Fatal("expected regex namespace PromQL query to be rejected")
		}
		if err := ValidateCustomMetricQuery("team-a", `avg(vllm:kv_cache_usage_perc{namespace="team-a"})`); err != nil {
			t.Fatalf("same-namespace PromQL should pass, got: %v", err)
		}
	})

	t.Run("SEC-03 blocks SSRF in http(s) storageUri", func(t *testing.T) {
		svc := baseService()
		svc.Spec.ModelSource.StorageURI = "http://169.254.169.254/latest/meta-data/iam"
		if err := ValidateInferenceDeployment(svc); err == nil {
			t.Fatal("expected metadata HTTP storageUri to be rejected")
		}
		svc.Spec.ModelSource.StorageURI = "https://models.example.com/qwen3.tar.gz"
		if err := ValidateInferenceDeployment(svc); err != nil {
			t.Fatalf("valid https storageUri rejected: %v", err)
		}
	})

	t.Run("SEC-04 enforces CSI driver allowlist", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Volumes = []v1.InferVolume{{
			Name:      "data",
			MountPath: "/data",
			CSI:       &corev1.CSIVolumeSource{Driver: "evil.csi.io"},
		}}
		policy := SecurityPolicy{
			EnforceCSIDriverAllowlist: true,
			AllowedCSIDrivers:         []string{"juicefs.csi.io"},
		}
		if err := ValidateInferenceDeploymentWithOptions(svc, policy, nil); err == nil {
			t.Fatal("expected disallowed CSI driver to be rejected")
		}
		svc.Spec.Volumes[0].CSI.Driver = "juicefs.csi.io"
		if err := ValidateInferenceDeploymentWithOptions(svc, policy, nil); err != nil {
			t.Fatalf("allowed CSI driver rejected: %v", err)
		}
	})

	t.Run("SEC-09 blocks $(...) substitution in spec.engine.command", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Engine.Type = v1.EngineCustom
		svc.Spec.Engine.Command = []string{"/bin/sh", "$(INJECTED)"}
		if err := ValidateInferenceDeployment(svc); err == nil {
			t.Fatal("expected $(...) in spec.engine.command to be rejected")
		}
	})

	t.Run("BUG-10 rejects empty pvc.claimName", func(t *testing.T) {
		svc := baseService()
		svc.Namespace = "team-a"
		svc.Spec.ModelSource = v1.ModelSource{PVC: &v1.PVCModelSource{ClaimName: ""}}
		if err := ValidateInferenceDeployment(svc); err == nil {
			t.Fatal("expected empty pvc.claimName to be rejected")
		}
	})
}

func TestInferenceRouteDynamicPortsZeroLeakFallbackAndAnnotations(t *testing.T) {
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "custom-port-route", Namespace: "ai"},
		Spec: v1.InferenceRouteSpec{
			ModelNames:       []string{"Qwen/Custom"},
			RouteAnnotations: map[string]string{"gateway.example.com/scope": "private"},
			Backends: []v1.RouteBackend{
				{DeploymentRef: v1.ObjectRef{Name: "svc-a"}, BackendKind: v1.RouteBackendService, Weight: 100},
			},
			FallbackDeploymentRef: &v1.ObjectRef{Name: "svc-fb"},
			FallbackBackendKind:   v1.RouteBackendService,
		},
	}
	hr := RenderHTTPRoute(route, HTTPRouteOptions{
		FailoverActive:     false,
		BackendPorts:       map[string]int32{"ai/svc-a": 8080},
		FallbackPort:       9000,
		DefaultGatewayName: "test-gateway",
	})
	if hr.GetAnnotations()["gateway.example.com/scope"] != "private" {
		t.Fatalf("expected route annotation, got %v", hr.GetAnnotations())
	}
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	brefs := rules[0].(map[string]any)["backendRefs"].([]any)
	primary := brefs[0].(map[string]any)
	fb := brefs[1].(map[string]any)
	if primary["port"] != int64(8080) || primary["weight"] != int64(100) {
		t.Fatalf("unexpected primary backendRef: %+v", primary)
	}
	if fb["port"] != int64(9000) || fb["weight"] != int64(0) {
		t.Fatalf("expected zero-leak fallback weight=0 and port=9000, got %+v", fb)
	}
}

func TestCompileDeterminismAndNoInputMutation(t *testing.T) {
	svc := baseService()
	svc.Spec.Availability = &v1.InferAvailabilitySpec{
		PDB: &v1.InferPDBSpec{Enabled: true, MinAvailable: "1"},
	}
	svc.Spec.NetworkPolicy = &v1.InferNetworkPolicySpec{Enabled: true, MonitoringNamespace: "monitoring"}
	before, _ := json.Marshal(svc)

	in := CompileInput{
		ModelMount:               ModelMountSpec{PVCName: "models", SubPath: "qwen"},
		DefaultEPPMode:           v1.EPPModeDisabled,
		DefaultPrometheusAddress: DefaultPrometheusAddress,
		IncludeWorkloads:         true,
		EnableGang:               true,
		EnableLWS:                true,
		EnableGateway:            true,
		EnableKEDA:               true,
	}
	first, err := Compile(svc, in)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	if len(first.Deployments) != 1 || first.Deployments[0].Annotations[v1.AnnotationSpecHash] == "" {
		t.Fatalf("expected Deployment stamped with AnnotationSpecHash")
	}
	firstHash := first.Deployments[0].Annotations[v1.AnnotationSpecHash]
	for range 50 {
		next, err := Compile(svc, in)
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if next.Deployments[0].Annotations[v1.AnnotationSpecHash] != firstHash {
			t.Fatalf("non-deterministic spec hash: %s != %s",
				next.Deployments[0].Annotations[v1.AnnotationSpecHash], firstHash)
		}
	}
	after, _ := json.Marshal(svc)
	if string(before) != string(after) {
		t.Fatal("Compile mutated input InferenceDeployment")
	}
}

func TestRenderHTTPRouteDefaultGatewaySectionNameAndBackendKindFallback(t *testing.T) {
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "infra-llm-route", Namespace: "infra-llm"},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"infra-llm/qwen4-35b-a3b"},
			Hostnames:  []string{"qwen4.infra-llm.example.com"},
			Backends: []v1.RouteBackend{
				{DeploymentRef: v1.ObjectRef{Name: "svc-auto"}, Weight: 80},
				{DeploymentRef: v1.ObjectRef{Name: "svc-explicit-pool"}, BackendKind: v1.RouteBackendInferencePool, Weight: 20},
			},
			FallbackDeploymentRef: &v1.ObjectRef{Name: "svc-fallback"},
		},
	}

	hr := RenderHTTPRoute(route, HTTPRouteOptions{
		DefaultGatewayName:        "shared",
		DefaultGatewayNamespace:   "gateway-system",
		DefaultGatewaySectionName: "https",
		BackendKinds: map[string]v1.RouteBackendKind{
			"infra-llm/svc-auto":          v1.RouteBackendService,
			"infra-llm/svc-explicit-pool": v1.RouteBackendService, // must NOT override explicit BackendKind
		},
		FallbackBackendKind: v1.RouteBackendService,
	})

	parentRefs, _, _ := unstructured.NestedSlice(hr.Object, "spec", "parentRefs")
	if len(parentRefs) != 1 {
		t.Fatalf("parentRefs = %+v, want 1 entry", parentRefs)
	}
	p0 := parentRefs[0].(map[string]any)
	if p0["name"] != "shared" || p0["namespace"] != "gateway-system" || p0["sectionName"] != "https" {
		t.Fatalf("parentRefs[0] = %+v, want shared/gateway-system sectionName=https", p0)
	}

	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	brefs := rules[0].(map[string]any)["backendRefs"].([]any)
	if len(brefs) != 3 {
		t.Fatalf("backendRefs len = %d, want 3", len(brefs))
	}
	b0 := brefs[0].(map[string]any)
	if b0["name"] != "svc-auto" || b0["kind"] != nil {
		t.Fatalf("backend[0] = %+v, want Service backendRef without InferencePool kind", b0)
	}
	b1 := brefs[1].(map[string]any)
	if b1["name"] != InferencePoolName("svc-explicit-pool") || b1["kind"] != "InferencePool" {
		t.Fatalf("backend[1] = %+v, want explicit InferencePool preserved", b1)
	}
	b2 := brefs[2].(map[string]any)
	if b2["name"] != "svc-fallback" || b2["kind"] != nil {
		t.Fatalf("fallback backend = %+v, want Service backendRef", b2)
	}

	// Explicit spec.gatewaySectionName overrides DefaultGatewaySectionName.
	route.Spec.GatewayRef = &v1.ObjectRef{Name: "custom-gw", Namespace: "gw-ns"}
	route.Spec.GatewaySectionName = "tls-custom"
	hr2 := RenderHTTPRoute(route, HTTPRouteOptions{
		DefaultGatewayName:        "shared",
		DefaultGatewayNamespace:   "gateway-system",
		DefaultGatewaySectionName: "https",
	})
	parentRefs2, _, _ := unstructured.NestedSlice(hr2.Object, "spec", "parentRefs")
	p2 := parentRefs2[0].(map[string]any)
	if p2["name"] != "custom-gw" || p2["namespace"] != "gw-ns" || p2["sectionName"] != "tls-custom" {
		t.Fatalf("parentRefs[0] with overrides = %+v", p2)
	}

	// Invalid gatewaySectionName rejected by validator.
	route.Spec.GatewaySectionName = "bad\nsection"
	if err := ValidateInferenceRoute(route); err == nil {
		t.Fatal("expected control character in gatewaySectionName to be rejected")
	}
}

func FuzzSecurityAndRouteValidators(f *testing.F) {
	f.Add("team-a", `avg(vllm:kv_cache_usage_perc{namespace="team-a"})`, "https://example.com/model", "my-model", int32(100))
	f.Add("team-a", `avg(vllm:kv_cache_usage_perc{namespace="team-b"})`, "http://[::ffff:127.0.0.1]/a", "", int32(-1))
	f.Fuzz(func(_ *testing.T, ns, query, rawURL, modelName string, weight int32) {
		_ = ValidateCustomMetricQuery(ns, query)
		_ = ValidateHTTPURLNoSSRF(rawURL)
		_ = ValidateInferenceRoute(&v1.InferenceRoute{
			ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: ns},
			Spec: v1.InferenceRouteSpec{
				ModelNames: []string{modelName},
				Backends:   []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Name: "svc"}, Weight: weight}},
			},
		})
	})
}
