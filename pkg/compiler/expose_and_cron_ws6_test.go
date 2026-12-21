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
	"slices"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestServiceExposeSinglePoolHTTPRouteAndPruning(t *testing.T) {
	t.Run("EPP enabled routes to InferencePool and optionally emits InferenceModelRewrite", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Expose = &v1.InferExposeSpec{
			Enabled:          true,
			ModelNames:       []string{"qwen3-32b", "finance-lora"},
			Hostnames:        []string{"llm.example.com"},
			RouteAnnotations: map[string]string{"example.com/tier": "gold"},
			Match: &v1.RouteMatchSpec{
				PathPrefix:                "/v1",
				EmitInferenceModelRewrite: true,
			},
		}
		if err := ValidateInferenceDeployment(svc); err != nil {
			t.Fatalf("ValidateInferenceDeployment: %v", err)
		}
		plan, err := Compile(svc, CompileInput{
			DefaultEPPMode:            v1.EPPModeDedicated,
			DefaultGatewayName:        "shared-gw",
			DefaultGatewayNamespace:   "gateway-system",
			DefaultGatewaySectionName: "https",
			IncludeWorkloads:          true,
			EnableGateway:             true,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if plan.HTTPRoute == nil || plan.HTTPRoute.GetName() != ServiceHTTPRouteName(svc.Name) {
			t.Fatalf("expected HTTPRoute %s, got %+v", ServiceHTTPRouteName(svc.Name), plan.HTTPRoute)
		}
		if plan.HTTPRoute.GetAnnotations()["example.com/tier"] != "gold" {
			t.Errorf("route annotations = %+v, want example.com/tier=gold", plan.HTTPRoute.GetAnnotations())
		}
		rules, _, _ := unstructured.NestedSlice(plan.HTTPRoute.Object, "spec", "rules")
		rule0 := rules[0].(map[string]any)
		matches := rule0["matches"].([]any)
		if len(matches) != 2 {
			t.Fatalf("matches len = %d, want 2", len(matches))
		}
		h0 := matches[0].(map[string]any)["headers"].([]any)[0].(map[string]any)
		if h0["name"] != DefaultModelHeaderName || h0["value"] != "qwen3-32b" {
			t.Errorf("match[0] header = %+v, want %s=qwen3-32b", h0, DefaultModelHeaderName)
		}
		b0 := rule0["backendRefs"].([]any)[0].(map[string]any)
		if b0["kind"] != "InferencePool" || b0["name"] != InferencePoolName(svc.Name) {
			t.Errorf("backendRef = %+v, want InferencePool %s", b0, InferencePoolName(svc.Name))
		}
		if plan.InferenceModelRewrite == nil || plan.InferenceModelRewrite.GetName() != ServiceModelRewriteName(svc.Name) {
			t.Fatalf("expected InferenceModelRewrite %s, got %+v",
				ServiceModelRewriteName(svc.Name), plan.InferenceModelRewrite)
		}
	})

	t.Run("EPP disabled falls back to Service backend and header '-' omits header match", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Engine.ServingPort = 8088
		svc.Spec.Expose = &v1.InferExposeSpec{
			Enabled: true,
			GatewayRef: &v1.ObjectRef{
				Name:      "edge-gw",
				Namespace: "edge-ns",
			},
			Match: &v1.RouteMatchSpec{
				PathPrefix:      "/openai/v1",
				ModelHeaderName: ModelHeaderDisabled,
			},
		}
		plan, err := Compile(svc, CompileInput{
			DefaultEPPMode:   v1.EPPModeDisabled,
			IncludeWorkloads: true,
			EnableGateway:    true,
		})
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if plan.HTTPRoute == nil {
			t.Fatal("expected HTTPRoute")
		}
		if plan.InferenceModelRewrite != nil {
			t.Fatalf("expected nil InferenceModelRewrite when EPP is disabled")
		}
		rules, _, _ := unstructured.NestedSlice(plan.HTTPRoute.Object, "spec", "rules")
		rule0 := rules[0].(map[string]any)
		matches := rule0["matches"].([]any)
		if len(matches) != 1 || matches[0].(map[string]any)["headers"] != nil {
			t.Errorf("expected path-only match without headers, got %+v", matches)
		}
		path := matches[0].(map[string]any)["path"].(map[string]any)
		if path["value"] != "/openai/v1" {
			t.Errorf("path = %+v, want /openai/v1", path)
		}
		b0 := rule0["backendRefs"].([]any)[0].(map[string]any)
		if b0["kind"] != nil || b0["name"] != svc.Name || b0["port"] != int64(8088) {
			t.Errorf("backendRef = %+v, want Service %s:8088", b0, svc.Name)
		}
	})

	t.Run("missing gateway sets ExposeGatewayMissing and disabling expose prunes HTTPRoute", func(t *testing.T) {
		svc := baseService()
		svc.Spec.Expose = &v1.InferExposeSpec{Enabled: true}
		plan, err := Compile(svc, CompileInput{EnableGateway: true})
		if err != nil {
			t.Fatal(err)
		}
		if !plan.ExposeGatewayMissing || plan.HTTPRoute != nil {
			t.Fatalf("expected ExposeGatewayMissing=true and nil HTTPRoute, got %+v", plan)
		}

		svc.Spec.Expose.Enabled = false
		plan2, err := Compile(svc, CompileInput{EnableGateway: true, DefaultGatewayName: "gw"})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(plan2.PruneUnstructured, UnstructuredTarget{
			GVK: HTTPRouteGVK, Name: ServiceHTTPRouteName(svc.Name),
		}) {
			t.Errorf("expected %s in PruneUnstructured, got %+v",
				ServiceHTTPRouteName(svc.Name), plan2.PruneUnstructured)
		}
	})
}

func TestInferenceRouteMultiModelNamesAndNoHardcodedGateway(t *testing.T) {
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "lora-multi", Namespace: "ai"},
		Spec: v1.InferenceRouteSpec{
			ModelNames:       []string{"lora-a", "lora-b"},
			RouteAnnotations: map[string]string{"gateway.example.com/auth": "oidc"},
			Backends:         []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Name: "base-pool"}, Weight: 100}},
		},
	}
	if err := ValidateInferenceRoute(route); err != nil {
		t.Fatalf("ValidateInferenceRoute(modelNames only): %v", err)
	}
	// No gatewayRef and no DefaultGatewayName -> must return nil (no hardcoded gateway name).
	if hr := RenderHTTPRoute(route, HTTPRouteOptions{}); hr != nil {
		t.Fatalf("expected nil HTTPRoute when gateway is unconfigured, got %+v", hr)
	}

	hr := RenderHTTPRoute(route, HTTPRouteOptions{
		DefaultGatewayName: "envoy-gw",
		DefaultModelHeader: "X-Custom-Model",
	})
	if hr == nil {
		t.Fatal("expected HTTPRoute with DefaultGatewayName")
	}
	if hr.GetAnnotations()["gateway.example.com/auth"] != "oidc" {
		t.Errorf("annotations = %+v", hr.GetAnnotations())
	}
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	matches := rules[0].(map[string]any)["matches"].([]any)
	if len(matches) != 2 {
		t.Fatalf("matches len = %d, want 2", len(matches))
	}
	gotModels := []string{
		matches[0].(map[string]any)["headers"].([]any)[0].(map[string]any)["value"].(string),
		matches[1].(map[string]any)["headers"].([]any)[0].(map[string]any)["value"].(string),
	}
	if !slices.Equal(gotModels, []string{"lora-a", "lora-b"}) {
		t.Errorf("matched models = %v, want [lora-a lora-b]", gotModels)
	}
	if matches[0].(map[string]any)["headers"].([]any)[0].(map[string]any)["name"] != "X-Custom-Model" {
		t.Errorf("header name mismatch: %+v", matches[0])
	}
}

func TestCronSchedulesCompileDeterministicallyAcrossTimestamps(t *testing.T) {
	svc := baseService()
	peakMin := int32(4)
	peakMax := int32(12)
	svc.Spec.Autoscaling.CronSchedules = []v1.InferCronSchedule{
		{
			Name:         "weekday-peak",
			StartHourUTC: 9,
			EndHourUTC:   18,
			DaysOfWeek:   []int32{5, 1, 2, 3, 4},
			MinReplicas:  &peakMin,
			MaxReplicas:  &peakMax,
		},
	}

	timestamps := []time.Time{
		time.Date(2026, 6, 1, 3, 0, 0, 0, time.UTC),
		time.Date(2026, 6, 1, 12, 30, 0, 0, time.UTC),
		time.Date(2026, 6, 6, 23, 59, 0, 0, time.UTC),
	}
	var firstBytes []byte
	var firstHash string
	for i, ts := range timestamps {
		plan, err := Compile(svc, CompileInput{
			ModelMount:               ModelMountSpec{PVCName: "models"},
			DefaultEPPMode:           v1.EPPModeDisabled,
			DefaultPrometheusAddress: DefaultPrometheusAddress,
			Now:                      ts,
			IncludeWorkloads:         true,
			EnableKEDA:               true,
		})
		if err != nil {
			t.Fatalf("Compile(%v): %v", ts, err)
		}
		if len(plan.ScaledObjects) != 1 {
			t.Fatalf("expected 1 ScaledObject, got %d", len(plan.ScaledObjects))
		}
		so := plan.ScaledObjects[0]
		raw, _ := json.Marshal(so.Object)
		hash := StampSpecHash(so)
		if i == 0 {
			firstBytes = raw
			firstHash = hash
			maxRep, _, _ := unstructured.NestedInt64(so.Object, "spec", "maxReplicaCount")
			if maxRep != 12 {
				t.Errorf("maxReplicaCount = %d, want 12 (raised to fit cron schedule)", maxRep)
			}
		} else {
			if string(raw) != string(firstBytes) || hash != firstHash {
				t.Fatalf("Compile at %v diverged from %v:\ngot:  %s\nwant: %s",
					ts, timestamps[0], string(raw), string(firstBytes))
			}
		}
	}
}
