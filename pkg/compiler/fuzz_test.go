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
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestValidatePrometheusAddressBlocksSSRF(t *testing.T) {
	blocked := []string{
		"http://169.254.169.254/latest/meta-data/",
		"http://100.64.0.1:9090",
		"http://100.100.100.200/latest/meta-data/",
		"http://[fd00::1]:9090",
		"http://127.0.0.1:9090",
		"http://localhost:9090",
		"http://sub.localhost:9090",
		"http://[::1]:9090",
		"http://0.0.0.0:9090",
		"file:///etc/passwd",
		"gopher://10.0.0.1:6379",
		"",
	}
	for _, raw := range blocked {
		if err := validatePrometheusAddress(raw); err == nil {
			t.Errorf("validatePrometheusAddress(%q) = nil, want SSRF error", raw)
		}
	}

	allowed := []string{
		"http://prometheus-operated.monitoring.svc:9090",
		"https://vmselect.mon.svc.cluster.local:8481/select/0/prometheus",
	}
	for _, raw := range allowed {
		if err := validatePrometheusAddress(raw); err != nil {
			t.Errorf("validatePrometheusAddress(%q) = %v, want nil", raw, err)
		}
	}
}

func TestDedicatedAndDisabledEPPMode(t *testing.T) {
	svc := baseService()

	pool := testRenderInferencePool(svc, v1.EPPModeDedicated)
	if pool == nil {
		t.Fatalf("expected InferencePool in Dedicated EPP mode")
	}
	name, _, _ := unstructured.NestedString(pool.Object, "spec", "endpointPickerRef", "name")
	if _, hasNS, _ := unstructured.NestedString(pool.Object, "spec", "endpointPickerRef", "namespace"); hasNS {
		t.Errorf("endpointPickerRef must not declare namespace field (forbidden by GAIE v1 schema)")
	}
	if name != EPPName(svc.Name) {
		t.Errorf("dedicated endpointPickerRef.name = %q, want %q", name, EPPName(svc.Name))
	}
	if ep := EPPServiceEndpoint(svc, v1.EPPModeDedicated); ep != "qwen3-32b-epp.infer-shared.svc:9002" {
		t.Errorf("dedicated EPP endpoint = %q", ep)
	}

	// Disabled mode emits no pool and empty endpoint.
	if p := testRenderInferencePool(svc, v1.EPPModeDisabled); p != nil {
		t.Errorf("expected nil InferencePool when EPPMode=Disabled, got %+v", p)
	}
	if ep := EPPServiceEndpoint(svc, v1.EPPModeDisabled); ep != "" {
		t.Errorf("expected empty endpoint when EPPMode=Disabled, got %q", ep)
	}
}

func TestFallbackBackendKindService(t *testing.T) {
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "fb-test", Namespace: "ai"},
		Spec: v1.InferenceRouteSpec{
			ModelNames:            []string{"Qwen/Qwen3"},
			Backends:              []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Name: "primary"}, Weight: 100}},
			FallbackDeploymentRef: &v1.ObjectRef{Name: "backup-svc"},
			FallbackBackendKind:   v1.RouteBackendService,
		},
	}
	hr := RenderHTTPRoute(route, HTTPRouteOptions{DefaultGatewayName: "test-gateway"})
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	brefs := rules[0].(map[string]any)["backendRefs"].([]any)
	fb := brefs[1].(map[string]any)
	if fb["name"] != "backup-svc" || fb["kind"] != nil {
		t.Errorf("fallback backendRef = %+v, want Service backup-svc", fb)
	}
}

func FuzzValidatorsNeverPanic(f *testing.F) {
	f.Add("s3://bucket/model", "http://169.254.169.254", "50%", "/health", "0.9")
	f.Add("hf://org/repo;rm -rf /", "http://prom.mon.svc:9090", "invalid", "no-slash", "2.0")
	f.Add("https://models.example.com/a", "http://[::1]:9090", "1", "/v2/health/ready", "0.5")
	f.Fuzz(func(_ *testing.T, uri, promURL, pdbVal, probePath, gpuUtil string) {
		_ = validateStorageURI(uri)
		_ = validatePrometheusAddress(promURL)
		_ = validatePDBSpec(&v1.InferPDBSpec{Enabled: true, MinAvailable: pdbVal})
		_ = validateProbesSpec(&v1.InferProbesSpec{Startup: &v1.InferProbeSpec{Path: probePath}})
		svc := baseService()
		svc.Spec.Engine.GPUMemoryUtilization = gpuUtil
		svc.Spec.ModelSource.StorageURI = uri
		svc.Spec.Roles[0].ShmRatio = gpuUtil
		svc.Spec.Roles[0].PodLabels = map[string]string{probePath: pdbVal}
		svc.Spec.Roles[0].PodAnnotations = map[string]string{probePath: uri}
		svc.Spec.Roles[0].Script = uri
		_ = ValidateInferenceDeployment(svc)
	})
}
