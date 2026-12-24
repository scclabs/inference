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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// minColdStartSeconds is the cold-start budget the startupProbe must tolerate (30 min).
const minColdStartSeconds = 30 * 60

func assertEngineHTTPProbes(t *testing.T, who string, readiness, startup *corev1.Probe) {
	t.Helper()
	if readiness == nil {
		t.Fatalf("%s: readinessProbe is nil", who)
	}
	if startup == nil {
		t.Fatalf("%s: startupProbe is nil", who)
	}
	for name, p := range map[string]*corev1.Probe{"readinessProbe": readiness, "startupProbe": startup} {
		if p.HTTPGet == nil {
			t.Fatalf("%s: %s is not an HTTPGet probe", who, name)
		}
		if p.HTTPGet.Path != "/health" {
			t.Errorf("%s: %s path = %q, want /health", who, name, p.HTTPGet.Path)
		}
		if p.HTTPGet.Port.IntValue() != int(DefaultServingPort) {
			t.Errorf("%s: %s port = %d, want %d", who, name, p.HTTPGet.Port.IntValue(), DefaultServingPort)
		}
	}
	window := int(startup.PeriodSeconds) * int(startup.FailureThreshold)
	if window < minColdStartSeconds {
		t.Errorf("%s: startupProbe window = %ds, want >= %ds", who, window, minColdStartSeconds)
	}
}

func TestEngineProbesOnSingleNodeAndDisaggregatedDeployments(t *testing.T) {
	svc := baseService()
	minRep := int32(2)
	svc.Spec.Autoscaling.MinReplicas = &minRep
	svc.Spec.Rollout = &v1.RolloutSpec{MaxSurge: 1}

	for _, d := range testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{}) {
		c := d.Spec.Template.Spec.Containers[0]
		assertEngineHTTPProbes(t, d.Name, c.ReadinessProbe, c.StartupProbe)
	}

	svc = baseService()
	svc.Spec.Autoscaling = nil
	svc.Spec.Roles = []v1.RoleSpec{
		{
			Name:        "prefill",
			Kind:        v1.RoleKindPrefill,
			Replicas:    1,
			Parallelism: &v1.ParallelismSpec{TP: 2},
			Resources:   testResourceList("cpu", "16", "memory", "64Gi", "nvidia.com/gpu", "2"),
		},
		{
			Name:        "decode",
			Kind:        v1.RoleKindDecode,
			Replicas:    1,
			Parallelism: &v1.ParallelismSpec{TP: 2},
			Resources:   testResourceList("cpu", "16", "memory", "64Gi", "nvidia.com/gpu", "2"),
		},
	}
	deps := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})
	if len(deps) != 2 {
		t.Fatalf("disaggregated deployments = %d, want 2", len(deps))
	}
	for _, d := range deps {
		c := d.Spec.Template.Spec.Containers[0]
		assertEngineHTTPProbes(t, d.Name, c.ReadinessProbe, c.StartupProbe)
	}
}

func TestEngineProbesByEngineType(t *testing.T) {
	for _, engine := range []v1.EngineType{v1.EngineVLLM, v1.EngineSGLang, ""} {
		svc := baseService()
		svc.Spec.Engine.Type = engine
		c := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0].Spec.Template.Spec.Containers[0]
		assertEngineHTTPProbes(t, "engine="+string(engine), c.ReadinessProbe, c.StartupProbe)
	}

	// Triton serves /v2/health/ready and /v2/health/live on the serving port.
	svc := baseService()
	svc.Spec.Engine.Type = v1.EngineTriton
	c := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0].Spec.Template.Spec.Containers[0]
	if c.ReadinessProbe == nil || c.ReadinessProbe.HTTPGet == nil || c.ReadinessProbe.HTTPGet.Path != "/v2/health/ready" {
		t.Errorf("triton readinessProbe = %+v, want /v2/health/ready", c.ReadinessProbe)
	}
	if c.StartupProbe == nil || c.StartupProbe.HTTPGet == nil || c.StartupProbe.HTTPGet.Path != "/v2/health/ready" {
		t.Errorf("triton startupProbe = %+v, want /v2/health/ready", c.StartupProbe)
	}
	if c.LivenessProbe == nil || c.LivenessProbe.HTTPGet == nil || c.LivenessProbe.HTTPGet.Path != "/v2/health/live" {
		t.Errorf("triton livenessProbe = %+v, want /v2/health/live", c.LivenessProbe)
	}
}

func TestLeaderWorkerSetProbesOnLeaderOnly(t *testing.T) {
	svc := baseService()
	svc.Spec.Roles[0].Parallelism = &v1.ParallelismSpec{TP: 4, PP: 2}
	svc.Spec.Roles[0].Resources["nvidia.com/gpu"] = resource.MustParse("4")
	lws := mustRenderLeaderWorkerSet(t, svc, ModelMountSpec{})

	leader := lwsContainers(t, lws, "leaderTemplate")
	assertUnstructuredHTTPProbes(t, "leader", leader[0])

	for _, key := range []string{"readinessProbe", "startupProbe"} {
		if _, ok := lwsContainers(t, lws, "workerTemplate")[0][key]; ok {
			t.Errorf("worker container has %s, want none (only leader serves HTTP)", key)
		}
	}
}

func lwsContainers(t *testing.T, lws *unstructured.Unstructured, template string) []map[string]any {
	t.Helper()
	raw, found, err := unstructured.NestedFieldNoCopy(lws.Object, "spec", "leaderWorkerTemplate", template, "spec", "containers")
	if err != nil || !found {
		t.Fatalf("%s containers not found: found=%v err=%v", template, found, err)
	}
	list, ok := raw.([]any)
	if !ok || len(list) == 0 {
		t.Fatalf("%s containers have unexpected shape: %T", template, raw)
	}
	out := make([]map[string]any, 0, len(list))
	for _, item := range list {
		m, ok := item.(map[string]any)
		if !ok {
			t.Fatalf("%s container has unexpected shape: %T", template, item)
		}
		out = append(out, m)
	}
	return out
}

func assertUnstructuredHTTPProbes(t *testing.T, who string, c map[string]any) {
	t.Helper()
	for _, key := range []string{"readinessProbe", "startupProbe"} {
		probe, ok := c[key].(map[string]any)
		if !ok {
			t.Fatalf("%s: %s missing or malformed: %#v", who, key, c[key])
		}
		httpGet, ok := probe["httpGet"].(map[string]any)
		if !ok {
			t.Fatalf("%s: %s has no httpGet", who, key)
		}
		if httpGet["path"] != "/health" {
			t.Errorf("%s: %s path = %v, want /health", who, key, httpGet["path"])
		}
		if httpGet["port"] != int64(DefaultServingPort) {
			t.Errorf("%s: %s port = %v, want %d", who, key, httpGet["port"], DefaultServingPort)
		}
		if key == "startupProbe" {
			period, _ := probe["periodSeconds"].(int64)
			threshold, _ := probe["failureThreshold"].(int64)
			if window := period * threshold; window < minColdStartSeconds {
				t.Errorf("%s: startupProbe window = %ds, want >= %ds", who, window, minColdStartSeconds)
			}
		}
	}
}
