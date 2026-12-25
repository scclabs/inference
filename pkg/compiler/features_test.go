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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestF1PDBAndGracefulShutdown(t *testing.T) {
	svc := baseService()
	grace := int64(180)
	preStop := int32(20)
	svc.Spec.Availability = &v1.InferAvailabilitySpec{
		PDB: &v1.InferPDBSpec{
			Enabled:      true,
			MinAvailable: "50%",
		},
		TerminationGracePeriodSeconds: &grace,
		PreStopSleepSeconds:           &preStop,
	}

	pdbs := renderPodDisruptionBudgetsFromPlans(svc, BuildRolePlans(svc))
	if len(pdbs) != 1 {
		t.Fatalf("pdbs len = %d, want 1", len(pdbs))
	}
	if pdbs[0].Name != svc.Name+"-pdb" || pdbs[0].Spec.MinAvailable.String() != "50%" {
		t.Errorf("unexpected pdb: %+v", pdbs[0])
	}

	dep := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0]
	if dep.Spec.Template.Spec.TerminationGracePeriodSeconds == nil ||
		*dep.Spec.Template.Spec.TerminationGracePeriodSeconds != 180 {
		t.Errorf("terminationGracePeriodSeconds = %v, want 180", dep.Spec.Template.Spec.TerminationGracePeriodSeconds)
	}
	// Native Kubernetes LifecycleHandler.Sleep avoids /bin/sh dependency in distroless images.
	lc := dep.Spec.Template.Spec.Containers[0].Lifecycle
	if lc == nil || lc.PreStop == nil || lc.PreStop.Sleep == nil || lc.PreStop.Sleep.Seconds != 20 {
		t.Errorf("preStop = %+v, want native Sleep(20)", lc)
	}

	svc.Spec.Roles = []v1.RoleSpec{
		{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 2},
		{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 2},
	}
	if got := renderPodDisruptionBudgetsFromPlans(svc, BuildRolePlans(svc)); len(got) != 2 {
		t.Errorf("disaggregated pdbs = %d, want 2", len(got))
	}

	if err := validatePDBSpec(&v1.InferPDBSpec{Enabled: true, MinAvailable: "1", MaxUnavailable: "1"}); err == nil {
		t.Errorf("expected error when both minAvailable and maxUnavailable are set")
	}
}

func TestF2CustomProbesAndValidation(t *testing.T) {
	svc := baseService()
	disabled := false
	svc.Spec.Engine.Probes = &v1.InferProbesSpec{
		Startup:  &v1.InferProbeSpec{Path: "/ready", PeriodSeconds: 5, FailureThreshold: 60},
		Liveness: &v1.InferProbeSpec{Enabled: &disabled},
	}
	c := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0].Spec.Template.Spec.Containers[0]
	if c.StartupProbe == nil || c.StartupProbe.HTTPGet.Path != "/ready" || c.StartupProbe.FailureThreshold != 60 {
		t.Errorf("unexpected custom startupProbe: %+v", c.StartupProbe)
	}
	if c.LivenessProbe != nil {
		t.Errorf("expected livenessProbe to be disabled, got %+v", c.LivenessProbe)
	}
	if err := validateProbesSpec(&v1.InferProbesSpec{Startup: &v1.InferProbeSpec{Path: "no-slash"}}); err == nil {
		t.Errorf("expected error for probe path missing leading slash")
	}
}

func TestF3AdvancedScheduling(t *testing.T) {
	svc := baseService()
	rc := "nvidia"
	svc.Spec.Scheduling = v1.InferSchedulingSpec{
		PriorityClassName: "infer-high",
		RuntimeClassName:  &rc,
		SpreadAcrossZones: true,
		Affinity: &corev1.Affinity{
			NodeAffinity: &corev1.NodeAffinity{},
		},
	}
	podSpec := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0].Spec.Template.Spec
	if podSpec.PriorityClassName != "infer-high" {
		t.Errorf("priorityClassName = %q, want infer-high", podSpec.PriorityClassName)
	}
	if podSpec.RuntimeClassName == nil || *podSpec.RuntimeClassName != "nvidia" {
		t.Errorf("runtimeClassName = %v, want nvidia", podSpec.RuntimeClassName)
	}
	if podSpec.Affinity == nil || podSpec.Affinity.NodeAffinity == nil {
		t.Errorf("affinity not propagated")
	}
	if len(podSpec.TopologySpreadConstraints) != 1 ||
		podSpec.TopologySpreadConstraints[0].TopologyKey != corev1.LabelTopologyZone {
		t.Errorf("topologySpreadConstraints = %+v, want zone spread", podSpec.TopologySpreadConstraints)
	}
}

func TestF5AutoscalingPrometheusAndCronTransition(t *testing.T) {
	svc := baseService()
	svc.Spec.Engine.Type = v1.EngineSGLang
	svc.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{
		MaxReplicas:                    6,
		ScaleUpQueueDepthThreshold:     10,
		ScaleUpKVCacheThresholdPercent: 80,
		PrometheusAddress:              "http://vmselect.mon.svc:8481/select/0/prometheus",
		CronSchedules: []v1.InferCronSchedule{
			{Name: "peak", StartHourUTC: 9, EndHourUTC: 18},
		},
	}
	plan, err := Compile(svc, CompileInput{
		DefaultEPPMode:           v1.EPPModeDisabled,
		DefaultPrometheusAddress: DefaultPrometheusAddress,
		IncludeWorkloads:         true,
		EnableKEDA:               true,
	})
	if err != nil || len(plan.ScaledObjects) != 1 {
		t.Fatalf("expected 1 ScaledObject, err=%v count=%d", err, len(plan.ScaledObjects))
	}
	so := plan.ScaledObjects[0]
	triggers, _, _ := unstructured.NestedSlice(so.Object, "spec", "triggers")
	if len(triggers) != 3 {
		t.Fatalf("triggers = %d, want 3 (2 prometheus + 1 native cron)", len(triggers))
	}
	t0 := triggers[0].(map[string]any)["metadata"].(map[string]any)
	if t0["serverAddress"] != "http://vmselect.mon.svc:8481/select/0/prometheus" {
		t.Errorf("serverAddress = %v", t0["serverAddress"])
	}
	t1 := triggers[1].(map[string]any)["metadata"].(map[string]any)
	if !strings.Contains(t1["query"].(string), "sglang:token_usage") {
		t.Errorf("sglang kv query = %v", t1["query"])
	}
	t2 := triggers[2].(map[string]any)
	t2Meta := t2["metadata"].(map[string]any)
	if t2["type"] != "cron" || t2Meta["timezone"] != "UTC" ||
		t2Meta["start"] != "0 9 * * *" || t2Meta["end"] != "0 18 * * *" {
		t.Errorf("unexpected native cron trigger: %+v", t2)
	}
}

func TestF6InferenceRouteInferencePoolAndObjective(t *testing.T) {
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen", Namespace: "ai"},
		Spec: v1.InferenceRouteSpec{
			ModelNames:                   []string{"Qwen/Qwen3-32B"},
			Hostnames:                    []string{"api.example.com"},
			RequestTimeoutSeconds:        600,
			BackendRequestTimeoutSeconds: 300,
			RouteAnnotations:             map[string]string{"gateway.example.com/cors": "managed"},
			Backends: []v1.RouteBackend{
				{DeploymentRef: v1.ObjectRef{Name: "qwen-svc"}, Weight: 90},
				{DeploymentRef: v1.ObjectRef{Name: "qwen-svc-canary"}, BackendKind: v1.RouteBackendService, Weight: 10},
			},
		},
	}
	if err := ValidateInferenceRoute(route); err != nil {
		t.Fatalf("ValidateInferenceRoute unexpected error: %v", err)
	}
	hr := RenderHTTPRoute(route, HTTPRouteOptions{DefaultGatewayName: "test-gateway"})
	hosts, _, _ := unstructured.NestedStringSlice(hr.Object, "spec", "hostnames")
	if !slices.Equal(hosts, []string{"api.example.com"}) {
		t.Errorf("hostnames = %v", hosts)
	}
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	rule0 := rules[0].(map[string]any)
	brefs := rule0["backendRefs"].([]any)
	b0 := brefs[0].(map[string]any)
	if b0["kind"] != "InferencePool" || b0["name"] != "ipool-qwen-svc" {
		t.Errorf("backend 0 = %+v, want InferencePool ipool-qwen-svc", b0)
	}
	b1 := brefs[1].(map[string]any)
	if b1["name"] != "qwen-svc-canary" || b1["kind"] != nil {
		t.Errorf("backend 1 = %+v, want Service qwen-svc-canary", b1)
	}
	timeouts := rule0["timeouts"].(map[string]any)
	if timeouts["request"] != "600s" || timeouts["backendRequest"] != "300s" {
		t.Errorf("timeouts = %+v", timeouts)
	}

	svc := baseService()
	svc.Spec.RoutingAndCache.TargetTTFTMilliseconds = 250
	svc.Spec.RoutingAndCache.TargetTPOTMilliseconds = 30
	obj := renderInferenceObjective(svc, v1.EPPModeDedicated, false)
	if obj == nil || obj.GetKind() != "InferenceObjective" || obj.GetName() != "iobj-"+svc.Name {
		t.Fatalf("unexpected InferenceObjective: %+v", obj)
	}
}

func TestF9NetworkPolicy(t *testing.T) {
	svc := multiNodeService()
	svc.Spec.NetworkPolicy = &v1.InferNetworkPolicySpec{
		Enabled:                  true,
		AllowedIngressNamespaces: []string{"infer-gateway"},
		MonitoringNamespace:      "mon",
	}
	np := testRenderNetworkPolicy(svc)
	if np == nil || np.Name != svc.Name+"-netpol" {
		t.Fatalf("unexpected NetworkPolicy: %+v", np)
	}
	if len(np.Spec.Ingress) != 4 {
		t.Fatalf("ingress rules = %d, want 4 (intra-deploy ports, same-ns serving, intra-deploy dist, allowed-ns)", len(np.Spec.Ingress))
	}
	if np.Spec.Ingress[0].From[0].PodSelector.MatchLabels[v1.LabelDeployment] != svc.Name {
		t.Errorf("rule 0 must scope Ray/SGLang ports to intra-deployment pods, got %+v", np.Spec.Ingress[0].From)
	}
	if len(np.Spec.Ingress[0].Ports) < 3 {
		t.Errorf("expected serving + ray + sglang ports for MultiNode, got %+v", np.Spec.Ingress[0].Ports)
	}
	if len(np.Spec.Ingress[1].Ports) != 1 || np.Spec.Ingress[1].Ports[0].Port.IntVal != 8000 {
		t.Errorf("same-namespace rule must expose only servingPort 8000, got %+v", np.Spec.Ingress[1].Ports)
	}
	if len(np.Spec.Ingress[3].From) != 2 {
		t.Errorf("expected 2 external namespace peers, got %+v", np.Spec.Ingress[3].From)
	}
}

func TestF10ScaleToZeroHTTPScaledObject(t *testing.T) {
	svc := baseService()
	zero := int32(0)
	svc.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{
		MinReplicas:                 &zero,
		MaxReplicas:                 4,
		IdleTimeoutSeconds:          300,
		ScaleToZeroActivatorService: "inference-activator",
	}
	httpSO := renderHTTPScaledObject(svc, BuildRolePlans(svc), false)
	if httpSO == nil || httpSO.GetKind() != "HTTPScaledObject" {
		t.Fatalf("expected HTTPScaledObject, got %+v", httpSO)
	}
	interceptorSvc, _, _ := unstructured.NestedString(httpSO.Object, "spec", "interceptor", "service")
	if interceptorSvc != "inference-activator" {
		t.Errorf("interceptor.service = %q, want inference-activator", interceptorSvc)
	}
}

func TestF11SGLangMultiNodeAndDisaggregatedAutoscaling(t *testing.T) {
	svc := multiNodeService()
	svc.Spec.Engine.Type = v1.EngineSGLang
	lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())
	leaderArgs := containerArgs(t, lwsContainers(t, lws, "leaderTemplate")[0])
	workerArgs := containerArgs(t, lwsContainers(t, lws, "workerTemplate")[0])
	for name, args := range map[string][]string{"leader": leaderArgs, "worker": workerArgs} {
		joined := strings.Join(args, " ")
		for _, want := range []string{"--dist-init-addr=$(LWS_LEADER_ADDRESS):20000", "--nnodes=$(LWS_GROUP_SIZE)", "--node-rank=$(LWS_WORKER_INDEX)"} {
			if !strings.Contains(joined, want) {
				t.Errorf("sglang %s args missing %q: %s", name, want, joined)
			}
		}
	}

	disagg := baseService()
	disagg.Spec.Roles = []v1.RoleSpec{
		{
			Name:     "prefill",
			Kind:     v1.RoleKindPrefill,
			Replicas: 1,
			Autoscaling: &v1.AutoscalingSpec{
				MaxReplicas:                4,
				ScaleUpQueueDepthThreshold: 8,
			},
		},
		{
			Name:     "decode",
			Kind:     v1.RoleKindDecode,
			Replicas: 2,
			Autoscaling: &v1.AutoscalingSpec{
				MaxReplicas:                    8,
				ScaleUpKVCacheThresholdPercent: 85,
			},
		},
	}
	sos := renderScaledObjectsFromPlans(disagg, BuildRolePlans(disagg), DefaultPrometheusAddress, nil, false)
	if len(sos) != 2 {
		t.Fatalf("disaggregated ScaledObjects = %d, want 2", len(sos))
	}
}

func TestF13StorageURIAndSpotToleration(t *testing.T) {
	svc := baseService()
	svc.Spec.ModelSource = v1.ModelSource{
		StorageURI:           "s3://models-bucket/qwen3-32b",
		FetcherImage:         "ghcr.io/example/storage-initializer:v1.0.0",
		CredentialsSecretRef: "s3-creds",
	}
	svc.Spec.Scheduling.CapacityPolicy = v1.CapacityPolicyPreemptible

	if err := ValidateInferenceDeployment(svc); err != nil {
		t.Fatalf("ValidateInferenceDeployment unexpected error: %v", err)
	}
	dep := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0]
	podSpec := dep.Spec.Template.Spec
	if len(podSpec.InitContainers) != 1 || podSpec.InitContainers[0].Name != "model-fetcher" {
		t.Fatalf("expected model-fetcher initContainer, got %+v", podSpec.InitContainers)
	}
	hasCredMount := false
	for _, vm := range podSpec.InitContainers[0].VolumeMounts {
		if vm.Name == DefaultCredentialsVolumeName && vm.MountPath == DefaultCredentialsMountPath && vm.ReadOnly {
			hasCredMount = true
		}
	}
	if !hasCredMount {
		t.Errorf("expected read-only credentials volume mount on model-fetcher, got %+v", podSpec.InitContainers[0].VolumeMounts)
	}
	if len(podSpec.InitContainers[0].EnvFrom) != 0 {
		t.Errorf("credentials must not be exposed via EnvFrom, got %+v", podSpec.InitContainers[0].EnvFrom)
	}
	if podSpec.InitContainers[0].Resources.Requests.Cpu().IsZero() || podSpec.InitContainers[0].Resources.Limits.Memory().IsZero() {
		t.Errorf("expected default resource requests/limits on model-fetcher, got %+v", podSpec.InitContainers[0].Resources)
	}
	hasSpotTol := false
	for _, tol := range podSpec.Tolerations {
		if tol.Key == DefaultSpotTolerationKey {
			hasSpotTol = true
		}
	}
	if !hasSpotTol {
		t.Errorf("expected automatic Spot toleration, got %+v", podSpec.Tolerations)
	}
	if dep.Spec.Strategy.RollingUpdate == nil ||
		dep.Spec.Strategy.RollingUpdate.MaxSurge.IntVal != 1 ||
		dep.Spec.Strategy.RollingUpdate.MaxUnavailable.IntVal != 0 {
		t.Errorf("expected Spot Surge-before-Evict strategy (MaxSurge=1, MaxUnavailable=0), got %+v", dep.Spec.Strategy)
	}

	bad := baseService()
	bad.Spec.ModelSource.StorageURI = "s3://bucket/a;rm -rf /"
	if err := ValidateInferenceDeployment(bad); err == nil {
		t.Errorf("expected validation error for shell characters in storageUri")
	}
}
