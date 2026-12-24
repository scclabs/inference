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
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestCustomEngineCommandPortEnvAndVolumes(t *testing.T) {
	svc := baseService()
	svc.Spec.Engine = v1.InferEngineSpec{
		Type:        v1.EngineCustom,
		Image:       "ghcr.io/example/vla-server:v1",
		Command:     []string{"python3", "-m", "vla.serve"},
		Args:        []string{"--model", "/models"},
		ExtraArgs:   []string{"--dtype", "bf16"},
		WorkingDir:  "/app",
		ServingPort: 9090,
		Env: []corev1.EnvVar{
			{Name: "INFERENCE_ROLE", Value: "custom-override"},
		},
	}
	svc.Spec.ModelSource = v1.ModelSource{
		PVC: &v1.PVCModelSource{
			ClaimName:         "train-ckpt-pvc",
			SubPath:           "run-01",
			CheckpointSubPath: "step-1200",
		},
		MountPath: "/models",
	}
	svc.Spec.Volumes = []v1.InferVolume{
		{Name: "compile-cache", EmptyDir: &corev1.EmptyDirVolumeSource{}, MountPath: "/tmp/inductor"},
		{
			Name:      "engine-cfg",
			ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "vla-config"}},
			MountPath: "/app/config",
		},
		{
			Name:      "api-key",
			Secret:    &corev1.SecretVolumeSource{SecretName: "vla-secret"},
			MountPath: "/app/secret",
		},
		{Name: "tos-data", CSI: &corev1.CSIVolumeSource{Driver: "tos.csi.volcengine.com"}, MountPath: "/data"},
	}

	if err := ValidateInferenceDeployment(svc); err != nil {
		t.Fatalf("ValidateInferenceDeployment unexpected error: %v", err)
	}

	dep := testCompileDeployments(t, svc, ModelMountSpec{
		PVCName:   svc.Spec.ModelSource.PVC.ClaimName,
		SubPath:   svc.Spec.ModelSource.PVC.SubPath,
		MountPath: svc.Spec.ModelSource.MountPath,
	}, RenderOptions{})[0]
	c := dep.Spec.Template.Spec.Containers[0]

	if !slices.Equal(c.Command, []string{"python3", "-m", "vla.serve"}) {
		t.Errorf("command = %v", c.Command)
	}
	if !slices.Equal(c.Args, []string{"--model", "/models", "--dtype", "bf16"}) {
		t.Errorf("args = %v", c.Args)
	}
	if c.WorkingDir != "/app" {
		t.Errorf("workingDir = %q, want /app", c.WorkingDir)
	}
	if c.Ports[0].ContainerPort != 9090 {
		t.Errorf("containerPort = %d, want 9090", c.Ports[0].ContainerPort)
	}
	if c.ReadinessProbe == nil || c.ReadinessProbe.HTTPGet.Port.IntVal != 9090 {
		t.Errorf("readinessProbe port = %+v, want 9090", c.ReadinessProbe)
	}

	foundModelMount := false
	for _, vm := range c.VolumeMounts {
		if vm.Name == DefaultModelVolumeName {
			foundModelMount = true
			if vm.SubPath != "run-01/step-1200" {
				t.Errorf("model subPath = %q, want run-01/step-1200", vm.SubPath)
			}
		}
		if vm.Name == "api-key" && !vm.ReadOnly {
			t.Errorf("secret volume mount must be readOnly")
		}
	}
	if !foundModelMount {
		t.Fatalf("model volume mount missing")
	}

	envMap := map[string]string{}
	for _, ev := range c.Env {
		envMap[ev.Name] = ev.Value
	}
	if envMap["INFERENCE_NAME"] != svc.Name || envMap["INFERENCE_SERVING_PORT"] != "9090" || envMap["INFERENCE_MODEL_PATH"] != "/models" {
		t.Errorf("unexpected standard env vars: %+v", envMap)
	}
	if envMap["INFERENCE_ROLE"] != "custom-override" {
		t.Errorf("user override for INFERENCE_ROLE lost: got %q", envMap["INFERENCE_ROLE"])
	}

	if s := testRenderServingService(svc); s.Spec.Ports[0].Port != 9090 {
		t.Errorf("Service port = %d, want 9090", s.Spec.Ports[0].Port)
	}
	pool := testRenderInferencePool(svc, v1.EPPModeDedicated)
	ports, _, _ := unstructured.NestedSlice(pool.Object, "spec", "targetPorts")
	if ports[0].(map[string]any)["number"] != int64(9090) {
		t.Errorf("InferencePool targetPort = %v, want 9090", ports)
	}
	svc.Spec.NetworkPolicy = &v1.InferNetworkPolicySpec{Enabled: true}
	if np := testRenderNetworkPolicy(svc); np.Spec.Ingress[0].Ports[0].Port.IntVal != 9090 {
		t.Errorf("NetworkPolicy port = %v, want 9090", np.Spec.Ingress[0].Ports[0].Port)
	}
}

func TestGangSchedulingVolcanoAndSchedulerPlugins(t *testing.T) {
	svc := multiNodeService()
	svc.Spec.Scheduling.GangScheduling = &v1.InferGangSchedulingSpec{
		Enabled:  true,
		Provider: "auto",
	}

	pg := renderPodGroupFromPlans(svc, BuildRolePlans(svc), GangProviderVolcano, false)
	if pg == nil || pg.GetAPIVersion() != "scheduling.volcano.sh/v1beta1" || pg.GetKind() != "PodGroup" {
		t.Fatalf("unexpected Volcano PodGroup: %+v", pg)
	}
	minMember, _, _ := unstructured.NestedInt64(pg.Object, "spec", "minMember")
	if minMember != 2 {
		t.Errorf("Volcano PodGroup minMember = %d, want 2", minMember)
	}
	queue, _, _ := unstructured.NestedString(pg.Object, "spec", "queue")
	if queue != EffectiveQueueName(svc) {
		t.Errorf("Volcano PodGroup queue = %q, want %q", queue, EffectiveQueueName(svc))
	}

	sn := baseService()
	sn.Spec.Scheduling.GangScheduling = &v1.InferGangSchedulingSpec{Enabled: true, Provider: "volcano", MinMember: 2}
	dep := testCompileDeployments(t, sn, ModelMountSpec{}, RenderOptions{GangProvider: GangProviderVolcano})[0]
	if dep.Spec.Template.Spec.SchedulerName != VolcanoSchedulerName {
		t.Errorf("schedulerName = %q, want %q", dep.Spec.Template.Spec.SchedulerName, VolcanoSchedulerName)
	}
	if dep.Spec.Template.Annotations[VolcanoGroupAnnotation] != PodGroupName(sn.Name) {
		t.Errorf("gang annotation = %q, want %q", dep.Spec.Template.Annotations[VolcanoGroupAnnotation], PodGroupName(sn.Name))
	}

	// Custom schedulerName override is honored.
	sn.Spec.Scheduling.GangScheduling.SchedulerName = "custom-volcano-sched"
	depCustom := testCompileDeployments(t, sn, ModelMountSpec{}, RenderOptions{GangProvider: GangProviderVolcano})[0]
	if depCustom.Spec.Template.Spec.SchedulerName != "custom-volcano-sched" {
		t.Errorf("schedulerName = %q, want custom-volcano-sched", depCustom.Spec.Template.Spec.SchedulerName)
	}
	sn.Spec.Scheduling.GangScheduling.SchedulerName = ""

	sn.Spec.Scheduling.GangScheduling.Provider = "scheduler-plugins"
	spPG := renderPodGroupFromPlans(sn, BuildRolePlans(sn), GangProviderSchedulerPlugins, false)
	if spPG == nil || spPG.GetAPIVersion() != "scheduling.x-k8s.io/v1alpha1" {
		t.Fatalf("unexpected scheduler-plugins PodGroup: %+v", spPG)
	}
	spDep := testCompileDeployments(t, sn, ModelMountSpec{}, RenderOptions{GangProvider: GangProviderSchedulerPlugins})[0]
	if spDep.Spec.Template.Labels[SchedulerPluginsGroupLabel] != PodGroupName(sn.Name) {
		t.Errorf("scheduler-plugins label = %q, want %q", spDep.Spec.Template.Labels[SchedulerPluginsGroupLabel], PodGroupName(sn.Name))
	}
}

func TestDisaggregatedRouterAndPoolServices(t *testing.T) {
	svc := baseService()
	svc.Spec.Autoscaling = nil
	svc.Spec.KVTransferBackend = "nixl-rdma"
	svc.Spec.Roles = []v1.RoleSpec{
		{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 2, Parallelism: &v1.ParallelismSpec{TP: 2}},
		{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 1, Parallelism: &v1.ParallelismSpec{TP: 4}},
		{Name: "pd-router", Kind: v1.RoleKindRouter, Replicas: 2},
	}

	deps := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})
	if len(deps) != 3 {
		t.Fatalf("expected 3 deployments (prefill, decode, pd-router), got %d", len(deps))
	}
	prefill, decode, router := deps[0], deps[1], deps[2]
	if prefill.Spec.Template.Labels[v1.LabelPDRole] != v1.LabelPDRolePrefill {
		t.Errorf("prefill missing pd-role label: %+v", prefill.Spec.Template.Labels)
	}
	if prefill.Spec.Template.Labels[v1.LabelServing] != "" {
		t.Errorf("prefill must NEVER carry LabelServing=true")
	}
	if decode.Spec.Template.Labels[v1.LabelServing] != "" {
		t.Errorf("decode must not carry LabelServing=true when pd-router is enabled")
	}
	if router.Name != RoleDeploymentName(svc.Name, "pd-router", false) ||
		router.Spec.Template.Labels[v1.LabelServing] != v1.LabelServingValue {
		t.Errorf("pd-router must carry LabelServing=true: %+v", router.Spec.Template.Labels)
	}

	pdSvcs := renderRoleInternalServices(svc, BuildRolePlans(svc), RevisionHash(svc), RenderOptions{})
	if len(pdSvcs) != 2 ||
		pdSvcs[0].Name != RoleServiceName(svc.Name, "prefill") ||
		pdSvcs[1].Name != RoleServiceName(svc.Name, "decode") {
		t.Fatalf("unexpected disaggregated pool services: %+v", pdSvcs)
	}
}

func TestLifecycleEvaluationTTLAndIdleStop(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	readySince := metav1.NewTime(now.Add(-50 * time.Minute))
	ttl := int64(3600)
	svc := baseService()
	svc.Spec.Lifecycle = &v1.InferLifecycleSpec{TTLSecondsAfterReady: &ttl}
	svc.Status.ReadySince = &readySince

	eval := EvaluateLifecycle(svc, now)
	if eval.ShouldStop || eval.RequeueAfter != 10*time.Minute {
		t.Fatalf("eval before TTL = %+v, want ShouldStop=false RequeueAfter=10m", eval)
	}

	evalExpired := EvaluateLifecycle(svc, now.Add(10*time.Minute))
	if !evalExpired.ShouldStop || evalExpired.Reason != ReasonAutoStoppedByTTL {
		t.Fatalf("eval at TTL = %+v, want AutoStoppedByTTL", evalExpired)
	}

	idleSec := int64(600)
	lastActive := metav1.NewTime(now.Add(-15 * time.Minute))
	svc.Spec.Lifecycle = &v1.InferLifecycleSpec{IdleStopSeconds: &idleSec}
	svc.Status.LastActiveTime = &lastActive
	evalIdle := EvaluateLifecycle(svc, now)
	if !evalIdle.ShouldStop || evalIdle.Reason != ReasonAutoStoppedByIdle {
		t.Fatalf("eval at idle = %+v, want AutoStoppedByIdle", evalIdle)
	}
}

func TestInferenceRouteFailoverAndPriorityObjective(t *testing.T) {
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "ai"},
		Spec: v1.InferenceRouteSpec{
			ModelNames:            []string{"Qwen/Qwen3-32B"},
			Backends:              []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Name: "spot-primary"}, Weight: 100}},
			FallbackDeploymentRef: &v1.ObjectRef{Name: "ondemand-fallback"},
		},
	}
	hr := RenderHTTPRoute(route, HTTPRouteOptions{FailoverActive: true, DefaultGatewayName: "test-gateway"})
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	brefs := rules[0].(map[string]any)["backendRefs"].([]any)
	if brefs[0].(map[string]any)["weight"] != int64(0) || brefs[1].(map[string]any)["weight"] != int64(100) {
		t.Errorf("failover backend weights = %+v, want primary=0 fallback=100", brefs)
	}

	svc := baseService()
	svc.Spec.RoutingAndCache = v1.RoutingAndCacheSpec{Priority: new(int32(250))}
	obj := renderInferenceObjective(svc, v1.EPPModeDedicated, false)
	if obj == nil {
		t.Fatal("expected InferenceObjective when Priority is set")
	}
	prio, _, _ := unstructured.NestedInt64(obj.Object, "spec", "priority")
	if prio != 250 {
		t.Errorf("InferenceObjective priority = %d, want 250", prio)
	}
}
