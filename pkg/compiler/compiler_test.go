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
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func baseCompileInput() CompileInput {
	return CompileInput{
		DefaultEPPEnabled:        true,
		DefaultGatewayName:       "ai-gateway",
		DefaultGatewayNamespace:  "gateway-system",
		DefaultPrometheusAddress: DefaultPrometheusAddress,
		IncludeWorkloads:         true,
		EnableGang:               true,
		EnableLWS:                true,
		EnableGateway:            true,
		EnableKEDA:               true,
		RenderOptions: RenderOptions{
			GangProvider: GangProviderVolcano,
		},
	}
}

func TestSingleRoleCompileOCIVolumeKEDAExposeAndEPP(t *testing.T) {
	minRep := int32(1)
	cooldown := int32(300)
	stab := int32(240)
	maxDown := int32(1)
	eppRep := int32(2)
	prio := int32(100)

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen3",
			Namespace: "ai-ns",
			Labels:    map[string]string{v1.LabelQueueName: "gpu-q"},
		},
		Spec: v1.InferenceDeploymentSpec{
			ServingPorts: []v1.PortNumber{8000, 8001},
			Volumes: []v1.VolumeSpec{
				{
					Name:      "model",
					MountPath: "/models",
					ReadOnly:  true,
					Image: &corev1.ImageVolumeSource{
						Reference: "ghcr.io/models/qwen3:fp8",
					},
				},
				{
					Name:      "cfg",
					MountPath: "/app/config",
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{Name: "model-cm"},
					},
				},
			},
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: "vllm/vllm-openai:v0.9.2",
				Args:  []string{"--model=/models", "--tensor-parallel-size=4"},
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("16"),
					corev1.ResourceMemory: resource.MustParse("64Gi"),
					"nvidia.com/gpu":      resource.MustParse("4"),
				},
				Ports: []v1.ContainerPortSpec{{
					Name:          "metrics",
					ContainerPort: 9090,
					AppProtocol:   "http",
					Expose:        true,
					ExposeTarget:  v1.PortExposeTargetAll,
				}},
				ReadinessProbe: &v1.ProbeSpec{
					HTTPGet:       &v1.HTTPGetProbeSpec{Path: "/health", Port: 8000},
					PeriodSeconds: 5,
				},
				Autoscaling: &v1.AutoscalingSpec{
					MinReplicas:                   &minRep,
					MaxReplicas:                   6,
					CooldownPeriod:                &cooldown,
					ScaleDownStabilizationSeconds: &stab,
					MaxScaleDownPods:              &maxDown,
					Triggers: []v1.KEDATriggerSpec{
						{
							Type: "prometheus",
							Metadata: map[string]string{
								"query":     `sum(vllm:num_requests_waiting{namespace="ai-ns"})`,
								"threshold": "12",
							},
						},
						{
							Type: "cron",
							Metadata: map[string]string{
								"timezone":        "Asia/Shanghai",
								"start":           "0 9 * * 1-5",
								"end":             "0 21 * * 1-5",
								"desiredReplicas": "3",
							},
						},
					},
				},
			}},
			EPP: &v1.EPPSpec{
				Replicas:     &eppRep,
				FailureMode:  v1.EPPFailureModeFailOpen,
				Priority:     &prio,
				ConfigMapRef: &corev1.LocalObjectReference{Name: "epp-cfg"},
				Args:         []string{"--config-file=/etc/epp/config.yaml"},
			},
			Expose: &v1.ExposeSpec{
				ModelNames: []string{
					"m1", "m2", "m3", "m4", "m5", "m6", "m7", "m8", "m9",
				},
				Match: &v1.RouteMatchSpec{
					EmitInferenceModelRewrite: true,
				},
			},
			Availability: &v1.AvailabilitySpec{
				PDB: &v1.PDBSpec{MinAvailable: "1"},
			},
		},
	}

	if err := ValidateInferenceDeployment(svc); err != nil {
		t.Fatalf("ValidateInferenceDeployment failed: %v", err)
	}

	plan, err := Compile(svc, baseCompileInput())
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}
	if len(plan.Deployments) != 1 {
		t.Fatalf("Deployments len = %d, want 1", len(plan.Deployments))
	}
	dep := plan.Deployments[0]
	if dep.Name != "qwen3" {
		t.Fatalf("Deployment name = %q, want qwen3", dep.Name)
	}
	if dep.Spec.Template.Labels[v1.LabelServing] != v1.LabelServingValue {
		t.Fatalf("expected serving=true on single-role Deployment")
	}

	// Main Service must expose ONLY servingPorts (8000, 8001) and NOT leak metrics port 9090.
	var mainSvc, metricsSvc *corev1.Service
	for _, s := range plan.Services {
		switch s.Name {
		case "qwen3":
			mainSvc = s
		case "qwen3-metrics":
			metricsSvc = s
		}
	}
	if mainSvc == nil || len(mainSvc.Spec.Ports) != 2 {
		t.Fatalf("main Service ports = %+v, want 2 servingPorts", mainSvc)
	}
	if metricsSvc == nil || metricsSvc.Spec.Ports[0].Port != 9090 {
		t.Fatalf("metrics exposed Service missing or wrong port: %+v", metricsSvc)
	}

	// InferencePool must carry both targetPorts and failureMode=FailOpen.
	if plan.InferencePool == nil {
		t.Fatal("expected InferencePool")
	}
	tp, _, _ := unstructured.NestedSlice(plan.InferencePool.Object, "spec", "targetPorts")
	if len(tp) != 2 {
		t.Fatalf("InferencePool targetPorts len = %d, want 2", len(tp))
	}
	fm, _, _ := unstructured.NestedString(plan.InferencePool.Object, "spec", "endpointPickerRef", "failureMode")
	if fm != "FailOpen" {
		t.Fatalf("InferencePool failureMode = %q, want FailOpen", fm)
	}
	if plan.InferenceObjective == nil {
		t.Fatal("expected InferenceObjective when priority is set")
	}

	// HTTPRoute must split 9 models into 2 rules (8 + 1) to respect Gateway API v1 limits.
	if plan.HTTPRoute == nil || plan.InferenceModelRewrite == nil {
		t.Fatal("expected HTTPRoute and InferenceModelRewrite")
	}
	rules, _, _ := unstructured.NestedSlice(plan.HTTPRoute.Object, "spec", "rules")
	if len(rules) != 2 {
		t.Fatalf("HTTPRoute rules len = %d, want 2 (8+1 split)", len(rules))
	}

	// KEDA ScaledObject must auto-inject serverAddress and render HPA scaleDown behavior.
	if len(plan.ScaledObjects) != 1 {
		t.Fatalf("ScaledObjects len = %d, want 1", len(plan.ScaledObjects))
	}
	so := plan.ScaledObjects[0]
	triggers, _, _ := unstructured.NestedSlice(so.Object, "spec", "triggers")
	promMeta, _, _ := unstructured.NestedMap(triggers[0].(map[string]any), "metadata")
	if promMeta["serverAddress"] != DefaultPrometheusAddress {
		t.Fatalf("expected default serverAddress injection, got %v", promMeta["serverAddress"])
	}
	win, _, _ := unstructured.NestedInt64(
		so.Object, "spec", "advanced", "horizontalPodAutoscalerConfig", "behavior", "scaleDown", "stabilizationWindowSeconds",
	)
	if win != 240 {
		t.Fatalf("HPA stabilizationWindowSeconds = %d, want 240", win)
	}
}

func TestMultiRoleLLMDNativePDDoesNotCollidePortsAndSupportsLWSWorkerOverride(t *testing.T) {
	tr := true
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "ds-pd", Namespace: "default"},
		Spec: v1.InferenceDeploymentSpec{
			ServingPorts:      []v1.PortNumber{8000},
			PriorityClassName: "gpu-critical",
			HeadlessService:   true,
			Sidecars: []v1.SidecarSpec{{
				AuxContainerSpec: v1.AuxContainerSpec{
					Name:       "routing-proxy",
					Image:      "ghcr.io/llm-d/routing-sidecar:v0.2.0",
					Roles:      []string{"decode"},
					LeaderOnly: true,
					Args:       []string{"--port=8000", "--decoder-port=8001"},
				},
				Ports: []v1.ContainerPortSpec{{Name: "proxy", ContainerPort: 8000}},
				ReadyCheck: &v1.ProbeSpec{
					HTTPGet: &v1.HTTPGetProbeSpec{Path: "/healthz", Port: 8000},
				},
			}},
			Roles: []v1.RoleSpec{
				{
					Name:      "prefill",
					Ingress:   &tr,
					GroupSize: 1,
					Image:     "vllm/vllm-openai:v0.9.2",
					Args:      []string{"--port=8000"},
					Resources: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")},
				},
				{
					Name:      "decode",
					Ingress:   &tr,
					GroupSize: 2,
					Image:     "vllm/vllm-openai:v0.9.2",
					Script:    "ray start --head && vllm serve /models --port=8001",
					Worker: &v1.WorkerExecSpec{
						Script: "ray start --address=${LWS_LEADER_ADDRESS}:6379 --block",
					},
					Ports: []v1.ContainerPortSpec{{Name: "decoder", ContainerPort: 8001}},
					ReadinessProbe: &v1.ProbeSpec{
						HTTPGet: &v1.HTTPGetProbeSpec{Path: "/health", Port: 8001},
					},
					Resources: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8"), "rdma/hca": resource.MustParse("4")},
				},
			},
			GangScheduling: &v1.GangSchedulingSpec{Provider: "volcano"},
			Availability: &v1.AvailabilitySpec{
				Rollout: &v1.RolloutSpec{MaxSurge: 1, MaxUnavailable: 0},
			},
		},
	}

	if err := ValidateInferenceDeployment(svc); err != nil {
		t.Fatalf("ValidateInferenceDeployment failed: %v", err)
	}
	plan, err := Compile(svc, baseCompileInput())
	if err != nil {
		t.Fatalf("Compile failed: %v", err)
	}

	if len(plan.Deployments) != 1 || len(plan.LeaderWorkerSets) != 1 {
		t.Fatalf("got %d Deployments and %d LWS, want 1 and 1", len(plan.Deployments), len(plan.LeaderWorkerSets))
	}
	lws := plan.LeaderWorkerSets[0]
	if lws.Spec.RolloutStrategy == nil || lws.Spec.RolloutStrategy.Type != "RollingUpdate" {
		t.Fatalf("expected LWS RollingUpdate rolloutStrategy, got %+v", lws.Spec.RolloutStrategy)
	}

	leader := lws.Spec.LeaderWorkerTemplate.LeaderTemplate
	worker := lws.Spec.LeaderWorkerTemplate.WorkerTemplate

	if leader.Labels[v1.LabelServing] != v1.LabelServingValue {
		t.Fatal("expected LWS Leader to carry serving=true")
	}
	if _, hasServing := worker.Labels[v1.LabelServing]; hasServing {
		t.Fatal("LWS headless Worker must NOT carry serving=true")
	}
	if len(leader.Spec.InitContainers) != 1 || leader.Spec.InitContainers[0].Name != "routing-proxy" {
		t.Fatalf("expected leaderOnly sidecar on LWS Leader, got %+v", leader.Spec.InitContainers)
	}
	if len(worker.Spec.InitContainers) != 0 {
		t.Fatalf("expected leaderOnly sidecar to be omitted from LWS Worker, got %+v", worker.Spec.InitContainers)
	}
	if worker.Spec.Containers[0].ReadinessProbe != nil {
		t.Fatal("expected ReadinessProbe stripped from headless LWS Worker")
	}
	if !slices.Equal(worker.Spec.Containers[0].Args, []string{"ray start --address=${LWS_LEADER_ADDRESS}:6379 --block"}) {
		t.Fatalf("unexpected LWS Worker args: %v", worker.Spec.Containers[0].Args)
	}

	// Main decode engine container must NOT duplicate port 8000 owned by routing-proxy sidecar.
	for _, cp := range leader.Spec.Containers[0].Ports {
		if cp.ContainerPort == 8000 {
			t.Fatal("decode engine container duplicated port 8000 already declared on routing-proxy sidecar")
		}
	}

	// Volcano PodGroup must aggregate 1*1 (prefill) + 1*2 (decode) = 3 pods and 24 GPUs.
	if plan.PodGroup == nil {
		t.Fatal("expected Volcano PodGroup")
	}
	minMember, _, _ := unstructured.NestedInt64(plan.PodGroup.Object, "spec", "minMember")
	if minMember != 3 {
		t.Fatalf("PodGroup minMember = %d, want 3", minMember)
	}
	minRes, _, _ := unstructured.NestedStringMap(plan.PodGroup.Object, "spec", "minResources")
	if minRes["nvidia.com/gpu"] != "24" {
		t.Fatalf("PodGroup minResources[nvidia.com/gpu] = %q, want 24", minRes["nvidia.com/gpu"])
	}
	pgQueue, _, _ := unstructured.NestedString(plan.PodGroup.Object, "spec", "queue")
	if pgQueue != "default" {
		t.Fatalf("PodGroup queue = %q, want default (must not conflate Kueue LocalQueue label)", pgQueue)
	}
}

func TestEvaluateLifecycleTTL(t *testing.T) {
	ttl := int64(600)
	t0 := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	rt := metav1.NewTime(t0)
	svc := &v1.InferenceDeployment{
		Spec:   v1.InferenceDeploymentSpec{TTLSecondsAfterReady: &ttl},
		Status: v1.InferenceDeploymentStatus{ReadySince: &rt},
	}

	eval := EvaluateLifecycle(svc, t0.Add(200*time.Second))
	if eval.ShouldStop || eval.RequeueAfter != 400*time.Second {
		t.Fatalf("before expiry: got %+v, want ShouldStop=false RequeueAfter=400s", eval)
	}
	evalExpired := EvaluateLifecycle(svc, t0.Add(601*time.Second))
	if !evalExpired.ShouldStop || evalExpired.Reason != ReasonAutoStoppedByTTL {
		t.Fatalf("after expiry: got %+v, want ShouldStop=true", evalExpired)
	}
}

func TestShareVolumesExcludesSecretCredentialVolumes(t *testing.T) {
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "cred-iso", Namespace: "default"},
		Spec: v1.InferenceDeploymentSpec{
			Volumes: []v1.VolumeSpec{
				{
					Name:      "weights",
					MountPath: "/models",
					ReadOnly:  true,
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
						ClaimName: "weights-pvc",
					},
				},
				{
					Name:      "api-secret",
					MountPath: "/var/secrets/api",
					Secret:    &corev1.SecretVolumeSource{SecretName: "tenant-api-key"},
				},
			},
			InitContainers: []v1.InitContainerSpec{{
				Name:  "warmup",
				Image: "ghcr.io/example/warmup:v1",
			}},
			Sidecars: []v1.SidecarSpec{{
				AuxContainerSpec: v1.AuxContainerSpec{
					Name:  "proxy",
					Image: "ghcr.io/example/proxy:v1",
				},
			}},
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: "vllm/vllm-openai:v0.9.2",
			}},
		},
	}
	plan, err := Compile(svc, baseCompileInput())
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	podSpec := plan.Deployments[0].Spec.Template.Spec

	// Engine container must mount dshm + weights + api-secret.
	hasEngineSecret := false
	for _, vm := range podSpec.Containers[0].VolumeMounts {
		if vm.Name == "api-secret" {
			hasEngineSecret = true
		}
	}
	if !hasEngineSecret {
		t.Fatal("expected engine container to mount api-secret volume")
	}

	// InitContainer and Sidecar must share weights, but MUST NOT mount api-secret.
	if len(podSpec.InitContainers) != 2 {
		t.Fatalf("InitContainers len = %d, want 2", len(podSpec.InitContainers))
	}
	for _, aux := range podSpec.InitContainers {
		hasWeights := false
		for _, vm := range aux.VolumeMounts {
			if vm.Name == "api-secret" {
				t.Fatalf("auxiliary container %q leaked Secret volume mount api-secret", aux.Name)
			}
			if vm.Name == "weights" {
				hasWeights = true
			}
		}
		if !hasWeights {
			t.Fatalf("auxiliary container %q missing non-credential shared volume weights", aux.Name)
		}
	}
}

func TestRequireNonRootEnforcesPodSecurityContextAndEnv(t *testing.T) {
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "nonroot-enforce", Namespace: "default"},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: "vllm/vllm-openai:v0.9.2",
			}},
		},
	}
	in := baseCompileInput()
	in.RenderOptions.RequireNonRoot = true

	plan, err := Compile(svc, in)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}
	podSpec := plan.Deployments[0].Spec.Template.Spec
	if podSpec.SecurityContext == nil || podSpec.SecurityContext.RunAsNonRoot == nil ||
		!*podSpec.SecurityContext.RunAsNonRoot {
		t.Fatalf("expected PodSecurityContext.RunAsNonRoot=true, got %+v", podSpec.SecurityContext)
	}
	foundHome := false
	for _, ev := range podSpec.Containers[0].Env {
		if ev.Name == "HOME" && ev.Value == "/tmp" {
			foundHome = true
		}
	}
	if !foundHome {
		t.Fatalf("expected non-root HOME=/tmp env injection, got %+v", podSpec.Containers[0].Env)
	}
}

func TestDerivedTopologyAndPortCollisionValidation(t *testing.T) {
	tr := true
	cases := []struct {
		name   string
		build  func() *v1.InferenceDeployment
		errSub string
	}{
		{
			name: "multi-role workers collides with headlessService",
			build: func() *v1.InferenceDeployment {
				return &v1.InferenceDeployment{
					ObjectMeta: metav1.ObjectMeta{Name: "rl-demo", Namespace: "default"},
					Spec: v1.InferenceDeploymentSpec{
						HeadlessService: true,
						Roles: []v1.RoleSpec{
							{Name: "router", Ingress: &tr, Image: "vllm/vllm-openai:v0.9.2"},
							{Name: "workers", Image: "vllm/vllm-openai:v0.9.2"},
						},
					},
				}
			},
			errSub: "collides with headless workers Service",
		},
		{
			name: "single-role exposed port epp collides with EPP Service",
			build: func() *v1.InferenceDeployment {
				return &v1.InferenceDeployment{
					ObjectMeta: metav1.ObjectMeta{Name: "svc1", Namespace: "default"},
					Spec: v1.InferenceDeploymentSpec{
						Roles: []v1.RoleSpec{{
							Name:  "serving",
							Image: "vllm/vllm-openai:v0.9.2",
							Ports: []v1.ContainerPortSpec{{Name: "epp", ContainerPort: 9091, Expose: true}},
						}},
					},
				}
			},
			errSub: "collides with EPP Service",
		},
		{
			name: "multi-role exposed port collides with sibling role Service",
			build: func() *v1.InferenceDeployment {
				return &v1.InferenceDeployment{
					ObjectMeta: metav1.ObjectMeta{Name: "pd", Namespace: "default"},
					Spec: v1.InferenceDeploymentSpec{
						Roles: []v1.RoleSpec{
							{Name: "foo-bar", Ingress: &tr, Image: "vllm/vllm-openai:v0.9.2"},
							{
								Name:  "foo",
								Image: "vllm/vllm-openai:v0.9.2",
								Ports: []v1.ContainerPortSpec{{Name: "bar", ContainerPort: 9100, Expose: true}},
							},
						},
					},
				}
			},
			errSub: "collides with spec.roles[0] Service",
		},
		{
			name: "overlong metadata.name exceeds 63-char derived Service limit",
			build: func() *v1.InferenceDeployment {
				return &v1.InferenceDeployment{
					ObjectMeta: metav1.ObjectMeta{
						Name:      "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
						Namespace: "default",
					},
					Spec: v1.InferenceDeploymentSpec{
						Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}},
					},
				}
			},
			errSub: "exceeds 63",
		},
		{
			name: "role port collides with matching sidecar port",
			build: func() *v1.InferenceDeployment {
				return &v1.InferenceDeployment{
					ObjectMeta: metav1.ObjectMeta{Name: "port-clash", Namespace: "default"},
					Spec: v1.InferenceDeploymentSpec{
						Sidecars: []v1.SidecarSpec{{
							AuxContainerSpec: v1.AuxContainerSpec{Name: "sc", Image: "ghcr.io/x/sc:v1"},
							Ports:            []v1.ContainerPortSpec{{Name: "sc-m", ContainerPort: 9090}},
						}},
						Roles: []v1.RoleSpec{{
							Name:  "serving",
							Image: "vllm/vllm-openai:v0.9.2",
							Ports: []v1.ContainerPortSpec{{Name: "m", ContainerPort: 9090}},
						}},
					},
				}
			},
			errSub: "collides on role",
		},
		{
			name: "leaderOnly sidecar cannot exposeTarget=All",
			build: func() *v1.InferenceDeployment {
				return &v1.InferenceDeployment{
					ObjectMeta: metav1.ObjectMeta{Name: "lo-all", Namespace: "default"},
					Spec: v1.InferenceDeploymentSpec{
						Sidecars: []v1.SidecarSpec{{
							AuxContainerSpec: v1.AuxContainerSpec{
								Name:       "sc",
								Image:      "ghcr.io/x/sc:v1",
								LeaderOnly: true,
							},
							Ports: []v1.ContainerPortSpec{{
								Name:          "p",
								ContainerPort: 9095,
								Expose:        true,
								ExposeTarget:  v1.PortExposeTargetAll,
							}},
						}},
						Roles: []v1.RoleSpec{{Name: "serving", GroupSize: 2, Image: "vllm/vllm-openai:v0.9.2"}},
					},
				}
			},
			errSub: "cannot be All when leaderOnly=true",
		},
		{
			name: "rollout with both maxSurge=0 and maxUnavailable=0 rejected",
			build: func() *v1.InferenceDeployment {
				return &v1.InferenceDeployment{
					ObjectMeta: metav1.ObjectMeta{Name: "zero-ro", Namespace: "default"},
					Spec: v1.InferenceDeploymentSpec{
						Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}},
						Availability: &v1.AvailabilitySpec{
							Rollout: &v1.RolloutSpec{MaxSurge: 0, MaxUnavailable: 0},
						},
					},
				}
			},
			errSub: "maxSurge > 0 or maxUnavailable > 0",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := ValidateInferenceDeployment(tc.build())
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", tc.errSub)
			}
		})
	}
}

func TestRevisionHashAndFallbackPlanHashSensitivity(t *testing.T) {
	base := func() *v1.InferenceDeployment {
		rep := int32(1)
		uid := int64(1000)
		return &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "hash-demo", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				SecurityContext: &v1.PodSecurityContextSpec{RunAsUser: &uid},
				Volumes: []v1.VolumeSpec{{
					Name:      "cfg",
					MountPath: "/etc-app",
					ConfigMap: &corev1.ConfigMapVolumeSource{
						LocalObjectReference: corev1.LocalObjectReference{Name: "cm-v1"},
					},
				}},
				Sidecars: []v1.SidecarSpec{{
					AuxContainerSpec: v1.AuxContainerSpec{
						Name:  "sc",
						Image: "ghcr.io/x/sc:v1",
						Env:   []corev1.EnvVar{{Name: "MODE", Value: "a"}},
					},
				}},
				Roles: []v1.RoleSpec{{
					Name:     "serving",
					Replicas: &rep,
					Image:    "vllm/vllm-openai:v0.9.2",
					Env: []corev1.EnvVar{{
						Name: "TOKEN",
						ValueFrom: &corev1.EnvVarSource{
							SecretKeyRef: &corev1.SecretKeySelector{
								LocalObjectReference: corev1.LocalObjectReference{Name: "sec-v1"},
								Key:                  "token",
							},
						},
					}},
					NodeSelector: map[string]string{"zone": "a"},
				}},
				Availability: &v1.AvailabilitySpec{
					PDB: &v1.PDBSpec{MinAvailable: "1"},
				},
			},
		}
	}

	origRev := RevisionHash(base())
	revMutations := []struct {
		name   string
		mutate func(*v1.InferenceDeployment)
	}{
		{"securityContext.runAsUser", func(s *v1.InferenceDeployment) { u := int64(2000); s.Spec.SecurityContext.RunAsUser = &u }},
		{"volumes.configMap.name", func(s *v1.InferenceDeployment) { s.Spec.Volumes[0].ConfigMap.Name = "cm-v2" }},
		{"sidecars.env", func(s *v1.InferenceDeployment) { s.Spec.Sidecars[0].Env[0].Value = "b" }},
		{"roles.env.secretKeyRef", func(s *v1.InferenceDeployment) { s.Spec.Roles[0].Env[0].ValueFrom.SecretKeyRef.Name = "sec-v2" }},
		{"roles.nodeSelector", func(s *v1.InferenceDeployment) { s.Spec.Roles[0].NodeSelector["zone"] = "b" }},
		{"roles.readinessProbe", func(s *v1.InferenceDeployment) {
			s.Spec.Roles[0].ReadinessProbe = &v1.ProbeSpec{TCPSocket: &v1.TCPSocketProbeSpec{Port: 8000}}
		}},
	}
	for _, m := range revMutations {
		cand := base()
		m.mutate(cand)
		if got := RevisionHash(cand); got == origRev {
			t.Errorf("RevisionHash did not change after mutating %s (%s)", m.name, got)
		}
	}

	// SDK Compile without external PlanFingerprint must update AnnotationSpecHash on non-template changes.
	in := baseCompileInput()
	p1, err := Compile(base(), in)
	if err != nil {
		t.Fatalf("Compile p1: %v", err)
	}
	scaled := base()
	rep3 := int32(3)
	scaled.Spec.Roles[0].Replicas = &rep3
	scaled.Spec.Availability.PDB.MinAvailable = "2"
	p2, err := Compile(scaled, in)
	if err != nil {
		t.Fatalf("Compile p2: %v", err)
	}
	if p1.Deployments[0].Annotations[v1.AnnotationSpecHash] == p2.Deployments[0].Annotations[v1.AnnotationSpecHash] {
		t.Error("expected Deployment AnnotationSpecHash to change when replicas changed")
	}
	if p1.PDBs[0].Annotations[v1.AnnotationSpecHash] == p2.PDBs[0].Annotations[v1.AnnotationSpecHash] {
		t.Error("expected PDB AnnotationSpecHash to change when PDB minAvailable changed")
	}
}

func TestGangMinResourcesAndCustomLabelPropagation(t *testing.T) {
	tr := true
	prio := int32(50)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gang-exact",
			Namespace: "default",
			Labels:    map[string]string{"tenant.example.io/team": "alpha"},
		},
		Spec: v1.InferenceDeploymentSpec{
			HeadlessService: true,
			Sidecars: []v1.SidecarSpec{{
				AuxContainerSpec: v1.AuxContainerSpec{
					Name:       "leader-proxy",
					Image:      "ghcr.io/llm-d/proxy:v1",
					LeaderOnly: true,
				},
				Ports: []v1.ContainerPortSpec{{Name: "admin", ContainerPort: 9099}},
			}},
			Roles: []v1.RoleSpec{
				{
					Name:      "prefill",
					Ingress:   &tr,
					GroupSize: 1,
					Image:     "vllm/vllm-openai:v0.9.2",
				},
				{
					Name:      "decode",
					Ingress:   &tr,
					GroupSize: 2,
					Image:     "vllm/vllm-openai:v0.9.2",
					Autoscaling: &v1.AutoscalingSpec{
						MaxReplicas: 4,
						Triggers:    []v1.KEDATriggerSpec{{Type: "cpu", Metadata: map[string]string{"value": "80"}}},
					},
				},
			},
			EPP:            &v1.EPPSpec{Enabled: &tr, Priority: &prio},
			GangScheduling: &v1.GangSchedulingSpec{Provider: "volcano"},
			Availability:   &v1.AvailabilitySpec{PDB: &v1.PDBSpec{MinAvailable: "1"}},
		},
	}

	in := baseCompileInput()
	in.RenderOptions.DefaultWorkerCPU = "4"
	in.RenderOptions.DefaultWorkerMemory = "16Gi"
	in.RenderOptions.PropagateLabelPrefixes = []string{"tenant.example.io/"}

	plan, err := Compile(svc, in)
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	// 3 pods total: prefill (4.5 CPU, 17Gi) + decode Leader (4.5 CPU, 17Gi) + decode Worker (4 CPU, 16Gi without leaderOnly sidecar)
	// Total CPU = 13 CPU, Total Memory = 50Gi!
	minRes, _, _ := unstructured.NestedStringMap(plan.PodGroup.Object, "spec", "minResources")
	gotCPU := resource.MustParse(minRes["cpu"])
	gotMem := resource.MustParse(minRes["memory"])
	if !gotCPU.Equal(resource.MustParse("13")) {
		t.Fatalf("PodGroup minResources[cpu] = %s, want 13", gotCPU.String())
	}
	if !gotMem.Equal(resource.MustParse("50Gi")) {
		t.Fatalf("PodGroup minResources[memory] = %s, want 50Gi", gotMem.String())
	}

	// Custom PropagateLabelPrefixes must reach PodGroup, InferencePool, InferenceObjective, ScaledObject, and PDB,
	// and DeepCopy on rendered Unstructured objects must never panic on non-JSON map types.
	for _, u := range []*unstructured.Unstructured{
		plan.PodGroup, plan.InferencePool, plan.InferenceObjective, plan.ScaledObjects[0],
	} {
		cp := u.DeepCopy()
		if cp.GetLabels()["tenant.example.io/team"] != "alpha" {
			t.Errorf("%s missing propagated label tenant.example.io/team=alpha: %v", u.GetKind(), cp.GetLabels())
		}
	}
	if plan.PDBs[0].Labels["tenant.example.io/team"] != "alpha" {
		t.Errorf("PDB missing propagated label: %v", plan.PDBs[0].Labels)
	}

	// Sidecar port 9099 must be included on internal role Service and headless workers Service.
	foundOnDecodeSvc, foundOnWorkersSvc := false, false
	for _, s := range plan.Services {
		switch s.Name {
		case "gang-exact-decode":
			for _, sp := range s.Spec.Ports {
				if sp.Port == 9099 {
					foundOnDecodeSvc = true
				}
			}
		case "gang-exact-workers":
			for _, sp := range s.Spec.Ports {
				if sp.Port == 9099 {
					foundOnWorkersSvc = true
				}
			}
		}
	}
	if !foundOnDecodeSvc || !foundOnWorkersSvc {
		t.Fatalf("sidecar port 9099 missing: decodeSvc=%v workersSvc=%v", foundOnDecodeSvc, foundOnWorkersSvc)
	}
}

func TestDeploymentProgressDeadlineSeconds(t *testing.T) {
	httpProbe := func(initialDelay, period, timeout, failureThreshold int32) *v1.ProbeSpec {
		return &v1.ProbeSpec{
			HTTPGet:             &v1.HTTPGetProbeSpec{Path: "/health", Port: 8000},
			InitialDelaySeconds: initialDelay,
			PeriodSeconds:       period,
			TimeoutSeconds:      timeout,
			FailureThreshold:    failureThreshold,
		}
	}

	cases := []struct {
		name     string
		startup  *v1.ProbeSpec
		sidecars []v1.SidecarSpec
		want     *int32
	}{
		{
			name: "no startupProbe preserves K8s 600s default",
			want: nil,
		},
		{
			name:    "default startupProbe timing (30s) preserves K8s 600s default",
			startup: httpProbe(0, 0, 0, 0),
			want:    nil,
		},
		{
			name:    "short startupProbe at 480s boundary (480+120=600) preserves nil",
			startup: httpProbe(0, 10, 0, 48),
			want:    nil,
		},
		{
			name:    "startupProbe just above boundary (490+120=610) sets progressDeadlineSeconds",
			startup: httpProbe(0, 10, 0, 49),
			want:    new(int32(610)),
		},
		{
			name:    "122B cold-start startupProbe (30+240*10=2430 -> 2550)",
			startup: httpProbe(30, 10, 0, 240),
			want:    new(int32(2550)),
		},
		{
			name:    "default periodSeconds (10s) applied when omitted (100*10=1000 -> 1120)",
			startup: httpProbe(0, 0, 0, 100),
			want:    new(int32(1120)),
		},
		{
			name:    "timeoutSeconds exceeding periodSeconds uses max(period, timeout) (60*15=900 -> 1020)",
			startup: httpProbe(0, 5, 15, 60),
			want:    new(int32(1020)),
		},
		{
			name: "sidecar readyCheck with long startupProbe (10+90*10=910 -> 1030)",
			sidecars: []v1.SidecarSpec{{
				AuxContainerSpec: v1.AuxContainerSpec{
					Name:  "weight-loader",
					Image: "ghcr.io/example/loader:v1",
				},
				ReadyCheck: httpProbe(10, 10, 0, 90),
			}},
			want: new(int32(1030)),
		},
		{
			name:    "sequential sidecar readyCheck (300s) plus engine startupProbe (300s) -> 720",
			startup: httpProbe(0, 10, 0, 30),
			sidecars: []v1.SidecarSpec{{
				AuxContainerSpec: v1.AuxContainerSpec{
					Name:  "proxy",
					Image: "ghcr.io/example/proxy:v1",
				},
				ReadyCheck: httpProbe(0, 10, 0, 30),
			}},
			want: new(int32(720)),
		},
		{
			name:    "extreme startupProbe capped at 86400s",
			startup: httpProbe(600, 300, 0, 360),
			want:    new(int32(86400)),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := &v1.InferenceDeployment{
				ObjectMeta: metav1.ObjectMeta{Name: "qwen-122b", Namespace: "ai-ns"},
				Spec: v1.InferenceDeploymentSpec{
					Sidecars: tc.sidecars,
					Roles: []v1.RoleSpec{{
						Name:         "serving",
						Image:        "vllm/vllm-openai:v0.9.2",
						StartupProbe: tc.startup,
						ReadinessProbe: &v1.ProbeSpec{
							HTTPGet:       &v1.HTTPGetProbeSpec{Path: "/health", Port: 8000},
							PeriodSeconds: 5,
						},
					}},
				},
			}
			if err := ValidateInferenceDeployment(svc); err != nil {
				t.Fatalf("ValidateInferenceDeployment: %v", err)
			}
			plan, err := Compile(svc, baseCompileInput())
			if err != nil {
				t.Fatalf("Compile: %v", err)
			}
			if len(plan.Deployments) != 1 {
				t.Fatalf("Deployments len = %d, want 1", len(plan.Deployments))
			}
			got := plan.Deployments[0].Spec.ProgressDeadlineSeconds
			if tc.want == nil {
				if got != nil {
					t.Fatalf("ProgressDeadlineSeconds = %d, want nil", *got)
				}
				return
			}
			if got == nil || *got != *tc.want {
				var gotVal int32
				if got != nil {
					gotVal = *got
				}
				t.Fatalf("ProgressDeadlineSeconds = %v (val %d), want %d", got, gotVal, *tc.want)
			}
		})
	}

	t.Run("role-scoped sidecar readyCheck only affects matching role Deployment", func(t *testing.T) {
		tr := true
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "pd-deadline", Namespace: "ai-ns"},
			Spec: v1.InferenceDeploymentSpec{
				Sidecars: []v1.SidecarSpec{{
					AuxContainerSpec: v1.AuxContainerSpec{
						Name:  "decode-init-proxy",
						Image: "ghcr.io/example/proxy:v1",
						Roles: []string{"decode"},
					},
					ReadyCheck: httpProbe(10, 10, 0, 90),
				}},
				Roles: []v1.RoleSpec{
					{
						Name:    "prefill",
						Ingress: &tr,
						Image:   "vllm/vllm-openai:v0.9.2",
					},
					{
						Name:    "decode",
						Ingress: &tr,
						Image:   "vllm/vllm-openai:v0.9.2",
					},
				},
			},
		}
		if err := ValidateInferenceDeployment(svc); err != nil {
			t.Fatalf("ValidateInferenceDeployment: %v", err)
		}
		plan, err := Compile(svc, baseCompileInput())
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		if len(plan.Deployments) != 2 {
			t.Fatalf("Deployments len = %d, want 2", len(plan.Deployments))
		}
		deadlines := map[string]*int32{}
		for _, dep := range plan.Deployments {
			deadlines[dep.Name] = dep.Spec.ProgressDeadlineSeconds
		}
		if deadlines["pd-deadline-prefill"] != nil {
			t.Fatalf("prefill ProgressDeadlineSeconds = %d, want nil", *deadlines["pd-deadline-prefill"])
		}
		if got := deadlines["pd-deadline-decode"]; got == nil || *got != 1030 {
			t.Fatalf("decode ProgressDeadlineSeconds = %v, want 1030", got)
		}
	})
}

func TestValidationEdgeCasesPortDisambiguationAndLifecycleOverflow(t *testing.T) {
	t.Run("startupProbe, livenessProbe, and readyCheck require successThreshold <= 1", func(t *testing.T) {
		probe2 := &v1.ProbeSpec{
			HTTPGet:          &v1.HTTPGetProbeSpec{Path: "/health", Port: 8000},
			SuccessThreshold: 2,
		}
		for _, tc := range []struct {
			name    string
			mutate  func(*v1.InferenceDeployment)
			wantErr bool
		}{
			{
				name:    "startupProbe successThreshold=2 rejected",
				mutate:  func(s *v1.InferenceDeployment) { s.Spec.Roles[0].StartupProbe = probe2 },
				wantErr: true,
			},
			{
				name:    "livenessProbe successThreshold=2 rejected",
				mutate:  func(s *v1.InferenceDeployment) { s.Spec.Roles[0].LivenessProbe = probe2 },
				wantErr: true,
			},
			{
				name: "sidecar readyCheck successThreshold=2 rejected",
				mutate: func(s *v1.InferenceDeployment) {
					s.Spec.Sidecars = []v1.SidecarSpec{{
						AuxContainerSpec: v1.AuxContainerSpec{Name: "proxy", Image: "ghcr.io/example/proxy:v1"},
						ReadyCheck:       probe2,
					}}
				},
				wantErr: true,
			},
			{
				name:    "readinessProbe successThreshold=2 allowed",
				mutate:  func(s *v1.InferenceDeployment) { s.Spec.Roles[0].ReadinessProbe = probe2 },
				wantErr: false,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				svc := validBaseDeployment()
				tc.mutate(svc)
				err := ValidateInferenceDeployment(svc)
				if tc.wantErr && (err == nil || !strings.Contains(err.Error(), "successThreshold must be 1")) {
					t.Fatalf("err = %v, want successThreshold error", err)
				}
				if !tc.wantErr && err != nil {
					t.Fatalf("unexpected err: %v", err)
				}
			})
		}
	})

	t.Run("rejects whitespace-only script and invalid appProtocol", func(t *testing.T) {
		svc := validBaseDeployment()
		svc.Spec.Roles[0].Script = "   "
		svc.Spec.Roles[0].Command = []string{"vllm", "serve"}
		if err := ValidateInferenceDeployment(svc); err == nil || !strings.Contains(err.Error(), "whitespace-only") {
			t.Fatalf("err = %v, want whitespace-only script error", err)
		}

		svc2 := validBaseDeployment()
		svc2.Spec.Roles[0].Ports = []v1.ContainerPortSpec{{
			Name:          "metrics",
			ContainerPort: 9090,
			AppProtocol:   "http://evil",
		}}
		if err := ValidateInferenceDeployment(svc2); err == nil || !strings.Contains(err.Error(), "appProtocol") {
			t.Fatalf("err = %v, want appProtocol error", err)
		}
	})

	t.Run("disambiguates colliding ServicePort names without dropping ports", func(t *testing.T) {
		tr := true
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "port-collide", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				ServingPorts:    []v1.PortNumber{8000},
				HeadlessService: true,
				Roles: []v1.RoleSpec{
					{
						Name:    "prefill",
						Ingress: &tr,
						Image:   "vllm/vllm-openai:v0.9.2",
						Ports: []v1.ContainerPortSpec{
							{Name: "http", ContainerPort: 9090},
							{Name: "metrics", ContainerPort: 9101},
						},
					},
					{
						Name:    "decode",
						Ingress: &tr,
						Image:   "vllm/vllm-openai:v0.9.2",
						Ports: []v1.ContainerPortSpec{
							{Name: "metrics", ContainerPort: 9102},
						},
					},
				},
			},
		}
		plan, err := Compile(svc, baseCompileInput())
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		var workersPorts []int32
		var prefillPorts []int32
		for _, s := range plan.Services {
			switch s.Name {
			case "port-collide-workers":
				for _, p := range s.Spec.Ports {
					workersPorts = append(workersPorts, p.Port)
				}
			case "port-collide-prefill":
				for _, p := range s.Spec.Ports {
					prefillPorts = append(prefillPorts, p.Port)
				}
			}
		}
		for _, want := range []int32{8000, 9090, 9101, 9102} {
			if !slices.Contains(workersPorts, want) {
				t.Fatalf("workers headless service missing port %d; got %v", want, workersPorts)
			}
		}
		for _, want := range []int32{8000, 9090, 9101} {
			if !slices.Contains(prefillPorts, want) {
				t.Fatalf("prefill internal service missing port %d; got %v", want, prefillPorts)
			}
		}
	})

	t.Run("EvaluateLifecycle handles negative clock skew with MaxInt64 TTL without overflow", func(t *testing.T) {
		now := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
		futureReady := metav1.NewTime(now.Add(5 * time.Second))
		hugeTTL := int64(math.MaxInt64)
		svc := &v1.InferenceDeployment{
			Spec:   v1.InferenceDeploymentSpec{TTLSecondsAfterReady: &hugeTTL},
			Status: v1.InferenceDeploymentStatus{ReadySince: &futureReady},
		}
		ev := EvaluateLifecycle(svc, now)
		if ev.ShouldStop {
			t.Fatalf("expected ShouldStop=false, got true")
		}
		if ev.RequeueAfter <= time.Hour {
			t.Fatalf("expected large bounded RequeueAfter without overflow, got %v", ev.RequeueAfter)
		}
	})
}

func TestCompileExposeAuthContractAndZeroPodRollout(t *testing.T) {
	baseSvc := func() *v1.InferenceDeployment {
		return &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "team-a-llm", Namespace: "team-a"},
			Spec: v1.InferenceDeploymentSpec{
				Roles: []v1.RoleSpec{{
					Name:  "serving",
					Image: "vllm/vllm-openai:v0.9.2",
				}},
				Expose: &v1.ExposeSpec{
					Hostnames:  []string{"llm.team-a.example.com"},
					ModelNames: []string{"team-a/demo-llm"},
					Match:      &v1.RouteMatchSpec{PathPrefix: "/v1", ModelHeaderName: "-"},
					RouteAnnotations: map[string]string{
						"example.com/custom": "keep-me",
					},
				},
			},
		}
	}

	// 1. Bearer mode defaults strip-authorization=true and preserves custom routeAnnotations.
	bearerSvc := baseSvc()
	bearerSvc.Spec.Expose.Auth = &v1.ExposeAuthSpec{
		Mode:      v1.ExposeAuthModeBearer,
		SecretRef: corev1.LocalObjectReference{Name: "team-a-llm-auth"},
	}
	if err := ValidateInferenceDeployment(bearerSvc); err != nil {
		t.Fatalf("ValidateInferenceDeployment(Bearer): %v", err)
	}
	in := baseCompileInput()
	in.PlanFingerprint = ""
	planWithoutAuth, err := Compile(baseSvc(), in)
	if err != nil {
		t.Fatalf("Compile(no auth): %v", err)
	}
	planBearer, err := Compile(bearerSvc, in)
	if err != nil {
		t.Fatalf("Compile(Bearer): %v", err)
	}
	if planBearer.HTTPRoute == nil {
		t.Fatal("expected HTTPRoute")
	}
	ann := planBearer.HTTPRoute.GetAnnotations()
	if ann[v1.AnnotationAuthMode] != "bearer" ||
		ann[v1.AnnotationAuthSecret] != "team-a-llm-auth" ||
		ann[v1.AnnotationAuthStripAuthorization] != "true" ||
		ann["example.com/custom"] != "keep-me" {
		t.Fatalf("unexpected Bearer HTTPRoute annotations: %v", ann)
	}

	// RevisionHash must remain identical so enabling/rotating auth never restarts GPU Pods,
	// while standalone Compile AnnotationSpecHash updates.
	if RevisionHash(baseSvc()) != RevisionHash(bearerSvc) {
		t.Fatalf("RevisionHash changed when toggling spec.expose.auth: %s vs %s", RevisionHash(baseSvc()), RevisionHash(bearerSvc))
	}
	if planWithoutAuth.Deployments[0].Annotations[v1.AnnotationSpecHash] == planBearer.Deployments[0].Annotations[v1.AnnotationSpecHash] {
		t.Fatal("expected standalone Compile fallback plan hash to change when spec.expose.auth changed")
	}

	// 2. Basic mode defaults strip-authorization=false, and explicit stripAuthorization=true overrides it.
	basicSvc := baseSvc()
	basicSvc.Spec.Expose.Auth = &v1.ExposeAuthSpec{
		Mode:      v1.ExposeAuthModeBasic,
		SecretRef: corev1.LocalObjectReference{Name: "team-a-basic"},
	}
	planBasic, err := Compile(basicSvc, baseCompileInput())
	if err != nil {
		t.Fatalf("Compile(Basic): %v", err)
	}
	if got := planBasic.HTTPRoute.GetAnnotations()[v1.AnnotationAuthStripAuthorization]; got != "false" {
		t.Fatalf("Basic default strip-authorization = %q, want false", got)
	}
	tr := true
	basicSvc.Spec.Expose.Auth.StripAuthorization = &tr
	planBasicStrip, err := Compile(basicSvc, baseCompileInput())
	if err != nil {
		t.Fatalf("Compile(Basic strip=true): %v", err)
	}
	if got := planBasicStrip.HTTPRoute.GetAnnotations()[v1.AnnotationAuthStripAuthorization]; got != "true" {
		t.Fatalf("Basic explicit strip-authorization = %q, want true", got)
	}

	// 3. ExposeAuthSecretName covers both structured auth and manual routeAnnotations.
	if got := ExposeAuthSecretName(bearerSvc); got != "team-a-llm-auth" {
		t.Fatalf("ExposeAuthSecretName(structured) = %q, want team-a-llm-auth", got)
	}
	manualSvc := baseSvc()
	manualSvc.Spec.Expose.RouteAnnotations[v1.AnnotationAuthSecret] = "manual-sec"
	if got := ExposeAuthSecretName(manualSvc); got != "manual-sec" {
		t.Fatalf("ExposeAuthSecretName(manual) = %q, want manual-sec", got)
	}

	// 4. Validation rejects conflicting routeAnnotations, invalid mode, and empty/invalid secretRef.
	conflictSvc := baseSvc()
	conflictSvc.Spec.Expose.Auth = &v1.ExposeAuthSpec{
		Mode:      v1.ExposeAuthModeBearer,
		SecretRef: corev1.LocalObjectReference{Name: "team-a-llm-auth"},
	}
	conflictSvc.Spec.Expose.RouteAnnotations[v1.AnnotationAuthMode] = "basic"
	if err := ValidateInferenceDeployment(conflictSvc); err == nil {
		t.Fatal("expected error when routeAnnotations overrides auth.scclabs.dev/mode")
	}

	badModeSvc := baseSvc()
	badModeSvc.Spec.Expose.Auth = &v1.ExposeAuthSpec{
		Mode:      "Digest",
		SecretRef: corev1.LocalObjectReference{Name: "team-a-llm-auth"},
	}
	if err := ValidateInferenceDeployment(badModeSvc); err == nil {
		t.Fatal("expected error for unsupported auth.mode")
	}

	emptySecSvc := baseSvc()
	emptySecSvc.Spec.Expose.Auth = &v1.ExposeAuthSpec{
		Mode:      v1.ExposeAuthModeBearer,
		SecretRef: corev1.LocalObjectReference{Name: "   "},
	}
	if err := ValidateInferenceDeployment(emptySecSvc); err == nil {
		t.Fatal("expected error for empty auth.secretRef.name")
	}
}

func TestDeepReviewValidationAndCompilationRegressions(t *testing.T) {
	tr := true

	t.Run("rejects LWS headless Service collisions", func(t *testing.T) {
		singleLWS := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				Roles: []v1.RoleSpec{{
					Name:      "serving",
					GroupSize: 2,
					Image:     "vllm/vllm-openai:v0.9.2",
					Ports:     []v1.ContainerPortSpec{{Name: "lws", ContainerPort: 9090, Expose: true}},
				}},
			},
		}
		if err := ValidateInferenceDeployment(singleLWS); err == nil || !strings.Contains(err.Error(), "collides") {
			t.Fatalf("expected LWS headless Service collision error, got: %v", err)
		}

		multiRoleLWS := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				Roles: []v1.RoleSpec{
					{Name: "decode", Ingress: &tr, GroupSize: 2, Image: "vllm/vllm-openai:v0.9.2"},
					{Name: "decode-lws", GroupSize: 1, Image: "vllm/vllm-openai:v0.9.2"},
				},
			},
		}
		if err := ValidateInferenceDeployment(multiRoleLWS); err == nil || !strings.Contains(err.Error(), "collides") {
			t.Fatalf("expected multi-role LWS headless Service collision error, got: %v", err)
		}
	})

	t.Run("rejects duplicate container port names across role and sidecar and disambiguates serving port", func(t *testing.T) {
		dupName := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "port-dup", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				Sidecars: []v1.SidecarSpec{{
					AuxContainerSpec: v1.AuxContainerSpec{Name: "proxy", Image: "ghcr.io/example/proxy:v1"},
					Ports:            []v1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9091}},
				}},
				Roles: []v1.RoleSpec{{
					Name:  "serving",
					Image: "vllm/vllm-openai:v0.9.2",
					Ports: []v1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9090}},
				}},
			},
		}
		if err := ValidateInferenceDeployment(dupName); err == nil || !strings.Contains(err.Error(), `name "metrics"`) {
			t.Fatalf("expected duplicate Pod port name rejection, got: %v", err)
		}

		// Sidecar declaring port name "http" on 8090 must disambiguate engine's auto-added serving port 8000.
		sidecarHTTP := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "sc-http", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				ServingPorts: []v1.PortNumber{8000},
				Sidecars: []v1.SidecarSpec{{
					AuxContainerSpec: v1.AuxContainerSpec{Name: "proxy", Image: "ghcr.io/example/proxy:v1"},
					Ports:            []v1.ContainerPortSpec{{Name: "http", ContainerPort: 8090}},
				}},
				Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}},
			},
		}
		if err := ValidateInferenceDeployment(sidecarHTTP); err != nil {
			t.Fatalf("ValidateInferenceDeployment failed: %v", err)
		}
		plan, err := Compile(sidecarHTTP, baseCompileInput())
		if err != nil {
			t.Fatalf("Compile failed: %v", err)
		}
		enginePorts := plan.Deployments[0].Spec.Template.Spec.Containers[0].Ports
		if len(enginePorts) != 1 || enginePorts[0].ContainerPort != 8000 || enginePorts[0].Name == "http" {
			t.Fatalf("expected engine serving port 8000 to disambiguate away from sidecar 'http', got: %+v", enginePorts)
		}
	})

	t.Run("synchronizes inline CSI volume readOnly symmetrically", func(t *testing.T) {
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "csi-ro", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				Volumes: []v1.VolumeSpec{
					{
						Name:      "csi-a",
						MountPath: "/mnt/a",
						ReadOnly:  true,
						CSI:       &corev1.CSIVolumeSource{Driver: "juicefs.csi.io"},
					},
					{
						Name:      "csi-b",
						MountPath: "/mnt/b",
						CSI:       &corev1.CSIVolumeSource{Driver: "juicefs.csi.io", ReadOnly: &tr},
					},
				},
				Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}},
			},
		}
		plan, err := Compile(svc, baseCompileInput())
		if err != nil {
			t.Fatalf("Compile: %v", err)
		}
		podSpec := plan.Deployments[0].Spec.Template.Spec
		volByName := map[string]corev1.Volume{}
		for _, v := range podSpec.Volumes {
			volByName[v.Name] = v
		}
		mountByName := map[string]corev1.VolumeMount{}
		for _, m := range podSpec.Containers[0].VolumeMounts {
			mountByName[m.Name] = m
		}
		for _, n := range []string{"csi-a", "csi-b"} {
			if volByName[n].CSI == nil || volByName[n].CSI.ReadOnly == nil || !*volByName[n].CSI.ReadOnly {
				t.Fatalf("volume %s expected CSI.ReadOnly=true, got %+v", n, volByName[n].CSI)
			}
			if !mountByName[n].ReadOnly {
				t.Fatalf("volume %s expected VolumeMount.ReadOnly=true, got %+v", n, mountByName[n])
			}
		}
	})

	t.Run("rejects leading/trailing whitespace and empty ref names", func(t *testing.T) {
		badCases := []struct {
			name   string
			mutate func(*v1.InferenceDeployment)
		}{
			{"role name whitespace", func(s *v1.InferenceDeployment) { s.Spec.Roles[0].Name = " serving " }},
			{"port name whitespace", func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Ports = []v1.ContainerPortSpec{{Name: " m ", ContainerPort: 9090}}
			}},
			{"volume name whitespace", func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{Name: " data ", MountPath: "/data", EmptyDir: &corev1.EmptyDirVolumeSource{}}}
			}},
			{"envFrom empty configMapRef", func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].EnvFrom = []corev1.EnvFromSource{{ConfigMapRef: &corev1.ConfigMapEnvSource{}}}
			}},
			{"epp empty configMapRef", func(s *v1.InferenceDeployment) {
				s.Spec.EPP = &v1.EPPSpec{ConfigMapRef: &corev1.LocalObjectReference{Name: ""}}
			}},
			{"keda empty authenticationRef", func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{
					MaxReplicas: 2,
					Triggers: []v1.KEDATriggerSpec{{
						Type:              "cpu",
						Metadata:          map[string]string{"value": "80"},
						AuthenticationRef: &corev1.LocalObjectReference{Name: " "},
					}},
				}
			}},
			{"gang queue whitespace", func(s *v1.InferenceDeployment) {
				s.Spec.GangScheduling = &v1.GangSchedulingSpec{Provider: "volcano", Queue: "bad queue"}
			}},
		}
		for _, tc := range badCases {
			t.Run(tc.name, func(t *testing.T) {
				svc := &v1.InferenceDeployment{
					ObjectMeta: metav1.ObjectMeta{Name: "edge", Namespace: "default"},
					Spec:       v1.InferenceDeploymentSpec{Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}}},
				}
				tc.mutate(svc)
				if err := ValidateInferenceDeployment(svc); err == nil {
					t.Fatalf("expected validation error for %s, got nil", tc.name)
				}
			})
		}
	})
}

func TestCompileEPPServiceAccountNameRenderingAndFingerprint(t *testing.T) {
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen3-epp-sa", Namespace: "tenant-a"},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: "vllm/vllm-openai:v0.9.2",
			}},
		},
	}

	// 1. Default behavior (EPPServiceAccountName == ""): renders SA/Role/RoleBinding/Deployment/Service.
	defaultIn := baseCompileInput()
	defaultPlan, err := Compile(svc, defaultIn)
	if err != nil {
		t.Fatalf("Compile(default): %v", err)
	}
	if defaultPlan.PruneEPPRBAC || defaultPlan.PruneEPP {
		t.Fatalf("default plan prune flags = (PruneEPP=%v, PruneEPPRBAC=%v), want (false, false)",
			defaultPlan.PruneEPP, defaultPlan.PruneEPPRBAC)
	}
	var (
		defaultSA          *corev1.ServiceAccount
		defaultRole        *rbacv1.Role
		defaultRoleBinding *rbacv1.RoleBinding
		defaultEPPDep      *appsv1.Deployment
		defaultEPPSvc      *corev1.Service
	)
	for _, obj := range defaultPlan.EPPObjects {
		switch o := obj.(type) {
		case *corev1.ServiceAccount:
			defaultSA = o
		case *rbacv1.Role:
			defaultRole = o
		case *rbacv1.RoleBinding:
			defaultRoleBinding = o
		case *appsv1.Deployment:
			defaultEPPDep = o
		case *corev1.Service:
			defaultEPPSvc = o
		}
	}
	if defaultSA == nil || defaultRole == nil || defaultRoleBinding == nil || defaultEPPDep == nil || defaultEPPSvc == nil {
		t.Fatalf("default EPPObjects missing expected resources: got %d items", len(defaultPlan.EPPObjects))
	}
	if want := EPPName(svc.Name); defaultEPPDep.Spec.Template.Spec.ServiceAccountName != want {
		t.Fatalf("default EPP ServiceAccountName = %q, want %q",
			defaultEPPDep.Spec.Template.Spec.ServiceAccountName, want)
	}

	// 2. External SA (EPPServiceAccountName == "custom-epp-viewer"):
	//    skips SA/Role/RoleBinding, assigns external SA to EPP Deployment, requests RBAC prune, and updates spec-hash.
	extIn := baseCompileInput()
	extIn.RenderOptions.EPPServiceAccountName = "custom-epp-viewer"
	extPlan, err := Compile(svc, extIn)
	if err != nil {
		t.Fatalf("Compile(external SA): %v", err)
	}
	if extPlan.PruneEPP || !extPlan.PruneEPPRBAC {
		t.Fatalf("external SA plan prune flags = (PruneEPP=%v, PruneEPPRBAC=%v), want (false, true)",
			extPlan.PruneEPP, extPlan.PruneEPPRBAC)
	}
	if len(extPlan.EPPObjects) != 2 {
		t.Fatalf("external SA EPPObjects len = %d, want 2 (Deployment + Service only)", len(extPlan.EPPObjects))
	}
	var extEPPDep *appsv1.Deployment
	var extEPPSvc *corev1.Service
	for _, obj := range extPlan.EPPObjects {
		switch o := obj.(type) {
		case *corev1.ServiceAccount, *rbacv1.Role, *rbacv1.RoleBinding:
			t.Fatalf("unexpected RBAC/ServiceAccount object rendered when EPPServiceAccountName is set: %T", o)
		case *appsv1.Deployment:
			extEPPDep = o
		case *corev1.Service:
			extEPPSvc = o
		}
	}
	if extEPPDep == nil || extEPPSvc == nil {
		t.Fatalf("expected EPP Deployment and Service in external SA plan, got dep=%v svc=%v", extEPPDep, extEPPSvc)
	}
	if got := extEPPDep.Spec.Template.Spec.ServiceAccountName; got != "custom-epp-viewer" {
		t.Fatalf("external EPP ServiceAccountName = %q, want custom-epp-viewer", got)
	}
	if extPlan.InferencePool == nil {
		t.Fatal("expected InferencePool to remain rendered when using external EPP ServiceAccount")
	}
	if _, keep := extPlan.KeepDeployments[EPPName(svc.Name)]; !keep {
		t.Fatal("expected EPP Deployment in KeepDeployments")
	}
	if _, keep := extPlan.KeepServices[EPPName(svc.Name)]; !keep {
		t.Fatal("expected EPP Service in KeepServices")
	}

	// 3. Fallback plan hash / AnnotationSpecHash must change when EPPServiceAccountName changes.
	defaultHash := defaultEPPDep.Annotations[v1.AnnotationSpecHash]
	extHash := extEPPDep.Annotations[v1.AnnotationSpecHash]
	if defaultHash == "" || extHash == "" || defaultHash == extHash {
		t.Fatalf("expected EPP Deployment AnnotationSpecHash to change: default=%q ext=%q", defaultHash, extHash)
	}

	otherIn := baseCompileInput()
	otherIn.RenderOptions.EPPServiceAccountName = "other-epp-viewer"
	otherPlan, err := Compile(svc, otherIn)
	if err != nil {
		t.Fatalf("Compile(other external SA): %v", err)
	}
	var otherEPPDep *appsv1.Deployment
	for _, obj := range otherPlan.EPPObjects {
		if d, ok := obj.(*appsv1.Deployment); ok {
			otherEPPDep = d
		}
	}
	if otherEPPDep == nil || otherEPPDep.Annotations[v1.AnnotationSpecHash] == extHash {
		t.Fatalf("expected AnnotationSpecHash to change between different EPPServiceAccountName values: %q vs %q",
			extHash, otherEPPDep.Annotations[v1.AnnotationSpecHash])
	}
}
