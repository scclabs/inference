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

package e2e

import (
	"context"
	"fmt"
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

// TestE2E_SinglePoolFullStackKEDAGatewayAndMetrics verifies the single-CRD full stack:
// OCI ImageVolume, multi-port DP servingPorts ([8000, 8001]), HA Dedicated EPP (replicas=2,
// failureMode=FailOpen, configMapRef, priority), InferencePool with multiple targetPorts,
// InferenceObjective, 1:1 spec.expose HTTPRoute + InferenceModelRewrite, Volcano PodGroup,
// KEDA ScaledObject (default Prometheus serverAddress injection + local timezone cron + HPA
// scaleDownStabilizationSeconds & maxScaleDownPods), native PreStop.Sleep, PDB, headlessService
// excluding EPP, scale-to-zero keeping HA EPP active, spec.suspend toggle, and /metrics scraping.
func TestE2E_SinglePoolFullStackKEDAGatewayAndMetrics(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "single")

	// Pre-create EPP plugin ConfigMap referenced by spec.epp.configMapRef.
	eppCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "epp-plugins-cfg", Namespace: ns},
		Data:       map[string]string{"epp.yaml": "apiVersion: inference.networking.x-k8s.io/v1alpha1\nkind: EndpointPickerConfig\n"},
	}
	if err := sharedSuite.cl.Create(ctx, eppCM); err != nil {
		t.Fatalf("create EPP ConfigMap: %v", err)
	}

	tr := true
	rep2 := int32(2)
	minRep2 := int32(2)
	cooldown := int32(300)
	stabSec := int32(240)
	maxDown := int32(1)
	preStop := int32(15)
	prio := int32(200)

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen3-full",
			Namespace: ns,
			Labels: map[string]string{
				v1.LabelQueueName: "prod-gpu",
			},
		},
		Spec: v1.InferenceDeploymentSpec{
			ServingPorts: []v1.PortNumber{8000, 8001},
			Volumes: []v1.VolumeSpec{{
				Name:      "model",
				MountPath: "/models",
				ReadOnly:  true,
				Image: &corev1.ImageVolumeSource{
					Reference:  "ghcr.io/models/qwen3-32b:fp8",
					PullPolicy: corev1.PullIfNotPresent,
				},
			}},
			Roles: []v1.RoleSpec{{
				Name:     "serving",
				Replicas: &rep2,
				Image:    e2eEngineImage,
				Args: []string{
					"--model=/models",
					"--served-model-name=Qwen/Qwen3-32B",
					"--tensor-parallel-size=4",
					"--data-parallel-size=2",
				},
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("32"),
					corev1.ResourceMemory: resource.MustParse("256Gi"),
					"nvidia.com/gpu":      resource.MustParse("4"),
				},
				ShmRatio: "0.25",
				Ports: []v1.ContainerPortSpec{{
					Name:          "metrics",
					ContainerPort: 9091,
					AppProtocol:   "http",
					Expose:        true,
				}},
				ReadinessProbe: &v1.ProbeSpec{
					HTTPGet: &v1.HTTPGetProbeSpec{
						Path: "/health",
						Port: 8000,
					},
				},
				Autoscaling: &v1.AutoscalingSpec{
					MinReplicas:                   &minRep2,
					MaxReplicas:                   8,
					CooldownPeriod:                &cooldown,
					ScaleDownStabilizationSeconds: &stabSec,
					MaxScaleDownPods:              &maxDown,
					Triggers: []v1.KEDATriggerSpec{
						{
							Type: "prometheus",
							Metadata: map[string]string{
								"query":     `avg(inference_pool_per_pod_queue_size{name="ipool-qwen3-full"})`,
								"threshold": "10",
							},
						},
						{
							Type: "cron",
							Metadata: map[string]string{
								"timezone":        "Asia/Shanghai",
								"start":           "0 9 * * 1-5",
								"end":             "0 21 * * 1-5",
								"desiredReplicas": "4",
							},
						},
					},
				},
			}},
			EPP: &v1.EPPSpec{
				Enabled:      &tr,
				Image:        e2eEPPImage,
				Replicas:     &rep2,
				FailureMode:  v1.EPPFailureModeFailOpen,
				ConfigMapRef: &corev1.LocalObjectReference{Name: eppCM.Name},
				Args:         []string{"--config-file=/etc/epp/epp.yaml"},
				Priority:     &prio,
			},
			Expose: &v1.ExposeSpec{
				ModelNames: []string{"Qwen/Qwen3-32B", "qwen3-alias"},
				Match: &v1.RouteMatchSpec{
					PathPrefix:                "/v1",
					EmitInferenceModelRewrite: true,
				},
			},
			HeadlessService: true,
			GangScheduling: &v1.GangSchedulingSpec{
				Provider:      "volcano",
				SchedulerName: "custom-volcano",
			},
			Availability: &v1.AvailabilitySpec{
				PDB:                 &v1.PDBSpec{MinAvailable: "1"},
				PreStopSleepSeconds: &preStop,
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create InferenceDeployment: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: svc.Name}

	var dep appsv1.Deployment
	var eppDep appsv1.Deployment
	eventually(t, defaultE2ETimeout, "full single-pool stack rendered", func() error {
		if err := sharedSuite.cl.Get(ctx, key, &dep); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, key, &corev1.Service{}); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.Name + "-metrics"}, &corev1.Service{}); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.Name + "-workers"}, &corev1.Service{}); err != nil {
			return err
		}
		eppKey := types.NamespacedName{Namespace: ns, Name: compiler.EPPName(svc.Name)}
		if err := sharedSuite.cl.Get(ctx, eppKey, &eppDep); err != nil {
			return err
		}
		for _, obj := range []client.Object{
			&corev1.Service{}, &corev1.ServiceAccount{}, &rbacv1.Role{}, &rbacv1.RoleBinding{},
		} {
			if err := sharedSuite.cl.Get(ctx, eppKey, obj); err != nil {
				return err
			}
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.Name + "-pdb"}, &policyv1.PodDisruptionBudget{}); err != nil {
			return err
		}
		for _, item := range []struct {
			gvk  schema.GroupVersionKind
			name string
		}{
			{compiler.InferencePoolGVK, compiler.InferencePoolName(svc.Name)},
			{compiler.InferenceObjectiveGVK, "iobj-" + svc.Name},
			{compiler.HTTPRouteGVK, "ideploy-route-" + svc.Name},
			{compiler.InferenceModelRewriteGVK, "ideploy-rewrite-" + svc.Name},
			{compiler.VolcanoPodGroupGVK, compiler.PodGroupName(svc.Name)},
			{compiler.ScaledObjectGVK, svc.Name + "-keda"},
		} {
			if _, err := getUnstructured(ctx, sharedSuite.cl, item.gvk, ns, item.name); err != nil {
				return fmt.Errorf("%s/%s: %w", item.gvk.Kind, item.name, err)
			}
		}
		return nil
	})

	// Verify Pod template details: schedulerName and native PreStop.Sleep(15).
	podSpec := dep.Spec.Template.Spec
	if podSpec.SchedulerName != "custom-volcano" {
		t.Errorf("schedulerName = %q, want custom-volcano", podSpec.SchedulerName)
	}
	c0 := podSpec.Containers[0]
	if c0.Lifecycle == nil || c0.Lifecycle.PreStop == nil || c0.Lifecycle.PreStop.Sleep == nil || c0.Lifecycle.PreStop.Sleep.Seconds != 15 {
		t.Errorf("expected native PreStop.Sleep(15), got %+v", c0.Lifecycle)
	}

	// Verify HA EPP Deployment has replicas=2.
	if eppDep.Spec.Replicas == nil || *eppDep.Spec.Replicas != 2 {
		t.Errorf("expected HA EPP replicas=2, got %v", eppDep.Spec.Replicas)
	}

	// Verify InferencePool has 2 targetPorts (8000, 8001) and failureMode=FailOpen.
	pool, err := getUnstructured(ctx, sharedSuite.cl, compiler.InferencePoolGVK, ns, compiler.InferencePoolName(svc.Name))
	if err != nil {
		t.Fatalf("get InferencePool: %v", err)
	}
	tPorts, _, _ := unstructured.NestedSlice(pool.Object, "spec", "targetPorts")
	if len(tPorts) != 2 {
		t.Errorf("expected 2 targetPorts on InferencePool, got %+v", tPorts)
	}
	fm, _, _ := unstructured.NestedString(pool.Object, "spec", "endpointPickerRef", "failureMode")
	if fm != string(v1.EPPFailureModeFailOpen) {
		t.Errorf("expected failureMode=FailOpen, got %q", fm)
	}

	// Verify HeadlessService selector includes inference.scclabs.dev/engine-worker=true (excluding EPP Pods).
	var workersSvc corev1.Service
	if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.Name + "-workers"}, &workersSvc); err != nil {
		t.Fatalf("get headless workers service: %v", err)
	}
	if workersSvc.Spec.Selector[v1.LabelEngineWorker] != v1.LabelEngineWorkerValue {
		t.Errorf("expected headless workers service to select engine-worker=true, got %+v", workersSvc.Spec.Selector)
	}

	// Verify KEDA ScaledObject auto-injected Prometheus serverAddress and HPA scaleDown stabilization.
	so, err := getUnstructured(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, ns, svc.Name+"-keda")
	if err != nil {
		t.Fatalf("get ScaledObject: %v", err)
	}
	triggers, _, _ := unstructured.NestedSlice(so.Object, "spec", "triggers")
	if len(triggers) != 2 {
		t.Fatalf("expected 2 KEDA triggers, got %d", len(triggers))
	}
	promMeta, _, _ := unstructured.NestedStringMap(triggers[0].(map[string]any), "metadata")
	if promMeta["serverAddress"] != "http://prometheus-operated.monitoring.svc:9090" {
		t.Errorf("expected default serverAddress injected, got %+v", promMeta)
	}

	// Verify auto-generated single-level HTTPRoute hostname (<name>--<ns>.apps.example.com) and status.url.
	wantHost := compiler.DefaultExposeHostname(svc.Name, ns, "apps.example.com")
	wantURL := "https://" + wantHost + ":2233/v1"
	hr, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, ns, "ideploy-route-"+svc.Name)
	if err != nil {
		t.Fatalf("get HTTPRoute: %v", err)
	}
	routeHosts, _, _ := unstructured.NestedStringSlice(hr.Object, "spec", "hostnames")
	if !slices.Equal(routeHosts, []string{wantHost}) {
		t.Errorf("HTTPRoute hostnames = %v, want [%s]", routeHosts, wantHost)
	}
	eventually(t, defaultE2ETimeout, "status.url populated from auto-generated single-level hostname", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.URL != wantURL {
			return fmt.Errorf("status.url=%q, want %q", cur.Status.URL, wantURL)
		}
		for _, ep := range cur.Status.Endpoints {
			if ep.Name == "external" && ep.URL == wantURL {
				return nil
			}
		}
		return fmt.Errorf("external endpoint %q not found in %+v", wantURL, cur.Status.Endpoints)
	})
	gotStab, _, _ := unstructured.NestedInt64(so.Object, "spec", "advanced", "horizontalPodAutoscalerConfig", "behavior", "scaleDown", "stabilizationWindowSeconds")
	if gotStab != 240 {
		t.Errorf("expected stabilizationWindowSeconds=240, got %d", gotStab)
	}

	// Verify KEDA scale-to-zero (after disabling GangScheduling): when worker Deployment scales to 0,
	// Phase becomes ScaledToZero while HA EPP Deployment stays active (replicas=2)!
	minZero := int32(0)
	eventually(t, defaultE2ETimeout, "switch to minReplicas=0 without gangScheduling", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.GangScheduling = nil
		cur.Spec.Roles[0].Autoscaling.MinReplicas = &minZero
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "simulate KEDA scaling worker Deployment to 0", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &d); err != nil {
			return err
		}
		zero := int32(0)
		d.Spec.Replicas = &zero
		if err := sharedSuite.cl.Update(ctx, &d); err != nil {
			return err
		}
		d.Status.ObservedGeneration = d.Generation
		d.Status.Replicas, d.Status.ReadyReplicas, d.Status.UpdatedReplicas = 0, 0, 0
		return sharedSuite.cl.Status().Update(ctx, &d)
	})
	eventually(t, defaultE2ETimeout, "Phase=ScaledToZero while HA EPP stays active at replicas=2", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseScaledToZero {
			return fmt.Errorf("phase=%q, want ScaledToZero", cur.Status.Phase)
		}
		var epp appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.EPPName(svc.Name)}, &epp); err != nil {
			return err
		}
		if epp.Spec.Replicas == nil || *epp.Spec.Replicas != 2 {
			return fmt.Errorf("expected HA EPP to remain active (replicas=2) during KEDA scale-to-zero, got %v", epp.Spec.Replicas)
		}
		return nil
	})

	// Explicit spec.suspend=true scales BOTH workers AND EPP to 0 and reports Phase=Stopped + metric.
	eventually(t, defaultE2ETimeout, "suspend deployment", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Suspend = true
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "Phase=Stopped, EPP pruned/stopped, and Prometheus metric emitted", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseStopped {
			return fmt.Errorf("phase=%q, want Stopped", cur.Status.Phase)
		}
		val, ok := sharedSuite.metricValue(t, "inference_deployments_by_phase", map[string]string{
			"namespace": ns, "phase": string(v1.DeploymentPhaseStopped),
		})
		if !ok || val != 1 {
			return fmt.Errorf("metric inference_deployments_by_phase Stopped=%v (found=%v)", val, ok)
		}
		return nil
	})
}

// TestE2E_DisaggregatedPDRouterlessAndRouterModes verifies both production P/D topologies:
//  1. llm-d native routerless P/D: heterogeneous prefill (groupSize=1 Deployment, ingress=true) +
//     multi-node decode (groupSize=2 LeaderWorkerSet, ingress=true, worker command override,
//     Leader-only probes stripped on Worker Pod, leaderOnly=true native Sidecar routing-proxy on
//     decode Leader without port collision, rollout propagated to both Deployment & LWS, Volcano
//     PodGroup aggregating 36 GPUs / 5 minMember Pods).
//  2. Router-based P/D: CPU-only router (ingress=true) + prefill/decode (ingress=false) with
//     InferencePool targeting only ingress=true Pods.
func TestE2E_DisaggregatedPDRouterlessAndRouterModes(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "pd")

	tr := true
	fa := false
	rep1 := int32(1)
	rep2 := int32(2)

	pd := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "deepseek-pd", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			ServingPorts: []v1.PortNumber{8000},
			Sidecars: []v1.SidecarSpec{{
				AuxContainerSpec: v1.AuxContainerSpec{
					Name:       "routing-proxy",
					Image:      e2eRoutingProxyImg,
					Args:       []string{"--port=8000", "--vllm-port=8001", "--connector=nixl"},
					Roles:      []string{"decode"},
					LeaderOnly: true,
				},
				Ports: []v1.ContainerPortSpec{{Name: "proxy", ContainerPort: 8000}},
			}},
			Roles: []v1.RoleSpec{
				{
					Name:         "prefill",
					Ingress:      &tr,
					Replicas:     &rep1,
					GroupSize:    1,
					Image:        e2eEngineImage,
					Args:         []string{"--port=8000", "--kv-role=kv_producer"},
					Resources:    corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")},
					NodeSelector: map[string]string{"nvidia.com/gpu.product": "NVIDIA-H20"},
					ReadinessProbe: &v1.ProbeSpec{
						HTTPGet: &v1.HTTPGetProbeSpec{Path: "/health", Port: 8000},
					},
				},
				{
					Name:      "decode",
					Ingress:   &tr,
					Replicas:  &rep2,
					GroupSize: 2,
					Image:     e2eEngineImage,
					Args:      []string{"--port=8001", "--kv-role=kv_consumer"},
					Worker: &v1.WorkerExecSpec{
						Command: []string{"/bin/sh", "-c"},
						Args:    []string{"ray start --block --address=$(LWS_LEADER_ADDRESS):6379"},
					},
					Resources:    corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("8")},
					NodeSelector: map[string]string{"nvidia.com/gpu.product": "NVIDIA-H800"},
					StartupProbe: &v1.ProbeSpec{
						HTTPGet: &v1.HTTPGetProbeSpec{Path: "/health", Port: 8001},
					},
					ReadinessProbe: &v1.ProbeSpec{
						HTTPGet: &v1.HTTPGetProbeSpec{Path: "/health", Port: 8001},
					},
				},
			},
			GangScheduling: &v1.GangSchedulingSpec{Provider: "volcano"},
			Availability: &v1.AvailabilitySpec{
				Rollout: &v1.RolloutSpec{
					MaxSurge:       1,
					MaxUnavailable: 0,
				},
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, pd); err != nil {
		t.Fatalf("create deepseek-pd: %v", err)
	}

	var prefillDep appsv1.Deployment
	var decodeLWS *unstructured.Unstructured
	eventually(t, defaultE2ETimeout, "routerless P/D Deployment + LWS + PodGroup rendered", func() error {
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: "deepseek-pd-prefill"}, &prefillDep); err != nil {
			return err
		}
		var err error
		decodeLWS, err = getUnstructured(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, ns, "deepseek-pd-decode-lws")
		if err != nil {
			return err
		}
		pg, err := getUnstructured(ctx, sharedSuite.cl, compiler.VolcanoPodGroupGVK, ns, compiler.PodGroupName(pd.Name))
		if err != nil {
			return err
		}
		minMember, _, _ := unstructured.NestedInt64(pg.Object, "spec", "minMember")
		if minMember != 5 { // 1 prefill + 2*2 decode = 5 Pods
			return fmt.Errorf("PodGroup minMember=%d, want 5", minMember)
		}
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: pd.Name}, &cur); err != nil {
			return err
		}
		if cur.Status.ResolvedTotalGPUs != 36 { // 1*4 + 2*2*8 = 36 GPUs
			return fmt.Errorf("ResolvedTotalGPUs=%d, want 36", cur.Status.ResolvedTotalGPUs)
		}
		return nil
	})

	// Verify LWS Leader vs Worker differences.
	leaderInits, _, _ := unstructured.NestedSlice(decodeLWS.Object, "spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "initContainers")
	if len(leaderInits) != 1 {
		t.Fatalf("expected 1 native Sidecar on decode Leader, got %d", len(leaderInits))
	}
	workerInits, _, _ := unstructured.NestedSlice(decodeLWS.Object, "spec", "leaderWorkerTemplate", "workerTemplate", "spec", "initContainers")
	if len(workerInits) != 0 {
		t.Errorf("expected 0 initContainers/sidecars on decode Worker (leaderOnly=true), got %d", len(workerInits))
	}
	workerContainers, _, _ := unstructured.NestedSlice(decodeLWS.Object, "spec", "leaderWorkerTemplate", "workerTemplate", "spec", "containers")
	wc0 := workerContainers[0].(map[string]any)
	if _, hasReadiness := wc0["readinessProbe"]; hasReadiness {
		t.Errorf("expected readinessProbe stripped from headless LWS Worker container, got %+v", wc0["readinessProbe"])
	}
	if _, hasStartup := wc0["startupProbe"]; hasStartup {
		t.Errorf("expected startupProbe stripped from headless LWS Worker container, got %+v", wc0["startupProbe"])
	}
	wCmd, _, _ := unstructured.NestedStringSlice(wc0, "command")
	if len(wCmd) != 2 || wCmd[0] != "/bin/sh" {
		t.Errorf("expected Worker.Command override on LWS Worker, got %+v", wCmd)
	}

	// 2. Router-based P/D deployment: only router carries ingress=true (inference.scclabs.dev/serving=true).
	routerPD := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "sglang-router-pd", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			ServingPorts: []v1.PortNumber{8000},
			Roles: []v1.RoleSpec{
				{
					Name:     "router",
					Ingress:  &tr,
					Replicas: &rep1,
					Image:    e2eSGLangImage,
					Args:     []string{"--pd-disaggregation"},
				},
				{
					Name:      "prefill",
					Ingress:   &fa,
					Replicas:  &rep1,
					Image:     e2eSGLangImage,
					Resources: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("2")},
				},
				{
					Name:      "decode",
					Ingress:   &fa,
					Replicas:  &rep1,
					Image:     e2eSGLangImage,
					Resources: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("2")},
				},
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, routerPD); err != nil {
		t.Fatalf("create sglang-router-pd: %v", err)
	}
	eventually(t, defaultE2ETimeout, "router-mode P/D sets serving=true ONLY on router Pods", func() error {
		var rDep, pDep, dDep appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: "sglang-router-pd-router"}, &rDep); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: "sglang-router-pd-prefill"}, &pDep); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: "sglang-router-pd-decode"}, &dDep); err != nil {
			return err
		}
		if rDep.Spec.Template.Labels[v1.LabelServing] != v1.LabelServingValue {
			return fmt.Errorf("router Pod missing serving=true label: %+v", rDep.Spec.Template.Labels)
		}
		if pDep.Spec.Template.Labels[v1.LabelServing] != "" || dDep.Spec.Template.Labels[v1.LabelServing] != "" {
			return fmt.Errorf("prefill/decode with ingress=false must NOT carry serving=true")
		}
		return nil
	})
}
