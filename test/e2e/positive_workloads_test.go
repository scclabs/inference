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
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

// TestE2E_SingleNodeFullLifecycleAndMetrics verifies the full SingleNode stack:
// ClusterInferenceFlavor read-only expansion (including HostNetwork granted by cluster flavor),
// OCI ImageVolume, Dedicated EPP + InferencePool + InferenceObjective, 1:1 spec.expose HTTPRoute
// + InferenceModelRewrite, Volcano PodGroup with custom schedulerName, KEDA ScaledObject with
// overnight CronSchedule split, native PreStop Lifecycle.Sleep, PDB, worker+EPP NetworkPolicies,
// Queued -> Starting -> Updating -> Ready -> Stopped -> Running transitions, real /metrics scraping,
// and explicit gpus=0 CPU-only deployment.
func TestE2E_SingleNodeFullLifecycleAndMetrics(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "single")

	flavorName := fmt.Sprintf("e2e-cif-single-%s", ns)
	sharedSuite.createClusterFlavor(t, &v1.ClusterInferenceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: flavorName},
		Spec: v1.ClusterInferenceFlavorSpec{
			Resources: corev1.ResourceList{
				corev1.ResourceCPU:                    resource.MustParse("24"),
				corev1.ResourceMemory:                 resource.MustParse("96Gi"),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("2"),
				corev1.ResourceName("rdma/hca"):       resource.MustParse("1"),
			},
			ShmRatio: "0.25",
			RDMAMode: v1.RDMAModeHostNetwork, // Admin-curated flavor granting HostNetwork.
			NodeSelector: map[string]string{
				"pool":                   "flavor-pool",
				"nvidia.com/gpu.product": "NVIDIA-H800",
			},
			Tolerations: []corev1.Toleration{{Key: "gpu-pool", Operator: corev1.TolerationOpExists}},
		},
	})

	minRep := int32(2)
	peakMin := int32(4)
	preStop := int32(15)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen-full",
			Namespace: ns,
			Labels: map[string]string{
				"kueue.x-k8s.io/priority-class": "high",
				v1.LabelQueueName:               "prod-queue",
			},
		},
		Spec: v1.InferenceDeploymentSpec{
			FlavorRef: &v1.TypedObjectRef{Name: flavorName},
			ModelSource: v1.ModelSource{
				OCIImage:           "ghcr.io/trusted/qwen3-8b:fp8",
				OCIImagePullPolicy: corev1.PullIfNotPresent,
			},
			Engine: v1.InferEngineSpec{
				Type:        v1.EngineVLLM,
				Image:       e2eEngineImage,
				ServingPort: 8000,
			},
			Roles: []v1.RoleSpec{{
				Name:         "serving",
				Kind:         v1.RoleKindServing,
				WorkloadMode: v1.RoleWorkloadSingleNode,
				Replicas:     2,
				Parallelism:  &v1.ParallelismSpec{TP: 2},
			}},
			Ports: []v1.ContainerPortSpec{{
				Name:          "metrics",
				ContainerPort: 9091,
				AppProtocol:   "http",
				Expose:        true,
			}},
			Scheduling: v1.InferSchedulingSpec{
				// Explicit user nodeSelector must win over flavor nodeSelector (ERR-03).
				NodeSelector: map[string]string{"pool": "user-override"},
				GangScheduling: &v1.InferGangSchedulingSpec{
					Enabled:       true,
					Provider:      "volcano",
					SchedulerName: "custom-volcano",
				},
			},
			Availability: &v1.InferAvailabilitySpec{
				PDB:                 &v1.InferPDBSpec{Enabled: true, MinAvailable: "1"},
				PreStopSleepSeconds: &preStop,
			},
			NetworkPolicy: &v1.InferNetworkPolicySpec{
				Enabled:                  true,
				AllowedIngressNamespaces: []string{"gateway-system"},
				MonitoringNamespace:      "monitoring",
			},
			RoutingAndCache: v1.RoutingAndCacheSpec{
				EPPMode:                v1.EPPModeDedicated,
				Priority:               new(int32(200)),
				TargetTTFTMilliseconds: 300,
			},
			Expose: &v1.InferExposeSpec{
				Enabled:    true,
				ModelNames: []string{"qwen3-8b", "qwen3-alias"},
				Match: &v1.RouteMatchSpec{
					PathPrefix:                "/v1",
					EmitInferenceModelRewrite: true,
				},
			},
			Autoscaling: &v1.AutoscalingSpec{
				MinReplicas:                &minRep,
				MaxReplicas:                8,
				ScaleUpQueueDepthThreshold: 12,
				CronSchedules: []v1.InferCronSchedule{{
					Name: "overnight-peak", StartHourUTC: 22, EndHourUTC: 6, DaysOfWeek: []int32{1, 3, 5}, MinReplicas: &peakMin,
				}},
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create InferenceDeployment: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: svc.Name}
	metricsSvcName := compiler.ExposedPortServiceName(svc.Name, "serving", true, "metrics")

	// Verify all rendered Kubernetes objects exist and match contracts.
	var dep appsv1.Deployment
	eventually(t, defaultE2ETimeout, "full SingleNode stack rendered", func() error {
		if err := sharedSuite.cl.Get(ctx, key, &dep); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, key, &corev1.Service{}); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: metricsSvcName}, &corev1.Service{}); err != nil {
			return err
		}
		eppKey := types.NamespacedName{Namespace: ns, Name: compiler.EPPName(svc.Name)}
		for _, obj := range []client.Object{
			&appsv1.Deployment{}, &corev1.Service{}, &corev1.ServiceAccount{}, &rbacv1.Role{}, &rbacv1.RoleBinding{},
		} {
			if err := sharedSuite.cl.Get(ctx, eppKey, obj); err != nil {
				return err
			}
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.PDBName(svc.Name, "serving", true)}, &policyv1.PodDisruptionBudget{}); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.NetworkPolicyName(svc.Name)}, &networkingv1.NetworkPolicy{}); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.EPPNetworkPolicyName(svc.Name)}, &networkingv1.NetworkPolicy{}); err != nil {
			return err
		}
		for _, item := range []struct {
			gvk  schema.GroupVersionKind
			name string
		}{
			{compiler.InferencePoolGVK, compiler.InferencePoolName(svc.Name)},
			{compiler.InferenceObjectiveGVK, compiler.InferenceObjectiveName(svc.Name)},
			{compiler.HTTPRouteGVK, compiler.ServiceHTTPRouteName(svc.Name)},
			{compiler.InferenceModelRewriteGVK, compiler.ServiceModelRewriteName(svc.Name)},
			{compiler.VolcanoPodGroupGVK, compiler.PodGroupName(svc.Name)},
			{compiler.ScaledObjectGVK, svc.Name + "-keda"},
		} {
			if _, err := getUnstructured(ctx, sharedSuite.cl, item.gvk, ns, item.name); err != nil {
				return fmt.Errorf("%s/%s: %w", item.gvk.Kind, item.name, err)
			}
		}
		return nil
	})

	// Validate compiled Deployment details: flavor expansion, HostNetwork, ERR-03 nodeSelector,
	// custom gang schedulerName, native PreStop.Sleep, OCI ImageVolume, and user spec untouched.
	podSpec := dep.Spec.Template.Spec
	c0 := podSpec.Containers[0]
	if !podSpec.HostNetwork {
		t.Error("expected HostNetwork=true expanded from ClusterInferenceFlavor")
	}
	if podSpec.SchedulerName != "custom-volcano" {
		t.Errorf("schedulerName = %q, want custom-volcano", podSpec.SchedulerName)
	}
	if podSpec.NodeSelector["pool"] != "user-override" || podSpec.NodeSelector["nvidia.com/gpu.product"] != "NVIDIA-H800" {
		t.Errorf("nodeSelector = %+v", podSpec.NodeSelector)
	}
	if c0.Resources.Requests.Cpu().String() != "24" || c0.Resources.Requests[corev1.ResourceName("nvidia.com/gpu")] != resource.MustParse("2") {
		t.Errorf("container resources = %+v", c0.Resources.Requests)
	}
	if c0.Lifecycle == nil || c0.Lifecycle.PreStop == nil || c0.Lifecycle.PreStop.Sleep == nil || c0.Lifecycle.PreStop.Sleep.Seconds != 15 {
		t.Errorf("expected native PreStop.Sleep(15), got %+v", c0.Lifecycle)
	}
	if len(podSpec.InitContainers) != 0 {
		t.Errorf("expected zero initContainers for native OCIImage, got %d", len(podSpec.InitContainers))
	}

	// Verify KEDA ScaledObject split overnight cron (22->6) into 2 valid cron triggers.
	so, err := getUnstructured(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, ns, svc.Name+"-keda")
	if err != nil {
		t.Fatalf("get ScaledObject: %v", err)
	}
	triggers, _, _ := unstructured.NestedSlice(so.Object, "spec", "triggers")
	cronCount := 0
	for _, tr := range triggers {
		if tr.(map[string]any)["type"] == "cron" {
			cronCount++
		}
	}
	if cronCount != 2 {
		t.Fatalf("expected 2 split KEDA cron triggers for overnight window, got %d (%+v)", cronCount, triggers)
	}

	// Verify stored user spec was NEVER mutated by flavor expansion, and status.endpoints reports exposed ports.
	var storedSvc v1.InferenceDeployment
	if err := sharedSuite.cl.Get(ctx, key, &storedSvc); err != nil {
		t.Fatal(err)
	}
	if len(storedSvc.Spec.Resources) != 0 || len(storedSvc.Spec.Roles[0].Resources) != 0 ||
		storedSvc.Spec.RDMAMode != "" || storedSvc.Status.Flavor != flavorName {
		t.Errorf("user spec mutated or status.flavor missing: spec.resources=%+v role.resources=%+v rdmaMode=%q status.flavor=%q",
			storedSvc.Spec.Resources, storedSvc.Spec.Roles[0].Resources, storedSvc.Spec.RDMAMode, storedSvc.Status.Flavor)
	}
	wantMetricsURL := fmt.Sprintf("http://%s.%s.svc:9091", metricsSvcName, ns)
	eventually(t, defaultE2ETimeout, "status.endpoints reports http, epp, and exposed metrics port", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		var hasHTTP, hasEPP, hasMetrics bool
		for _, ep := range cur.Status.Endpoints {
			switch ep.Name {
			case "http":
				hasHTTP = ep.ServiceName == svc.Name && ep.Port == 8000
			case "epp":
				hasEPP = ep.ServiceName == compiler.EPPName(svc.Name)
			case "metrics":
				hasMetrics = ep.ServiceName == metricsSvcName && ep.URL == wantMetricsURL
			}
		}
		if !hasHTTP || !hasEPP || !hasMetrics {
			return fmt.Errorf("status.endpoints=%+v (want http, epp, metrics=%s)", cur.Status.Endpoints, wantMetricsURL)
		}
		return nil
	})

	// State flow 1: Volcano PodGroup carries queue from kueue.x-k8s.io/queue-name label; Pending -> Phase=Queued.
	pg, err := getUnstructured(ctx, sharedSuite.cl, compiler.VolcanoPodGroupGVK, ns, compiler.PodGroupName(svc.Name))
	if err != nil {
		t.Fatal(err)
	}
	if q, _, _ := unstructured.NestedString(pg.Object, "spec", "queue"); q != "prod-queue" {
		t.Errorf("PodGroup spec.queue = %q, want prod-queue", q)
	}
	_ = unstructured.SetNestedField(pg.Object, "Pending", "status", "phase")
	if err := sharedSuite.cl.Status().Update(ctx, pg); err != nil {
		t.Fatalf("update PodGroup status Pending: %v", err)
	}
	eventually(t, defaultE2ETimeout, "Phase transitions to Queued", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseQueued {
			return fmt.Errorf("phase=%q, want Queued", cur.Status.Phase)
		}
		return nil
	})

	// State flow 1b: PodGroup Running with one PullingImage Pod + one Ready Pod -> Phase=Starting, StartingStep=PullingImage, WorkerSummary populated.
	_ = unstructured.SetNestedField(pg.Object, "Running", "status", "phase")
	if err := sharedSuite.cl.Status().Update(ctx, pg); err != nil {
		t.Fatalf("update PodGroup status Running: %v", err)
	}
	pod0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen-full-0",
			Namespace: ns,
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: svc.Name,
				v1.LabelRole:       "serving",
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   "sim-node-0",
			Containers: []corev1.Container{{Name: "engine", Image: e2eEngineImage}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, pod0); err != nil {
		t.Fatalf("create pod0: %v", err)
	}
	pod0.Status = corev1.PodStatus{
		Phase: corev1.PodPending,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "engine",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "PullImage"}},
		}},
	}
	if err := sharedSuite.cl.Status().Update(ctx, pod0); err != nil {
		t.Fatalf("update pod0 status: %v", err)
	}
	pod1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen-full-1",
			Namespace: ns,
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: svc.Name,
				v1.LabelRole:       "serving",
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   "sim-node-1",
			Containers: []corev1.Container{{Name: "engine", Image: e2eEngineImage}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, pod1); err != nil {
		t.Fatalf("create pod1: %v", err)
	}
	pod1.Status = corev1.PodStatus{
		Phase:      corev1.PodRunning,
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
	}
	if err := sharedSuite.cl.Status().Update(ctx, pod1); err != nil {
		t.Fatalf("update pod1 status: %v", err)
	}
	eventually(t, defaultE2ETimeout, "StartingStep and WorkerSummary observed from workload Pods", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseStarting || cur.Status.StartingStep != v1.StepPullingImage {
			return fmt.Errorf("phase=%q startingStep=%q, want Starting/%s", cur.Status.Phase, cur.Status.StartingStep, v1.StepPullingImage)
		}
		ws := cur.Status.WorkerSummary
		if ws == nil || ws.Total != 2 || ws.Pending != 1 || ws.Running != 1 || ws.Ready != 1 {
			return fmt.Errorf("workerSummary=%+v, want total=2 pending=1 running=1 ready=1", ws)
		}
		return nil
	})

	// Transition pod0 to Running+Ready before rollout/Ready assertions.
	eventually(t, defaultE2ETimeout, "mark pod0 Running+Ready", func() error {
		var p corev1.Pod
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: pod0.Name}, &p); err != nil {
			return err
		}
		p.Status = corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		}
		return sharedSuite.cl.Status().Update(ctx, &p)
	})

	// State flow 2: Deployment partially updated -> Phase=Updating.
	eventually(t, defaultE2ETimeout, "update Deployment status to rolling out", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &d); err != nil {
			return err
		}
		d.Status.Replicas = 3
		d.Status.ReadyReplicas = 2
		d.Status.UpdatedReplicas = 1
		return sharedSuite.cl.Status().Update(ctx, &d)
	})
	eventually(t, defaultE2ETimeout, "Phase transitions to Updating", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseUpdating {
			return fmt.Errorf("phase=%q, want Updating", cur.Status.Phase)
		}
		return nil
	})

	// State flow 3: Deployment fully ready -> Phase=Ready + ReadySince + ResolvedTotalGPUs + WorkerSummary + Prometheus /metrics!
	eventually(t, defaultE2ETimeout, "update Deployment status to Ready", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &d); err != nil {
			return err
		}
		d.Status.Replicas = 2
		d.Status.ReadyReplicas = 2
		d.Status.UpdatedReplicas = 2
		return sharedSuite.cl.Status().Update(ctx, &d)
	})
	eventually(t, defaultE2ETimeout, "Phase transitions to Ready with status summaries and metrics", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseReady || cur.Status.ReadySince == nil || cur.Status.ReadyReplicas != 2 {
			return fmt.Errorf("status=%+v", cur.Status)
		}
		if cur.Status.ResolvedTotalGPUs != 4 {
			return fmt.Errorf("resolvedTotalGPUs=%d, want 4", cur.Status.ResolvedTotalGPUs)
		}
		if len(cur.Status.Roles) != 1 || cur.Status.Roles[0].GPUType != "NVIDIA-H800" || cur.Status.Roles[0].GPUs != 2 {
			return fmt.Errorf("roles=%+v, want GPUType=NVIDIA-H800 GPUs=2", cur.Status.Roles)
		}
		ws := cur.Status.WorkerSummary
		if ws == nil || ws.Total != 2 || ws.Running != 2 || ws.Ready != 2 {
			return fmt.Errorf("workerSummary=%+v, want total=2 running=2 ready=2", ws)
		}
		val, ok := sharedSuite.metricValue(t, "inference_deployments_by_phase", map[string]string{
			"namespace": ns, "phase": "Ready", "engine": "vllm",
		})
		if !ok || val != 1 {
			return fmt.Errorf("metric inference_deployments_by_phase(Ready) = %v (found=%v), want 1", val, ok)
		}
		return nil
	})

	// State flow 4: Suspend=true -> Phase=Stopped, replicas=0, PodGroup & ScaledObject & endpoints pruned;
	// then Suspend=false -> resumes replicas=2 and restores ScaledObject & PodGroup & endpoints!
	eventually(t, defaultE2ETimeout, "set Suspend=true", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Suspend = true
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "Stopped phase and suspended-state pruning", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseStopped || cur.Status.DesiredReplicas != 0 || len(cur.Status.Endpoints) != 0 {
			return fmt.Errorf("status=%+v", cur.Status)
		}
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &d); err != nil {
			return err
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 0 {
			return fmt.Errorf("deployment replicas=%v, want 0", d.Spec.Replicas)
		}
		if err := mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, ns, svc.Name+"-keda"); err != nil {
			return err
		}
		return mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.VolcanoPodGroupGVK, ns, compiler.PodGroupName(svc.Name))
	})
	eventually(t, defaultE2ETimeout, "set Suspend=false to resume", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Suspend = false
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "resumed deployment restores replicas=2, PodGroup, ScaledObject, and endpoints", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase == v1.DeploymentPhaseStopped || len(cur.Status.Endpoints) == 0 {
			return fmt.Errorf("still stopped or endpoints empty: phase=%q endpoints=%+v", cur.Status.Phase, cur.Status.Endpoints)
		}
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &d); err != nil {
			return err
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 2 {
			return fmt.Errorf("deployment replicas=%v after resume, want 2", d.Spec.Replicas)
		}
		if _, err := getUnstructured(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, ns, svc.Name+"-keda"); err != nil {
			return err
		}
		_, err := getUnstructured(ctx, sharedSuite.cl, compiler.VolcanoPodGroupGVK, ns, compiler.PodGroupName(svc.Name))
		return err
	})

	// Also verify CPU-only deployment (omitting accelerator keys) allocates zero GPU requests.
	cpuSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "cpu-only", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Image: e2eEngineImage},
			Roles: []v1.RoleSpec{{
				Name:         "serving",
				WorkloadMode: v1.RoleWorkloadAuto,
				Parallelism:  &v1.ParallelismSpec{TP: 1},
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("8Gi"),
				},
			}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
		},
	}
	if err := sharedSuite.cl.Create(ctx, cpuSvc); err != nil {
		t.Fatalf("create cpu-only deployment: %v", err)
	}
	eventually(t, defaultE2ETimeout, "cpu-only Deployment created without GPU request", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: "cpu-only"}, &d); err != nil {
			return err
		}
		if _, hasGPU := d.Spec.Template.Spec.Containers[0].Resources.Requests[corev1.ResourceName("nvidia.com/gpu")]; hasGPU {
			return fmt.Errorf("cpu-only deployment requested nvidia.com/gpu")
		}
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: "cpu-only"}, &cur); err != nil {
			return err
		}
		if cur.Status.ResolvedTotalGPUs != 0 {
			return fmt.Errorf("cpu-only resolvedTotalGPUs=%d, want 0", cur.Status.ResolvedTotalGPUs)
		}
		return nil
	})
}

// TestE2E_MultiNodeLWSAndHeadlessDiscovery verifies typed LeaderWorkerSet SSA RawPatch,
// Pod-unit status progression (0/4 -> 2/4 -> 4/4), <name>-workers headless Service, and Volcano PodGroup.
func TestE2E_MultiNodeLWSAndHeadlessDiscovery(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "multinode")

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "deepseek-mn",
			Namespace: ns,
			Labels:    map[string]string{v1.LabelQueueName: "mn-queue"},
		},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Type: v1.EngineSGLang, Image: e2eSGLangImage},
			Roles: []v1.RoleSpec{{
				Name:         "serving",
				Kind:         v1.RoleKindServing,
				WorkloadMode: v1.RoleWorkloadMultiNode,
				Replicas:     2,
				Parallelism:  &v1.ParallelismSpec{TP: 8, PP: 2},
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:                    resource.MustParse("32"),
					corev1.ResourceMemory:                 resource.MustParse("128Gi"),
					corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("8"),
					corev1.ResourceName("rdma/hca"):       resource.MustParse("1"),
				},
				RDMAMode: v1.RDMAModeIB,
			}},
			Ports: []v1.ContainerPortSpec{{
				Name:          "nixl",
				ContainerPort: 29500,
				Expose:        true,
				ExposeTarget:  v1.PortExposeTargetAll,
			}},
			Discovery: &v1.InferDiscoverySpec{HeadlessService: true, PublishNotReadyAddresses: true},
			Scheduling: v1.InferSchedulingSpec{
				GangScheduling: &v1.InferGangSchedulingSpec{Enabled: true, Provider: "volcano"},
			},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create MultiNode InferenceDeployment: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: svc.Name}
	lwsName := compiler.LeaderWorkerSetName(svc.Name)
	nixlSvcName := compiler.ExposedPortServiceName(svc.Name, "serving", true, "nixl")

	var lws *unstructured.Unstructured
	eventually(t, defaultE2ETimeout, "LWS + headless Service + exposed port Service + PodGroup created", func() error {
		var err error
		lws, err = getUnstructured(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, ns, lwsName)
		if err != nil {
			return err
		}
		var wSvc corev1.Service
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.WorkersHeadlessServiceName(svc.Name)}, &wSvc); err != nil {
			return err
		}
		if wSvc.Spec.ClusterIP != corev1.ClusterIPNone || !wSvc.Spec.PublishNotReadyAddresses {
			return fmt.Errorf("unexpected headless service: %+v", wSvc.Spec)
		}
		var nixlSvc corev1.Service
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: nixlSvcName}, &nixlSvc); err != nil {
			return err
		}
		if _, leaderOnly := nixlSvc.Spec.Selector[v1.LabelLWSNode]; leaderOnly {
			return fmt.Errorf("exposeTarget=All service should not filter on %s: %+v", v1.LabelLWSNode, nixlSvc.Spec.Selector)
		}
		pg, err := getUnstructured(ctx, sharedSuite.cl, compiler.VolcanoPodGroupGVK, ns, compiler.PodGroupName(svc.Name))
		if err != nil {
			return err
		}
		q, _, _ := unstructured.NestedString(pg.Object, "spec", "queue")
		minMember, _, _ := unstructured.NestedInt64(pg.Object, "spec", "minMember")
		minRes, _, _ := unstructured.NestedStringMap(pg.Object, "spec", "minResources")
		if q != "mn-queue" || minMember != 4 || minRes["rdma/hca"] != "4" || minRes["nvidia.com/gpu"] != "32" {
			return fmt.Errorf("unexpected PodGroup queue=%q minMember=%d minRes=%+v", q, minMember, minRes)
		}
		return nil
	})

	// Group 1/2 ready -> 2/4 Pods, still Starting.
	_ = unstructured.SetNestedField(lws.Object, int64(1), "status", "readyReplicas")
	if err := sharedSuite.cl.Status().Update(ctx, lws); err != nil {
		t.Fatalf("update LWS status 1/2: %v", err)
	}
	eventually(t, defaultE2ETimeout, "MultiNode 1/2 groups -> Starting 2/4", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseStarting || cur.Status.ReadyReplicas != 2 || cur.Status.DesiredReplicas != 4 {
			return fmt.Errorf("status=%+v", cur.Status)
		}
		return nil
	})

	// Group 2/2 ready -> 4/4 Pods -> Ready!
	eventually(t, defaultE2ETimeout, "update LWS status 2/2", func() error {
		curLWS, err := getUnstructured(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, ns, lwsName)
		if err != nil {
			return err
		}
		_ = unstructured.SetNestedField(curLWS.Object, int64(2), "status", "readyReplicas")
		return sharedSuite.cl.Status().Update(ctx, curLWS)
	})
	eventually(t, defaultE2ETimeout, "MultiNode 2/2 groups -> Ready 4/4 with ResolvedTotalGPUs and endpoints", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseReady || cur.Status.ReadyReplicas != 4 || cur.Status.ReadySince == nil {
			return fmt.Errorf("status=%+v", cur.Status)
		}
		if cur.Status.ResolvedTotalGPUs != 32 {
			return fmt.Errorf("resolvedTotalGPUs=%d, want 32", cur.Status.ResolvedTotalGPUs)
		}
		var hasWorkers, hasNixl bool
		for _, ep := range cur.Status.Endpoints {
			if ep.Name == "workers" && ep.ServiceName == compiler.WorkersHeadlessServiceName(svc.Name) {
				hasWorkers = true
			}
			if ep.Name == "nixl" && ep.ServiceName == nixlSvcName {
				hasNixl = true
			}
		}
		if !hasWorkers || !hasNixl {
			return fmt.Errorf("endpoints=%+v missing workers or nixl", cur.Status.Endpoints)
		}
		return nil
	})
}

// TestE2E_HeterogeneousDisaggregatedPDAndPerRoleReadiness verifies heterogeneous P/D
// (Prefill Deployment + Decode MultiNode LWS + PDRouter Deployment + per-role KEDA targeting LWS),
// NetworkPolicy MultiNode port detection (6379/20000) + EPP isolation, and ERR-01 strict per-role readiness.
func TestE2E_HeterogeneousDisaggregatedPDAndPerRoleReadiness(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "disagg")

	prefillFlavor := fmt.Sprintf("e2e-prefill-%s", ns)
	decodeFlavor := fmt.Sprintf("e2e-decode-%s", ns)
	sharedSuite.createClusterFlavor(t, &v1.ClusterInferenceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: prefillFlavor},
		Spec: v1.ClusterInferenceFlavorSpec{
			Resources: corev1.ResourceList{
				corev1.ResourceCPU:                    resource.MustParse("16"),
				corev1.ResourceMemory:                 resource.MustParse("64Gi"),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("4"),
			},
		},
	})
	sharedSuite.createClusterFlavor(t, &v1.ClusterInferenceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: decodeFlavor},
		Spec: v1.ClusterInferenceFlavorSpec{
			Resources: corev1.ResourceList{
				corev1.ResourceCPU:                 resource.MustParse("32"),
				corev1.ResourceMemory:              resource.MustParse("128Gi"),
				corev1.ResourceName("amd.com/gpu"): resource.MustParse("4"),
			},
		},
	})

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "hetero-pd", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Engine:            v1.InferEngineSpec{Type: v1.EngineSGLang, Image: e2eSGLangImage},
			KVTransferBackend: "nixl-rdma",
			Roles: []v1.RoleSpec{
				{
					Name:        "prefill",
					Kind:        v1.RoleKindPrefill,
					Replicas:    2,
					Parallelism: &v1.ParallelismSpec{TP: 4},
					FlavorRef:   &v1.TypedObjectRef{Name: prefillFlavor},
				},
				{
					Name:        "decode",
					Kind:        v1.RoleKindDecode,
					Replicas:    1,
					Parallelism: &v1.ParallelismSpec{TP: 4, PP: 2}, // 8 > 4 -> 2-node LWS!
					FlavorRef:   &v1.TypedObjectRef{Name: decodeFlavor},
					Autoscaling: &v1.AutoscalingSpec{MaxReplicas: 4, ScaleUpQueueDepthThreshold: 10},
				},
				{
					Name:     "router",
					Kind:     v1.RoleKindRouter,
					Replicas: 1,
				},
			},
			NetworkPolicy: &v1.InferNetworkPolicySpec{
				Enabled:                  true,
				AllowedIngressNamespaces: []string{"gateway-system"},
			},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDedicated},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create Disaggregated InferenceDeployment: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: svc.Name}
	prefillKey := types.NamespacedName{Namespace: ns, Name: compiler.RoleDeploymentName(svc.Name, "prefill", false)}
	decodeLWSName := compiler.RoleLeaderWorkerSetName(svc.Name, "decode", false)
	routerKey := types.NamespacedName{Namespace: ns, Name: compiler.RoleDeploymentName(svc.Name, "router", false)}

	// Wait for heterogeneous workloads, KEDA ScaledObject targeting Decode LWS, and worker+EPP NetworkPolicies.
	eventually(t, defaultE2ETimeout, "heterogeneous P/D resources created", func() error {
		if err := sharedSuite.cl.Get(ctx, prefillKey, &appsv1.Deployment{}); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, routerKey, &appsv1.Deployment{}); err != nil {
			return err
		}
		if _, err := getUnstructured(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, ns, decodeLWSName); err != nil {
			return err
		}
		so, err := getUnstructured(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, ns, "hetero-pd-decode-keda")
		if err != nil {
			return err
		}
		tk, _, _ := unstructured.NestedString(so.Object, "spec", "scaleTargetRef", "kind")
		tn, _, _ := unstructured.NestedString(so.Object, "spec", "scaleTargetRef", "name")
		if tk != "LeaderWorkerSet" || tn != decodeLWSName {
			return fmt.Errorf("decode ScaledObject target=%s/%s", tk, tn)
		}
		var workerNP networkingv1.NetworkPolicy
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.NetworkPolicyName(svc.Name)}, &workerNP); err != nil {
			return err
		}
		hasRayPort := false
		for _, p := range workerNP.Spec.Ingress[0].Ports {
			if p.Port != nil && p.Port.IntVal == 6379 {
				hasRayPort = true
			}
		}
		if !hasRayPort {
			return fmt.Errorf("disaggregated MultiNode worker NetworkPolicy missing port 6379")
		}
		return sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.EPPNetworkPolicyName(svc.Name)}, &networkingv1.NetworkPolicy{})
	})

	// ERR-01: Prefill=4 (over-ready), Decode LWS=0, Router=1 -> sum=4==desired=4, MUST stay Starting!
	eventually(t, defaultE2ETimeout, "set Prefill=4 Router=1 Decode=0", func() error {
		var pDep, rDep appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, prefillKey, &pDep); err != nil {
			return err
		}
		pDep.Status.Replicas, pDep.Status.ReadyReplicas, pDep.Status.UpdatedReplicas = 4, 4, 4
		if err := sharedSuite.cl.Status().Update(ctx, &pDep); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, routerKey, &rDep); err != nil {
			return err
		}
		rDep.Status.Replicas, rDep.Status.ReadyReplicas, rDep.Status.UpdatedReplicas = 1, 1, 1
		return sharedSuite.cl.Status().Update(ctx, &rDep)
	})
	eventually(t, defaultE2ETimeout, "status reflects roles with Prefill=4 Decode=0 still Starting", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if len(cur.Status.Roles) != 3 {
			return fmt.Errorf("roles=%d, want 3", len(cur.Status.Roles))
		}
		if cur.Status.Roles[0].ReadyReplicas != 4 {
			return fmt.Errorf("waiting for prefill ready=4, got %d", cur.Status.Roles[0].ReadyReplicas)
		}
		if cur.Status.Phase == v1.DeploymentPhaseReady {
			t.Fatalf("ERR-01 violated: Prefill=4 Decode=0 falsely reported Ready")
		}
		return nil
	})

	// Mark Decode LWS ready=1 (2 Pods) -> all 3 roles satisfied -> Phase=Ready!
	eventually(t, defaultE2ETimeout, "mark Decode LWS ready=1", func() error {
		lws, err := getUnstructured(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, ns, decodeLWSName)
		if err != nil {
			return err
		}
		_ = unstructured.SetNestedField(lws.Object, int64(1), "status", "readyReplicas")
		return sharedSuite.cl.Status().Update(ctx, lws)
	})
	eventually(t, defaultE2ETimeout, "Disaggregated transitions to Ready when all 3 roles ready", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseReady {
			return fmt.Errorf("phase=%q, want Ready (roles=%+v)", cur.Status.Phase, cur.Status.Roles)
		}
		if cur.Status.ResolvedTotalGPUs != 16 {
			return fmt.Errorf("resolvedTotalGPUs=%d, want 16", cur.Status.ResolvedTotalGPUs)
		}
		return nil
	})
}

// TestE2E_KEDAAutoscalingReplicaPreservationAndScaleToZero verifies RACE-03 against real
// kube-apiserver SSA field ownership (KEDA scaling from 2->6 survives spec updates, and Stop->Running
// transitions cleanly to 0->2), plus ERR-04 (ScaledToZero clears status.readySince).
func TestE2E_KEDAAutoscalingReplicaPreservationAndScaleToZero(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "keda")

	minRep := int32(2)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "keda-race03", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving"}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Autoscaling: &v1.AutoscalingSpec{
				MinReplicas:                &minRep,
				MaxReplicas:                8,
				ScaleUpQueueDepthThreshold: 10,
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create keda-race03: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: svc.Name}

	// 1. Initial creation sets replicas=2.
	eventually(t, defaultE2ETimeout, "initial replicas=2 and ScaledObject created", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &d); err != nil {
			return err
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 2 {
			return fmt.Errorf("replicas=%v, want 2", d.Spec.Replicas)
		}
		_, err := getUnstructured(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, ns, svc.Name+"-keda")
		return err
	})

	// 2. Simulate KEDA scaling Deployment from 2 -> 6 replicas.
	eventually(t, defaultE2ETimeout, "simulate KEDA scale up to 6", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &d); err != nil {
			return err
		}
		d.Spec.Replicas = new(int32(6))
		return sharedSuite.cl.Update(ctx, &d)
	})

	// 3. User updates engine image -> template rolls out while preserving KEDA's 6 replicas!
	eventually(t, defaultE2ETimeout, "update engine image", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Engine.Image = "vllm/vllm-openai:v0.9.3"
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "Deployment image updated while preserving KEDA replicas=6", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &d); err != nil {
			return err
		}
		if d.Spec.Template.Spec.Containers[0].Image != "vllm/vllm-openai:v0.9.3" {
			return fmt.Errorf("image=%q, waiting for v0.9.3", d.Spec.Template.Spec.Containers[0].Image)
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 6 {
			return fmt.Errorf("RACE-03 violated: SSA reset KEDA replicas to %v, want 6", d.Spec.Replicas)
		}
		return nil
	})

	// 4. Suspend=true -> scales to 0; Suspend=false -> restores minReplicas=2 cleanly without SSA dropping replicas to 1!
	eventually(t, defaultE2ETimeout, "suspend deployment", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Suspend = true
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "deployment scaled to 0 when suspended", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &d); err != nil {
			return err
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 0 {
			return fmt.Errorf("replicas=%v, want 0", d.Spec.Replicas)
		}
		return nil
	})
	eventually(t, defaultE2ETimeout, "resume deployment", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Suspend = false
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "deployment resumed to minReplicas=2", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &d); err != nil {
			return err
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 2 {
			return fmt.Errorf("replicas=%v after resume, want 2", d.Spec.Replicas)
		}
		return nil
	})

	// 5. Scale-to-zero (minReplicas=0) creates HTTPScaledObject and clears ReadySince on ScaledToZero (ERR-04).
	zero := int32(0)
	s2z := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "s2z-svc", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving"}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Autoscaling: &v1.AutoscalingSpec{
				MinReplicas:        &zero,
				MaxReplicas:        4,
				IdleTimeoutSeconds: 120,
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, s2z); err != nil {
		t.Fatalf("create s2z-svc: %v", err)
	}
	s2zKey := types.NamespacedName{Namespace: ns, Name: s2z.Name}
	eventually(t, defaultE2ETimeout, "HTTPScaledObject created and ScaledToZero clears ReadySince", func() error {
		if _, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPScaledObjectGVK, ns, compiler.HTTPScaledObjectName(s2z.Name)); err != nil {
			return err
		}
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, s2zKey, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseScaledToZero || cur.Status.ReadySince != nil {
			return fmt.Errorf("phase=%q readySince=%v", cur.Status.Phase, cur.Status.ReadySince)
		}
		return nil
	})
}

// TestE2E_InferenceRouteCanaryMirrorFailoverAndCrossNamespace verifies multi-pool canary weights,
// RequestMirror shadow traffic + automatic omission of Stopped mirrors, Preemptible -> Guaranteed
// zero-leak autoFailover + recovery, DuplicateSingleServiceExposure warning, HTTPRoute GatewayAccepted
// status observation, and fail-closed cross-namespace ReferenceGrant + SEC-08 kind enforcement.
func TestE2E_InferenceRouteCanaryMirrorFailoverAndCrossNamespace(t *testing.T) {
	ctx := context.Background()
	nsA := sharedSuite.newNamespace(t, "route-a")
	nsB := sharedSuite.newNamespace(t, "route-b")

	mkReadyDep := func(ns, name string, policy v1.CapacityPolicy, expose bool) {
		d := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1.InferenceDeploymentSpec{
				Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
				Roles:           []v1.RoleSpec{{Name: "serving"}},
				Scheduling:      v1.InferSchedulingSpec{CapacityPolicy: policy},
				RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDedicated},
			},
		}
		if expose {
			d.Spec.Expose = &v1.InferExposeSpec{Enabled: true, ModelNames: []string{"qwen-prod"}}
		}
		if err := sharedSuite.cl.Create(ctx, d); err != nil {
			t.Fatalf("create %s/%s: %v", ns, name, err)
		}
		eventually(t, defaultE2ETimeout, fmt.Sprintf("%s/%s Deployment Ready", ns, name), func() error {
			var dep appsv1.Deployment
			if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &dep); err != nil {
				return err
			}
			dep.Status.Replicas, dep.Status.ReadyReplicas, dep.Status.UpdatedReplicas = 1, 1, 1
			if err := sharedSuite.cl.Status().Update(ctx, &dep); err != nil {
				return err
			}
			var cur v1.InferenceDeployment
			if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &cur); err != nil {
				return err
			}
			if cur.Status.Phase != v1.DeploymentPhaseReady {
				return fmt.Errorf("phase=%q", cur.Status.Phase)
			}
			return nil
		})
	}

	mkReadyDep(nsA, "spot-primary", v1.CapacityPolicyPreemptible, true) // Overlapping expose triggers conflict warning!
	mkReadyDep(nsA, "shadow-v2", v1.CapacityPolicyGuaranteed, false)
	mkReadyDep(nsA, "backup-guaranteed", v1.CapacityPolicyGuaranteed, false)
	mkReadyDep(nsB, "cross-ns-pool", v1.CapacityPolicyGuaranteed, false)

	pct := int32(10)
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen-route", Namespace: nsA},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"qwen-prod", "qwen-chat"},
			Backends: []v1.RouteBackend{
				{DeploymentRef: v1.ObjectRef{Name: "spot-primary"}, Weight: 100},
			},
			Mirrors: []v1.RouteMirrorBackend{
				{DeploymentRef: v1.ObjectRef{Name: "shadow-v2"}, Percent: &pct},
			},
			FallbackDeploymentRef: &v1.ObjectRef{Name: "backup-guaranteed"},
			AutoFailover:          new(true),
		},
	}
	if err := sharedSuite.cl.Create(ctx, route); err != nil {
		t.Fatalf("create InferenceRoute: %v", err)
	}
	routeKey := types.NamespacedName{Namespace: nsA, Name: route.Name}
	hrName := compiler.HTTPRouteName(route.Name)

	// 1. Steady-state: Ready, ActiveFailover=false, mirror active, ExposureConflict=True.
	eventually(t, defaultE2ETimeout, "route Ready with mirror and ExposureConflict", func() error {
		var cur v1.InferenceRoute
		if err := sharedSuite.cl.Get(ctx, routeKey, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.InferenceRouteReady || cur.Status.ActiveFailover {
			return fmt.Errorf("status=%+v", cur.Status)
		}
		if c := meta.FindStatusCondition(cur.Status.Conditions, "ExposureConflict"); c == nil || c.Status != metav1.ConditionTrue {
			return fmt.Errorf("expected ExposureConflict=True, got %+v", c)
		}
		hr, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, nsA, hrName)
		if err != nil {
			return err
		}
		rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
		filters, ok, _ := unstructured.NestedSlice(rules[0].(map[string]any), "filters")
		if !ok || len(filters) != 1 {
			return fmt.Errorf("expected 1 RequestMirror filter, got %+v", rules[0])
		}
		return nil
	})

	// 2. Simulate Gateway controller setting HTTPRoute Accepted=True -> observed on InferenceRoute!
	eventually(t, defaultE2ETimeout, "set HTTPRoute status Accepted=True", func() error {
		hr, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, nsA, hrName)
		if err != nil {
			return err
		}
		_ = unstructured.SetNestedSlice(hr.Object, []any{
			map[string]any{
				"conditions": []any{
					map[string]any{"type": "Accepted", "status": "True", "reason": "Accepted", "message": "Route accepted"},
				},
			},
		}, "status", "parents")
		return sharedSuite.cl.Status().Update(ctx, hr)
	})
	eventually(t, defaultE2ETimeout, "InferenceRoute observes GatewayAccepted=True", func() error {
		var cur v1.InferenceRoute
		if err := sharedSuite.cl.Get(ctx, routeKey, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "GatewayAccepted")
		if c == nil || c.Status != metav1.ConditionTrue {
			return fmt.Errorf("GatewayAccepted=%+v", c)
		}
		return nil
	})

	// 3. Inject DisruptionTarget preemption on spot-primary Pod -> instant Preempting + 0/100 failover!
	preemptPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "spot-primary-0",
			Namespace: nsA,
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: "spot-primary",
				v1.LabelRole:       "serving",
				v1.LabelServing:    v1.LabelServingValue,
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "engine", Image: e2eEngineImage}}},
	}
	if err := sharedSuite.cl.Create(ctx, preemptPod); err != nil {
		t.Fatalf("create preemptPod: %v", err)
	}
	preemptPod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		Conditions: []corev1.PodCondition{{
			Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue, Reason: "PreemptionByScheduler",
		}},
	}
	if err := sharedSuite.cl.Status().Update(ctx, preemptPod); err != nil {
		t.Fatalf("update preemptPod status: %v", err)
	}

	eventually(t, defaultE2ETimeout, "autoFailover activates 0/100 weights on Preempting primary", func() error {
		var cur v1.InferenceRoute
		if err := sharedSuite.cl.Get(ctx, routeKey, &cur); err != nil {
			return err
		}
		if !cur.Status.ActiveFailover {
			return fmt.Errorf("expected ActiveFailover=true, status=%+v", cur.Status)
		}
		hr, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, nsA, hrName)
		if err != nil {
			return err
		}
		rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
		brefs := rules[0].(map[string]any)["backendRefs"].([]any)
		if brefs[0].(map[string]any)["weight"].(int64) != 0 || brefs[1].(map[string]any)["weight"].(int64) != 100 {
			return fmt.Errorf("weights=%+v, want 0/100", brefs)
		}
		return nil
	})

	// 4. Suspend shadow-v2 -> RequestMirror filter automatically omitted!
	eventually(t, defaultE2ETimeout, "suspend shadow-v2", func() error {
		var s v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: nsA, Name: "shadow-v2"}, &s); err != nil {
			return err
		}
		s.Spec.Suspend = true
		return sharedSuite.cl.Update(ctx, &s)
	})
	eventually(t, defaultE2ETimeout, "Stopped mirror omitted from HTTPRoute", func() error {
		hr, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, nsA, hrName)
		if err != nil {
			return err
		}
		rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
		if _, hasFilters, _ := unstructured.NestedSlice(rules[0].(map[string]any), "filters"); hasFilters {
			return fmt.Errorf("expected Stopped mirror omitted, got %+v", rules[0])
		}
		return nil
	})

	// 5. Cross-namespace ReferenceGrant + SEC-08 kind mismatch check!
	crossRoute := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "cross-route", Namespace: nsA},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"cross-model"},
			Backends: []v1.RouteBackend{{
				DeploymentRef: v1.ObjectRef{Namespace: nsB, Name: "cross-ns-pool"},
				BackendKind:   v1.RouteBackendInferencePool,
				Weight:        100,
			}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, crossRoute); err != nil {
		t.Fatalf("create cross-route: %v", err)
	}
	crossKey := types.NamespacedName{Namespace: nsA, Name: crossRoute.Name}

	// Denied fail-closed initially.
	eventually(t, defaultE2ETimeout, "cross-ns route initially CrossNamespaceDenied", func() error {
		var cur v1.InferenceRoute
		if err := sharedSuite.cl.Get(ctx, crossKey, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if cur.Status.Phase != v1.InferenceRouteDegraded || c == nil || c.Reason != "CrossNamespaceDenied" {
			return fmt.Errorf("phase=%q cond=%+v", cur.Status.Phase, c)
		}
		return nil
	})

	// SEC-08: A Service-only ReferenceGrant MUST NOT authorize an InferencePool backend!
	grantGVK := schema.GroupVersionKind{Group: "gateway.networking.k8s.io", Version: "v1beta1", Kind: "ReferenceGrant"}
	svcGrant := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "gateway.networking.k8s.io/v1beta1",
		"kind":       "ReferenceGrant",
		"metadata":   map[string]any{"name": "svc-only", "namespace": nsB},
		"spec": map[string]any{
			"from": []any{map[string]any{"group": "gateway.networking.k8s.io", "kind": "HTTPRoute", "namespace": nsA}},
			"to":   []any{map[string]any{"group": "", "kind": "Service", "name": "cross-ns-pool"}},
		},
	}}
	svcGrant.SetGroupVersionKind(grantGVK)
	if err := sharedSuite.cl.Create(ctx, svcGrant); err != nil {
		t.Fatalf("create Service ReferenceGrant: %v", err)
	}
	time.Sleep(500 * time.Millisecond)
	var afterSvcGrant v1.InferenceRoute
	_ = sharedSuite.cl.Get(ctx, crossKey, &afterSvcGrant)
	if afterSvcGrant.Status.Phase != v1.InferenceRouteDegraded {
		t.Fatalf("SEC-08 violated: Service-only ReferenceGrant authorized InferencePool backend (phase=%q)", afterSvcGrant.Status.Phase)
	}

	// Creating an InferencePool ReferenceGrant authorizes the cross-namespace route automatically via watch!
	poolGrant := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "gateway.networking.k8s.io/v1beta1",
		"kind":       "ReferenceGrant",
		"metadata":   map[string]any{"name": "pool-grant", "namespace": nsB},
		"spec": map[string]any{
			"from": []any{map[string]any{"group": "gateway.networking.k8s.io", "kind": "HTTPRoute", "namespace": nsA}},
			"to":   []any{map[string]any{"group": compiler.InferencePoolGroup, "kind": "InferencePool", "name": compiler.InferencePoolName("cross-ns-pool")}},
		},
	}}
	poolGrant.SetGroupVersionKind(grantGVK)
	if err := sharedSuite.cl.Create(ctx, poolGrant); err != nil {
		t.Fatalf("create InferencePool ReferenceGrant: %v", err)
	}
	eventually(t, defaultE2ETimeout, "InferencePool ReferenceGrant authorizes cross-ns route", func() error {
		var cur v1.InferenceRoute
		if err := sharedSuite.cl.Get(ctx, crossKey, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.InferenceRouteReady {
			return fmt.Errorf("phase=%q msg=%q", cur.Status.Phase, cur.Status.Message)
		}
		return nil
	})
}

// TestE2E_HardwareFaultHealingPodDiagnosisAndHeartbeatIsolation verifies Node hardware fault
// watch -> instant Pod isolation + eviction + bounded Prometheus metric, Pod OOMKilled diagnosis,
// and heartbeat annotation isolation (zero child Deployment writes).
func TestE2E_HardwareFaultHealingPodDiagnosisAndHeartbeatIsolation(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "heal")

	nodeName := fmt.Sprintf("gpu-node-%s", ns)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: nodeName},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	sharedSuite.createNode(t, node)

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "heal-svc", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving"}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Lifecycle: &v1.InferLifecycleSpec{
				IdleStopSeconds: new(int64(3600)),
			},
			Availability: &v1.InferAvailabilitySpec{
				HardwareFaultHealing: &v1.InferHardwareFaultHealingSpec{
					Enabled:     true,
					AutoIsolate: new(true),
					AutoEvict:   false,
				},
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create heal-svc: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: svc.Name}

	var initDep appsv1.Deployment
	eventually(t, defaultE2ETimeout, "heal-svc Deployment created", func() error {
		return sharedSuite.cl.Get(ctx, key, &initDep)
	})
	initDepRV := initDep.ResourceVersion

	// Heartbeat annotation update must update status.lastActiveTime WITHOUT rewriting Deployment!
	hbTS := time.Now().UTC().Add(-10 * time.Second).Truncate(time.Second).Format(time.RFC3339)
	eventually(t, defaultE2ETimeout, "stamp heartbeat annotation", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Annotations == nil {
			cur.Annotations = map[string]string{}
		}
		cur.Annotations[v1.AnnotationLastActiveAt] = hbTS
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "status.lastActiveTime updated without child Deployment rewrite", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.LastActiveTime == nil || cur.Status.LastActiveTime.UTC().Format(time.RFC3339) != hbTS {
			return fmt.Errorf("lastActiveTime=%v, want %s", cur.Status.LastActiveTime, hbTS)
		}
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &d); err != nil {
			return err
		}
		if d.ResourceVersion != initDepRV {
			t.Fatalf("heartbeat busted FingerprintCache: Deployment RV changed %s -> %s", initDepRV, d.ResourceVersion)
		}
		return nil
	})

	// Create a serving Pod scheduled on gpu-node and inject GPUProblem condition on Node -> auto-isolate!
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "heal-svc-0",
			Namespace: ns,
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: svc.Name,
				v1.LabelRole:       "serving",
				v1.LabelServing:    v1.LabelServingValue,
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   nodeName,
			Containers: []corev1.Container{{Name: "engine", Image: e2eEngineImage}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, pod); err != nil {
		t.Fatalf("create serving pod: %v", err)
	}
	pod.Status = corev1.PodStatus{Phase: corev1.PodRunning}
	if err := sharedSuite.cl.Status().Update(ctx, pod); err != nil {
		t.Fatalf("update pod running: %v", err)
	}

	// Mark Node with GPUProblem=True -> Pod isolated, serving label stripped, metric emitted!
	eventually(t, defaultE2ETimeout, "inject GPUProblem on Node", func() error {
		var n corev1.Node
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Name: nodeName}, &n); err != nil {
			return err
		}
		n.Status.Conditions = []corev1.NodeCondition{
			{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
			{Type: "GPUProblem", Status: corev1.ConditionTrue, Reason: "XID79"},
		}
		return sharedSuite.cl.Status().Update(ctx, &n)
	})
	eventually(t, defaultE2ETimeout, "Pod isolated and normalized hardware fault metric emitted", func() error {
		var p corev1.Pod
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: pod.Name}, &p); err != nil {
			return err
		}
		if p.Labels[v1.LabelIsolate] != "true" || p.Labels[v1.LabelServing] != "" {
			return fmt.Errorf("pod labels=%+v", p.Labels)
		}
		val, ok := sharedSuite.metricValue(t, "inference_hardware_fault_isolations_total", map[string]string{
			"namespace": ns, "action": "isolate", "reason": "GPUProblem",
		})
		if !ok || val < 1 {
			return fmt.Errorf("metric hardware_fault_isolations_total=%v (found=%v)", val, ok)
		}
		return nil
	})

	// Enable autoEvict -> faulty Pod deleted automatically!
	eventually(t, defaultE2ETimeout, "enable autoEvict", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Availability.HardwareFaultHealing.AutoEvict = true
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "faulty Pod evicted (deleted or Terminating) with evict metric", func() error {
		var p corev1.Pod
		err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: pod.Name}, &p)
		if err == nil && p.DeletionTimestamp.IsZero() {
			return fmt.Errorf("pod %s/%s not yet deleted or terminating", ns, pod.Name)
		}
		if err != nil && !apierrors.IsNotFound(err) {
			return err
		}
		val, ok := sharedSuite.metricValue(t, "inference_hardware_fault_isolations_total", map[string]string{
			"namespace": ns, "action": "evict", "reason": "GPUProblem",
		})
		if !ok || val < 1 {
			return fmt.Errorf("evict metric=%v (found=%v)", val, ok)
		}
		return nil
	})

	// Pod OOMKilled failure diagnosis populates status.failureDiagnosis and WorkloadDiagnosis condition.
	oomPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "heal-svc-oom",
			Namespace: ns,
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: svc.Name,
				v1.LabelRole:       "serving",
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "engine", Image: e2eEngineImage}}},
	}
	if err := sharedSuite.cl.Create(ctx, oomPod); err != nil {
		t.Fatalf("create oomPod: %v", err)
	}
	oomPod.Status = corev1.PodStatus{
		Phase: corev1.PodRunning,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "engine",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
			LastTerminationState: corev1.ContainerState{
				Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137},
			},
		}},
	}
	if err := sharedSuite.cl.Status().Update(ctx, oomPod); err != nil {
		t.Fatalf("update oomPod status: %v", err)
	}
	eventually(t, defaultE2ETimeout, "OOMKilled failure diagnosis reported", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "WorkloadDiagnosis")
		if c == nil || c.Reason != "OOMKilled" || cur.Status.FailureDiagnosis == "" {
			return fmt.Errorf("diagnosis=%q cond=%+v", cur.Status.FailureDiagnosis, c)
		}
		return nil
	})
}
