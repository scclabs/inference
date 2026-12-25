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

package controller

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

type recordedEvent struct {
	regarding runtime.Object
	related   runtime.Object
	eventType string
	reason    string
	action    string
	message   string
}

type spyEventRecorder struct {
	events.EventRecorder
	mu     sync.Mutex
	events []recordedEvent
}

func newSpyEventRecorder() *spyEventRecorder {
	return &spyEventRecorder{EventRecorder: events.NewFakeRecorder(64)}
}

func (s *spyEventRecorder) Eventf(regarding, related runtime.Object, eventtype, reason, action, note string, args ...any) {
	s.mu.Lock()
	s.events = append(s.events, recordedEvent{
		regarding: regarding,
		related:   related,
		eventType: eventtype,
		reason:    reason,
		action:    action,
		message:   fmt.Sprintf(note, args...),
	})
	s.mu.Unlock()
	s.EventRecorder.Eventf(regarding, related, eventtype, reason, action, note, args...)
}

func (s *spyEventRecorder) snapshot() []recordedEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]recordedEvent, len(s.events))
	copy(out, s.events)
	return out
}

func newRolesStatusScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := securityTestScheme(t)
	for _, gvk := range []schema.GroupVersionKind{
		compiler.LeaderWorkerSetGVK,
		compiler.ScaledObjectGVK,
		compiler.HTTPScaledObjectGVK,
		compiler.InferencePoolGVK,
	} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(
			schema.GroupVersionKind{Group: gvk.Group, Version: gvk.Version, Kind: gvk.Kind + "List"},
			&unstructured.UnstructuredList{},
		)
	}
	return s
}

func TestLiveWebhookResourceReadbackIntoStatusRolesAndTotalGPUs(t *testing.T) {
	ctx := context.Background()
	s := newRolesStatusScheme(t)

	t.Run("Deployment mutated by external Mutating Webhook", func(t *testing.T) {
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "webhook-injected",
				Namespace:  "ai",
				UID:        "uid-webhook-dep",
				Generation: 1,
			},
			Spec: v1.InferenceDeploymentSpec{
				Engine:          v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
				RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
				Roles: []v1.RoleSpec{{
					Name:      "serving",
					Kind:      v1.RoleKindServing,
					Replicas:  2,
					PodLabels: map[string]string{"gpu-pool.example.com/profile": "h200-4x"},
				}},
			},
		}

		cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc).WithStatusSubresource(svc).Build()
		r := &InferenceDeploymentReconciler{
			Client:                    cl,
			APIReader:                 cl,
			Scheme:                    s,
			Fingerprints:              NewFingerprintCache(),
			OmitDefaultResources:      true,
			DisableGatewayIntegration: true,
			DisableKEDAIntegration:    true,
			DisableGangIntegration:    true,
		}
		req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(svc)}

		// 1. Initial reconcile creates Deployment without GPUs.
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("initial reconcile: %v", err)
		}
		var got v1.InferenceDeployment
		if err := cl.Get(ctx, req.NamespacedName, &got); err != nil {
			t.Fatalf("get deployment CR: %v", err)
		}
		if got.Status.ResolvedTotalGPUs != 0 || len(got.Status.Roles) != 1 || got.Status.Roles[0].GPUs != 0 {
			t.Fatalf("expected 0 initial GPUs before webhook mutation, got total=%d roles=%+v",
				got.Status.ResolvedTotalGPUs, got.Status.Roles)
		}

		// 2. Simulate external Mutating Webhook injecting GPU/CPU/Memory resources & gpu.product nodeSelector
		//    directly onto the live Deployment (FingerprintCache stays warm, mirroring real controller).
		var dep appsv1.Deployment
		if err := cl.Get(ctx, req.NamespacedName, &dep); err != nil {
			t.Fatalf("get live Deployment: %v", err)
		}
		injectedRes := corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("32"),
			corev1.ResourceMemory: resource.MustParse("256Gi"),
			"nvidia.com/gpu":      resource.MustParse("4"),
		}
		dep.Spec.Template.Spec.Containers[0].Resources = corev1.ResourceRequirements{
			Requests: injectedRes.DeepCopy(),
			Limits:   injectedRes.DeepCopy(),
		}
		dep.Spec.Template.Spec.NodeSelector = map[string]string{
			"nvidia.com/gpu.product": "NVIDIA-H200-SXM",
		}
		if err := cl.Update(ctx, &dep); err != nil {
			t.Fatalf("simulate webhook mutation on Deployment: %v", err)
		}

		// Verify informer cache transform preserves webhook-injected Resources & NodeSelector.
		transformed, err := transformCachedDeployment(dep.DeepCopy())
		if err != nil {
			t.Fatalf("transformCachedDeployment: %v", err)
		}
		cachedDep := transformed.(*appsv1.Deployment)
		if cachedDep.Spec.Template.Spec.NodeSelector["nvidia.com/gpu.product"] != "NVIDIA-H200-SXM" {
			t.Fatalf("transformCachedDeployment dropped nodeSelector: %+v", cachedDep.Spec.Template.Spec.NodeSelector)
		}
		if q := cachedDep.Spec.Template.Spec.Containers[0].Resources.Limits["nvidia.com/gpu"]; q.Value() != 4 {
			t.Fatalf("transformCachedDeployment dropped gpu limit: %+v", cachedDep.Spec.Template.Spec.Containers)
		}

		// 3. Reconcile reads back live Deployment resources & gpuType into status.roles[] and status.resolvedTotalGPUs.
		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("reconcile after webhook mutation: %v", err)
		}
		if err := cl.Get(ctx, req.NamespacedName, &got); err != nil {
			t.Fatalf("get updated CR: %v", err)
		}
		if got.Status.ResolvedTotalGPUs != 8 {
			t.Fatalf("status.resolvedTotalGPUs = %d, want 8 (4 GPUs x 2 replicas)", got.Status.ResolvedTotalGPUs)
		}
		if len(got.Status.Roles) != 1 {
			t.Fatalf("len(status.roles) = %d, want 1", len(got.Status.Roles))
		}
		rs := got.Status.Roles[0]
		if rs.Name != "serving" || rs.Kind != v1.RoleKindServing || rs.WorkloadKind != compiler.WorkloadKindDeployment ||
			rs.GPUType != "NVIDIA-H200-SXM" || rs.GPUs != 4 {
			t.Fatalf("unexpected status.roles[0]: %+v", rs)
		}
		if rs.Resources[corev1.ResourceCPU] != resource.MustParse("32") ||
			rs.Resources[corev1.ResourceMemory] != resource.MustParse("256Gi") ||
			rs.Resources["nvidia.com/gpu"] != resource.MustParse("4") {
			t.Fatalf("status.roles[0].resources = %+v, want cpu=32 mem=256Gi gpu=4", rs.Resources)
		}
		// User spec MUST remain untouched.
		if len(got.Spec.Roles[0].Resources) != 0 {
			t.Fatalf("user spec was mutated: role.resources=%+v", got.Spec.Roles[0].Resources)
		}
	})

	t.Run("LeaderWorkerSet mutated by external Mutating Webhook", func(t *testing.T) {
		groupSize := int32(2)
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "webhook-lws",
				Namespace:  "ai",
				UID:        "uid-webhook-lws",
				Generation: 1,
			},
			Spec: v1.InferenceDeploymentSpec{
				Engine:          v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
				RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
				Roles: []v1.RoleSpec{{
					Name:         "serving",
					Kind:         v1.RoleKindServing,
					WorkloadMode: v1.RoleWorkloadMultiNode,
					Replicas:     2,
					Parallelism:  &v1.ParallelismSpec{TP: 8, PP: 2, GroupSize: &groupSize},
				}},
			},
		}

		cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc).WithStatusSubresource(svc).Build()
		r := &InferenceDeploymentReconciler{
			Client:                    cl,
			APIReader:                 cl,
			Scheme:                    s,
			Fingerprints:              NewFingerprintCache(),
			OmitDefaultResources:      true,
			DisableGatewayIntegration: true,
			DisableKEDAIntegration:    true,
			DisableGangIntegration:    true,
		}
		req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(svc)}

		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("initial LWS reconcile: %v", err)
		}

		lws := &unstructured.Unstructured{}
		lws.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
		lwsKey := types.NamespacedName{Namespace: "ai", Name: svc.Name + "-lws"}
		if err := cl.Get(ctx, lwsKey, lws); err != nil {
			t.Fatalf("get LWS: %v", err)
		}
		if err := unstructured.SetNestedStringMap(lws.Object, map[string]string{
			"amd.com/gpu.product": "AMD-MI300X",
		}, "spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "nodeSelector"); err != nil {
			t.Fatalf("set LWS nodeSelector: %v", err)
		}
		containers, _, _ := unstructured.NestedSlice(lws.Object,
			"spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "containers")
		eng := containers[0].(map[string]any)
		eng["resources"] = map[string]any{
			"limits": map[string]any{
				"cpu":         "64",
				"memory":      "512Gi",
				"amd.com/gpu": "8",
			},
		}
		if err := unstructured.SetNestedSlice(lws.Object, containers,
			"spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "containers"); err != nil {
			t.Fatalf("set LWS containers: %v", err)
		}
		if err := cl.Update(ctx, lws); err != nil {
			t.Fatalf("update LWS with webhook mutation: %v", err)
		}

		if _, err := r.Reconcile(ctx, req); err != nil {
			t.Fatalf("reconcile after LWS webhook mutation: %v", err)
		}
		var got v1.InferenceDeployment
		if err := cl.Get(ctx, req.NamespacedName, &got); err != nil {
			t.Fatalf("get LWS CR: %v", err)
		}
		if got.Status.ResolvedTotalGPUs != 32 {
			t.Fatalf("LWS status.resolvedTotalGPUs = %d, want 32 (8 GPUs x 2 groups x 2 pods)", got.Status.ResolvedTotalGPUs)
		}
		if len(got.Status.Roles) != 1 || got.Status.Roles[0].GPUType != "AMD-MI300X" || got.Status.Roles[0].GPUs != 8 {
			t.Fatalf("unexpected LWS status.roles: %+v", got.Status.Roles)
		}
	})
}

func TestStatusStartingStepWorkerSummaryAndEndpoints(t *testing.T) {
	ctx := context.Background()
	s := newRolesStatusScheme(t)

	metricsPort := []v1.ContainerPortSpec{{
		Name:          "metrics",
		ContainerPort: 9091,
		AppProtocol:   "http",
		Expose:        true,
	}}
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "coldstart-pd",
			Namespace:  "ai",
			UID:        "uid-coldstart",
			Generation: 1,
		},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage, ServingPort: 8080},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDedicated},
			Discovery:       &v1.InferDiscoverySpec{HeadlessService: true},
			Sidecars: []v1.SidecarSpec{{
				AuxContainerSpec: v1.AuxContainerSpec{
					Name:  "lora-sync",
					Image: "ghcr.io/example/lora-sync:v1",
				},
				Ports: []v1.ContainerPortSpec{{
					Name:          "lora-ctl",
					ContainerPort: 9100,
					AppProtocol:   "http",
					Expose:        true,
				}},
			}},
			Roles: []v1.RoleSpec{
				{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 1, Ports: metricsPort},
				{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 2, Ports: metricsPort},
			},
		},
	}

	mkPod := func(name, role, nodeName string, phase corev1.PodPhase, ready bool, waitingReason string) *corev1.Pod {
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "ai",
				Labels: map[string]string{
					v1.LabelManagedBy:  v1.ManagedBy,
					v1.LabelDeployment: svc.Name,
					v1.LabelRole:       role,
				},
			},
			Spec:   corev1.PodSpec{NodeName: nodeName},
			Status: corev1.PodStatus{Phase: phase},
		}
		if ready {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
		}
		if waitingReason != "" {
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:  "engine",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: waitingReason}},
			}}
		}
		return p
	}

	// Include an EPP pod and a terminating pod to ensure neither pollutes workerSummary.
	eppPod := mkPod("coldstart-pd-epp-0", "epp", "node-1", corev1.PodRunning, true, "")
	termPod := mkPod("coldstart-pd-decode-old", "decode", "node-1", corev1.PodRunning, false, "")
	now := metav1.NewTime(time.Now())
	termPod.DeletionTimestamp = &now
	termPod.Finalizers = []string{"example.com/hold"}

	podPrefill := mkPod("coldstart-pd-prefill-0", "prefill", "", corev1.PodPending, false, "")
	podDecode0 := mkPod("coldstart-pd-decode-0", "decode", "node-2", corev1.PodRunning, true, "")
	podDecode1 := mkPod("coldstart-pd-decode-1", "decode", "node-3", corev1.PodPending, false, "PullImage")

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(svc, eppPod, termPod, podPrefill, podDecode0, podDecode1).
		WithIndex(&corev1.Pod{}, podServiceIndex, indexPodService).
		WithStatusSubresource(svc).
		Build()

	updatePod := func(p *corev1.Pod) {
		t.Helper()
		desiredStatus := p.Status
		if err := cl.Update(ctx, p); err != nil {
			t.Fatalf("update pod %s spec: %v", p.Name, err)
		}
		p.Status = desiredStatus
		if err := cl.Status().Update(ctx, p); err != nil {
			t.Fatalf("update pod %s status: %v", p.Name, err)
		}
	}

	r := &InferenceDeploymentReconciler{
		Client:                      cl,
		APIReader:                   cl,
		Scheme:                      s,
		Fingerprints:                NewFingerprintCache(),
		DisableKEDAIntegration:      true,
		DisableGangIntegration:      true,
		DisableHardwareFaultHealing: true,
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(svc)}

	// 1. Earliest blocking step across pods: prefill has no nodeName -> AllocatingResources beats PullImage.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile step AllocatingResources: %v", err)
	}
	var got v1.InferenceDeployment
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.Phase != v1.DeploymentPhaseStarting || got.Status.StartingStep != v1.StepAllocatingResources {
		t.Fatalf("phase=%q startingStep=%q, want Starting/%s", got.Status.Phase, got.Status.StartingStep, v1.StepAllocatingResources)
	}
	wantWS := v1.WorkerSummary{Total: 3, Pending: 2, Running: 1, Ready: 1, Failed: 0}
	if got.Status.WorkerSummary == nil || *got.Status.WorkerSummary != wantWS {
		t.Fatalf("workerSummary = %+v, want %+v", got.Status.WorkerSummary, wantWS)
	}

	// Verify native sidecar rendered in InitContainers with RestartPolicy=Always.
	var prefillDep appsv1.Deployment
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: "coldstart-pd-prefill"}, &prefillDep); err != nil {
		t.Fatalf("get prefill Deployment: %v", err)
	}
	if len(prefillDep.Spec.Template.Spec.InitContainers) != 1 ||
		prefillDep.Spec.Template.Spec.InitContainers[0].Name != "lora-sync" ||
		prefillDep.Spec.Template.Spec.InitContainers[0].RestartPolicy == nil ||
		*prefillDep.Spec.Template.Spec.InitContainers[0].RestartPolicy != corev1.ContainerRestartPolicyAlways {
		t.Fatalf("expected native sidecar in InitContainers with RestartPolicy=Always, got %+v",
			prefillDep.Spec.Template.Spec.InitContainers)
	}

	// Verify status.endpoints[] contains primary http, role internal services, workers headless, epp, and exposed ports.
	epByName := make(map[string]v1.ServiceEndpoint, len(got.Status.Endpoints))
	for _, ep := range got.Status.Endpoints {
		key := ep.Name
		if ep.Role != "" && ep.Name != ep.Role {
			key = ep.Role + "/" + ep.Name
		}
		epByName[key] = ep
	}
	for _, want := range []struct {
		key string
		url string
	}{
		{"http", "http://coldstart-pd.ai.svc:8080"},
		{"prefill", "http://coldstart-pd-prefill.ai.svc:8080"},
		{"decode", "http://coldstart-pd-decode.ai.svc:8080"},
		{"workers", "http://coldstart-pd-workers.ai.svc:8080"},
		{"epp", "grpc://coldstart-pd-epp.ai.svc:9002"},
		{"prefill/metrics", "http://coldstart-pd-prefill-metrics.ai.svc:9091"},
		{"decode/metrics", "http://coldstart-pd-decode-metrics.ai.svc:9091"},
		{"prefill/lora-ctl", "http://coldstart-pd-prefill-lora-ctl.ai.svc:9100"},
	} {
		ep, ok := epByName[want.key]
		if !ok || ep.URL != want.url {
			t.Fatalf("endpoint[%q] = %+v (found=%v), want URL %q (all=%+v)", want.key, ep, ok, want.url, got.Status.Endpoints)
		}
	}

	// 2. Schedule prefill onto node-1 (ContainerCreating), decode-1 stays PullImage -> PullingImage wins (rank 2 < rank 3).
	podPrefill.Spec.NodeName = "node-1"
	podPrefill.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  "engine",
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}},
	}}
	updatePod(podPrefill)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile step PullingImage: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.StartingStep != v1.StepPullingImage {
		t.Fatalf("startingStep = %q, want %s", got.Status.StartingStep, v1.StepPullingImage)
	}

	// 3. decode-1 moves to Running (not Ready), prefill still ContainerCreating -> MountingStorage wins (rank 3 < rank 4).
	podDecode1.Status.Phase = corev1.PodRunning
	podDecode1.Status.ContainerStatuses = nil
	updatePod(podDecode1)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile step MountingStorage: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.StartingStep != v1.StepMountingStorage {
		t.Fatalf("startingStep = %q, want %s", got.Status.StartingStep, v1.StepMountingStorage)
	}

	// 4. prefill becomes Running (not Ready) -> StartingContainers; workerSummary shows Running=3, Ready=1.
	podPrefill.Status.Phase = corev1.PodRunning
	podPrefill.Status.ContainerStatuses = nil
	updatePod(podPrefill)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile step StartingContainers: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.StartingStep != v1.StepStartingContainers {
		t.Fatalf("startingStep = %q, want %s", got.Status.StartingStep, v1.StepStartingContainers)
	}
	wantWSRunning := v1.WorkerSummary{Total: 3, Pending: 0, Running: 3, Ready: 1, Failed: 0}
	if got.Status.WorkerSummary == nil || *got.Status.WorkerSummary != wantWSRunning {
		t.Fatalf("workerSummary = %+v, want %+v", got.Status.WorkerSummary, wantWSRunning)
	}

	// 5. Verify transformCachedPod-stripped Pods produce identical StartingStep and WorkerSummary.
	strippedPods := make([]corev1.Pod, 0, 5)
	for _, p := range []*corev1.Pod{eppPod, termPod, podPrefill, podDecode0, podDecode1} {
		out, err := transformCachedPod(p.DeepCopy())
		if err != nil {
			t.Fatalf("transformCachedPod(%s): %v", p.Name, err)
		}
		strippedPods = append(strippedPods, *out.(*corev1.Pod))
	}
	directSummary := DiagnoseServicePods(strippedPods)
	if directSummary.StartingStep != v1.StepStartingContainers || directSummary.WorkerSummary == nil || *directSummary.WorkerSummary != wantWSRunning {
		t.Fatalf("DiagnoseServicePods mismatch: step=%q ws=%+v", directSummary.StartingStep, directSummary.WorkerSummary)
	}

	// 6. All Deployments Ready -> Phase=Ready and StartingStep cleared.
	for _, item := range []struct {
		name string
		rep  int32
	}{
		{"coldstart-pd-prefill", 1},
		{"coldstart-pd-decode", 2},
	} {
		var d appsv1.Deployment
		_ = cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: item.name}, &d)
		d.Status.Replicas = item.rep
		d.Status.ReadyReplicas = item.rep
		d.Status.UpdatedReplicas = item.rep
		_ = cl.Status().Update(ctx, &d)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile Ready: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.Phase != v1.DeploymentPhaseReady || got.Status.StartingStep != "" {
		t.Fatalf("phase=%q startingStep=%q, want Ready/empty", got.Status.Phase, got.Status.StartingStep)
	}

	// 7. Suspend clears status.endpoints.
	got.Spec.Suspend = true
	got.Generation = 2
	if err := cl.Update(ctx, &got); err != nil {
		t.Fatalf("suspend update: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile suspended: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.Phase != v1.DeploymentPhaseStopped || len(got.Status.Endpoints) != 0 {
		t.Fatalf("suspended status: phase=%q endpoints=%+v, want Stopped/empty", got.Status.Phase, got.Status.Endpoints)
	}
}

func TestDynamicRoleRemovalRenameOrphanPruning(t *testing.T) {
	ctx := context.Background()
	s := newRolesStatusScheme(t)

	minRep := int32(1)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "dyn-roles",
			Namespace:  "ai",
			UID:        "uid-dyn-roles",
			Generation: 1,
		},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Availability: &v1.InferAvailabilitySpec{
				PDB: &v1.InferPDBSpec{Enabled: true, MinAvailable: "1"},
			},
			Roles: []v1.RoleSpec{
				{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 1},
				{
					Name:     "decode",
					Kind:     v1.RoleKindDecode,
					Replicas: 1,
					Autoscaling: &v1.AutoscalingSpec{
						MinReplicas:                &minRep,
						MaxReplicas:                4,
						ScaleUpQueueDepthThreshold: 8,
					},
				},
				{
					Name:     "encoder",
					Kind:     v1.RoleKindWorker,
					Replicas: 1,
					Ports: []v1.ContainerPortSpec{{
						Name:          "metrics",
						ContainerPort: 9095,
						Expose:        true,
					}},
				},
				{
					Name:         "multi",
					Kind:         v1.RoleKindWorker,
					WorkloadMode: v1.RoleWorkloadMultiNode,
					Replicas:     1,
					Parallelism:  &v1.ParallelismSpec{TP: 2, PP: 2},
				},
				{Name: "router", Kind: v1.RoleKindRouter, Replicas: 1},
			},
		},
	}

	// Unowned Deployment carrying the same deployment label MUST NOT be pruned.
	foreignDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "dyn-roles-foreign",
			Namespace: "ai",
			Labels:    map[string]string{v1.LabelDeployment: svc.Name},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc, foreignDep).WithStatusSubresource(svc).Build()
	r := &InferenceDeploymentReconciler{
		Client:                    cl,
		APIReader:                 cl,
		Scheme:                    s,
		Fingerprints:              NewFingerprintCache(),
		DisableGatewayIntegration: true,
		DisableGangIntegration:    true,
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(svc)}

	// 1. Initial reconcile creates Deployments, LWS, Services, PDBs, and ScaledObject for all 5 roles.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	for _, depName := range []string{"dyn-roles-prefill", "dyn-roles-decode", "dyn-roles-encoder", "dyn-roles-router"} {
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: depName}, &appsv1.Deployment{}); err != nil {
			t.Fatalf("expected Deployment %s: %v", depName, err)
		}
	}
	for _, svcName := range []string{
		"dyn-roles", "dyn-roles-prefill", "dyn-roles-decode",
		"dyn-roles-encoder", "dyn-roles-encoder-metrics", "dyn-roles-multi",
	} {
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: svcName}, &corev1.Service{}); err != nil {
			t.Fatalf("expected Service %s: %v", svcName, err)
		}
	}
	for _, role := range []string{"prefill", "decode", "encoder", "multi", "router"} {
		pdbName := svc.Name + "-" + role + "-pdb"
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: pdbName}, &policyv1.PodDisruptionBudget{}); err != nil {
			t.Fatalf("expected PDB %s: %v", pdbName, err)
		}
	}
	lwsObj := &unstructured.Unstructured{}
	lwsObj.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: "dyn-roles-multi-lws"}, lwsObj); err != nil {
		t.Fatalf("expected LWS dyn-roles-multi-lws: %v", err)
	}
	soObj := &unstructured.Unstructured{}
	soObj.SetGroupVersionKind(compiler.ScaledObjectGVK)
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: "dyn-roles-decode-keda"}, soObj); err != nil {
		t.Fatalf("expected ScaledObject dyn-roles-decode-keda: %v", err)
	}

	// 2. Mutate roles: rename encoder -> vision (no exposed port), remove router & multi, disable decode autoscaling.
	var cur v1.InferenceDeployment
	_ = cl.Get(ctx, req.NamespacedName, &cur)
	cur.Generation = 2
	cur.Spec.Roles = []v1.RoleSpec{
		{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 1},
		{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 1},
		{Name: "vision", Kind: v1.RoleKindWorker, Replicas: 1},
	}
	if err := cl.Update(ctx, &cur); err != nil {
		t.Fatalf("update roles: %v", err)
	}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile after role rename/removal: %v", err)
	}

	// Verify orphans pruned via KeepDeployments / KeepServices / KeepPDBs / KeepLWS / KeepScaledObjects.
	for _, depName := range []string{"dyn-roles-encoder", "dyn-roles-router"} {
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: depName}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected orphan Deployment %s pruned (NotFound), got err=%v", depName, err)
		}
	}
	for _, svcName := range []string{"dyn-roles-encoder", "dyn-roles-encoder-metrics", "dyn-roles-multi"} {
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: svcName}, &corev1.Service{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected orphan Service %s pruned (NotFound), got err=%v", svcName, err)
		}
	}
	for _, role := range []string{"encoder", "multi", "router"} {
		pdbName := svc.Name + "-" + role + "-pdb"
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: pdbName}, &policyv1.PodDisruptionBudget{}); !apierrors.IsNotFound(err) {
			t.Fatalf("expected orphan PDB %s pruned (NotFound), got err=%v", pdbName, err)
		}
	}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: "dyn-roles-multi-lws"}, lwsObj); !apierrors.IsNotFound(err) {
		t.Fatalf("expected orphan LWS dyn-roles-multi-lws pruned (NotFound), got err=%v", err)
	}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: "dyn-roles-decode-keda"}, soObj); !apierrors.IsNotFound(err) {
		t.Fatalf("expected orphan ScaledObject dyn-roles-decode-keda pruned (NotFound), got err=%v", err)
	}

	// Verify active & renamed roles exist and foreign Deployment is untouched.
	for _, depName := range []string{"dyn-roles-prefill", "dyn-roles-decode", "dyn-roles-vision", "dyn-roles-foreign"} {
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: depName}, &appsv1.Deployment{}); err != nil {
			t.Fatalf("expected Deployment %s to remain present: %v", depName, err)
		}
	}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: "dyn-roles-vision"}, &corev1.Service{}); err != nil {
		t.Fatalf("expected renamed role Service dyn-roles-vision: %v", err)
	}
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: svc.Name + "-vision-pdb"}, &policyv1.PodDisruptionBudget{}); err != nil {
		t.Fatalf("expected renamed role PDB dyn-roles-vision-pdb: %v", err)
	}
}

func TestFaultHealingEmitsSuspectedNodeFaultWarningEventWithRelatedNode(t *testing.T) {
	ctx := context.Background()
	s := newFeaturesScheme(t)

	badNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-node-xid79"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				{Type: corev1.NodeConditionType("GPUProblem"), Status: corev1.ConditionTrue, Reason: "Xid79FallenOffBus"},
			},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen-decode-0",
			Namespace: "ai",
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: "qwen-pd",
				v1.LabelRole:       "decode",
				v1.LabelServing:    v1.LabelServingValue,
				v1.LabelPDRole:     v1.LabelPDRoleDecode,
			},
		},
		Spec:   corev1.PodSpec{NodeName: badNode.Name},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen-pd", Namespace: "ai", UID: "uid-qwen-pd"},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Image: testEngineImage},
			Roles:  []v1.RoleSpec{{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 1}},
			Availability: &v1.InferAvailabilitySpec{
				HardwareFaultHealing: &v1.InferHardwareFaultHealingSpec{
					Enabled:   true,
					AutoEvict: false,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(badNode, pod, svc).WithStatusSubresource(svc).Build()
	rec := newSpyEventRecorder()
	r := &InferenceDeploymentReconciler{
		Client:    cl,
		APIReader: cl,
		Scheme:    s,
		Recorder:  rec,
	}

	isolated, _, summary, err := r.reconcileHardwareFaultHealing(ctx, svc, []corev1.Pod{*pod})
	if err != nil {
		t.Fatalf("reconcileHardwareFaultHealing: %v", err)
	}
	if isolated != 1 || !strings.Contains(summary, "GPUProblem") {
		t.Fatalf("got isolated=%d summary=%q, want 1 and GPUProblem", isolated, summary)
	}

	// Verify Pod was isolated and serving/pd-role labels stripped.
	var gotPod corev1.Pod
	if err := cl.Get(ctx, client.ObjectKeyFromObject(pod), &gotPod); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if gotPod.Labels[v1.LabelIsolate] != "true" {
		t.Fatalf("expected isolated=true label, got %+v", gotPod.Labels)
	}
	if _, has := gotPod.Labels[v1.LabelServing]; has {
		t.Fatalf("expected serving label stripped, got %+v", gotPod.Labels)
	}
	if _, has := gotPod.Labels[v1.LabelPDRole]; has {
		t.Fatalf("expected pd-role label stripped, got %+v", gotPod.Labels)
	}

	// Verify Warning Event SuspectedNodeFault with Related=Node was emitted alongside PodIsolatedForHardwareFault.
	evts := rec.snapshot()
	var foundSuspected *recordedEvent
	var foundIsolated bool
	for i := range evts {
		switch evts[i].reason {
		case v1.EventReasonSuspectedNodeFault:
			foundSuspected = &evts[i]
		case "PodIsolatedForHardwareFault":
			foundIsolated = true
		}
	}
	if !foundIsolated {
		t.Fatalf("expected PodIsolatedForHardwareFault event, got %+v", evts)
	}
	if foundSuspected == nil {
		t.Fatalf("expected %s Warning event, got %+v", v1.EventReasonSuspectedNodeFault, evts)
	}
	if foundSuspected.eventType != corev1.EventTypeWarning {
		t.Errorf("SuspectedNodeFault eventType = %q, want Warning", foundSuspected.eventType)
	}
	if foundSuspected.action != "HardwareFaultHealing" {
		t.Errorf("SuspectedNodeFault action = %q, want HardwareFaultHealing", foundSuspected.action)
	}
	relNode, ok := foundSuspected.related.(*corev1.Node)
	if !ok || relNode == nil || relNode.Name != badNode.Name || relNode.Kind != "Node" {
		t.Fatalf("SuspectedNodeFault related = %#v, want *corev1.Node{Name:%q, Kind:Node}", foundSuspected.related, badNode.Name)
	}
	for _, wantSub := range []string{
		"node=" + badNode.Name,
		"deployment=ai/qwen-pd",
		"pod=" + pod.Name,
		"GPUProblem",
	} {
		if !strings.Contains(foundSuspected.message, wantSub) {
			t.Errorf("SuspectedNodeFault message = %q, want substring %q", foundSuspected.message, wantSub)
		}
	}

	// Re-reconciling an already-isolated pod must NOT spam duplicate SuspectedNodeFault events.
	beforeCount := len(rec.snapshot())
	if _, _, _, err := r.reconcileHardwareFaultHealing(ctx, svc, []corev1.Pod{gotPod}); err != nil {
		t.Fatalf("second reconcileHardwareFaultHealing: %v", err)
	}
	if afterCount := len(rec.snapshot()); afterCount != beforeCount {
		t.Fatalf("expected idempotent re-check to emit 0 additional events, emitted %d", afterCount-beforeCount)
	}
}

func TestValidatorRoleScopedSecretVolumeOptIn(t *testing.T) {
	ctx := context.Background()
	s := newFeaturesScheme(t)

	unlabeled := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "hf-token", Namespace: "ai"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(unlabeled).Build()
	validator := &InferenceDeploymentValidator{
		Reader: cl,
		SecurityPolicy: compiler.SecurityPolicy{
			RequireSecretMountLabel: true,
		},
	}

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "vol-sec", Namespace: "ai"},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Image: testEngineImage},
			Roles: []v1.RoleSpec{
				{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 1},
				{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 1},
			},
			Volumes: []v1.InferVolume{{
				Name:      "tokens",
				MountPath: "/mnt/tokens",
				Roles:     []string{"prefill"},
				Secret:    &corev1.SecretVolumeSource{SecretName: "hf-token"},
			}},
		},
	}

	// Missing allow-mount label -> rejected.
	if _, err := validator.ValidateCreate(ctx, svc); err == nil || !strings.Contains(err.Error(), v1.LabelAllowSecretMount) {
		t.Fatalf("expected rejection for unlabeled Secret volume, got: %v", err)
	}

	// Add allow-mount=true -> admitted.
	unlabeled.Labels = map[string]string{v1.LabelAllowSecretMount: "true"}
	if err := cl.Update(ctx, unlabeled); err != nil {
		t.Fatalf("update secret: %v", err)
	}
	if _, err := validator.ValidateCreate(ctx, svc); err != nil {
		t.Fatalf("expected labeled Secret volume to pass, got: %v", err)
	}
}

func TestAbsentLeaderWorkerSetCRDDegradesCleanly(t *testing.T) {
	ctx := context.Background()
	s := newRolesStatusScheme(t)

	groupSize := int32(2)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "mn-no-lws", Namespace: "ai", UID: "uid-mn-no-lws", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
			Roles: []v1.RoleSpec{{
				Name:         "serving",
				Kind:         v1.RoleKindServing,
				WorkloadMode: v1.RoleWorkloadMultiNode,
				Parallelism:  &v1.ParallelismSpec{TP: 4, PP: 2, GroupSize: &groupSize},
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("8"),
					corev1.ResourceMemory: resource.MustParse("32Gi"),
					"nvidia.com/gpu":      resource.MustParse("4"),
				},
			}},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc).WithStatusSubresource(svc).Build()
	rec := newSpyEventRecorder()
	r := &InferenceDeploymentReconciler{
		Client:                cl,
		APIReader:             cl,
		Scheme:                s,
		Recorder:              rec,
		DefaultEPPMode:        v1.EPPModeDisabled,
		DisableLWSIntegration: true,
		Fingerprints:          NewFingerprintCache(),
	}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(svc)}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	var got v1.InferenceDeployment
	if err := cl.Get(ctx, client.ObjectKeyFromObject(svc), &got); err != nil {
		t.Fatalf("get deployment: %v", err)
	}
	if got.Status.Phase != v1.DeploymentPhaseDegraded {
		t.Fatalf("Phase = %q, want Degraded", got.Status.Phase)
	}
	lwsCond := meta.FindStatusCondition(got.Status.Conditions, condLeaderWorkerSetReady)
	if lwsCond == nil || lwsCond.Status != metav1.ConditionFalse || lwsCond.Reason != v1.ReasonLeaderWorkerSetCRDAbsent {
		t.Fatalf("LeaderWorkerSetReady condition = %+v, want False/%s", lwsCond, v1.ReasonLeaderWorkerSetCRDAbsent)
	}
	readyCond := meta.FindStatusCondition(got.Status.Conditions, condReady)
	if readyCond == nil || readyCond.Reason != v1.ReasonLeaderWorkerSetCRDAbsent {
		t.Fatalf("Ready condition = %+v, want Reason=%s", readyCond, v1.ReasonLeaderWorkerSetCRDAbsent)
	}

	// Second reconcile (fingerprint hit) must preserve Degraded phase and LeaderWorkerSetCRDAbsent condition.
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(svc)}); err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(svc), &got); err != nil {
		t.Fatalf("get deployment after 2nd reconcile: %v", err)
	}
	if got.Status.Phase != v1.DeploymentPhaseDegraded {
		t.Fatalf("Phase after fingerprint hit = %q, want Degraded", got.Status.Phase)
	}
}

func TestDiagnoseServicePodsInitContainerCreateConfigError(t *testing.T) {
	pod := corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sidecar-pod-0",
			Namespace: "ai",
			Labels:    map[string]string{v1.LabelRole: "serving"},
		},
		Spec: corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name: "prepare-marker",
				State: corev1.ContainerState{
					Waiting: &corev1.ContainerStateWaiting{
						Reason:  "CreateContainerConfigError",
						Message: "container has runAsNonRoot and image will run as root",
					},
				},
			}},
		},
	}
	summary := DiagnoseServicePods([]corev1.Pod{pod})
	if summary.FailureCategory != DiagnosisCategoryInitContainerFailed {
		t.Fatalf("FailureCategory = %q, want %q", summary.FailureCategory, DiagnosisCategoryInitContainerFailed)
	}
	if !strings.Contains(summary.FailureMessage, "CreateContainerConfigError") {
		t.Fatalf("FailureMessage = %q, want CreateContainerConfigError details", summary.FailureMessage)
	}
}
