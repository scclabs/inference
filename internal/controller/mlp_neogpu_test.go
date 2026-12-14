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
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

func TestPodFailureDiagnosisCategories(t *testing.T) {
	cases := []struct {
		name     string
		pod      corev1.Pod
		wantCat  string
		wantSub  string
		preempt  bool
		isolated int32
	}{
		{
			name: "OOMKilled in CrashLoopBackOff",
			pod: corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p-oom", Labels: map[string]string{v1.LabelRole: "serving"}},
				Status: corev1.PodStatus{
					ContainerStatuses: []corev1.ContainerStatus{{
						Name:  "engine",
						State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
						LastTerminationState: corev1.ContainerState{
							Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137},
						},
					}},
				},
			},
			wantCat: DiagnosisCategoryOOMKilled,
			wantSub: "OOMKilled",
		},
		{
			name: "ImagePullBackOff",
			pod: corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p-img", Labels: map[string]string{v1.LabelRole: "serving"}},
				Status: corev1.PodStatus{
					ContainerStatuses: []corev1.ContainerStatus{{
						Name:  "engine",
						State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "manifest unknown"}},
					}},
				},
			},
			wantCat: DiagnosisCategoryImagePullFailure,
			wantSub: "ImagePullBackOff",
		},
		{
			name: "InitContainer failure",
			pod: corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: "p-init", Labels: map[string]string{v1.LabelRole: "serving"}},
				Status: corev1.PodStatus{
					InitContainerStatuses: []corev1.ContainerStatus{{
						Name:  "model-fetcher",
						State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", Message: "403 forbidden"}},
					}},
				},
			},
			wantCat: DiagnosisCategoryInitContainerFailed,
			wantSub: "model-fetcher",
		},
		{
			name: "DisruptionTarget and isolated label",
			pod: corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:   "p-preempt",
					Labels: map[string]string{v1.LabelRole: "serving", v1.LabelIsolate: "true"},
				},
				Status: corev1.PodStatus{
					Conditions: []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue}},
				},
			},
			preempt:  true,
			isolated: 1,
		},
		{
			name: "Terminating Pod exit 137 is not misclassified as OOMKilled",
			pod: corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:              "p-term",
					Labels:            map[string]string{v1.LabelRole: "serving"},
					DeletionTimestamp: &metav1.Time{Time: time.Now()},
				},
				Status: corev1.PodStatus{
					Conditions: []corev1.PodCondition{{Type: corev1.DisruptionTarget, Status: corev1.ConditionTrue}},
					ContainerStatuses: []corev1.ContainerStatus{{
						Name:  "engine",
						State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "Error", ExitCode: 137}},
					}},
				},
			},
			wantCat: "",
			preempt: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sum := DiagnoseServicePods([]corev1.Pod{tc.pod})
			if sum.FailureCategory != tc.wantCat {
				t.Errorf("FailureCategory = %q, want %q", sum.FailureCategory, tc.wantCat)
			}
			if tc.wantSub != "" && !strings.Contains(sum.FailureMessage, tc.wantSub) {
				t.Errorf("FailureMessage = %q, want substring %q", sum.FailureMessage, tc.wantSub)
			}
			if sum.Preempting != tc.preempt {
				t.Errorf("Preempting = %v, want %v", sum.Preempting, tc.preempt)
			}
			if sum.IsolatedPods != tc.isolated {
				t.Errorf("IsolatedPods = %d, want %d", sum.IsolatedPods, tc.isolated)
			}
		})
	}
}

func TestHardwareFaultHealingIsolatesAndEvictsPod(t *testing.T) {
	s := newFeaturesScheme(t)
	badNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-bad-01"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				{Type: corev1.NodeConditionType("GPUProblem"), Status: corev1.ConditionTrue, Reason: "XID79"},
			},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen-0",
			Namespace: "default",
			Labels: map[string]string{
				v1.LabelManagedBy: v1.ManagedBy,
				v1.LabelService:   "qwen",
				v1.LabelRole:      "serving",
				v1.LabelServing:   v1.LabelServingValue,
			},
		},
		Spec:   corev1.PodSpec{NodeName: "gpu-bad-01"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen", Namespace: "default"},
		Spec: v1.InferenceServiceSpec{
			Engine: v1.InferEngineSpec{Image: testEngineImage},
			Availability: &v1.InferAvailabilitySpec{
				HardwareFaultHealing: &v1.InferHardwareFaultHealingSpec{
					Enabled:   true,
					AutoEvict: false,
				},
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(badNode, pod, svc).WithStatusSubresource(svc).Build()
	r := &InferenceServiceReconciler{Client: cl, APIReader: cl, Scheme: s}

	isolated, _, summary, err := r.reconcileHardwareFaultHealing(context.Background(), svc, []corev1.Pod{*pod})
	if err != nil {
		t.Fatalf("reconcileHardwareFaultHealing error: %v", err)
	}
	if isolated != 1 || !strings.Contains(summary, "GPUProblem") {
		t.Fatalf("got isolated=%d summary=%q, want 1 and GPUProblem", isolated, summary)
	}
	var gotPod corev1.Pod
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "qwen-0"}, &gotPod); err != nil {
		t.Fatalf("get pod: %v", err)
	}
	if gotPod.Labels[v1.LabelIsolate] != "true" {
		t.Errorf("expected isolated=true label, got %+v", gotPod.Labels)
	}
	if _, hasServing := gotPod.Labels[v1.LabelServing]; hasServing {
		t.Errorf("expected serving label removed from isolated pod, got %+v", gotPod.Labels)
	}

	// Enable AutoEvict and verify faulty pod is deleted.
	svc.Spec.Availability.HardwareFaultHealing.AutoEvict = true
	if _, _, _, err := r.reconcileHardwareFaultHealing(context.Background(), svc, []corev1.Pod{gotPod}); err != nil {
		t.Fatalf("autoEvict error: %v", err)
	}
	err = cl.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "qwen-0"}, &gotPod)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected faulty pod to be evicted (NotFound), got err=%v", err)
	}
}

func TestModelRouteAutoFailoverOnPreemptingPrimary(t *testing.T) {
	s := newFeaturesScheme(t)
	httpRouteGVK := schema.GroupVersionKind{Group: "gateway.networking.k8s.io", Version: "v1", Kind: "HTTPRoute"}
	s.AddKnownTypeWithName(httpRouteGVK, &unstructured.Unstructured{})

	primary := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-primary", Namespace: "ai"},
		Spec:       v1.InferenceServiceSpec{BillingMode: v1.BillingModeSpot, Engine: v1.InferEngineSpec{Image: testEngineImage}},
		Status:     v1.InferenceServiceStatus{Phase: v1.ServicePhasePreempting, DesiredReplicas: 2, ReadyReplicas: 0},
	}
	fallback := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "ondemand-backup", Namespace: "ai"},
		Spec:       v1.InferenceServiceSpec{Engine: v1.InferEngineSpec{Image: testEngineImage}},
		Status:     v1.InferenceServiceStatus{Phase: v1.ServicePhaseReady, DesiredReplicas: 1, ReadyReplicas: 1},
	}
	route := &v1.ModelRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen-route", Namespace: "ai", Generation: 1},
		Spec: v1.ModelRouteSpec{
			ModelName:          "Qwen/Qwen3-32B",
			Backends:           []v1.RouteBackend{{ServiceRef: v1.ObjectRef{Name: "spot-primary"}, Weight: 100}},
			FallbackServiceRef: &v1.ObjectRef{Name: "ondemand-backup"},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(primary, fallback, route).
		WithStatusSubresource(primary, fallback, route).
		Build()
	r := &ModelRouteReconciler{Client: cl, APIReader: cl, Scheme: s}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai", Name: "qwen-route"}}

	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile failover: %v", err)
	}
	var gotRoute v1.ModelRoute
	_ = cl.Get(context.Background(), req.NamespacedName, &gotRoute)
	if !gotRoute.Status.ActiveFailover {
		t.Fatalf("expected ActiveFailover=true when primary is Preempting")
	}
	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(httpRouteGVK)
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ai", Name: inferpack.HTTPRouteName(route.Name)}, hr); err != nil {
		t.Fatalf("get HTTPRoute: %v", err)
	}
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	brefs := rules[0].(map[string]any)["backendRefs"].([]any)
	if brefs[0].(map[string]any)["weight"] != int64(0) || brefs[1].(map[string]any)["weight"] != int64(100) {
		t.Errorf("failover HTTPRoute weights = %+v, want primary=0 fallback=100", brefs)
	}

	// Recover primary -> weights restored.
	primary.Status.Phase = v1.ServicePhaseReady
	primary.Status.ReadyReplicas = 2
	_ = cl.Status().Update(context.Background(), primary)
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile recovery: %v", err)
	}
	_ = cl.Get(context.Background(), req.NamespacedName, &gotRoute)
	if gotRoute.Status.ActiveFailover {
		t.Fatalf("expected ActiveFailover=false after primary recovery")
	}
}

func TestLifecycleAutoStopAndIdempotency(t *testing.T) {
	s := newFeaturesScheme(t)
	t0 := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	now := t0
	ttl := int64(60)
	readySince := metav1.NewTime(t0.Add(-2 * time.Minute))

	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "ttl-svc", Namespace: "default", Generation: 1},
		Spec: v1.InferenceServiceSpec{
			DesiredState: v1.DesiredStateRunning,
			Engine:       v1.InferEngineSpec{Image: testEngineImage},
			Lifecycle:    &v1.InferLifecycleSpec{TTLSecondsAfterReady: &ttl},
		},
		Status: v1.InferenceServiceStatus{
			Phase:      v1.ServicePhaseReady,
			ReadySince: &readySince,
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).
		WithIndex(&v1.LoRABinding{}, loRABindingBaseIndex, indexLoRABindingBase).
		WithObjects(svc).WithStatusSubresource(svc).Build()
	r := &InferenceServiceReconciler{
		Client:    cl,
		APIReader: cl,
		Scheme:    s,
		Now:       func() time.Time { return now },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "ttl-svc"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile TTL stop: %v", err)
	}
	var got v1.InferenceService
	_ = cl.Get(context.Background(), req.NamespacedName, &got)
	if got.Status.Phase != v1.ServicePhaseStopped {
		t.Fatalf("phase = %q, want Stopped", got.Status.Phase)
	}
	if cond := meta.FindStatusCondition(got.Status.Conditions, condLifecycleAutoStopped); cond == nil ||
		cond.Status != metav1.ConditionTrue || cond.Reason != inferpack.ReasonAutoStoppedByTTL {
		t.Fatalf("expected LifecycleAutoStopped=True/AutoStoppedByTTL, got %+v", cond)
	}
	// Stored user spec must remain untouched (DesiredState stays Running).
	if got.Spec.DesiredState != v1.DesiredStateRunning {
		t.Errorf("controller mutated user spec.desiredState to %q", got.Spec.DesiredState)
	}
	// Deployment replicas scaled down to 0.
	var dep appsv1.Deployment
	if err := cl.Get(context.Background(), req.NamespacedName, &dep); err != nil {
		t.Fatalf("get deployment: %v", err)
	}
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 0 {
		t.Errorf("deployment replicas = %v, want 0", dep.Spec.Replicas)
	}

	// Second reconcile at same Generation stays Stopped idempotently.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	_ = cl.Get(context.Background(), req.NamespacedName, &got)
	if got.Status.Phase != v1.ServicePhaseStopped {
		t.Fatalf("expected service to stay Stopped on repeated reconcile, got %q", got.Status.Phase)
	}
}

func TestRolloutChannelResolvesMultiPodEndpointSlices(t *testing.T) {
	s := newFeaturesScheme(t)
	ready := true
	notReady := false
	port := int32(9000)
	portName := "http"

	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "rl-multi", Namespace: "rl"},
		Spec: v1.InferenceServiceSpec{
			PoolMode: v1.PoolModeRLRollout,
			Engine:   v1.InferEngineSpec{Image: testEngineImage, ServingPort: 9000},
		},
	}
	es := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rl-multi-abc",
			Namespace: "rl",
			Labels:    map[string]string{discoveryv1.LabelServiceName: "rl-multi"},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports:       []discoveryv1.EndpointPort{{Name: &portName, Port: &port}},
		Endpoints: []discoveryv1.Endpoint{
			{Addresses: []string{"10.0.0.11"}, Conditions: discoveryv1.EndpointConditions{Ready: &ready}},
			{Addresses: []string{"10.0.0.12"}, Conditions: discoveryv1.EndpointConditions{Ready: &ready}},
			{Addresses: []string{"10.0.0.13"}, Conditions: discoveryv1.EndpointConditions{Ready: &notReady}},
			{Addresses: []string{"10.0.0.14"}, Conditions: discoveryv1.EndpointConditions{Ready: &ready}},
		},
	}
	ch := &v1.RolloutChannel{
		ObjectMeta: metav1.ObjectMeta{Name: "rl-chan", Namespace: "rl"},
		Spec: v1.RolloutChannelSpec{
			TrainTaskRef:        v1.ObjectRef{Name: "grpo-1"},
			RolloutServiceRef:   v1.ObjectRef{Name: "rl-multi"},
			TargetPolicyVersion: "step-500",
			CheckpointPath:      "/ckpt/step-500",
			Transport: v1.RolloutTransportSpec{
				Protocol:   "nccl-rdma",
				SleepLevel: 2,
				Rendezvous: &v1.RolloutRendezvousSpec{MasterAddr: "trainer-0.rl.svc", MasterPort: 29500, WorldSize: 4},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc, es, ch).WithStatusSubresource(ch).Build()
	coord := &fakeRolloutCoordinator{}
	r := &RolloutChannelReconciler{Client: cl, APIReader: cl, Scheme: s, Coordinator: coord}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "rl", Name: "rl-chan"}}

	for range 3 {
		if _, err := r.Reconcile(context.Background(), req); err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
	}

	if len(coord.lastReq.EngineEndpoints) != 3 {
		t.Fatalf("EngineEndpoints = %v, want 3 ready Pod IPs", coord.lastReq.EngineEndpoints)
	}
	if coord.lastReq.SleepLevel != 2 || coord.lastReq.CheckpointPath != "/ckpt/step-500" {
		t.Errorf("unexpected SyncRequest transport fields: %+v", coord.lastReq)
	}
	var got v1.RolloutChannel
	_ = cl.Get(context.Background(), req.NamespacedName, &got)
	if got.Status.SyncedEndpoints != 3 || got.Status.ActivePolicyVersion != "step-500" {
		t.Errorf("unexpected status: %+v", got.Status)
	}
}

func TestGangSchedulingVolcanoPodGroupAndDisaggregatedRouter(t *testing.T) {
	s := newFeaturesScheme(t)
	s.AddKnownTypeWithName(inferpack.VolcanoPodGroupGVK, &unstructured.Unstructured{})

	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "pd-gang", Namespace: "ai"},
		Spec: v1.InferenceServiceSpec{
			QueueName: "gpu-queue",
			Engine:    v1.InferEngineSpec{Image: testEngineImage},
			Topology: v1.InferTopologySpec{
				Mode:                v1.TopologyDisaggregated,
				KVTransferBackend:   "nixl-rdma",
				PrefillPool:         &v1.InferDisaggRoleSpec{Replicas: 2},
				DecodePool:          &v1.InferDisaggRoleSpec{Replicas: 1},
				DisaggregatedRouter: &v1.InferDisaggRouterSpec{Replicas: 1},
			},
			Scheduling: v1.InferSchedulingSpec{
				GangScheduling: &v1.InferGangSchedulingSpec{Enabled: true, Provider: "volcano"},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).
		WithIndex(&v1.LoRABinding{}, loRABindingBaseIndex, indexLoRABindingBase).
		WithObjects(svc).WithStatusSubresource(svc).Build()
	r := &InferenceServiceReconciler{Client: cl, APIReader: cl, Scheme: s, DetectedGangProvider: inferpack.GangProviderVolcano}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai", Name: "pd-gang"}}

	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	// Verify Volcano PodGroup created with minMember=3 (2 prefill + 1 decode).
	pg := &unstructured.Unstructured{}
	pg.SetGroupVersionKind(inferpack.VolcanoPodGroupGVK)
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ai", Name: inferpack.PodGroupName("pd-gang")}, pg); err != nil {
		t.Fatalf("get Volcano PodGroup: %v", err)
	}
	minMember, _, _ := unstructured.NestedInt64(pg.Object, "spec", "minMember")
	if minMember != 3 {
		t.Errorf("PodGroup minMember = %d, want 3", minMember)
	}

	// Verify prefill, decode, and pd-router deployments + internal pool services exist.
	for _, depName := range []string{"pd-gang-prefill", "pd-gang-decode", "pd-gang-pd-router"} {
		var dep appsv1.Deployment
		if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ai", Name: depName}, &dep); err != nil {
			t.Fatalf("expected Deployment %s: %v", depName, err)
		}
	}
	for _, svcName := range []string{"pd-gang", "pd-gang-prefill", "pd-gang-decode"} {
		var sObj corev1.Service
		if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ai", Name: svcName}, &sObj); err != nil {
			t.Fatalf("expected Service %s: %v", svcName, err)
		}
	}
}

func TestDisabledAdaptersDegradeWithoutTouchingExternalAPIs(t *testing.T) {
	s := newFeaturesScheme(t)
	svcWS := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "no-ws", Namespace: "default"},
		Spec: v1.InferenceServiceSpec{
			InstanceTypeRef: "gpu-5090-1x",
			Engine:          v1.InferEngineSpec{Image: testEngineImage},
		},
	}
	svcMH := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "no-mh", Namespace: "default"},
		Spec: v1.InferenceServiceSpec{
			ModelRef: v1.ModelRef{Name: "qwen-art"},
			Engine:   v1.InferEngineSpec{Image: testEngineImage},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).
		WithIndex(&v1.LoRABinding{}, loRABindingBaseIndex, indexLoRABindingBase).
		WithObjects(svcWS, svcMH).WithStatusSubresource(svcWS, svcMH).Build()
	r := &InferenceServiceReconciler{
		Client:                  cl,
		APIReader:               cl,
		Scheme:                  s,
		DisableWorkspaceAdapter: true,
		DisableModelHubAdapter:  true,
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "no-ws"}}); err != nil {
		t.Fatalf("reconcile no-ws: %v", err)
	}
	var gotWS v1.InferenceService
	_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "no-ws"}, &gotWS)
	if gotWS.Status.Phase != v1.ServicePhaseDegraded {
		t.Errorf("no-ws phase = %q, want Degraded", gotWS.Status.Phase)
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "no-mh"}}); err != nil {
		t.Fatalf("reconcile no-mh: %v", err)
	}
	var gotMH v1.InferenceService
	_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "no-mh"}, &gotMH)
	if gotMH.Status.Phase != v1.ServicePhaseDegraded {
		t.Errorf("no-mh phase = %q, want Degraded", gotMH.Status.Phase)
	}
}
