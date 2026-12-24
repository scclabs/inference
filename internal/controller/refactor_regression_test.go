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
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

func TestHeartbeatIsolationFromFingerprintAndRouteWatch(t *testing.T) {
	ctx := context.Background()
	s := securityTestScheme(t)

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "hb-svc",
			Namespace:  "team-a",
			UID:        "uid-hb",
			Generation: 1,
		},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: testEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
		},
	}

	var applyCount atomic.Int64
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(svc).
		WithStatusSubresource(svc).
		WithInterceptorFuncs(interceptor.Funcs{
			Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				applyCount.Add(1)
				return c.Apply(ctx, obj, opts...)
			},
		}).
		Build()

	r := &InferenceDeploymentReconciler{
		Client:                    cl,
		APIReader:                 cl,
		Scheme:                    s,
		Fingerprints:              NewFingerprintCache(),
		DisableGatewayIntegration: true,
		Now:                       func() time.Time { return time.Unix(1700000000, 0) },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-a", Name: "hb-svc"}}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}

	// Updating inference.scclabs.dev/last-active-at MUST NOT bust FingerprintCache.
	applyCount.Store(0)
	var cur v1.InferenceDeployment
	_ = cl.Get(ctx, req.NamespacedName, &cur)
	oldCur := cur.DeepCopy()
	cur.Annotations = map[string]string{v1.AnnotationLastActiveAt: "2026-12-20T12:00:00Z"}
	_ = cl.Update(ctx, &cur)

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("heartbeat reconcile: %v", err)
	}
	if got := applyCount.Load(); got != 0 {
		t.Fatalf("last-active-at heartbeat triggered %d APIServer applies, want 0", got)
	}

	// Updating inference.scclabs.dev/last-active-at MUST NOT wake InferenceRoute watch predicate.
	pred := serviceHealthForRoutePredicate()
	if pred.Update(event.UpdateEvent{ObjectOld: oldCur, ObjectNew: &cur}) {
		t.Fatal("serviceHealthForRoutePredicate woke InferenceRoute on last-active-at heartbeat annotation change")
	}
}

func TestDriftHealForcesReapplyEvenWhenSpecHashMatchesRACE02(t *testing.T) {
	ctx := context.Background()
	s := securityTestScheme(t)

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "drift-svc", Namespace: "team-a", UID: "uid-drift", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: testEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc).WithStatusSubresource(svc).Build()
	fp := NewFingerprintCache()
	r := &InferenceDeploymentReconciler{
		Client:                    cl,
		APIReader:                 cl,
		Scheme:                    s,
		Fingerprints:              fp,
		DisableGatewayIntegration: true,
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-a", Name: "drift-svc"}}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}

	// Tamper Deployment replicas externally WITHOUT touching AnnotationSpecHash.
	var dep appsv1.Deployment
	_ = cl.Get(ctx, req.NamespacedName, &dep)
	dep.Spec.Replicas = new(int32(99))
	_ = cl.Update(ctx, &dep)

	// Child watch marks drift on parent UID.
	fp.MarkDrift(svc.UID)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("drift reconcile: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &dep)
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 1 {
		t.Fatalf("expected drift heal to restore replicas=1 even with intact AnnotationSpecHash, got %v", dep.Spec.Replicas)
	}
}

func TestDisaggregatedPerRoleReadinessAndScaledToZeroReadySinceAndPreemptionEvent(t *testing.T) {
	ctx := context.Background()
	s := securityTestScheme(t)

	// ERR-01: Disaggregated Prefill=4/2, Decode=0/2 -> sum=4==desired=4, MUST stay Starting, NOT Ready!
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "pd-err01", Namespace: "ai", UID: "uid-err01", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: testEngineImage},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Roles: []v1.RoleSpec{
				{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 2},
				{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 2},
			},
		},
	}
	prefillDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "pd-err01-prefill", Namespace: "ai"},
		Status:     appsv1.DeploymentStatus{ReadyReplicas: 4, UpdatedReplicas: 4},
	}
	decodeDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "pd-err01-decode", Namespace: "ai"},
		Status:     appsv1.DeploymentStatus{ReadyReplicas: 0, UpdatedReplicas: 0},
	}
	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(svc, prefillDep, decodeDep).
		WithStatusSubresource(svc, prefillDep, decodeDep).
		Build()
	r := &InferenceDeploymentReconciler{
		Client:                    cl,
		APIReader:                 cl,
		Scheme:                    s,
		DisableGatewayIntegration: true,
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai", Name: "pd-err01"}}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile pd-err01: %v", err)
	}
	var got v1.InferenceDeployment
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.Phase == v1.DeploymentPhaseReady {
		t.Fatalf("ERR-01: Prefill=4 Decode=0 MUST NOT report Ready, got %+v", got.Status)
	}

	// ERR-04: ScaledToZero clears status.readySince so idle/TTL timers reset on next wake-up.
	readyAt := metav1.NewTime(time.Unix(1700000000, 0))
	zero := int32(0)
	s2z := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "s2z-err04", Namespace: "ai", UID: "uid-s2z", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: testEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Autoscaling:     &v1.AutoscalingSpec{MinReplicas: &zero, MaxReplicas: 4},
		},
		Status: v1.InferenceDeploymentStatus{
			Phase:      v1.DeploymentPhaseReady,
			ReadySince: &readyAt,
		},
	}
	_ = cl.Create(ctx, s2z)
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai", Name: "s2z-err04"}}); err != nil {
		t.Fatalf("reconcile s2z-err04: %v", err)
	}
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: "s2z-err04"}, &got)
	if got.Status.Phase != v1.DeploymentPhaseScaledToZero || got.Status.ReadySince != nil {
		t.Fatalf("ERR-04: expected ScaledToZero with nil ReadySince, got phase=%q readySince=%v", got.Status.Phase, got.Status.ReadySince)
	}

	// ERR-06: SpotPreemptionDetected event emitted once on transition, not repeated on subsequent reconciles.
	rec := events.NewFakeRecorder(16)
	spotSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "spot-err06", Namespace: "ai", UID: "uid-spot", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: testEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Scheduling:      v1.InferSchedulingSpec{CapacityPolicy: v1.CapacityPolicyPreemptible},
		},
	}
	preemptPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "spot-err06-0",
			Namespace: "ai",
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: "spot-err06",
				v1.LabelRole:       "serving",
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{
				Type:   corev1.DisruptionTarget,
				Status: corev1.ConditionTrue,
			}},
		},
	}
	_ = cl.Create(ctx, spotSvc)
	_ = cl.Create(ctx, preemptPod)
	r.Recorder = rec
	spotReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai", Name: "spot-err06"}}
	for range 3 {
		if _, err := r.Reconcile(ctx, spotReq); err != nil {
			t.Fatalf("reconcile spot-err06: %v", err)
		}
	}
	preemptEvents := 0
	for len(rec.Events) > 0 {
		if strings.Contains(<-rec.Events, "SpotPreemptionDetected") {
			preemptEvents++
		}
	}
	if preemptEvents != 1 {
		t.Fatalf("ERR-06: expected exactly 1 SpotPreemptionDetected event across 3 reconciles, got %d", preemptEvents)
	}
}

func TestInferenceRouteNoAvailableBackendsDegradesERR05(t *testing.T) {
	ctx := context.Background()
	s := securityTestScheme(t)

	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "dead-route", Namespace: "ai", Generation: 1},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"missing-model"},
			Backends:   []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Name: "does-not-exist"}, Weight: 100}},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(route).WithStatusSubresource(route).Build()
	r := &InferenceRouteReconciler{Client: cl, APIReader: cl, Scheme: s, DefaultGatewayName: "ai-gw"}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(route)}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var got v1.InferenceRoute
	_ = cl.Get(ctx, client.ObjectKeyFromObject(route), &got)
	if got.Status.Phase != v1.InferenceRouteDegraded {
		t.Fatalf("ERR-05: expected Degraded when all backends are missing/unready, got %q", got.Status.Phase)
	}
	readyCond := meta.FindStatusCondition(got.Status.Conditions, condReady)
	if readyCond == nil || readyCond.Reason != v1.ReasonNoAvailableBackends {
		t.Fatalf("expected Ready=False/%s, got %+v", v1.ReasonNoAvailableBackends, readyCond)
	}
}

func TestEPPModeDedicatedToDisabledPrunesAllEPPResources(t *testing.T) {
	ctx := context.Background()
	s := securityTestScheme(t)
	s.AddKnownTypeWithName(compiler.InferencePoolGVK, &unstructured.Unstructured{})

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "epp-prune", Namespace: "ai", UID: "uid-epp", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: testEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDedicated},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc).WithStatusSubresource(svc).Build()
	r := &InferenceDeploymentReconciler{
		Client:       cl,
		APIReader:    cl,
		Scheme:       s,
		Fingerprints: NewFingerprintCache(),
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(svc)}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile Dedicated: %v", err)
	}
	eppKey := types.NamespacedName{Namespace: "ai", Name: compiler.EPPName(svc.Name)}
	if err := cl.Get(ctx, eppKey, &appsv1.Deployment{}); err != nil {
		t.Fatalf("expected EPP Deployment created: %v", err)
	}
	if err := cl.Get(ctx, eppKey, &rbacv1.Role{}); err != nil {
		t.Fatalf("expected EPP Role created: %v", err)
	}

	// Switch EPPMode -> Disabled and verify all owned EPP objects + InferencePool are pruned.
	var cur v1.InferenceDeployment
	_ = cl.Get(ctx, req.NamespacedName, &cur)
	cur.Spec.RoutingAndCache.EPPMode = v1.EPPModeDisabled
	cur.Generation = 2
	_ = cl.Update(ctx, &cur)

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile Disabled: %v", err)
	}
	if err := cl.Get(ctx, eppKey, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected EPP Deployment pruned, got err=%v", err)
	}
	if err := cl.Get(ctx, eppKey, &corev1.ServiceAccount{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected EPP ServiceAccount pruned, got err=%v", err)
	}
	if err := cl.Get(ctx, eppKey, &rbacv1.Role{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected EPP Role pruned, got err=%v", err)
	}
	pool := &unstructured.Unstructured{}
	pool.SetGroupVersionKind(compiler.InferencePoolGVK)
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: compiler.InferencePoolName(svc.Name)}, pool); !apierrors.IsNotFound(err) {
		t.Fatalf("expected InferencePool pruned, got err=%v", err)
	}
}

func TestKEDAAutoscaledReplicasPreservedAcrossUpdatesAndStopResumeRACE03(t *testing.T) {
	ctx := context.Background()
	s := securityTestScheme(t)
	s.AddKnownTypeWithName(compiler.ScaledObjectGVK, &unstructured.Unstructured{})

	minRep := int32(2)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "keda-svc", Namespace: "ai", UID: "uid-keda", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: testEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 2}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Autoscaling: &v1.AutoscalingSpec{
				MinReplicas:                &minRep,
				MaxReplicas:                8,
				ScaleUpQueueDepthThreshold: 10,
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc).WithStatusSubresource(svc).Build()
	r := &InferenceDeploymentReconciler{
		Client:                    cl,
		APIReader:                 cl,
		Scheme:                    s,
		Fingerprints:              NewFingerprintCache(),
		DisableGatewayIntegration: true,
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(svc)}

	// 1. Initial reconcile creates Deployment with minReplicas=2.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	var dep appsv1.Deployment
	_ = cl.Get(ctx, req.NamespacedName, &dep)
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 2 {
		t.Fatalf("initial replicas = %v, want 2", dep.Spec.Replicas)
	}

	// 2. Simulate KEDA scaling Deployment up to 6 replicas.
	dep.Spec.Replicas = new(int32(6))
	_ = cl.Update(ctx, &dep)

	// 3. User updates engine image -> template reconciles, KEDA's 6 replicas MUST be preserved!
	var cur v1.InferenceDeployment
	_ = cl.Get(ctx, req.NamespacedName, &cur)
	cur.Spec.Engine.Image = "vllm/vllm-openai:v0.9.3"
	cur.Generation = 2
	_ = cl.Update(ctx, &cur)

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("template update reconcile: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &dep)
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 6 {
		t.Fatalf("RACE-03: template update clobbered KEDA replicas=%v, want 6", dep.Spec.Replicas)
	}
	if dep.Spec.Template.Spec.Containers[0].Image != "vllm/vllm-openai:v0.9.3" {
		t.Fatalf("template image not updated: %q", dep.Spec.Template.Spec.Containers[0].Image)
	}

	// 4. Stop -> scales down to 0 cleanly; Resume -> restores minReplicas=2 cleanly.
	_ = cl.Get(ctx, req.NamespacedName, &cur)
	cur.Spec.Suspend = true
	cur.Generation = 3
	_ = cl.Update(ctx, &cur)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("stop reconcile: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &dep)
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 0 {
		t.Fatalf("stopped replicas = %v, want 0", dep.Spec.Replicas)
	}

	_ = cl.Get(ctx, req.NamespacedName, &cur)
	cur.Spec.Suspend = false
	cur.Generation = 4
	_ = cl.Update(ctx, &cur)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("resume reconcile: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &dep)
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 2 {
		t.Fatalf("resumed replicas = %v, want 2", dep.Spec.Replicas)
	}
}

func TestInferenceRouteDefaulterStampsShardLabel(t *testing.T) {
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "r-shard", Namespace: "ai"},
	}
	d := &InferenceRouteDefaulter{TotalShards: 8, StampShardLabel: true}
	if err := d.Default(context.Background(), route); err != nil {
		t.Fatalf("Default: %v", err)
	}
	want := fmt.Sprintf("%d", ShardFor("ai", "r-shard", 8))
	if route.Labels[v1.LabelShard] != want {
		t.Fatalf("shard label = %q, want %q", route.Labels[v1.LabelShard], want)
	}
}

func TestHTTPRouteChangedPredicateSeparatesStatusFromDrift(t *testing.T) {
	fp := NewFingerprintCache()
	pred := httpRouteChangedPredicate(fp)
	ownerUID := types.UID("route-uid-1")
	isCtrl := true
	mkHR := func(gen int64, parents []any) *unstructured.Unstructured {
		u := &unstructured.Unstructured{
			Object: map[string]any{
				"apiVersion": "gateway.networking.k8s.io/v1",
				"kind":       "HTTPRoute",
				"metadata": map[string]any{
					"name":       "r-httproute",
					"namespace":  "ai",
					"generation": gen,
				},
			},
		}
		u.SetOwnerReferences([]metav1.OwnerReference{{
			APIVersion: v1.GroupVersion.String(), Kind: "InferenceRoute",
			Name: "r", UID: ownerUID, Controller: &isCtrl,
		}})
		if parents != nil {
			_ = unstructured.SetNestedSlice(u.Object, parents, "status", "parents")
		}
		return u
	}

	// 1. Gateway status.parents change wakes reconciler WITHOUT marking spec drift.
	oldHR := mkHR(1, nil)
	newHR := mkHR(1, []any{map[string]any{"conditions": []any{map[string]any{"type": "Accepted", "status": "True"}}}})
	if !pred.Update(event.UpdateEvent{ObjectOld: oldHR, ObjectNew: newHR}) {
		t.Fatal("expected status.parents update to trigger reconcile")
	}
	if fp.ConsumeDrift(ownerUID) {
		t.Fatal("status.parents-only update must NOT mark spec drift")
	}

	// 2. No-op update (same gen, same status.parents) is dropped.
	if pred.Update(event.UpdateEvent{ObjectOld: newHR.DeepCopy(), ObjectNew: newHR.DeepCopy()}) {
		t.Fatal("expected identical HTTPRoute update to be filtered out")
	}

	// 3. Generation change wakes reconciler AND marks spec drift.
	driftedHR := mkHR(2, nil)
	if !pred.Update(event.UpdateEvent{ObjectOld: oldHR, ObjectNew: driftedHR}) {
		t.Fatal("expected generation change to trigger reconcile")
	}
	if !fp.ConsumeDrift(ownerUID) {
		t.Fatal("expected generation change to mark drift in FingerprintCache")
	}
}

func BenchmarkFingerprintCacheParallel(b *testing.B) {
	fc := NewFingerprintCache()
	uids := make([]types.UID, 1024)
	fps := make([]Fingerprint, 1024)
	for i := range uids {
		uids[i] = types.UID(fmt.Sprintf("uid-%d", i))
		fps[i] = computeDeploymentFingerprint(deploymentFingerprintInput{
			Generation: int64(i),
			ModelPVC:   "pvc",
			Flavor:     "h800",
			EPPMode:    "Dedicated",
		})
		fc.Set(uids[i], fps[i])
	}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			idx := i & 1023
			if !fc.Matches(uids[idx], fps[idx]) {
				fc.Set(uids[idx], fps[idx])
			}
			i++
		}
	})
}

func BenchmarkOwnsShard(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		_ = OwnsShard("tenant-alpha", "qwen3-32b-prod", 3, 16)
	}
}
