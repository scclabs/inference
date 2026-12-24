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
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
	"github.com/scclabs/inference/pkg/spi"
)

func TestReviewP0_AutoStopClearsLastActiveTimeForCleanRestart(t *testing.T) {
	ctx := context.Background()
	s := securityTestScheme(t)
	now := time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC)

	oldActive := metav1.NewTime(now.Add(-20 * time.Minute))
	readySince := metav1.NewTime(now.Add(-30 * time.Minute))
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name: "idle-restart", Namespace: "ai", UID: "uid-idle-restart", Generation: 1,
			Annotations: map[string]string{
				v1.AnnotationLastActiveAt: oldActive.UTC().Format(time.RFC3339),
			},
		},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: testEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Lifecycle:       &v1.InferLifecycleSpec{IdleStopSeconds: new(int64(300))},
		},
		Status: v1.InferenceDeploymentStatus{
			Phase:          v1.DeploymentPhaseReady,
			ReadySince:     &readySince,
			LastActiveTime: &oldActive,
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc).WithStatusSubresource(svc).Build()
	r := &InferenceDeploymentReconciler{
		Client:                    cl,
		APIReader:                 cl,
		Scheme:                    s,
		Now:                       func() time.Time { return now },
		Fingerprints:              NewFingerprintCache(),
		DisableGatewayIntegration: true,
	}
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(svc)}

	// 1. Exceeded idleStopSeconds -> auto-stops AND clears ReadySince & LastActiveTime.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("auto-stop reconcile: %v", err)
	}
	var got v1.InferenceDeployment
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.Phase != v1.DeploymentPhaseStopped {
		t.Fatalf("phase = %q, want Stopped", got.Status.Phase)
	}
	if got.Status.ReadySince != nil || got.Status.LastActiveTime != nil {
		t.Fatalf("expected ReadySince & LastActiveTime cleared on auto-stop, got ready=%v active=%v",
			got.Status.ReadySince, got.Status.LastActiveTime)
	}

	// 2. Two hours later, user wakes the deployment by bumping Generation -> must NOT re-stop!
	now = now.Add(2 * time.Hour)
	got.Generation = 2
	if err := cl.Update(ctx, &got); err != nil {
		t.Fatalf("bump generation: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("restart reconcile: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.Phase == v1.DeploymentPhaseStopped {
		t.Fatalf("deployment was permanently locked out in Stopped after restart: %+v", got.Status)
	}
	var dep appsv1.Deployment
	_ = cl.Get(ctx, req.NamespacedName, &dep)
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 1 {
		t.Fatalf("restarted Deployment replicas = %v, want 1", dep.Spec.Replicas)
	}
}

func TestReviewP0_ScaleToZeroWakeupReachesReadyAndDisaggScaledToZero(t *testing.T) {
	ctx := context.Background()
	s := securityTestScheme(t)
	s.AddKnownTypeWithName(compiler.HTTPScaledObjectGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(compiler.ScaledObjectGVK, &unstructured.Unstructured{})

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "s2z-wake", Namespace: "ai", UID: "uid-s2z", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: testEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Autoscaling:     &v1.AutoscalingSpec{MinReplicas: new(int32(0)), MaxReplicas: 4},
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

	// 1. Initially scaled to zero.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	var got v1.InferenceDeployment
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.Phase != v1.DeploymentPhaseScaledToZero {
		t.Fatalf("phase = %q, want ScaledToZero", got.Status.Phase)
	}

	// 2. KEDA scales Deployment up to 2 replicas and both become Ready -> must reach Ready!
	var dep appsv1.Deployment
	_ = cl.Get(ctx, req.NamespacedName, &dep)
	dep.Spec.Replicas = new(int32(2))
	if err := cl.Update(ctx, &dep); err != nil {
		t.Fatalf("update dep replicas: %v", err)
	}
	dep.Status.Replicas, dep.Status.ReadyReplicas, dep.Status.UpdatedReplicas = 2, 2, 2
	if err := cl.Status().Update(ctx, &dep); err != nil {
		t.Fatalf("update dep status: %v", err)
	}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("wakeup reconcile: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.Phase != v1.DeploymentPhaseReady || got.Status.DesiredReplicas != 2 || got.Status.ReadySince == nil {
		t.Fatalf("scale-to-zero wakeup stuck: phase=%q desired=%d ready=%d readySince=%v",
			got.Status.Phase, got.Status.DesiredReplicas, got.Status.ReadyReplicas, got.Status.ReadySince)
	}

	// 3. Disaggregated pool with minReplicas=0 enters ScaledToZero cleanly.
	disagg := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "disagg-s2z", Namespace: "ai", UID: "uid-ds2z", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: testEngineImage},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Roles: []v1.RoleSpec{{
				Name:        "decode",
				Kind:        v1.RoleKindDecode,
				Replicas:    1,
				Autoscaling: &v1.AutoscalingSpec{MinReplicas: new(int32(0)), MaxReplicas: 4, ScaleUpQueueDepthThreshold: 5},
			}},
		},
	}
	_ = cl.Create(ctx, disagg)
	dReq := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(disagg)}
	if _, err := r.Reconcile(ctx, dReq); err != nil {
		t.Fatalf("disagg s2z reconcile: %v", err)
	}
	_ = cl.Get(ctx, dReq.NamespacedName, disagg)
	if disagg.Status.Phase != v1.DeploymentPhaseScaledToZero {
		t.Fatalf("disaggregated scale-to-zero phase = %q, want ScaledToZero", disagg.Status.Phase)
	}
}

func TestReviewP0_PruneDedicatedEPPUsesUncachedAPIReaderOnForbidden(t *testing.T) {
	ctx := context.Background()
	s := securityTestScheme(t)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "epp-disabled", Namespace: "ai", UID: "uid-epp"},
	}

	var cachedRBACGets atomic.Int32
	cachedCl := fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			switch obj.(type) {
			case *rbacv1.Role, *rbacv1.RoleBinding, *corev1.ServiceAccount:
				cachedRBACGets.Add(1)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}).Build()

	apiReader := fake.NewClientBuilder().WithScheme(s).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(_ context.Context, _ client.WithWatch, _ client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "roles"}, "epp-disabled-epp", nil)
		},
	}).Build()

	r := &InferenceDeploymentReconciler{Client: cachedCl, APIReader: apiReader, Scheme: s}
	if err := r.pruneDedicatedEPP(ctx, svc); err != nil {
		t.Fatalf("pruneDedicatedEPP should ignore Forbidden via APIReader, got: %v", err)
	}
	if cachedRBACGets.Load() != 0 {
		t.Fatalf("pruneDedicatedEPP called cached Client.Get %d times on RBAC/SA (would deadlock informer)", cachedRBACGets.Load())
	}
}

func TestReviewP1_TransientCrossNamespaceErrorPreservesLiveHTTPRoute(t *testing.T) {
	ctx := context.Background()
	s := securityTestScheme(t)
	s.AddKnownTypeWithName(compiler.HTTPRouteGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(schema.GroupVersionKind{Group: gatewayAPIGroup, Version: "v1beta1", Kind: "ReferenceGrantList"}, &unstructured.UnstructuredList{})

	targetDep := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "remote-svc", Namespace: "ns-b", UID: "uid-b"},
		Status:     v1.InferenceDeploymentStatus{Phase: v1.DeploymentPhaseReady, ReadyReplicas: 1},
	}
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "r-xns", Namespace: "ns-a", UID: "uid-r", Generation: 1},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"m1"},
			Backends:   []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Namespace: "ns-b", Name: "remote-svc"}, Weight: 100}},
		},
	}
	isCtrl := true
	liveHR := &unstructured.Unstructured{}
	liveHR.SetGroupVersionKind(compiler.HTTPRouteGVK)
	liveHR.SetNamespace("ns-a")
	liveHR.SetName(compiler.HTTPRouteName(route.Name))
	liveHR.SetOwnerReferences([]metav1.OwnerReference{{
		APIVersion: v1.GroupVersion.String(), Kind: "InferenceRoute",
		Name: route.Name, UID: route.UID, Controller: &isCtrl,
	}})

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(targetDep, route, liveHR).WithStatusSubresource(route).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, _ ...client.ListOption) error {
				return apierrors.NewServiceUnavailable("apiserver transiently unavailable")
			},
		}).Build()

	r := &InferenceRouteReconciler{
		Client:             cl,
		APIReader:          cl,
		Scheme:             s,
		DefaultGatewayName: "gw",
		Fingerprints:       NewFingerprintCache(),
		RefGrantIndex:      NewReferenceGrantIndex(),
	}
	_, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(route)})
	if err == nil {
		t.Fatal("expected transient APIServer error to be returned for retry")
	}
	checkHR := &unstructured.Unstructured{}
	checkHR.SetGroupVersionKind(compiler.HTTPRouteGVK)
	if getErr := cl.Get(ctx, types.NamespacedName{Namespace: "ns-a", Name: compiler.HTTPRouteName(route.Name)}, checkHR); getErr != nil {
		t.Fatalf("live HTTPRoute was deleted on transient APIServer error: %v", getErr)
	}
}

func TestReviewP1_PredicatesRollingOutShardValidatorAndSPI(t *testing.T) {
	// 1. deploymentChangedPredicate does NOT mark drift on status-only ReadyReplicas update.
	fp := NewFingerprintCache()
	pred := deploymentChangedPredicate(fp)
	ownerUID := types.UID("dep-owner-1")
	isCtrl := true
	mkDep := func(gen int64, ready int32) *appsv1.Deployment {
		return &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{
				Name: "d", Namespace: "ai", Generation: gen,
				OwnerReferences: []metav1.OwnerReference{{
					APIVersion: v1.GroupVersion.String(), Kind: "InferenceDeployment",
					Name: "s", UID: ownerUID, Controller: &isCtrl,
				}},
			},
			Spec:   appsv1.DeploymentSpec{Replicas: new(int32(1))},
			Status: appsv1.DeploymentStatus{ReadyReplicas: ready},
		}
	}
	if !pred.Update(event.UpdateEvent{ObjectOld: mkDep(1, 0), ObjectNew: mkDep(1, 1)}) {
		t.Fatal("expected status ReadyReplicas transition to wake reconciler")
	}
	if fp.ConsumeDrift(ownerUID) {
		t.Fatal("status-only Deployment update must NOT mark spec drift")
	}
	if !pred.Update(event.UpdateEvent{ObjectOld: mkDep(1, 1), ObjectNew: mkDep(2, 1)}) {
		t.Fatal("expected generation change to wake reconciler")
	}
	if !fp.ConsumeDrift(ownerUID) {
		t.Fatal("expected generation change to mark drift")
	}

	// 2. isDeploymentRollingOut detects replicas=1 surge rollout.
	surgeDep := &appsv1.Deployment{
		Spec:   appsv1.DeploymentSpec{Replicas: new(int32(1))},
		Status: appsv1.DeploymentStatus{Replicas: 2, UpdatedReplicas: 1, ReadyReplicas: 1},
	}
	if !isDeploymentRollingOut(surgeDep) {
		t.Fatal("expected replicas=1 surge rollout (Replicas=2, Updated=1, Ready=1) to report rollingOut=true")
	}

	// 3. Shard label validator rejects metadata.generateName (empty Name) when shard filtering enabled.
	vDep := &InferenceDeploymentValidator{TotalShards: 4, RequireShardLabel: true}
	if _, err := vDep.ValidateCreate(context.Background(), &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{GenerateName: "gen-", Namespace: "ai"},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Image: testEngineImage},
			Roles:  []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
		},
	}); err == nil || !strings.Contains(err.Error(), "generateName") {
		t.Fatalf("expected generateName rejection under shard label filtering, got: %v", err)
	}

	// 4. ScaledToZero deployment stays healthy for InferenceRoute traffic (no permanent failover trap).
	if !isServiceHealthyForTraffic(&v1.InferenceDeployment{
		Status: v1.InferenceDeploymentStatus{Phase: v1.DeploymentPhaseScaledToZero, ReadyReplicas: 0},
	}) {
		t.Fatal("expected ScaledToZero backend to remain healthy for InferenceRoute")
	}

	// 5. DispatchFlavorResolver forwards ExtraFlavorLabelKey.
	extRes := &customSPIFlavorResolver{}
	dispatch := &spi.DispatchFlavorResolver{
		Handlers: map[schema.GroupKind]spi.FlavorResolver{
			{Group: "platform.example.com", Kind: "GPUFlavor"}: extRes,
		},
	}
	if got := dispatch.ExtraFlavorLabelKey(v1.TypedObjectRef{
		APIGroup: "platform.example.com", Kind: "GPUFlavor", Name: "h800",
	}); got != "platform.example.com/flavor" {
		t.Fatalf("DispatchFlavorResolver.ExtraFlavorLabelKey = %q, want platform.example.com/flavor", got)
	}
}
