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
	"slices"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/infersvc/api/v1alpha2"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

func TestInferenceServiceExposeReconcileAndPrune(t *testing.T) {
	ctx := context.Background()
	s := newFeaturesScheme(t)
	s.AddKnownTypeWithName(inferpack.HTTPRouteGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(inferpack.InferenceModelRewriteGVK, &unstructured.Unstructured{})

	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "single-expose", Namespace: "ai", Generation: 1},
		Spec: v1.InferenceServiceSpec{
			DesiredState: v1.DesiredStateRunning,
			Engine:       v1.InferEngineSpec{Image: testEngineImage},
			Expose: &v1.InferExposeSpec{
				Enabled:    true,
				ModelNames: []string{"qwen3-8b"},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc).WithStatusSubresource(svc).Build()
	rec := events.NewFakeRecorder(16)
	r := &InferenceServiceReconciler{
		Client:         cl,
		APIReader:      cl,
		Scheme:         s,
		Recorder:       rec,
		DefaultEPPMode: v1.EPPModeDisabled,
		Fingerprints:   NewFingerprintCache(),
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai", Name: svc.Name}}

	// 1. Without gatewayRef or DefaultGatewayName -> GatewayRefRequired and no HTTPRoute created.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile without gateway: %v", err)
	}
	var got v1.InferenceService
	_ = cl.Get(ctx, req.NamespacedName, &got)
	cond := meta.FindStatusCondition(got.Status.Conditions, condExposeReady)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != condReasonGatewayRefRequired {
		t.Fatalf("expected ExposeReady=False/GatewayRefRequired, got %+v", cond)
	}
	if got.Status.HTTPRouteName != "" {
		t.Fatalf("expected empty status.httpRouteName when gateway missing, got %q", got.Status.HTTPRouteName)
	}

	// 2. Configure DefaultGatewayName -> HTTPRoute created targeting Service.
	r.DefaultGatewayName = "ai-gateway"
	r.DefaultGatewayNamespace = "gateway-system"
	r.Fingerprints.Invalidate(got.UID)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile with default gateway: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.HTTPRouteName != inferpack.ServiceHTTPRouteName(svc.Name) {
		t.Fatalf("status.httpRouteName = %q, want %q", got.Status.HTTPRouteName, inferpack.ServiceHTTPRouteName(svc.Name))
	}
	cond = meta.FindStatusCondition(got.Status.Conditions, condExposeReady)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "HTTPRouteSynced" {
		t.Fatalf("expected ExposeReady=True/HTTPRouteSynced, got %+v", cond)
	}
	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(inferpack.HTTPRouteGVK)
	if err := cl.Get(ctx, types.NamespacedName{
		Namespace: "ai", Name: inferpack.ServiceHTTPRouteName(svc.Name),
	}, hr); err != nil {
		t.Fatalf("expected HTTPRoute %s to exist: %v", inferpack.ServiceHTTPRouteName(svc.Name), err)
	}

	// 3. Disable spec.expose -> HTTPRoute pruned and status.httpRouteName cleared.
	got.Spec.Expose.Enabled = false
	got.Generation = 2
	if err := cl.Update(ctx, &got); err != nil {
		t.Fatalf("update expose disabled: %v", err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile after disabling expose: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.HTTPRouteName != "" {
		t.Fatalf("expected empty status.httpRouteName after disabling expose, got %q", got.Status.HTTPRouteName)
	}
	err := cl.Get(ctx, types.NamespacedName{
		Namespace: "ai", Name: inferpack.ServiceHTTPRouteName(svc.Name),
	}, hr)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected HTTPRoute pruned (NotFound), got err=%v", err)
	}
}

func TestModelRouteGatewayRefRequiredAndDuplicateExposureConflict(t *testing.T) {
	ctx := context.Background()
	s := newFeaturesScheme(t)
	s.AddKnownTypeWithName(inferpack.HTTPRouteGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(inferpack.InferenceModelRewriteGVK, &unstructured.Unstructured{})

	spotPrimary := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen-spot", Namespace: "ai"},
		Spec: v1.InferenceServiceSpec{
			Scheduling: v1.InferSchedulingSpec{CapacityPolicy: v1.CapacityPolicyPreemptible},
			Engine:     v1.InferEngineSpec{Image: testEngineImage},
			Expose: &v1.InferExposeSpec{
				Enabled:    true,
				ModelNames: []string{"lora-a", "lora-c"},
			},
		},
		Status: v1.InferenceServiceStatus{Phase: v1.ServicePhasePreempting, DesiredReplicas: 2, ReadyReplicas: 0},
	}
	guaranteedBackup := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen-guaranteed", Namespace: "ai"},
		Spec:       v1.InferenceServiceSpec{Engine: v1.InferEngineSpec{Image: testEngineImage}},
		Status:     v1.InferenceServiceStatus{Phase: v1.ServicePhaseReady, DesiredReplicas: 1, ReadyReplicas: 1},
	}
	route := &v1.ModelRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen-multi", Namespace: "ai", Generation: 1},
		Spec: v1.ModelRouteSpec{
			ModelNames:         []string{"lora-a", "lora-b"},
			Backends:           []v1.RouteBackend{{ServiceRef: v1.ObjectRef{Name: "qwen-spot"}, Weight: 100}},
			FallbackServiceRef: &v1.ObjectRef{Name: "qwen-guaranteed"},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(spotPrimary, guaranteedBackup, route).
		WithStatusSubresource(spotPrimary, guaranteedBackup, route).
		Build()
	rec := events.NewFakeRecorder(16)
	r := &ModelRouteReconciler{Client: cl, APIReader: cl, Scheme: s, Recorder: rec}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai", Name: route.Name}}

	// 1. Missing gateway -> Degraded + GatewayRefRequired.
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile missing gateway: %v", err)
	}
	var gotRoute v1.ModelRoute
	_ = cl.Get(ctx, req.NamespacedName, &gotRoute)
	if gotRoute.Status.Phase != v1.ModelRouteDegraded {
		t.Fatalf("phase = %q, want Degraded when gateway missing", gotRoute.Status.Phase)
	}
	readyCond := meta.FindStatusCondition(gotRoute.Status.Conditions, condReady)
	if readyCond == nil || readyCond.Reason != condReasonGatewayRefRequired {
		t.Fatalf("expected Ready=False/GatewayRefRequired, got %+v", readyCond)
	}

	// 2. Configure DefaultGatewayName -> failover active + DuplicateSingleServiceExposure warning!
	r.DefaultGatewayName = "shared-gw"
	r.DefaultGatewayNamespace = "gateway-system"
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("Reconcile with gateway: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &gotRoute)
	if gotRoute.Status.Phase != v1.ModelRouteReady || !gotRoute.Status.ActiveFailover {
		t.Fatalf("status = %+v, want Ready with ActiveFailover=true", gotRoute.Status)
	}
	conflictCond := meta.FindStatusCondition(gotRoute.Status.Conditions, condExposureConflict)
	if conflictCond == nil || conflictCond.Status != metav1.ConditionTrue ||
		conflictCond.Reason != condReasonDuplicateExposure ||
		!strings.Contains(conflictCond.Message, "qwen-spot") {
		t.Fatalf("expected ExposureConflict=True/DuplicateSingleServiceExposure, got %+v", conflictCond)
	}
	var eventsSeen []string
	for len(rec.Events) > 0 {
		eventsSeen = append(eventsSeen, <-rec.Events)
	}
	if !slices.ContainsFunc(eventsSeen, func(ev string) bool {
		return strings.Contains(ev, condReasonDuplicateExposure)
	}) {
		t.Errorf("expected Warning event %s, got %v", condReasonDuplicateExposure, eventsSeen)
	}

	// 3. Disabling backend spec.expose clears ExposureConflict.
	spotPrimary.Spec.Expose.Enabled = false
	if err := cl.Update(ctx, spotPrimary); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatal(err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &gotRoute)
	if c := meta.FindStatusCondition(gotRoute.Status.Conditions, condExposureConflict); c != nil {
		t.Fatalf("expected ExposureConflict cleared after disabling backend expose, got %+v", c)
	}
}
