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
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

func hardeningTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(v1.AddToScheme(s))
	for _, gvk := range []schema.GroupVersionKind{
		{Group: "gateway.networking.k8s.io", Version: "v1", Kind: "HTTPRoute"},
		{Group: "inference.networking.k8s.io", Version: "v1", Kind: "InferencePool"},
	} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(schema.GroupVersionKind{Group: gvk.Group, Version: gvk.Version, Kind: gvk.Kind + "List"}, &unstructured.UnstructuredList{})
	}
	return s
}

func TestFingerprintGateSkipsSteadyStateWrites(t *testing.T) {
	s := hardeningTestScheme(t)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "fp-svc",
			Namespace:  "team-a",
			UID:        types.UID("uid-fp-1"),
			Generation: 1,
		},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Type: v1.EngineVLLM, Image: "vllm/vllm-openai:v0.9.2"},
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
		Scheme:                    s,
		Fingerprints:              NewFingerprintCache(),
		DisableGatewayIntegration: true,
		Now:                       func() time.Time { return time.Unix(1700000000, 0) },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-a", Name: "fp-svc"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	firstWrites := applyCount.Load()
	if firstWrites == 0 {
		t.Fatal("expected initial reconcile to apply child resources")
	}

	applyCount.Store(0)
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("second steady-state reconcile: %v", err)
	}
	if got := applyCount.Load(); got != 0 {
		t.Fatalf("steady-state reconcile performed %d APIServer applies, want 0 (FingerprintCache hit)", got)
	}
}

func TestPDRouterGatesReady(t *testing.T) {
	s := hardeningTestScheme(t)

	t.Run("BUG-05 disaggregated router 0/1 blocks Ready phase", func(t *testing.T) {
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "pd-svc", Namespace: "team-a", UID: "uid-pd1", Generation: 1},
			Spec: v1.InferenceDeploymentSpec{
				Engine:          v1.InferEngineSpec{Image: "vllm/vllm-openai:v0.9.2"},
				RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
				Roles: []v1.RoleSpec{
					{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 1},
					{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 1},
					{Name: "pd-router", Kind: v1.RoleKindRouter, Replicas: 1},
				},
			},
		}
		prefillDep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "pd-svc-prefill", Namespace: "team-a"},
			Status:     appsv1.DeploymentStatus{ReadyReplicas: 1},
		}
		decodeDep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "pd-svc-decode", Namespace: "team-a"},
			Status:     appsv1.DeploymentStatus{ReadyReplicas: 1},
		}
		routerDep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "pd-svc-pd-router", Namespace: "team-a"},
			Status:     appsv1.DeploymentStatus{ReadyReplicas: 0},
		}
		cl := fake.NewClientBuilder().
			WithScheme(s).
			WithObjects(svc, prefillDep, decodeDep, routerDep).
			WithStatusSubresource(svc, prefillDep, decodeDep, routerDep).
			Build()
		r := &InferenceDeploymentReconciler{
			Client:                    cl,
			Scheme:                    s,
			DisableGatewayIntegration: true,
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{
			NamespacedName: types.NamespacedName{Namespace: "team-a", Name: "pd-svc"},
		}); err != nil {
			t.Fatal(err)
		}
		var cur v1.InferenceDeployment
		_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "pd-svc"}, &cur)
		if cur.Status.Phase == v1.DeploymentPhaseReady {
			t.Fatalf("expected PD service with 0/1 router to NOT be Ready, got Ready")
		}
	})
}

func TestInferenceRouteResolvesCustomServingPortAndZeroFallbackWeight(t *testing.T) {
	s := hardeningTestScheme(t)
	primary := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "custom-8080", Namespace: "ai"},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Image: "img", ServingPort: 8080},
			Roles:  []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
		},
		Status: v1.InferenceDeploymentStatus{Phase: v1.DeploymentPhaseReady, ReadyReplicas: 1},
	}
	backup := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "backup-9090", Namespace: "ai"},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Image: "img", ServingPort: 9090},
			Roles:  []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
		},
		Status: v1.InferenceDeploymentStatus{Phase: v1.DeploymentPhaseReady, ReadyReplicas: 1},
	}
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-port", Namespace: "ai", Generation: 1},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"custom-model"},
			Backends: []v1.RouteBackend{
				{DeploymentRef: v1.ObjectRef{Name: "custom-8080"}, BackendKind: v1.RouteBackendService, Weight: 100},
			},
			FallbackDeploymentRef: &v1.ObjectRef{Name: "backup-9090"},
			FallbackBackendKind:   v1.RouteBackendService,
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(primary, backup, route).WithStatusSubresource(route).Build()
	r := &InferenceRouteReconciler{Client: cl, APIReader: cl, Scheme: s, DefaultGatewayName: "test-gateway"}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "ai", Name: "rt-port"},
	}); err != nil {
		t.Fatalf("InferenceRoute reconcile: %v", err)
	}
	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(schema.GroupVersionKind{Group: "gateway.networking.k8s.io", Version: "v1", Kind: "HTTPRoute"})
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ai", Name: compiler.HTTPRouteName("rt-port")}, hr); err != nil {
		t.Fatal(err)
	}
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	brefs := rules[0].(map[string]any)["backendRefs"].([]any)
	if brefs[0].(map[string]any)["port"] != int64(8080) {
		t.Fatalf("primary port = %v, want 8080", brefs[0].(map[string]any)["port"])
	}
	if brefs[1].(map[string]any)["port"] != int64(9090) || brefs[1].(map[string]any)["weight"] != int64(0) {
		t.Fatalf("fallback = %+v, want port=9090 weight=0", brefs[1])
	}
}

func TestServicesForNodeAndListServicePodsUseNativeFieldIndexes(t *testing.T) {
	ctx := context.Background()
	s := hardeningTestScheme(t)

	pods := []client.Object{
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "svc-a-0", Namespace: "ns-a",
				Labels: map[string]string{v1.LabelDeployment: "svc-a", v1.LabelRole: "serving"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-1"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "svc-a-1", Namespace: "ns-a",
				Labels: map[string]string{v1.LabelDeployment: "svc-a", v1.LabelRole: "serving"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-1"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "svc-a-epp-0", Namespace: "ns-a",
				Labels: map[string]string{v1.LabelDeployment: "svc-a", v1.LabelRole: "epp"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-1"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "svc-b-0", Namespace: "ns-b",
				Labels: map[string]string{v1.LabelDeployment: "svc-b", v1.LabelRole: "serving"},
			},
			Spec:   corev1.PodSpec{NodeName: "node-2"},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(pods...).
		WithIndex(&corev1.Pod{}, podNodeIndex, indexPodNode).
		WithIndex(&corev1.Pod{}, podServiceIndex, indexPodService).
		Build()
	r := &InferenceDeploymentReconciler{Client: cl, Scheme: s}

	reqs := r.servicesForNode(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-1"}})
	if len(reqs) != 1 || reqs[0].Namespace != "ns-a" || reqs[0].Name != "svc-a" {
		t.Fatalf("servicesForNode(node-1) = %+v, want [ns-a/svc-a]", reqs)
	}

	gotPods, err := r.listServicePods(ctx, &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "svc-a", Namespace: "ns-a"},
	})
	if err != nil {
		t.Fatalf("listServicePods: %v", err)
	}
	if len(gotPods) != 3 {
		t.Fatalf("listServicePods(ns-a/svc-a) returned %d pods, want 3", len(gotPods))
	}
}
