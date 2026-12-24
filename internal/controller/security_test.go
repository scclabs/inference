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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
	"github.com/scclabs/inference/pkg/spi"
)

func securityTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := newFeaturesScheme(t)
	for _, gvk := range []schema.GroupVersionKind{
		compiler.HTTPRouteGVK,
		{Group: gatewayAPIGroup, Version: "v1", Kind: "Gateway"},
		{Group: gatewayAPIGroup, Version: "v1beta1", Kind: "ReferenceGrant"},
	} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(
			schema.GroupVersionKind{Group: gvk.Group, Version: gvk.Version, Kind: gvk.Kind + "List"},
			&unstructured.UnstructuredList{},
		)
	}
	return s
}

func TestCrossNamespaceInferenceRouteHijackBlockedAndOptInAllowed(t *testing.T) {
	s := securityTestScheme(t)
	ctx := context.Background()

	victimSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "victim-llm", Namespace: "tenant-victim"},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Image: testEngineImage},
			Roles:  []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
		},
		Status: v1.InferenceDeploymentStatus{Phase: v1.DeploymentPhaseReady, ReadyReplicas: 1},
	}
	attackerRoute := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "hijack-route", Namespace: "tenant-evil"},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"Qwen/Qwen3-32B"},
			Backends: []v1.RouteBackend{{
				DeploymentRef: v1.ObjectRef{Namespace: "tenant-victim", Name: "victim-llm"},
				Weight:        100,
			}},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1.InferenceRoute{}).
		WithObjects(victimSvc, attackerRoute).
		Build()
	r := &InferenceRouteReconciler{Client: c, APIReader: c, Scheme: s, DefaultGatewayName: "test-gateway"}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(attackerRoute)}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	var got v1.InferenceRoute
	if err := c.Get(ctx, client.ObjectKeyFromObject(attackerRoute), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != v1.InferenceRouteDegraded {
		t.Fatalf("expected InferenceRouteDegraded when cross-namespace backend has no policy, got %q", got.Status.Phase)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, condReady)
	if cond == nil || cond.Reason != spi.ReasonCrossNamespaceDenied {
		t.Fatalf("expected Ready=False/%s, got %+v", spi.ReasonCrossNamespaceDenied, cond)
	}

	// Explicit opt-in on target InferenceDeployment allows routing.
	victimSvc.Annotations = map[string]string{v1.AnnotationAllowedNamespaces: "tenant-evil"}
	if err := c.Update(ctx, victimSvc); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(attackerRoute)}); err != nil {
		t.Fatal(err)
	}
	if err := c.Get(ctx, client.ObjectKeyFromObject(attackerRoute), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != v1.InferenceRouteReady {
		t.Fatalf("expected InferenceRouteReady after explicit target opt-in, got %q (%s)", got.Status.Phase, got.Status.Message)
	}
}

func TestReferenceGrantAuthorizesMatchingKindAndBlocksKindMismatchSEC08(t *testing.T) {
	s := securityTestScheme(t)
	grantGVK := schema.GroupVersionKind{Group: gatewayAPIGroup, Version: "v1beta1", Kind: "ReferenceGrant"}

	sharedTarget := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-llm", Namespace: "infer-shared"},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Image: testEngineImage},
			Roles:  []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
		},
		Status: v1.InferenceDeploymentStatus{Phase: v1.DeploymentPhaseReady, ReadyReplicas: 1},
	}

	// A ReferenceGrant that only allows core Service must NOT authorize an InferencePool backend (SEC-08).
	serviceOnlyGrant := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "gateway.networking.k8s.io/v1beta1",
		"kind":       "ReferenceGrant",
		"metadata":   map[string]any{"name": "allow-svc-only", "namespace": "infer-shared"},
		"spec": map[string]any{
			"from": []any{map[string]any{
				"group":     gatewayAPIGroup,
				"kind":      "HTTPRoute",
				"namespace": "tenant-a",
			}},
			"to": []any{map[string]any{
				"group": "",
				"kind":  "Service",
				"name":  "shared-llm",
			}},
		},
	}}
	serviceOnlyGrant.SetGroupVersionKind(grantGVK)

	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-route", Namespace: "tenant-a"},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"Qwen/Qwen3"},
			Backends: []v1.RouteBackend{{
				DeploymentRef: v1.ObjectRef{Namespace: "infer-shared", Name: "shared-llm"},
				BackendKind:   v1.RouteBackendInferencePool,
				Weight:        100,
			}},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1.InferenceRoute{}).
		WithObjects(sharedTarget, serviceOnlyGrant, route).
		Build()
	r := &InferenceRouteReconciler{
		Client:             c,
		APIReader:          c,
		Scheme:             s,
		DefaultGatewayName: "test-gateway",
		DefaultEPPMode:     v1.EPPModeDedicated,
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(route)}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var got v1.InferenceRoute
	_ = c.Get(context.Background(), client.ObjectKeyFromObject(route), &got)
	if got.Status.Phase != v1.InferenceRouteDegraded {
		t.Fatalf("SEC-08: Service-only ReferenceGrant must NOT authorize InferencePool backend, got phase %q", got.Status.Phase)
	}

	// Adding an InferenceDeployment ReferenceGrant authorizes the InferenceRoute.
	grant := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "gateway.networking.k8s.io/v1beta1",
		"kind":       "ReferenceGrant",
		"metadata":   map[string]any{"name": "allow-tenant-a", "namespace": "infer-shared"},
		"spec": map[string]any{
			"from": []any{map[string]any{
				"group":     v1.GroupVersion.Group,
				"kind":      "InferenceRoute",
				"namespace": "tenant-a",
			}},
			"to": []any{map[string]any{
				"group": v1.GroupVersion.Group,
				"kind":  "InferenceDeployment",
				"name":  "shared-llm",
			}},
		},
	}}
	grant.SetGroupVersionKind(grantGVK)
	if err := c.Create(context.Background(), grant); err != nil {
		t.Fatal(err)
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(route)}); err != nil {
		t.Fatalf("reconcile with InferenceDeployment grant: %v", err)
	}
	_ = c.Get(context.Background(), client.ObjectKeyFromObject(route), &got)
	if got.Status.Phase != v1.InferenceRouteReady {
		t.Fatalf("expected InferenceRouteReady with matching ReferenceGrant, got %q (%s)", got.Status.Phase, got.Status.Message)
	}
}

func TestCacheTransformStripsHeavyFields(t *testing.T) {
	opts := CacheOptions(CacheConfig{EnableNodeCache: true})
	pod := makeHeavyPod(42)
	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "dep",
			Namespace: "default",
			Annotations: map[string]string{
				lastAppliedConfigAnnotation: strings.Repeat("z", 4096),
				"keep":                      "yes",
			},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "mgr"}},
		},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					NodeSelector: map[string]string{"nvidia.com/gpu.product": "NVIDIA-H800"},
					Containers: []corev1.Container{{
						Name:  "engine",
						Image: "img",
						Args:  []string{"--model=/models"},
						Env:   []corev1.EnvVar{{Name: "HEAVY", Value: strings.Repeat("x", 1024)}},
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{
								"nvidia.com/gpu": resource.MustParse("4"),
							},
						},
					}},
				},
			},
		},
	}

	outPod, err := transformCachedPod(pod)
	if err != nil {
		t.Fatal(err)
	}
	p := outPod.(*corev1.Pod)
	if len(p.Spec.Containers) != 0 || len(p.ManagedFields) != 0 || len(p.Annotations) != 0 ||
		len(p.Status.ContainerStatuses) != 0 || p.Status.Phase != corev1.PodRunning {
		t.Fatalf("unexpected transformed Pod: %+v", p)
	}

	outDep, err := transformCachedDeployment(dep)
	if err != nil {
		t.Fatal(err)
	}
	d := outDep.(*appsv1.Deployment)
	if len(d.Spec.Template.Spec.Containers) != 1 ||
		d.Spec.Template.Spec.Containers[0].Name != "engine" ||
		d.Spec.Template.Spec.Containers[0].Image != "" ||
		len(d.Spec.Template.Spec.Containers[0].Env) != 0 ||
		len(d.Spec.Template.Spec.Containers[0].Args) != 0 ||
		d.Spec.Template.Spec.Containers[0].Resources.Limits["nvidia.com/gpu"] != resource.MustParse("4") ||
		d.Spec.Template.Spec.NodeSelector["nvidia.com/gpu.product"] != "NVIDIA-H800" ||
		len(d.ManagedFields) != 0 ||
		d.Annotations[lastAppliedConfigAnnotation] != "" || d.Annotations["keep"] != "yes" {
		t.Fatalf("unexpected transformed Deployment: %+v", d)
	}

	if opts.DefaultTransform == nil {
		t.Fatal("expected DefaultTransform to be set")
	}
}

func TestServiceDriftPredicateIgnoresUnchangedGeneration(t *testing.T) {
	svcPred := serviceChangedPredicate()
	oldSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "ns", Generation: 1},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{"app": "vllm"},
			Ports:    []corev1.ServicePort{{Port: 8000}},
		},
	}
	tamperedSvc := oldSvc.DeepCopy()
	tamperedSvc.Spec.Ports[0].Port = 9999
	if !svcPred.Update(event.UpdateEvent{ObjectOld: oldSvc, ObjectNew: tamperedSvc}) {
		t.Fatal("serviceChangedPredicate must trigger when Spec changes with identical Generation")
	}
	statusOnlySvc := oldSvc.DeepCopy()
	statusOnlySvc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "1.2.3.4"}}
	if svcPred.Update(event.UpdateEvent{ObjectOld: oldSvc, ObjectNew: statusOnlySvc}) {
		t.Fatal("serviceChangedPredicate must suppress status-only Service updates")
	}
}

func TestInferenceRouteWatchIndexAndSharedGateway(t *testing.T) {
	s := securityTestScheme(t)
	ctx := context.Background()

	targetSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-llm", Namespace: "infer-shared"},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Image: testEngineImage},
			Roles:  []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
		},
	}
	unrelatedSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "other-llm", Namespace: "infer-shared"},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Image: testEngineImage},
			Roles:  []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
		},
	}
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "tenant-route", Namespace: "tenant-a"},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"shared"},
			Backends:   []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Namespace: "infer-shared", Name: "shared-llm"}, Weight: 100}},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).
		WithIndex(&v1.InferenceRoute{}, inferenceRouteDeploymentIndex, indexInferenceRouteServices).
		WithIndex(&v1.InferenceRoute{}, inferenceRouteTargetNSIndex, indexInferenceRouteTargetNamespaces).
		WithObjects(targetSvc, unrelatedSvc, route).
		Build()

	mrRec := &InferenceRouteReconciler{Client: c, APIReader: c, Scheme: s, DefaultGatewayName: "test-gateway"}
	if reqs := mrRec.routesForService(ctx, targetSvc); len(reqs) != 1 || reqs[0].Name != "tenant-route" {
		t.Fatalf("routesForService(targetSvc) = %v, want [tenant-a/tenant-route]", reqs)
	}
	if reqs := mrRec.routesForService(ctx, unrelatedSvc); len(reqs) != 0 {
		t.Fatalf("routesForService(unrelatedSvc) = %v, want empty", reqs)
	}
	grantInShared := &unstructured.Unstructured{}
	grantInShared.SetNamespace("infer-shared")
	if reqs := mrRec.routesForReferenceGrant(ctx, grantInShared); len(reqs) != 1 || reqs[0].Name != "tenant-route" {
		t.Fatalf("routesForReferenceGrant = %v, want [tenant-a/tenant-route]", reqs)
	}
}
