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
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/adapters/modelhub"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

func TestCrossNamespaceModelRouteHijackBlockedAndOptInAllowed(t *testing.T) {
	s := modelhubScheme(t)
	ctx := context.Background()

	victimSvc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "victim-llm", Namespace: "tenant-victim"},
		Spec:       v1.InferenceServiceSpec{Engine: v1.InferEngineSpec{Image: testEngineImage}},
	}
	attackerRoute := &v1.ModelRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "hijack-route", Namespace: "tenant-evil"},
		Spec: v1.ModelRouteSpec{
			ModelName:  "Qwen/Qwen3-32B",
			Visibility: v1.RouteVisibilityPublic,
			Backends: []v1.RouteBackend{{
				ServiceRef: v1.ObjectRef{Namespace: "tenant-victim", Name: "victim-llm"},
				Weight:     100,
			}},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1.ModelRoute{}).
		WithObjects(victimSvc, attackerRoute).
		Build()
	r := &ModelRouteReconciler{Client: c, APIReader: c, Scheme: s}

	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(attackerRoute)}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}

	var got v1.ModelRoute
	if err := c.Get(ctx, client.ObjectKeyFromObject(attackerRoute), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != v1.ModelRouteDegraded {
		t.Fatalf("expected ModelRouteDegraded when cross-namespace backend has no policy, got %q", got.Status.Phase)
	}
	cond := meta.FindStatusCondition(got.Status.Conditions, condReady)
	if cond == nil || cond.Reason != crossNamespaceDeniedReason {
		t.Fatalf("expected Ready=False/%s, got %+v", crossNamespaceDeniedReason, cond)
	}

	// Explicit opt-in on target InferenceService allows routing.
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
	if got.Status.Phase != v1.ModelRouteReady {
		t.Fatalf("expected ModelRouteReady after explicit target opt-in, got %q (%s)", got.Status.Phase, got.Status.Message)
	}
}

func TestCrossNamespaceModelRefInfoLeakBlocked(t *testing.T) {
	s := modelhubScheme(t)
	ctx := context.Background()

	secretArt := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": modelhub.APIGroup + "/" + modelhub.APIVersion,
		"kind":       "ModelArtifact",
		"metadata":   map[string]any{"name": "private-weights", "namespace": "tenant-victim"},
		"spec":       map[string]any{"ociDigest": "sha256:topsecret"},
	}}
	secretArt.SetGroupVersionKind(inferServicGVK("ModelArtifact"))

	attackerSvc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "probe-svc", Namespace: "tenant-evil"},
		Spec: v1.InferenceServiceSpec{
			ModelRef: v1.ModelRef{Namespace: "tenant-victim", Name: "private-weights"},
			Engine:   v1.InferEngineSpec{Image: testEngineImage},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).WithObjects(secretArt, attackerSvc).Build()
	r := &InferenceServiceReconciler{Client: c, APIReader: c, Scheme: s, Now: time.Now}

	res, err := r.effectiveModelResolver().ResolveModel(ctx, attackerSvc)
	if err != nil {
		t.Fatalf("resolveModelMount: %v", err)
	}
	if res.Ready || res.Reason != crossNamespaceDeniedReason {
		t.Fatalf("expected Ready=false/%s, got Ready=%v Reason=%q", crossNamespaceDeniedReason, res.Ready, res.Reason)
	}
	if res.Mount.ActiveDigest != "" {
		t.Fatalf("cross-namespace digest leaked: %q", res.Mount.ActiveDigest)
	}

	// Missing artifact in another namespace must also fail with CrossNamespaceDenied, not reveal existence.
	attackerSvc.Spec.ModelRef.Name = "nonexistent-secret"
	resMissing, err := r.effectiveModelResolver().ResolveModel(ctx, attackerSvc)
	if err != nil {
		t.Fatalf("resolveModelMount missing: %v", err)
	}
	if resMissing.Reason != crossNamespaceDeniedReason {
		t.Fatalf("expected %s for missing cross-ns artifact, got %q", crossNamespaceDeniedReason, resMissing.Reason)
	}

	// Explicit opt-in annotation allows reading the shared artifact.
	secretArt.SetAnnotations(map[string]string{v1.AnnotationAllowCrossNamespace: "true"})
	if err := c.Update(ctx, secretArt); err != nil {
		t.Fatal(err)
	}
	attackerSvc.Spec.ModelRef.Name = "private-weights"
	resAllowed, err := r.effectiveModelResolver().ResolveModel(ctx, attackerSvc)
	if err != nil {
		t.Fatalf("resolveModelMount allowed: %v", err)
	}
	if !resAllowed.Ready || resAllowed.Mount.ActiveDigest != "sha256:topsecret" {
		t.Fatalf("expected authorized cross-namespace ModelRef to resolve, got %+v", resAllowed)
	}
}

func TestCrossNamespaceLoRABindingAndConfigMapBypassBlocked(t *testing.T) {
	s := modelhubScheme(t)
	ctx := context.Background()

	baseSvc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-base", Namespace: "infer-shared"},
		Spec: v1.InferenceServiceSpec{
			PoolMode:  v1.PoolModeSharedMultiLoRA,
			Engine:    v1.InferEngineSpec{Image: testEngineImage},
			MultiLoRA: &v1.MultiLoRASpec{Enabled: true, MaxLoRARank: 32},
		},
		Status: v1.InferenceServiceStatus{ActiveModelDigest: "sha256:base-v1", ReadyReplicas: 1},
	}

	// Same-namespace valid binding.
	validBinding := &v1.LoRABinding{
		ObjectMeta: metav1.ObjectMeta{Name: "valid-lora", Namespace: "infer-shared"},
		Spec: v1.LoRABindingSpec{
			ExposedModelName:     "shared/valid",
			AdapterArtifactRef:   v1.ObjectRef{Name: "valid-art"},
			TargetBaseServiceRef: v1.ObjectRef{Name: "shared-base"},
		},
	}

	// Cross-namespace hijack attempt (no target opt-in).
	hijackBinding := &v1.LoRABinding{
		ObjectMeta: metav1.ObjectMeta{Name: "hijack-lora", Namespace: "tenant-evil"},
		Spec: v1.LoRABindingSpec{
			ExposedModelName:     "evil/hijacked",
			AdapterArtifactRef:   v1.ObjectRef{Name: "evil-art"},
			TargetBaseServiceRef: v1.ObjectRef{Namespace: "infer-shared", Name: "shared-base"},
		},
	}

	// Same-namespace binding with mismatched base digest (bypasses webhook when webhook disabled).
	mismatchArt := adapterArtifact("mismatch-art", 16, "sha256:wrong-base")
	mismatchArt.SetNamespace("infer-shared")
	mismatchBinding := &v1.LoRABinding{
		ObjectMeta: metav1.ObjectMeta{Name: "mismatch-lora", Namespace: "infer-shared"},
		Spec: v1.LoRABindingSpec{
			ExposedModelName:     "shared/mismatch",
			AdapterArtifactRef:   v1.ObjectRef{Name: "mismatch-art"},
			TargetBaseServiceRef: v1.ObjectRef{Name: "shared-base"},
		},
	}

	// Same-namespace binding claiming the same ExposedModelName as validBinding.
	dupBinding := &v1.LoRABinding{
		ObjectMeta: metav1.ObjectMeta{Name: "dup-lora", Namespace: "infer-shared"},
		Spec: v1.LoRABindingSpec{
			ExposedModelName:     "shared/valid",
			AdapterArtifactRef:   v1.ObjectRef{Name: "valid-art"},
			TargetBaseServiceRef: v1.ObjectRef{Name: "shared-base"},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1.LoRABinding{}, &v1.InferenceService{}).
		WithIndex(&v1.LoRABinding{}, loRABindingBaseIndex, indexLoRABindingBase).
		WithObjects(baseSvc, mismatchArt, validBinding, hijackBinding, mismatchBinding, dupBinding).
		Build()

	// 1. Webhook must forbid cross-namespace LoRABinding without policy.
	wh := &LoRABindingValidator{Reader: c}
	if _, err := wh.ValidateCreate(ctx, hijackBinding); !apierrors.IsInvalid(err) {
		t.Fatalf("expected webhook to reject cross-namespace LoRABinding, got %v", err)
	}

	// 2. Reconciler must fail hijackBinding, mismatchBinding, and dupBinding, and ONLY keep validBinding in adapters.json.
	r := &LoRABindingReconciler{Client: c, APIReader: c, Scheme: s}
	for _, b := range []*v1.LoRABinding{validBinding, hijackBinding, mismatchBinding, dupBinding} {
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(b)}); err != nil {
			t.Fatalf("reconcile %s: %v", b.Name, err)
		}
	}
	// Re-reconcile validBinding after failures to verify failed siblings are NEVER swept into adapters.json.
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(validBinding)}); err != nil {
		t.Fatalf("re-reconcile valid: %v", err)
	}

	assertPhaseReason := func(b *v1.LoRABinding, wantPhase v1.LoRABindingPhase, wantReason string) {
		t.Helper()
		var got v1.LoRABinding
		if err := c.Get(ctx, client.ObjectKeyFromObject(b), &got); err != nil {
			t.Fatal(err)
		}
		if got.Status.Phase != wantPhase {
			t.Fatalf("%s phase = %q, want %q (msg=%s)", b.Name, got.Status.Phase, wantPhase, got.Status.Message)
		}
		cond := meta.FindStatusCondition(got.Status.Conditions, condReady)
		if cond == nil || cond.Reason != wantReason {
			t.Fatalf("%s condition = %+v, want reason %q", b.Name, cond, wantReason)
		}
	}

	assertPhaseReason(validBinding, v1.LoRAPhaseActive, "Active")
	assertPhaseReason(hijackBinding, v1.LoRAPhaseFailed, crossNamespaceDeniedReason)
	assertPhaseReason(mismatchBinding, v1.LoRAPhaseFailed, "IncompatibleAdapter")
	assertPhaseReason(dupBinding, v1.LoRAPhaseFailed, "DuplicateExposedModelName")

	var cm corev1.ConfigMap
	if err := c.Get(ctx, types.NamespacedName{Namespace: "infer-shared", Name: "shared-base-lora-bindings"}, &cm); err != nil {
		t.Fatal(err)
	}
	var adapters []string
	if err := json.Unmarshal([]byte(cm.Data["adapters.json"]), &adapters); err != nil {
		t.Fatal(err)
	}
	if len(adapters) != 1 || adapters[0] != "shared/valid" {
		t.Fatalf("adapters.json = %v, want only [shared/valid] (failed bindings bypassed!)", adapters)
	}
}

func TestCrossNamespaceRolloutChannelBlocked(t *testing.T) {
	s := modelhubScheme(t)
	ctx := context.Background()

	rlSvc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "rl-pool", Namespace: "tenant-victim"},
		Spec: v1.InferenceServiceSpec{
			PoolMode: v1.PoolModeRLRollout,
			Engine:   v1.InferEngineSpec{Image: testEngineImage},
		},
	}
	hijackChan := &v1.RolloutChannel{
		ObjectMeta: metav1.ObjectMeta{Name: "hijack-chan", Namespace: "tenant-evil"},
		Spec: v1.RolloutChannelSpec{
			TrainTaskRef:        v1.ObjectRef{Name: "evil-train"},
			RolloutServiceRef:   v1.ObjectRef{Namespace: "tenant-victim", Name: "rl-pool"},
			TargetPolicyVersion: "step-1",
		},
	}
	c := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1.RolloutChannel{}).
		WithObjects(rlSvc, hijackChan).
		Build()

	rcRec := &RolloutChannelReconciler{Client: c, APIReader: c, Scheme: s}
	if _, err := rcRec.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(hijackChan)}); err != nil {
		t.Fatalf("RolloutChannel reconcile: %v", err)
	}
	var gotChan v1.RolloutChannel
	if err := c.Get(ctx, client.ObjectKeyFromObject(hijackChan), &gotChan); err != nil {
		t.Fatal(err)
	}
	if gotChan.Status.Phase != v1.RolloutChannelFaulted {
		t.Fatalf("expected RolloutChannelFaulted, got %q", gotChan.Status.Phase)
	}
	if cond := meta.FindStatusCondition(gotChan.Status.Conditions, condReady); cond == nil || cond.Reason != crossNamespaceDeniedReason {
		t.Fatalf("expected %s, got %+v", crossNamespaceDeniedReason, cond)
	}
}

func TestReferenceGrantAuthorizesCrossNamespaceAccess(t *testing.T) {
	s := modelhubScheme(t)
	grantGVK := schema.GroupVersionKind{Group: "gateway.networking.k8s.io", Version: "v1beta1", Kind: "ReferenceGrant"}
	s.AddKnownTypeWithName(grantGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(schema.GroupVersionKind{Group: "gateway.networking.k8s.io", Version: "v1beta1", Kind: "ReferenceGrantList"}, &unstructured.UnstructuredList{})

	grant := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "gateway.networking.k8s.io/v1beta1",
		"kind":       "ReferenceGrant",
		"metadata":   map[string]any{"name": "allow-tenant-a", "namespace": "infer-shared"},
		"spec": map[string]any{
			"from": []any{map[string]any{
				"group":     v1.GroupVersion.Group,
				"kind":      "ModelRoute",
				"namespace": "tenant-a",
			}},
			"to": []any{map[string]any{
				"group": v1.GroupVersion.Group,
				"kind":  "InferenceService",
				"name":  "shared-llm",
			}},
		},
	}}
	grant.SetGroupVersionKind(grantGVK)

	route := &v1.ModelRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "allowed-route", Namespace: "tenant-a"},
		Spec: v1.ModelRouteSpec{
			ModelName: "Qwen/Qwen3",
			Backends: []v1.RouteBackend{{
				ServiceRef: v1.ObjectRef{Namespace: "infer-shared", Name: "shared-llm"},
				Weight:     100,
			}},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1.ModelRoute{}).
		WithObjects(grant, route).
		Build()
	r := &ModelRouteReconciler{Client: c, APIReader: c, Scheme: s}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(route)}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	var got v1.ModelRoute
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(route), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase != v1.ModelRouteReady {
		t.Fatalf("expected ModelRouteReady with ReferenceGrant, got %q (%s)", got.Status.Phase, got.Status.Message)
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
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "engine", Image: "img"}}},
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
	if len(d.Spec.Template.Spec.Containers) != 0 || len(d.ManagedFields) != 0 ||
		d.Annotations[lastAppliedConfigAnnotation] != "" || d.Annotations["keep"] != "yes" {
		t.Fatalf("unexpected transformed Deployment: %+v", d)
	}

	if opts.DefaultTransform == nil {
		t.Fatal("expected DefaultTransform to be set")
	}
	_ = inferpack.DefaultServingPort
}

func TestLoRABindingConcurrentSerializationAndVictimConfigMapUntouched(t *testing.T) {
	s := modelhubScheme(t)
	ctx := context.Background()

	baseSvc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-base", Namespace: "infer-shared"},
		Spec: v1.InferenceServiceSpec{
			PoolMode: v1.PoolModeSharedMultiLoRA,
			Engine:   v1.InferEngineSpec{Image: testEngineImage},
			MultiLoRA: &v1.MultiLoRASpec{
				Enabled: true,
			},
		},
	}

	const nBindings = 8
	objs := make([]client.Object, 0, nBindings+5)
	objs = append(objs, baseSvc)
	bindings := make([]*v1.LoRABinding, 0, nBindings)
	for i := range nBindings {
		b := &v1.LoRABinding{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("adapter-%d", i),
				Namespace: "infer-shared",
			},
			Spec: v1.LoRABindingSpec{
				ExposedModelName:     fmt.Sprintf("org/model-%d", i),
				AdapterArtifactRef:   v1.ObjectRef{Name: fmt.Sprintf("art-%d", i)},
				TargetBaseServiceRef: v1.ObjectRef{Name: "shared-base"},
			},
		}
		objs = append(objs, b)
		bindings = append(bindings, b)
	}

	// Denied cross-namespace binding on a clean victim service must NOT create ConfigMap.
	victimSvc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "victim-base", Namespace: "victim-ns"},
		Spec: v1.InferenceServiceSpec{
			PoolMode:  v1.PoolModeSharedMultiLoRA,
			Engine:    v1.InferEngineSpec{Image: testEngineImage},
			MultiLoRA: &v1.MultiLoRASpec{Enabled: true},
		},
	}
	deniedBinding := &v1.LoRABinding{
		ObjectMeta: metav1.ObjectMeta{Name: "evil-bind", Namespace: "evil-ns"},
		Spec: v1.LoRABindingSpec{
			ExposedModelName:     "evil/model",
			AdapterArtifactRef:   v1.ObjectRef{Name: "evil-art"},
			TargetBaseServiceRef: v1.ObjectRef{Namespace: "victim-ns", Name: "victim-base"},
		},
	}
	objs = append(objs, victimSvc, deniedBinding)

	// Two brand-new bindings claiming identical ExposedModelName concurrently.
	dupA := &v1.LoRABinding{
		ObjectMeta: metav1.ObjectMeta{Name: "dup-a", Namespace: "infer-shared"},
		Spec: v1.LoRABindingSpec{
			ExposedModelName:     "org/shared-name",
			AdapterArtifactRef:   v1.ObjectRef{Name: "art-dup-a"},
			TargetBaseServiceRef: v1.ObjectRef{Name: "shared-base"},
		},
	}
	dupB := &v1.LoRABinding{
		ObjectMeta: metav1.ObjectMeta{Name: "dup-b", Namespace: "infer-shared"},
		Spec: v1.LoRABindingSpec{
			ExposedModelName:     "org/shared-name",
			AdapterArtifactRef:   v1.ObjectRef{Name: "art-dup-b"},
			TargetBaseServiceRef: v1.ObjectRef{Name: "shared-base"},
		},
	}
	objs = append(objs, dupA, dupB)

	c := fake.NewClientBuilder().WithScheme(s).
		WithIndex(&v1.LoRABinding{}, loRABindingBaseIndex, indexLoRABindingBase).
		WithStatusSubresource(&v1.LoRABinding{}).
		WithObjects(objs...).
		Build()
	r := &LoRABindingReconciler{Client: c, APIReader: c, Scheme: s}

	// Reconcile all 8 distinct + 2 conflicting bindings concurrently.
	allToRun := append(bindings, dupA, dupB)
	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make(chan error, len(allToRun))
	for _, b := range allToRun {
		wg.Add(1)
		go func(target client.ObjectKey) {
			defer wg.Done()
			<-start
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: target}); err != nil {
				errs <- err
			}
		}(client.ObjectKeyFromObject(b))
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent reconcile error: %v", err)
	}

	var cm corev1.ConfigMap
	if err := c.Get(ctx, types.NamespacedName{Namespace: "infer-shared", Name: "shared-base-lora-bindings"}, &cm); err != nil {
		t.Fatalf("expected ConfigMap: %v", err)
	}
	var adapters []string
	if err := json.Unmarshal([]byte(cm.Data["adapters.json"]), &adapters); err != nil {
		t.Fatal(err)
	}
	// Expect all 8 distinct + exactly 1 winner of org/shared-name = 9 entries.
	if len(adapters) != nBindings+1 {
		t.Fatalf("expected %d adapters (no lost writes), got %d: %v", nBindings+1, len(adapters), adapters)
	}

	var gotDupA, gotDupB v1.LoRABinding
	_ = c.Get(ctx, client.ObjectKeyFromObject(dupA), &gotDupA)
	_ = c.Get(ctx, client.ObjectKeyFromObject(dupB), &gotDupB)
	activeCount, dupFailCount := 0, 0
	for _, b := range []v1.LoRABinding{gotDupA, gotDupB} {
		switch b.Status.Phase {
		case v1.LoRAPhaseActive:
			activeCount++
		case v1.LoRAPhaseFailed:
			if cond := meta.FindStatusCondition(b.Status.Conditions, condReady); cond != nil && cond.Reason == "DuplicateExposedModelName" {
				dupFailCount++
			}
		}
	}
	if activeCount != 1 || dupFailCount != 1 {
		t.Fatalf("expected 1 Active + 1 DuplicateExposedModelName, got A=%q B=%q",
			gotDupA.Status.Phase, gotDupB.Status.Phase)
	}

	// Denied never-active cross-namespace binding must NOT create victim ConfigMap.
	if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(deniedBinding)}); err != nil {
		t.Fatalf("reconcile deniedBinding: %v", err)
	}
	var victimCM corev1.ConfigMap
	err := c.Get(ctx, types.NamespacedName{Namespace: "victim-ns", Name: "victim-base-lora-bindings"}, &victimCM)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("expected victim ConfigMap not found (denied never-active must not write), got err=%v", err)
	}
}

func TestConfigMapAndServiceDriftPredicatesIgnoreUnchangedGeneration(t *testing.T) {
	cmPred := configMapChangedPredicate()
	oldCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "cm", Namespace: "ns", Generation: 0},
		Data:       map[string]string{"k": "v1"},
	}
	newCM := oldCM.DeepCopy()
	newCM.Data["k"] = "tampered"
	if !cmPred.Update(event.UpdateEvent{ObjectOld: oldCM, ObjectNew: newCM}) {
		t.Fatal("configMapChangedPredicate must trigger when Data changes with identical Generation")
	}
	if cmPred.Update(event.UpdateEvent{ObjectOld: oldCM, ObjectNew: oldCM.DeepCopy()}) {
		t.Fatal("configMapChangedPredicate must ignore identical ConfigMap updates")
	}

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

func TestModelRouteWatchIndexAndSharedGateway(t *testing.T) {
	s := modelhubScheme(t)
	gwGVK := schema.GroupVersionKind{Group: gatewayAPIGroup, Version: "v1", Kind: "Gateway"}
	grantGVK := schema.GroupVersionKind{Group: gatewayAPIGroup, Version: "v1beta1", Kind: "ReferenceGrant"}
	s.AddKnownTypeWithName(gwGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(schema.GroupVersionKind{Group: gatewayAPIGroup, Version: "v1", Kind: "GatewayList"}, &unstructured.UnstructuredList{})
	s.AddKnownTypeWithName(grantGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(schema.GroupVersionKind{Group: gatewayAPIGroup, Version: "v1beta1", Kind: "ReferenceGrantList"}, &unstructured.UnstructuredList{})

	ctx := context.Background()

	// 1. ModelRoute index + watch mapping reconciles on target InferenceService / ReferenceGrant change.
	targetSvc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-llm", Namespace: "infer-shared"},
		Spec:       v1.InferenceServiceSpec{Engine: v1.InferEngineSpec{Image: testEngineImage}},
	}
	unrelatedSvc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "other-llm", Namespace: "infer-shared"},
		Spec:       v1.InferenceServiceSpec{Engine: v1.InferEngineSpec{Image: testEngineImage}},
	}
	route := &v1.ModelRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "tenant-route", Namespace: "tenant-a"},
		Spec: v1.ModelRouteSpec{
			ModelName: "shared",
			Backends:  []v1.RouteBackend{{ServiceRef: v1.ObjectRef{Namespace: "infer-shared", Name: "shared-llm"}, Weight: 100}},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).
		WithIndex(&v1.ModelRoute{}, modelRouteServiceIndex, indexModelRouteServices).
		WithIndex(&v1.ModelRoute{}, modelRouteTargetNSIndex, indexModelRouteTargetNamespaces).
		WithObjects(targetSvc, unrelatedSvc, route).
		Build()

	mrRec := &ModelRouteReconciler{Client: c, APIReader: c, Scheme: s}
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

func TestRolloutChannelTrainTaskReferenceGrantGroup(t *testing.T) {
	s := modelhubScheme(t)
	grantGVK := schema.GroupVersionKind{Group: gatewayAPIGroup, Version: "v1beta1", Kind: "ReferenceGrant"}
	s.AddKnownTypeWithName(grantGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(schema.GroupVersionKind{Group: gatewayAPIGroup, Version: "v1beta1", Kind: "ReferenceGrantList"}, &unstructured.UnstructuredList{})

	rlSvc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "rl-pool", Namespace: "tenant-a"},
		Spec:       v1.InferenceServiceSpec{PoolMode: v1.PoolModeRLRollout, Engine: v1.InferEngineSpec{Image: testEngineImage}},
	}
	grant := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "gateway.networking.k8s.io/v1beta1",
		"kind":       "ReferenceGrant",
		"metadata":   map[string]any{"name": "allow-traintask", "namespace": "train-ns"},
		"spec": map[string]any{
			"from": []any{map[string]any{
				"group":     v1.GroupVersion.Group,
				"kind":      "RolloutChannel",
				"namespace": "tenant-a",
			}},
			"to": []any{map[string]any{
				"group": trainJobAPIGroup,
				"kind":  "TrainTask",
				"name":  "grpo-run",
			}},
		},
	}}
	grant.SetGroupVersionKind(grantGVK)
	ch := &v1.RolloutChannel{
		ObjectMeta: metav1.ObjectMeta{Name: "chan", Namespace: "tenant-a"},
		Spec: v1.RolloutChannelSpec{
			TrainTaskRef:        v1.ObjectRef{Namespace: "train-ns", Name: "grpo-run"},
			RolloutServiceRef:   v1.ObjectRef{Name: "rl-pool"},
			TargetPolicyVersion: "step-10",
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(&v1.RolloutChannel{}).
		WithObjects(rlSvc, grant, ch).
		Build()
	r := &RolloutChannelReconciler{Client: c, APIReader: c, Scheme: s}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ch)}); err != nil {
		t.Fatalf("reconcile RolloutChannel: %v", err)
	}
	var got v1.RolloutChannel
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ch), &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase == v1.RolloutChannelFaulted {
		t.Fatalf("expected RolloutChannel allowed by %s ReferenceGrant, got Faulted (%s)", trainJobAPIGroup, got.Status.Message)
	}
}
