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
	"errors"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

func regressionScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestLoRABindingTransientGetErrorRetriesWithoutMarkingFailed(t *testing.T) {
	s := regressionScheme(t)
	binding := &v1.LoRABinding{
		ObjectMeta: metav1.ObjectMeta{Name: "lora-1", Namespace: "team-a"},
		Spec: v1.LoRABindingSpec{
			TargetBaseServiceRef: v1.ObjectRef{Name: "base-a"},
			AdapterArtifactRef:   v1.ObjectRef{Name: "art-1"},
			ExposedModelName:     "adapter-1",
		},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.LoRABinding{}).
		WithObjects(binding).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*v1.InferenceService); ok {
					return errors.New("transient apiserver 503")
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()

	r := &LoRABindingReconciler{Client: cl, Scheme: s}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-a", Name: "lora-1"}}); err == nil {
		t.Fatal("expected transient InferenceService Get error to be returned for retry")
	}
	var got v1.LoRABinding
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "lora-1"}, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status.Phase == v1.LoRAPhaseFailed {
		t.Fatalf("transient Get error must not mark LoRABinding Failed, got status=%+v", got.Status)
	}
}

func TestRolloutChannelTransientGetErrorKeepsConfigMap(t *testing.T) {
	s := regressionScheme(t)
	ch := &v1.RolloutChannel{
		ObjectMeta: metav1.ObjectMeta{Name: "rc-1", Namespace: "team-a"},
		Spec: v1.RolloutChannelSpec{
			TrainTaskRef:      v1.ObjectRef{Name: "train-1"},
			RolloutServiceRef: v1.ObjectRef{Name: "rollout-svc"},
		},
	}
	existingCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "rc-1-rollout", Namespace: "team-a"},
		Data:       map[string]string{"channel.json": `{"policyVersion":"v1"}`},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.RolloutChannel{}).
		WithObjects(ch, existingCM).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*v1.InferenceService); ok {
					return errors.New("transient apiserver 503")
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()

	r := &RolloutChannelReconciler{Client: cl, Scheme: s}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-a", Name: "rc-1"}}); err == nil {
		t.Fatal("expected transient InferenceService Get error to be returned")
	}
	var cm corev1.ConfigMap
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "rc-1-rollout"}, &cm); err != nil {
		t.Fatalf("active rollout ConfigMap must not be deleted on transient error: %v", err)
	}
}

func TestLoRABindingRetargetResyncsOldBaseConfigMap(t *testing.T) {
	s := regressionScheme(t)
	makeBase := func(name string) *v1.InferenceService {
		return &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a", UID: types.UID("uid-" + name)},
			Spec: v1.InferenceServiceSpec{
				Engine:   v1.InferEngineSpec{Type: v1.EngineVLLM},
				PoolMode: v1.PoolModeSharedMultiLoRA,
				MultiLoRA: &v1.MultiLoRASpec{
					Enabled: true,
				},
			},
		}
	}
	baseA := makeBase("base-a")
	baseB := makeBase("base-b")
	binding := &v1.LoRABinding{
		ObjectMeta: metav1.ObjectMeta{Name: "lora-move", Namespace: "team-a"},
		Spec: v1.LoRABindingSpec{
			TargetBaseServiceRef: v1.ObjectRef{Name: "base-a"},
			AdapterArtifactRef:   v1.ObjectRef{Name: "art-1"},
			ExposedModelName:     "adapter-move",
		},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithIndex(&v1.LoRABinding{}, loRABindingBaseIndex, func(o client.Object) []string {
			b := o.(*v1.LoRABinding)
			return []string{defaultNamespace(b.Spec.TargetBaseServiceRef.Namespace, b.Namespace) + "/" + b.Spec.TargetBaseServiceRef.Name}
		}).
		WithStatusSubresource(&v1.LoRABinding{}).
		WithObjects(baseA, baseB, binding).
		Build()

	r := &LoRABindingReconciler{Client: cl, Scheme: s}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-a", Name: "lora-move"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	var cmA corev1.ConfigMap
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "base-a-lora-bindings"}, &cmA); err != nil {
		t.Fatalf("expected base-a ConfigMap: %v", err)
	}
	if !strings.Contains(cmA.Data["adapters.json"], "adapter-move") {
		t.Fatalf("expected adapter-move in base-a adapters.json, got %s", cmA.Data["adapters.json"])
	}

	// Retarget binding from base-a to base-b and reconcile.
	var cur v1.LoRABinding
	if err := cl.Get(context.Background(), req.NamespacedName, &cur); err != nil {
		t.Fatal(err)
	}
	cur.Spec.TargetBaseServiceRef.Name = "base-b"
	if err := cl.Update(context.Background(), &cur); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("retarget reconcile: %v", err)
	}

	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "base-a-lora-bindings"}, &cmA); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(cmA.Data["adapters.json"], "adapter-move") {
		t.Fatalf("stale adapter-move was not removed from old base-a ConfigMap: %s", cmA.Data["adapters.json"])
	}
	var cmB corev1.ConfigMap
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "base-b-lora-bindings"}, &cmB); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(cmB.Data["adapters.json"], "adapter-move") {
		t.Fatalf("expected adapter-move in new base-b ConfigMap, got %s", cmB.Data["adapters.json"])
	}
}

func TestCanaryCleanupSkipsUnownedDeployment(t *testing.T) {
	s := regressionScheme(t)
	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llm", Namespace: "team-a", UID: types.UID("uid-llm")},
		Spec: v1.InferenceServiceSpec{
			Engine: v1.InferEngineSpec{Type: v1.EngineVLLM},
		},
	}
	foreignCanary := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-canary", Namespace: "team-a"},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc, foreignCanary).Build()
	r := &InferenceServiceReconciler{Client: cl, Scheme: s}

	if _, err := r.reconcileCompiledPlan(context.Background(), svc, v1.TopologySingleNode, inferpack.ModelMountSpec{}, true, time.Now()); err != nil {
		t.Fatalf("reconcileCompiledPlan: %v", err)
	}
	var stillThere appsv1.Deployment
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "llm-canary"}, &stillThere); err != nil {
		t.Fatalf("unowned Deployment llm-canary must not be deleted: %v", err)
	}
}
