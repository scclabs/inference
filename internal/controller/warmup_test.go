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
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
	"github.com/scclabs/inference/pkg/spi"
)

type toggleModelResolver struct {
	ready   bool
	pvcName string
	digest  string
}

func (r *toggleModelResolver) ResolveModel(_ context.Context, _ *v1.InferenceDeployment) (spi.ModelMountResult, error) {
	if !r.ready {
		return spi.ModelMountResult{
			Ready:   false,
			Reason:  "CacheWarming",
			Message: "Model weights are warming in cache",
		}, nil
	}
	return spi.ModelMountResult{
		Mount: compiler.ModelMountSpec{
			PVCName:      r.pvcName,
			SubPath:      "weights/v1",
			MountPath:    "/models",
			BoundCache:   "cache-v1",
			ActiveDigest: r.digest,
		},
		Ready:   true,
		Message: "Model cache ready",
	}, nil
}

// Verifies the warmup gate: while a pluggable ModelSourceResolver reports Ready=false
// (WarmingCache), no initial workload is rendered; once running, subsequent cache
// re-warming preserves and continues reconciling the running workload.
func TestWarmupGateAndRunningReWarming(t *testing.T) {
	ctx := context.Background()
	s := newFeaturesScheme(t)

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "warmup-llm", Namespace: "default", UID: "uid-warm", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			ModelSource: v1.ModelSource{
				ExternalRef: &v1.ExternalModelRef{APIGroup: "registry.example.com", Kind: "ClusterModel", Name: "qwen"},
			},
			Engine: v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
			Roles: []v1.RoleSpec{{
				Name:     "serving",
				Kind:     v1.RoleKindServing,
				Replicas: 2,
				Resources: corev1.ResourceList{
					"nvidia.com/gpu": resource.MustParse("1"),
				},
			}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(svc).WithStatusSubresource(svc).Build()
	resolver := &toggleModelResolver{ready: false, pvcName: "cache-pvc", digest: "sha256:warmv1"}
	r := &InferenceDeploymentReconciler{
		Client:                    cl,
		APIReader:                 cl,
		Scheme:                    s,
		ModelResolver:             resolver,
		Fingerprints:              NewFingerprintCache(),
		DisableGatewayIntegration: true,
		DisableGangIntegration:    true,
		DisableKEDAIntegration:    true,
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: svc.Name}}

	// 1. Initial reconcile while WarmingCache renders NO Deployment and requeues.
	res, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("initial reconcile: %v", err)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("expected RequeueAfter > 0 while WarmingCache, got %+v", res)
	}
	var cur v1.InferenceDeployment
	_ = cl.Get(ctx, req.NamespacedName, &cur)
	if cur.Status.Phase != v1.DeploymentPhaseWarmingCache || cur.Status.DesiredReplicas != 2 {
		t.Fatalf("status = %+v, want WarmingCache/2", cur.Status)
	}
	var dep appsv1.Deployment
	if err := cl.Get(ctx, req.NamespacedName, &dep); !apierrors.IsNotFound(err) {
		t.Fatalf("expected no Deployment while initial WarmingCache, got err=%v", err)
	}

	// 2. Cache becomes Ready -> Deployment created and reaches Ready.
	resolver.ready = true
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("ready reconcile: %v", err)
	}
	if err := cl.Get(ctx, req.NamespacedName, &dep); err != nil {
		t.Fatalf("expected Deployment once cache Ready: %v", err)
	}
	dep.Status.Replicas = 2
	dep.Status.ReadyReplicas = 2
	dep.Status.UpdatedReplicas = 2
	_ = cl.Status().Update(ctx, &dep)

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile after deployment ready: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &cur)
	if cur.Status.Phase != v1.DeploymentPhaseReady || cur.Status.ActiveModelDigest != "sha256:warmv1" {
		t.Fatalf("status = %+v, want Ready with digest sha256:warmv1", cur.Status)
	}

	// 3. Cache starts re-warming while running -> scale update still reconciles existing Deployment.
	resolver.ready = false
	cur.Spec.Roles[0].Replicas = 3
	cur.Generation = 2
	_ = cl.Update(ctx, &cur)
	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("re-warming reconcile: %v", err)
	}
	_ = cl.Get(ctx, req.NamespacedName, &cur)
	if cur.Status.Phase != v1.DeploymentPhaseWarmingCache || cur.Status.DesiredReplicas != 3 || cur.Status.ReadyReplicas != 2 {
		t.Fatalf("re-warming status = %+v, want WarmingCache desired=3 ready=2", cur.Status)
	}
	_ = cl.Get(ctx, req.NamespacedName, &dep)
	if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 3 {
		t.Fatalf("existing Deployment replicas = %v, want 3 during re-warming", dep.Spec.Replicas)
	}
}
