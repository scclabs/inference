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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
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

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/adapters/modelhub"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// noKindReader reports the ModelHub group as unserved, the way a RESTMapper
// without the CRD does. The fake client always answers NotFound for an absent
// unstructured object, so the "API not installed" branch needs this shim.
type noKindReader struct{ client.Reader }

func (r noKindReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	gvk := obj.GetObjectKind().GroupVersionKind()
	if gvk.Group == modelhub.APIGroup {
		return &meta.NoKindMatchError{GroupKind: gvk.GroupKind()}
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

// modelhubScheme registers the modelhub kinds the reconciler reads as
// unstructured objects, so the fake client can store them without the CRD.
func modelhubScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(v1.AddToScheme(s))
	for _, kind := range []string{
		"ModelArtifact", "ModelCache",
		modelhub.KindClusterModel, modelhub.KindModel, modelhub.KindClusterModelPool,
	} {
		s.AddKnownTypeWithName(inferServicGVK(kind), &unstructured.Unstructured{})
		s.AddKnownTypeWithName(inferServicGVK(kind+"List"), &unstructured.UnstructuredList{})
	}
	return s
}

// modelCacheObject builds a ModelCache with the given status mountSpec.
func modelCacheObject(name string, status map[string]any) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": modelhub.APIGroup + "/" + modelhub.APIVersion,
		"kind":       "ModelCache",
		"metadata":   map[string]any{"name": name, "namespace": "team-a"},
		"spec": map[string]any{
			"artifactRef": map[string]any{"name": "qwen2"},
		},
		"status": status,
	}}
	obj.SetGroupVersionKind(inferServicGVK("ModelCache"))
	return obj
}

func inferServicGVK(kind string) schema.GroupVersionKind {
	return schema.GroupVersionKind{
		Group: modelhub.APIGroup, Version: modelhub.APIVersion, Kind: kind,
	}
}

// A Ready ModelCache mounts its status.mountSpec claim, not a spec field.
func TestResolveModelMountBindsReadyCacheClaim(t *testing.T) {
	r := mountReconciler(t,
		modelArtifact(),
		modelCacheObject("qwen2-cache", map[string]any{
			"phase": condReady,
			"mountSpec": map[string]any{
				"mode":      "ReadOnlyManyPVC",
				"claimName": "mcache-qwen2-rwx",
				"subPath":   "sha256/abc",
			},
		}),
	)
	res, err := r.effectiveModelResolver().ResolveModel(context.Background(), modelService())
	if err != nil {
		t.Fatalf("resolveModelMount: %v", err)
	}
	if !res.Ready {
		t.Fatalf("ready = false (%s), want the ready cache bound", res.Message)
	}
	if res.Mount.PVCName != "mcache-qwen2-rwx" || res.Mount.SubPath != "sha256/abc" || res.Mount.BoundCache != "qwen2-cache" {
		t.Fatalf("mount = %+v", res.Mount)
	}
}

// A shared-filesystem cache that has not rendered its mount spec yet falls back
// to the PVC named in spec.sharedFilesystem.
func TestResolveModelMountFallsBackToSpecPVC(t *testing.T) {
	cache := modelCacheObject("qwen2-cache", map[string]any{"phase": condReady})
	cache.Object["spec"].(map[string]any)["sharedFilesystem"] = map[string]any{
		"pvcName": "shared-rwx-models",
	}
	r := mountReconciler(t, modelArtifact(), cache)
	res, err := r.effectiveModelResolver().ResolveModel(context.Background(), modelService())
	if err != nil {
		t.Fatalf("resolveModelMount: %v", err)
	}
	if !res.Ready || res.Mount.PVCName != "shared-rwx-models" {
		t.Fatalf("mount = %+v ready = %v (%s)", res.Mount, res.Ready, res.Message)
	}
}

// A cache without any resolved claim must not be mounted.
func TestResolveModelMountWaitsForUnresolvedCache(t *testing.T) {
	r := mountReconciler(t, modelArtifact(),
		modelCacheObject("qwen2-cache", map[string]any{"phase": "WarmingUp"}))
	if res, err := r.effectiveModelResolver().ResolveModel(context.Background(), modelService()); err != nil || res.Ready {
		t.Fatalf("ready = %v err = %v, want a pending cache", res.Ready, err)
	}
}

// Issue #77: when modelRef.name cannot be resolved and no pvcName is set, the
// mount must not be reported ready — there is nothing to mount.
func TestResolveModelMountFailsWithoutModelHubOrPVC(t *testing.T) {
	r := mountReconciler(t)
	r.APIReader = noKindReader{r.Client}
	res, err := r.effectiveModelResolver().ResolveModel(context.Background(), modelService())
	if err != nil {
		t.Fatalf("resolveModelMount: %v", err)
	}
	if res.Ready || res.Reason != modelSourceUnavailableReason {
		t.Fatalf("ready = %v reason = %q, want false/%s", res.Ready, res.Reason, modelSourceUnavailableReason)
	}
	if !strings.Contains(res.Message, "pvcName") || !strings.Contains(res.Message, "not installed") {
		t.Fatalf("message = %q, want the uninstalled API and the missing pvcName named", res.Message)
	}
}

// Issue #77: an absent ModelArtifact with ModelHub installed is a different
// failure from an absent CRD and must be reported as such.
func TestResolveModelMountFailsWhenArtifactMissing(t *testing.T) {
	r := mountReconciler(t)
	res, err := r.effectiveModelResolver().ResolveModel(context.Background(), modelService())
	if err != nil {
		t.Fatalf("resolveModelMount: %v", err)
	}
	if res.Ready || res.Reason != modelSourceUnavailableReason {
		t.Fatalf("ready = %v reason = %q, want false/%s", res.Ready, res.Reason, modelSourceUnavailableReason)
	}
	if !strings.Contains(res.Message, "ModelArtifact") || !strings.Contains(res.Message, "does not exist") {
		t.Fatalf("message = %q, want the absent ModelArtifact named", res.Message)
	}
	if !strings.Contains(res.Message, "pvcName") {
		t.Fatalf("message = %q, want the missing pvcName named", res.Message)
	}
	if strings.Contains(res.Message, "not installed") {
		t.Fatalf("message = %q must not blame an uninstalled CRD", res.Message)
	}
}

// A configured pvcName keeps working whether ModelHub is absent or the
// referenced artifact does not exist (#77 regression).
func TestResolveModelMountKeepsConfiguredPVC(t *testing.T) {
	for _, tc := range []struct {
		name      string
		crdAbsent bool
	}{
		{name: "ModelHub absent", crdAbsent: true},
		{name: "ModelArtifact missing", crdAbsent: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := mountReconciler(t)
			if tc.crdAbsent {
				r.APIReader = noKindReader{r.Client}
			}
			svc := modelService()
			svc.Spec.ModelRef.PVCName = "shared-models"
			svc.Spec.ModelRef.SubPath = "qwen3"
			res, err := r.effectiveModelResolver().ResolveModel(context.Background(), svc)
			if err != nil {
				t.Fatalf("resolveModelMount: %v", err)
			}
			if !res.Ready || res.Mount.PVCName != "shared-models" || res.Mount.SubPath != "qwen3" {
				t.Fatalf("res = %+v, want the configured PVC mounted", res)
			}
		})
	}
}

func modelArtifact() *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": modelhub.APIGroup + "/" + modelhub.APIVersion,
		"kind":       "ModelArtifact",
		"metadata":   map[string]any{"name": "qwen2", "namespace": "team-a"},
		"spec":       map[string]any{"ociDigest": "sha256:deadbeef"},
	}}
	obj.SetGroupVersionKind(inferServicGVK("ModelArtifact"))
	return obj
}

func modelService() *v1.InferenceService {
	return &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen2-svc", Namespace: "team-a"},
		Spec: v1.InferenceServiceSpec{
			ModelRef: v1.ModelRef{Name: "qwen2"},
		},
	}
}

func mountReconciler(t *testing.T, objs ...client.Object) *InferenceServiceReconciler {
	t.Helper()
	s := modelhubScheme(t)
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(objs...).Build()
	return &InferenceServiceReconciler{
		Client: c,
		Scheme: s,
		Now:    func() time.Time { return time.Unix(0, 0) },
	}
}

func TestReconcileClusterModelPreparingThenReadyMountsShadowPVC(t *testing.T) {
	ctx := context.Background()
	s := modelhubScheme(t)

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "ai-serving",
			Labels: map[string]string{"modelhub.scclabs.dev/enabled": "true"},
		},
	}
	pool := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": modelhub.APIGroup + "/" + modelhub.APIVersion,
		"kind":       modelhub.KindClusterModelPool,
		"metadata":   map[string]any{"name": "public-vast"},
		"spec": map[string]any{
			"purpose": "Public",
			"namespaceSelector": map[string]any{
				"matchLabels": map[string]any{"modelhub.scclabs.dev/enabled": "true"},
			},
		},
	}}
	pool.SetGroupVersionKind(inferServicGVK(modelhub.KindClusterModelPool))

	cm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": modelhub.APIGroup + "/" + modelhub.APIVersion,
		"kind":       modelhub.KindClusterModel,
		"metadata":   map[string]any{"name": "qwen4-35b-a3b"},
		"spec": map[string]any{
			"displayName": "Qwen4-35B-A3B",
			"poolRef":     "public-vast",
			"versions": []any{
				map[string]any{"version": "v1", "state": "Preparing"},
			},
		},
	}}
	cm.SetGroupVersionKind(inferServicGVK(modelhub.KindClusterModel))

	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen4-svc", Namespace: "ai-serving", UID: "uid-qwen4", Generation: 1},
		Spec: v1.InferenceServiceSpec{
			DesiredState:    v1.DesiredStateRunning,
			PoolMode:        v1.PoolModeDedicatedTenant,
			ModelRef:        v1.ModelRef{Name: "qwen4-35b-a3b"},
			Engine:          v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
			Topology:        v1.InferTopologySpec{Mode: v1.TopologySingleNode, Replicas: 1, ResourcesPerWorker: v1.WorkerResources{GPUs: 1}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
		},
	}

	c := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(svc).
		WithIndex(&v1.LoRABinding{}, loRABindingBaseIndex, indexLoRABindingBase).
		WithIndex(&corev1.Pod{}, podServiceIndex, indexPodService).
		WithObjects(ns, pool, cm, svc).
		Build()

	r := &InferenceServiceReconciler{
		Client:                    c,
		APIReader:                 c,
		Scheme:                    s,
		Fingerprints:              NewFingerprintCache(),
		DisableWorkspaceAdapter:   true,
		DisableGatewayIntegration: true,
		DisableKEDAIntegration:    true,
		DisableGangIntegration:    true,
		Now:                       func() time.Time { return time.Unix(1700000000, 0) },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai-serving", Name: "qwen4-svc"}}

	// Step 1: ClusterModel is Preparing -> WarmingCache, no Deployment, RequeueAfter > 0.
	res, err := r.Reconcile(ctx, req)
	if err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("expected RequeueAfter > 0 while Preparing, got %+v", res)
	}
	var gotSvc v1.InferenceService
	if err := c.Get(ctx, req.NamespacedName, &gotSvc); err != nil {
		t.Fatalf("get svc: %v", err)
	}
	if gotSvc.Status.Phase != v1.ServicePhaseWarmingCache {
		t.Fatalf("phase = %q, want %q", gotSvc.Status.Phase, v1.ServicePhaseWarmingCache)
	}
	var dep appsv1.Deployment
	if err := c.Get(ctx, req.NamespacedName, &dep); !apierrors.IsNotFound(err) {
		t.Fatalf("expected Deployment NotFound while Preparing, got err=%v", err)
	}

	// Step 2: ClusterModel transitions to Ready with defaultVersion v1.
	cm.Object["spec"].(map[string]any)["defaultVersion"] = "v1"
	cm.Object["spec"].(map[string]any)["versions"] = []any{
		map[string]any{"version": "v1", "state": "Ready", "digest": "sha256:qwen4v1"},
	}
	if err := c.Update(ctx, cm); err != nil {
		t.Fatalf("update ClusterModel: %v", err)
	}

	if _, err := r.Reconcile(ctx, req); err != nil {
		t.Fatalf("second reconcile: %v", err)
	}
	if err := c.Get(ctx, req.NamespacedName, &gotSvc); err != nil {
		t.Fatalf("get svc after ready: %v", err)
	}
	if gotSvc.Status.ActiveModelDigest != "sha256:qwen4v1" || gotSvc.Status.BoundModelCache != "modelhub-pool-public-vast" {
		t.Fatalf("status = %+v, want digest sha256:qwen4v1 and boundModelCache modelhub-pool-public-vast", gotSvc.Status)
	}
	if err := c.Get(ctx, req.NamespacedName, &dep); err != nil {
		t.Fatalf("expected Deployment created once ClusterModel is Ready, got %v", err)
	}
	var foundVol, foundMount bool
	for _, vol := range dep.Spec.Template.Spec.Volumes {
		if vol.Name == inferpack.DefaultModelVolumeName && vol.PersistentVolumeClaim != nil {
			foundVol = true
			if vol.PersistentVolumeClaim.ClaimName != "modelhub-pool-public-vast" || !vol.PersistentVolumeClaim.ReadOnly {
				t.Fatalf("model volume = %+v, want readOnly claim modelhub-pool-public-vast", vol.PersistentVolumeClaim)
			}
		}
	}
	for _, vm := range dep.Spec.Template.Spec.Containers[0].VolumeMounts {
		if vm.Name == inferpack.DefaultModelVolumeName {
			foundMount = true
			if vm.SubPath != "qwen4-35b-a3b/v1" || !vm.ReadOnly {
				t.Fatalf("model volumeMount = %+v, want readOnly subPath qwen4-35b-a3b/v1", vm)
			}
		}
	}
	if !foundVol || !foundMount {
		t.Fatalf("model volume/mount missing from Deployment: foundVol=%v foundMount=%v", foundVol, foundMount)
	}
}
