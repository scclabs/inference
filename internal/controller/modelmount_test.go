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

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/adapters/modelhub"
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
	for _, kind := range []string{"ModelArtifact", "ModelCache"} {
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
