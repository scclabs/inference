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

package modelhub

import (
	"context"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/spi"
)

// scopedKindReader simulates a Kubernetes RESTMapper that only serves a
// specific set of ModelHub kinds (e.g. ModelHub v0.3+ without ModelArtifact,
// or a cluster with no ModelHub CRDs at all).
type scopedKindReader struct {
	client.Reader
	servedKinds map[string]bool
}

func (r scopedKindReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	gvk := obj.GetObjectKind().GroupVersionKind()
	if gvk.Group == APIGroup && !r.servedKinds[gvk.Kind] {
		return &meta.NoKindMatchError{GroupKind: gvk.GroupKind()}
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func (r scopedKindReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	gvk := list.GetObjectKind().GroupVersionKind()
	kind := strings.TrimSuffix(gvk.Kind, "List")
	if gvk.Group == APIGroup && !r.servedKinds[kind] {
		return &meta.NoKindMatchError{GroupKind: gvk.GroupKind()}
	}
	return r.Reader.List(ctx, list, opts...)
}

func testScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(v1.AddToScheme(s))
	for _, kind := range []string{
		KindClusterModel,
		KindModel,
		KindClusterModelPool,
		KindModelArtifact,
		"ModelCache",
	} {
		gvk := schema.GroupVersionKind{Group: APIGroup, Version: APIVersion, Kind: kind}
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(
			schema.GroupVersionKind{Group: APIGroup, Version: APIVersion, Kind: kind + "List"},
			&unstructured.UnstructuredList{},
		)
	}
	return s
}

func newV03Resolver(t *testing.T, objs ...client.Object) *Resolver {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objs...).Build()
	return &Resolver{
		Reader: scopedKindReader{
			Reader: c,
			servedKinds: map[string]bool{
				KindClusterModel:     true,
				KindModel:            true,
				KindClusterModelPool: true,
			},
		},
		Authorize: denyAllCrossNS,
	}
}

func denyAllCrossNS(
	_ context.Context, _ client.Reader,
	srcNS, _, _ string,
	_ client.Object,
	_, _, targetNS, _ string,
) (bool, error) {
	return srcNS == targetNS, nil
}

func makePool(name, purpose string, nsSelector map[string]any) *unstructured.Unstructured {
	spec := map[string]any{
		"purpose": purpose,
	}
	if nsSelector != nil {
		spec["namespaceSelector"] = nsSelector
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": APIGroup + "/" + APIVersion,
		"kind":       KindClusterModelPool,
		"metadata":   map[string]any{"name": name},
		"spec":       spec,
	}}
	u.SetGroupVersionKind(schema.GroupVersionKind{Group: APIGroup, Version: APIVersion, Kind: KindClusterModelPool})
	return u
}

func makeClusterModel(name, poolRef, defaultVersion string, versions []map[string]any, accessPolicy map[string]any) *unstructured.Unstructured {
	vs := make([]any, 0, len(versions))
	for _, v := range versions {
		vs = append(vs, v)
	}
	spec := map[string]any{
		"displayName":    name,
		"poolRef":        poolRef,
		"defaultVersion": defaultVersion,
		"versions":       vs,
	}
	if accessPolicy != nil {
		spec["accessPolicy"] = accessPolicy
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": APIGroup + "/" + APIVersion,
		"kind":       KindClusterModel,
		"metadata":   map[string]any{"name": name},
		"spec":       spec,
	}}
	u.SetGroupVersionKind(schema.GroupVersionKind{Group: APIGroup, Version: APIVersion, Kind: KindClusterModel})
	return u
}

func makeNamespacedModel(ns, name, poolRef, defaultVersion string, versions []map[string]any) *unstructured.Unstructured {
	vs := make([]any, 0, len(versions))
	for _, v := range versions {
		vs = append(vs, v)
	}
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": APIGroup + "/" + APIVersion,
		"kind":       KindModel,
		"metadata":   map[string]any{"namespace": ns, "name": name},
		"spec": map[string]any{
			"displayName":    name,
			"poolRef":        poolRef,
			"defaultVersion": defaultVersion,
			"versions":       vs,
		},
	}}
	u.SetGroupVersionKind(schema.GroupVersionKind{Group: APIGroup, Version: APIVersion, Kind: KindModel})
	return u
}

func makeNamespace(name string, lbls map[string]string) *corev1.Namespace {
	return &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: lbls},
	}
}

func makeService(ns, name string, src v1.ModelSource) *v1.InferenceDeployment {
	return &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name},
		Spec:       v1.InferenceDeploymentSpec{ModelSource: src},
	}
}

func extRef(name string) v1.ModelSource {
	return v1.ModelSource{ExternalRef: &v1.ExternalModelRef{Name: name}}
}

func extRefVer(name, version string) v1.ModelSource {
	return v1.ModelSource{ExternalRef: &v1.ExternalModelRef{Name: name, Version: version}}
}

func TestResolveClusterModelReadyDefaultAndExplicitVersions(t *testing.T) {
	ns := makeNamespace("ai-serving", map[string]string{"modelhub.scclabs.dev/enabled": "true"})
	pool := makePool("public-vast", "Public", map[string]any{
		"matchLabels": map[string]any{"modelhub.scclabs.dev/enabled": "true"},
	})
	cm := makeClusterModel("qwen4-35b-a3b", "public-vast", "v1", []map[string]any{
		{"version": "v1", "state": "Ready", "digest": "sha256:1111"},
		{"version": "v2", "state": "Ready", "digest": "sha256:2222"},
		{"version": "v0", "state": "Deprecated", "digest": "sha256:0000"},
	}, nil)

	r := newV03Resolver(t, ns, pool, cm)
	ctx := context.Background()

	t.Run("defaultVersion", func(t *testing.T) {
		svc := makeService("ai-serving", "qwen", extRef("qwen4-35b-a3b"))
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if !res.Ready {
			t.Fatalf("expected Ready=true, got false (%s: %s)", res.Reason, res.Message)
		}
		if res.Mount.PVCName != "modelhub-pool-public-vast" {
			t.Fatalf("PVCName = %q, want modelhub-pool-public-vast", res.Mount.PVCName)
		}
		if res.Mount.SubPath != "qwen4-35b-a3b/v1" {
			t.Fatalf("SubPath = %q, want qwen4-35b-a3b/v1", res.Mount.SubPath)
		}
		if res.Mount.ActiveDigest != "sha256:1111" {
			t.Fatalf("ActiveDigest = %q, want sha256:1111", res.Mount.ActiveDigest)
		}
		if res.Mount.BoundCache != "modelhub-pool-public-vast" {
			t.Fatalf("BoundCache = %q, want modelhub-pool-public-vast", res.Mount.BoundCache)
		}
	})

	t.Run("explicit externalRef.version", func(t *testing.T) {
		svc := makeService("ai-serving", "qwen", extRefVer("qwen4-35b-a3b", "v2"))
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if !res.Ready || res.Mount.PVCName != "modelhub-pool-public-vast" || res.Mount.SubPath != "qwen4-35b-a3b/v2" || res.Mount.ActiveDigest != "sha256:2222" {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("explicit modelSource.subPath respected and infers version", func(t *testing.T) {
		svc := makeService("ai-serving", "qwen", v1.ModelSource{
			ExternalRef: &v1.ExternalModelRef{Name: "qwen4-35b-a3b"},
			SubPath:     "qwen4-35b-a3b/v2/fp8",
		})
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if !res.Ready {
			t.Fatalf("expected Ready=true, got %+v", res)
		}
		if res.Mount.SubPath != "qwen4-35b-a3b/v2/fp8" || res.Mount.ActiveDigest != "sha256:2222" {
			t.Fatalf("expected explicit subPath and v2 digest, got %+v", res.Mount)
		}
	})

	t.Run("custom modelSource.subPath respected with defaultVersion validation", func(t *testing.T) {
		svc := makeService("ai-serving", "qwen", v1.ModelSource{
			ExternalRef: &v1.ExternalModelRef{Name: "qwen4-35b-a3b"},
			SubPath:     "custom/weights",
		})
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if !res.Ready || res.Mount.SubPath != "custom/weights" || res.Mount.ActiveDigest != "sha256:1111" {
			t.Fatalf("unexpected result: %+v", res)
		}
	})

	t.Run("deprecated version succeeds with warning", func(t *testing.T) {
		svc := makeService("ai-serving", "qwen", extRefVer("qwen4-35b-a3b", "v0"))
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if !res.Ready {
			t.Fatalf("expected Deprecated version to be mountable, got %+v", res)
		}
		if !strings.Contains(res.Message, "Deprecated") || !strings.Contains(res.Message, "Warning") {
			t.Fatalf("expected warning in message for Deprecated version, got %q", res.Message)
		}
		if res.Mount.SubPath != "qwen4-35b-a3b/v0" {
			t.Fatalf("SubPath = %q, want qwen4-35b-a3b/v0", res.Mount.SubPath)
		}
	})
}

func TestResolveClusterModelNotReadyAndFailureStates(t *testing.T) {
	ns := makeNamespace("ai-serving", nil)
	pool := makePool("public-vast", "Public", map[string]any{})
	cmPreparingNoDefault := makeClusterModel("qwen-preparing", "public-vast", "", []map[string]any{
		{"version": "v1", "state": "Preparing"},
	}, nil)
	cmMixed := makeClusterModel("qwen-mixed", "public-vast", "v1", []map[string]any{
		{"version": "v1", "state": "Ready", "digest": "sha256:aaa"},
		{"version": "v2", "state": "Preparing"},
		{"version": "v3", "state": "Failed"},
	}, nil)

	r := newV03Resolver(t, ns, pool, cmPreparingNoDefault, cmMixed)
	ctx := context.Background()

	t.Run("Preparing with empty defaultVersion waits in WarmingCache", func(t *testing.T) {
		svc := makeService("ai-serving", "svc", extRef("qwen-preparing"))
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if res.Ready || res.Reason != "" {
			t.Fatalf("want Ready=false Reason=\"\" (WarmingCache), got Ready=%v Reason=%q Msg=%q", res.Ready, res.Reason, res.Message)
		}
		if !strings.Contains(res.Message, "Preparing") {
			t.Fatalf("expected Preparing mentioned in message, got %q", res.Message)
		}
	})

	t.Run("explicit Preparing version waits in WarmingCache", func(t *testing.T) {
		svc := makeService("ai-serving", "svc", extRefVer("qwen-mixed", "v2"))
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if res.Ready || res.Reason != "" {
			t.Fatalf("want Ready=false Reason=\"\" (WarmingCache), got Ready=%v Reason=%q", res.Ready, res.Reason)
		}
	})

	t.Run("Failed version rejected with ModelSourceUnavailable", func(t *testing.T) {
		svc := makeService("ai-serving", "svc", extRefVer("qwen-mixed", "v3"))
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if res.Ready || res.Reason != spi.ReasonModelSourceUnavailable {
			t.Fatalf("want Ready=false Reason=%s, got Ready=%v Reason=%q", spi.ReasonModelSourceUnavailable, res.Ready, res.Reason)
		}
	})

	t.Run("missing version rejected", func(t *testing.T) {
		svc := makeService("ai-serving", "svc", extRefVer("qwen-mixed", "v99"))
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if res.Ready || res.Reason != spi.ReasonModelSourceUnavailable {
			t.Fatalf("want ModelSourceUnavailable, got %+v", res)
		}
	})

	t.Run("reserved version current rejected", func(t *testing.T) {
		svc := makeService("ai-serving", "svc", extRefVer("qwen-mixed", "current"))
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if res.Ready || res.Reason != spi.ReasonModelSourceUnavailable {
			t.Fatalf("want ModelSourceUnavailable, got %+v", res)
		}
	})

	t.Run("missing ClusterModel when v0.3 CRDs installed does not blame uninstalled API", func(t *testing.T) {
		svc := makeService("ai-serving", "svc", extRef("does-not-exist"))
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if res.Ready || res.Reason != spi.ReasonModelSourceUnavailable {
			t.Fatalf("want ModelSourceUnavailable, got %+v", res)
		}
		if strings.Contains(res.Message, "not installed") {
			t.Fatalf("message must not claim API is not installed when v0.3 CRDs exist: %q", res.Message)
		}
		if !strings.Contains(res.Message, "ClusterModel") || !strings.Contains(res.Message, "pvc") {
			t.Fatalf("message should mention ClusterModel and pvc: %q", res.Message)
		}
	})

	t.Run("missing ClusterModel falls back to explicit pvc", func(t *testing.T) {
		svc := makeService("ai-serving", "svc", v1.ModelSource{
			ExternalRef: &v1.ExternalModelRef{Name: "does-not-exist"},
			PVC:         &v1.PVCModelSource{ClaimName: "direct-pvc", SubPath: "weights"},
		})
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if !res.Ready || res.Mount.PVCName != "direct-pvc" || res.Mount.SubPath != "weights" {
			t.Fatalf("expected direct PVC fallback, got %+v", res)
		}
	})
}

func TestResolveClusterModelPoolAndAccessPolicyValidation(t *testing.T) {
	ctx := context.Background()

	t.Run("pool namespaceSelector rejects unselected namespace", func(t *testing.T) {
		ns := makeNamespace("unselected-ns", map[string]string{"env": "dev"})
		pool := makePool("public-vast", "Public", map[string]any{
			"matchLabels": map[string]any{"modelhub.scclabs.dev/enabled": "true"},
		})
		cm := makeClusterModel("qwen", "public-vast", "v1", []map[string]any{{"version": "v1", "state": "Ready"}}, nil)
		r := newV03Resolver(t, ns, pool, cm)
		res, err := r.ResolveModel(ctx, makeService("unselected-ns", "svc", extRef("qwen")))
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if res.Ready || res.Reason != spi.ReasonModelSourceUnavailable || !strings.Contains(res.Message, "namespaceSelector") {
			t.Fatalf("want namespaceSelector rejection, got %+v", res)
		}
	})

	t.Run("ClusterModel rejects TenantManaged pool", func(t *testing.T) {
		pool := makePool("tenant-vast", "TenantManaged", map[string]any{})
		cm := makeClusterModel("qwen", "tenant-vast", "v1", []map[string]any{{"version": "v1", "state": "Ready"}}, nil)
		r := newV03Resolver(t, pool, cm)
		res, err := r.ResolveModel(ctx, makeService("team-a", "svc", extRef("qwen")))
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if res.Ready || res.Reason != spi.ReasonModelSourceUnavailable || !strings.Contains(res.Message, "purpose") {
			t.Fatalf("want purpose rejection, got %+v", res)
		}
	})

	t.Run("missing ClusterModelPool rejected", func(t *testing.T) {
		cm := makeClusterModel("qwen", "ghost-pool", "v1", []map[string]any{{"version": "v1", "state": "Ready"}}, nil)
		r := newV03Resolver(t, cm)
		res, err := r.ResolveModel(ctx, makeService("team-a", "svc", extRef("qwen")))
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if res.Ready || res.Reason != spi.ReasonModelSourceUnavailable || !strings.Contains(res.Message, "ghost-pool") {
			t.Fatalf("want missing pool rejection, got %+v", res)
		}
	})

	t.Run("deleting ClusterModelPool rejected", func(t *testing.T) {
		pool := makePool("public-vast", "Public", map[string]any{})
		now := metav1.Now()
		pool.SetDeletionTimestamp(&now)
		pool.SetFinalizers([]string{"modelhub.scclabs.dev/pool-protection"})
		cm := makeClusterModel("qwen", "public-vast", "v1", []map[string]any{{"version": "v1", "state": "Ready"}}, nil)
		r := newV03Resolver(t, pool, cm)
		res, err := r.ResolveModel(ctx, makeService("team-a", "svc", extRef("qwen")))
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if res.Ready || res.Reason != spi.ReasonModelSourceUnavailable || !strings.Contains(res.Message, "deleted") {
			t.Fatalf("want deleting pool rejection, got %+v", res)
		}
	})

	t.Run("accessPolicy namespaceSelector and license acceptance enforced", func(t *testing.T) {
		nsOK := makeNamespace("team-ok", map[string]string{"tier": "enterprise"})
		nsDenied := makeNamespace("team-no", map[string]string{"tier": "free"})
		pool := makePool("public-vast", "Public", map[string]any{})
		cm := makeClusterModel("llama3-70b", "public-vast", "v1", []map[string]any{{"version": "v1", "state": "Ready"}}, map[string]any{
			"namespaceSelector":        map[string]any{"matchLabels": map[string]any{"tier": "enterprise"}},
			"requireLicenseAcceptance": true,
		})
		r := newV03Resolver(t, nsOK, nsDenied, pool, cm)

		// Denied by namespaceSelector
		res, err := r.ResolveModel(ctx, makeService("team-no", "svc", extRef("llama3-70b")))
		if err != nil || res.Ready || res.Reason != spi.ReasonModelSourceUnavailable {
			t.Fatalf("expected accessPolicy namespace denial, got res=%+v err=%v", res, err)
		}

		// Denied by missing license acceptance
		svc := makeService("team-ok", "svc", extRef("llama3-70b"))
		res, err = r.ResolveModel(ctx, svc)
		if err != nil || res.Ready || !strings.Contains(res.Message, annotationAcceptLic) {
			t.Fatalf("expected license acceptance denial, got res=%+v err=%v", res, err)
		}

		// Allowed when license accepted by model name
		svc.Annotations = map[string]string{annotationAcceptLic: "other-model, llama3-70b"}
		res, err = r.ResolveModel(ctx, svc)
		if err != nil || !res.Ready {
			t.Fatalf("expected accessPolicy pass with license annotation, got res=%+v err=%v", res, err)
		}
	})
}

func TestResolveNamespacedModelTenantManagedPool(t *testing.T) {
	ctx := context.Background()
	nsA := makeNamespace("team-a", map[string]string{"tenant": "a"})
	tenantPool := makePool("tenant-vast", "TenantManaged", map[string]any{
		"matchLabels": map[string]any{"tenant": "a"},
	})
	publicPool := makePool("public-vast", "Public", map[string]any{})
	tenantModel := makeNamespacedModel("team-a", "custom-llm", "tenant-vast", "v2", []map[string]any{
		{"version": "v2", "state": "Ready", "digest": "sha256:tenantv2"},
	})
	clusterModelSameName := makeClusterModel("custom-llm", "public-vast", "v1", []map[string]any{
		{"version": "v1", "state": "Ready", "digest": "sha256:publicv1"},
	}, nil)

	r := newV03Resolver(t, nsA, tenantPool, publicPool, tenantModel, clusterModelSameName)

	t.Run("namespaced Model resolves Shadow PVC without namespace prefix in subPath and beats ClusterModel", func(t *testing.T) {
		svc := makeService("team-a", "svc", extRef("custom-llm"))
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if !res.Ready {
			t.Fatalf("expected Ready=true, got %+v", res)
		}
		if res.Mount.PVCName != "modelhub-pool-tenant-vast" {
			t.Fatalf("PVCName = %q, want modelhub-pool-tenant-vast", res.Mount.PVCName)
		}
		// ModelHub's TenantManaged Shadow PV already isolates root to {namespace}, so subPath is <model>/<version>.
		if res.Mount.SubPath != "custom-llm/v2" {
			t.Fatalf("SubPath = %q, want custom-llm/v2 (no namespace prefix)", res.Mount.SubPath)
		}
		if res.Mount.ActiveDigest != "sha256:tenantv2" {
			t.Fatalf("ActiveDigest = %q, want sha256:tenantv2", res.Mount.ActiveDigest)
		}
	})

	t.Run("cross-namespace reference to another namespace Model is denied", func(t *testing.T) {
		svc := makeService("team-evil", "probe", v1.ModelSource{
			ExternalRef: &v1.ExternalModelRef{Namespace: "team-a", Name: "custom-llm"},
		})
		res, err := r.ResolveModel(ctx, svc)
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if res.Ready || res.Reason != spi.ReasonCrossNamespaceDenied {
			t.Fatalf("want CrossNamespaceDenied for cross-ns ModelRef, got %+v", res)
		}
	})

	t.Run("namespaced Model rejects Public pool", func(t *testing.T) {
		badModel := makeNamespacedModel("team-a", "wrong-pool-model", "public-vast", "v1", []map[string]any{
			{"version": "v1", "state": "Ready"},
		})
		r2 := newV03Resolver(t, nsA, publicPool, badModel)
		res, err := r2.ResolveModel(ctx, makeService("team-a", "svc", extRef("wrong-pool-model")))
		if err != nil {
			t.Fatalf("ResolveModel: %v", err)
		}
		if res.Ready || res.Reason != spi.ReasonModelSourceUnavailable || !strings.Contains(res.Message, "TenantManaged") {
			t.Fatalf("want TenantManaged purpose rejection, got %+v", res)
		}
	})
}

func TestResolveLegacyModelArtifactStillWorksWhenV03CRDsAbsent(t *testing.T) {
	ctx := context.Background()
	art := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": APIGroup + "/" + APIVersion,
		"kind":       KindModelArtifact,
		"metadata":   map[string]any{"namespace": "team-a", "name": "legacy-qwen"},
		"spec":       map[string]any{"ociDigest": "sha256:legacy"},
	}}
	art.SetGroupVersionKind(schema.GroupVersionKind{Group: APIGroup, Version: APIVersion, Kind: KindModelArtifact})

	cache := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": APIGroup + "/" + APIVersion,
		"kind":       "ModelCache",
		"metadata":   map[string]any{"namespace": "team-a", "name": "legacy-cache"},
		"spec":       map[string]any{"artifactRef": map[string]any{"name": "legacy-qwen"}},
		"status": map[string]any{
			"phase":     "Ready",
			"mountSpec": map[string]any{"claimName": "legacy-rwx", "subPath": "blobs/legacy"},
		},
	}}
	cache.SetGroupVersionKind(schema.GroupVersionKind{Group: APIGroup, Version: APIVersion, Kind: "ModelCache"})

	c := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(art, cache).Build()
	r := &Resolver{
		Reader: scopedKindReader{
			Reader: c,
			servedKinds: map[string]bool{
				KindModelArtifact: true,
				"ModelCache":      true,
			},
		},
	}

	res, err := r.ResolveModel(ctx, makeService("team-a", "svc", extRef("legacy-qwen")))
	if err != nil {
		t.Fatalf("ResolveModel: %v", err)
	}
	if !res.Ready || res.Mount.PVCName != "legacy-rwx" || res.Mount.SubPath != "blobs/legacy" || res.Mount.ActiveDigest != "sha256:legacy" {
		t.Fatalf("unexpected legacy result: %+v", res)
	}
}

func TestHelmChartModelHubRBAC(t *testing.T) {
	helmBin, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm binary not found in PATH")
	}
	chartDir := filepath.Join("..", "..", "..", "charts", "inference")

	renderClusterRole := func(modelhubEnabled string) rbacv1.ClusterRole {
		t.Helper()
		cmd := exec.Command(helmBin, "template", "inference", chartDir,
			"--namespace", "inference-system",
			"--set", "integrations.modelhub.enabled="+modelhubEnabled,
			"-s", "templates/rbac.yaml",
		)
		out, cmdErr := cmd.CombinedOutput()
		if cmdErr != nil {
			t.Fatalf("helm template failed: %v\n%s", cmdErr, string(out))
		}
		for doc := range strings.SplitSeq(string(out), "\n---\n") {
			var cr rbacv1.ClusterRole
			if err := yaml.Unmarshal([]byte(doc), &cr); err == nil && cr.Kind == "ClusterRole" {
				return cr
			}
		}
		t.Fatalf("ClusterRole not found in rendered templates/rbac.yaml")
		return rbacv1.ClusterRole{}
	}

	enabledCR := renderClusterRole("true")
	var modelhubRule *rbacv1.PolicyRule
	for i := range enabledCR.Rules {
		if slices.Contains(enabledCR.Rules[i].APIGroups, APIGroup) {
			modelhubRule = &enabledCR.Rules[i]
			break
		}
	}
	if modelhubRule == nil {
		t.Fatalf("expected %s rule when integrations.modelhub.enabled=true", APIGroup)
	}
	for _, wantRes := range []string{"clustermodels", "models", "clustermodelpools", "modelartifacts", "modelcaches"} {
		if !slices.Contains(modelhubRule.Resources, wantRes) {
			t.Errorf("modelhub RBAC rule missing resource %q; got %v", wantRes, modelhubRule.Resources)
		}
	}
	for _, wantVerb := range []string{"get", "list", "watch"} {
		if !slices.Contains(modelhubRule.Verbs, wantVerb) {
			t.Errorf("modelhub RBAC rule missing verb %q; got %v", wantVerb, modelhubRule.Verbs)
		}
	}

	disabledCR := renderClusterRole("false")
	for _, rule := range disabledCR.Rules {
		if slices.Contains(rule.APIGroups, APIGroup) {
			t.Fatalf("unexpected %s RBAC rule when integrations.modelhub.enabled=false: %+v", APIGroup, rule)
		}
	}
}
