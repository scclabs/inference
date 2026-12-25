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

// Package samples verifies that the manifests under config/samples are accepted by
// the apiserver under the CRD schemas generated into config/crd/bases.
//
// The test runs its own envtest control plane without any reconcilers, so it only
// exercises admission (schema validation and defaulting) for the sample objects.
package samples

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

const (
	samplesDir = "../../config/samples"
	crdDir     = "../../config/crd/bases"
)

type kustomization struct {
	Resources []string `json:"resources"`
}

func decodeFile(t *testing.T, path string) *unstructured.Unstructured {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	obj := &unstructured.Unstructured{}
	if err := utilyaml.Unmarshal(data, &obj.Object); err != nil {
		t.Fatalf("decode %s: %v", path, err)
	}
	return obj
}

// listedSamples returns the file names referenced by config/samples/kustomization.yaml.
func listedSamples(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(samplesDir, "kustomization.yaml"))
	if err != nil {
		t.Fatalf("read kustomization: %v", err)
	}
	var k kustomization
	if err := utilyaml.Unmarshal(data, &k); err != nil {
		t.Fatalf("decode kustomization: %v", err)
	}
	if len(k.Resources) == 0 {
		t.Fatalf("kustomization lists no resources")
	}
	return k.Resources
}

// TestKustomizationListsEverySample guards against a sample being added without being listed.
func TestKustomizationListsEverySample(t *testing.T) {
	listed := map[string]bool{}
	for _, r := range listedSamples(t) {
		listed[r] = true
	}
	entries, err := os.ReadDir(samplesDir)
	if err != nil {
		t.Fatalf("read samples dir: %v", err)
	}
	for _, e := range entries {
		name := e.Name()
		if name == "kustomization.yaml" || !strings.HasSuffix(name, ".yaml") {
			continue
		}
		if !listed[name] {
			t.Errorf("sample %s is not listed in kustomization.yaml", name)
		}
	}
	for r := range listed {
		if _, err := os.Stat(filepath.Join(samplesDir, r)); err != nil {
			t.Errorf("kustomization references missing file %s: %v", r, err)
		}
	}
}

func TestSamplesAdmittedByAPIServer(t *testing.T) {
	ctx := context.Background()

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{crdDir},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest (run via make test so KUBEBUILDER_ASSETS is set): %v", err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Errorf("stop envtest: %v", err)
		}
	})

	c, err := client.New(cfg, client.Options{})
	if err != nil {
		t.Fatalf("create client: %v", err)
	}

	for _, name := range listedSamples(t) {
		t.Run(name, func(t *testing.T) {
			obj := decodeFile(t, filepath.Join(samplesDir, name))
			kind := obj.GetKind()
			if err := c.Create(ctx, obj); err != nil {
				t.Fatalf("apiserver rejected %s (%s/%s): %v", name, kind, obj.GetName(), err)
			}
			if obj.GetUID() == "" {
				t.Fatalf("created %s/%s has no UID", kind, obj.GetName())
			}

			// Read back to confirm the object was persisted, not only echoed.
			got := &unstructured.Unstructured{}
			got.SetGroupVersionKind(obj.GroupVersionKind())
			if err := c.Get(ctx, client.ObjectKeyFromObject(obj), got); err != nil {
				t.Fatalf("get %s/%s after create: %v", kind, obj.GetName(), err)
			}
			if got.GetUID() != obj.GetUID() {
				t.Fatalf("read-back UID %q != created UID %q", got.GetUID(), obj.GetUID())
			}
		})
	}

	// Defaults declared with kubebuilder markers must be applied by the apiserver.
	t.Run("defaults applied to minimal InferenceDeployment", func(t *testing.T) {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml")).GroupVersionKind())
		if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: "qwen3-32b-minimal"}, obj); err != nil {
			t.Fatalf("get minimal InferenceDeployment: %v", err)
		}
		want := map[string]string{
			"spec.engine.type":               "vllm",
			"spec.scheduling.capacityPolicy": "Guaranteed",
		}
		for path, value := range want {
			fields := strings.Split(path, ".")
			got, found, err := unstructured.NestedString(obj.Object, fields...)
			if err != nil || !found {
				t.Errorf("%s: not set (found=%v err=%v)", path, found, err)
				continue
			}
			if got != value {
				t.Errorf("%s = %q, want default %q", path, got, value)
			}
		}
		roles, found, err := unstructured.NestedSlice(obj.Object, "spec", "roles")
		if err != nil || !found || len(roles) != 1 {
			t.Fatalf("expected 1 role on minimal InferenceDeployment, got found=%v len=%d err=%v", found, len(roles), err)
		}
		r0, _ := roles[0].(map[string]any)
		if r0["kind"] != "Serving" || r0["workloadMode"] != "Auto" || r0["replicas"] != int64(1) {
			t.Errorf("unexpected role defaults: %+v", r0)
		}
	})

	// Negative controls: the same client must reject objects that violate the CRD CEL & schema rules.
	t.Run("rejects InferenceDeployment without engine.image or role.image", func(t *testing.T) {
		obj := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml"))
		obj.SetName("invalid-no-image")
		if err := unstructured.SetNestedField(obj.Object, map[string]any{}, "spec", "engine"); err != nil {
			t.Fatalf("set engine: %v", err)
		}
		err := c.Create(ctx, obj)
		if !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for missing image, got: %v", err)
		}
	})

	t.Run("rejects InferenceDeployment with reserved role podLabel prefix", func(t *testing.T) {
		obj := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml"))
		obj.SetName("invalid-reserved-label")
		roles, _, err := unstructured.NestedSlice(obj.Object, "spec", "roles")
		if err != nil || len(roles) == 0 {
			t.Fatalf("read roles: err=%v len=%d", err, len(roles))
		}
		r0 := roles[0].(map[string]any)
		r0["podLabels"] = map[string]any{"inference.scclabs.dev/serving": "true"}
		if err := unstructured.SetNestedSlice(obj.Object, roles, "spec", "roles"); err != nil {
			t.Fatalf("set roles: %v", err)
		}
		err = c.Create(ctx, obj)
		if !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for reserved podLabel prefix, got: %v", err)
		}
	})

	t.Run("rejects InferenceDeployment with empty roles", func(t *testing.T) {
		obj := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml"))
		obj.SetName("invalid-no-roles")
		if err := unstructured.SetNestedSlice(obj.Object, []any{}, "spec", "roles"); err != nil {
			t.Fatalf("set roles: %v", err)
		}
		err := c.Create(ctx, obj)
		if !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for empty roles, got: %v", err)
		}
	})

	t.Run("rejects InferenceRoute without backends", func(t *testing.T) {
		obj := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferenceroute.yaml"))
		obj.SetName("invalid-no-backends")
		if err := unstructured.SetNestedSlice(obj.Object, []any{}, "spec", "backends"); err != nil {
			t.Fatalf("set backends: %v", err)
		}
		err := c.Create(ctx, obj)
		if !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for empty backends, got: %v", err)
		}
	})
}
