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

// Package samples verifies that all manifests under config/samples are accepted by
// kube-apiserver under the generated CRD schema and CEL rules in config/crd/bases.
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

func firstEnvTestBinaryDir() string {
	if os.Getenv("KUBEBUILDER_ASSETS") != "" {
		return ""
	}
	basePath := filepath.Join("..", "..", "bin", "k8s")
	entries, err := os.ReadDir(basePath)
	if err != nil {
		return ""
	}
	for _, entry := range entries {
		if entry.IsDir() {
			return filepath.Join(basePath, entry.Name())
		}
	}
	return ""
}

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
	if dir := firstEnvTestBinaryDir(); dir != "" {
		env.BinaryAssetsDirectory = dir
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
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

	t.Run("openapi defaults applied to minimal InferenceDeployment", func(t *testing.T) {
		obj := &unstructured.Unstructured{}
		obj.SetGroupVersionKind(decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml")).GroupVersionKind())
		if err := c.Get(ctx, client.ObjectKey{Namespace: "default", Name: "qwen3-32b-minimal"}, obj); err != nil {
			t.Fatalf("get minimal InferenceDeployment: %v", err)
		}
		roles, found, err := unstructured.NestedSlice(obj.Object, "spec", "roles")
		if err != nil || !found || len(roles) != 1 {
			t.Fatalf("expected 1 role on minimal InferenceDeployment, got found=%v len=%d err=%v", found, len(roles), err)
		}
		r0, _ := roles[0].(map[string]any)
		if r0["groupSize"] != int64(1) {
			t.Errorf("expected default groupSize=1, got %+v", r0)
		}
	})

	t.Run("rejects role without image", func(t *testing.T) {
		obj := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml"))
		obj.SetName("invalid-no-image")
		roles, _, _ := unstructured.NestedSlice(obj.Object, "spec", "roles")
		delete(roles[0].(map[string]any), "image")
		_ = unstructured.SetNestedSlice(obj.Object, roles, "spec", "roles")
		if err := c.Create(ctx, obj); !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for missing role.image, got: %v", err)
		}
	})

	t.Run("rejects reserved role podLabel prefix", func(t *testing.T) {
		obj := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml"))
		obj.SetName("invalid-reserved-label")
		roles, _, _ := unstructured.NestedSlice(obj.Object, "spec", "roles")
		roles[0].(map[string]any)["podLabels"] = map[string]any{"inference.scclabs.dev/serving": "true"}
		_ = unstructured.SetNestedSlice(obj.Object, roles, "spec", "roles")
		if err := c.Create(ctx, obj); !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for reserved podLabel prefix, got: %v", err)
		}
	})

	t.Run("rejects multi-role deployment without any ingress=true", func(t *testing.T) {
		obj := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment_pd_router.yaml"))
		obj.SetName("invalid-no-ingress")
		roles, _, _ := unstructured.NestedSlice(obj.Object, "spec", "roles")
		for i := range roles {
			delete(roles[i].(map[string]any), "ingress")
		}
		_ = unstructured.SetNestedSlice(obj.Object, roles, "spec", "roles")
		if err := c.Create(ctx, obj); !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error when no multi-role sets ingress=true, got: %v", err)
		}
	})

	t.Run("rejects gangScheduling combined with autoscaling.minReplicas=0", func(t *testing.T) {
		obj := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml"))
		obj.SetName("invalid-gang-scale-to-zero")
		_ = unstructured.SetNestedMap(obj.Object, map[string]any{"provider": "auto"}, "spec", "gangScheduling")
		roles, _, _ := unstructured.NestedSlice(obj.Object, "spec", "roles")
		roles[0].(map[string]any)["autoscaling"] = map[string]any{
			"minReplicas": int64(0),
			"maxReplicas": int64(4),
			"triggers": []any{
				map[string]any{"type": "cpu", "metadata": map[string]any{"value": "80"}},
			},
		}
		_ = unstructured.SetNestedSlice(obj.Object, roles, "spec", "roles")
		if err := c.Create(ctx, obj); !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for gangScheduling + minReplicas=0, got: %v", err)
		}
	})

	t.Run("rejects role.worker when groupSize is 1", func(t *testing.T) {
		obj := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml"))
		obj.SetName("invalid-worker-groupsize-1")
		roles, _, _ := unstructured.NestedSlice(obj.Object, "spec", "roles")
		roles[0].(map[string]any)["worker"] = map[string]any{"script": "echo worker"}
		_ = unstructured.SetNestedSlice(obj.Object, roles, "spec", "roles")
		if err := c.Create(ctx, obj); !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for role.worker with groupSize=1, got: %v", err)
		}
	})

	t.Run("rejects rollout with both maxSurge=0 and maxUnavailable=0", func(t *testing.T) {
		obj := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml"))
		obj.SetName("invalid-rollout-zero")
		_ = unstructured.SetNestedMap(obj.Object, map[string]any{
			"rollout": map[string]any{"maxSurge": int64(0), "maxUnavailable": int64(0)},
		}, "spec", "availability")
		if err := c.Create(ctx, obj); !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for zero rollout bounds, got: %v", err)
		}
	})

	t.Run("rejects leaderOnly sidecar port with exposeTarget=All", func(t *testing.T) {
		obj := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml"))
		obj.SetName("invalid-leaderonly-expose-all")
		_ = unstructured.SetNestedSlice(obj.Object, []any{
			map[string]any{
				"name":       "proxy",
				"image":      "ghcr.io/llm-d/proxy:v1",
				"leaderOnly": true,
				"ports": []any{
					map[string]any{
						"name":          "p",
						"containerPort": int64(9095),
						"expose":        true,
						"exposeTarget":  "All",
					},
				},
			},
		}, "spec", "sidecars")
		if err := c.Create(ctx, obj); !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for leaderOnly sidecar exposeTarget=All, got: %v", err)
		}
	})

	t.Run("rejects multi-role deployment naming role workers when headlessService=true", func(t *testing.T) {
		obj := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment_pd_router.yaml"))
		obj.SetName("invalid-workers-role-headless")
		_ = unstructured.SetNestedField(obj.Object, true, "spec", "headlessService")
		roles, _, _ := unstructured.NestedSlice(obj.Object, "spec", "roles")
		roles[0].(map[string]any)["name"] = "workers"
		unstructured.RemoveNestedField(obj.Object, "spec", "volumes")
		_ = unstructured.SetNestedSlice(obj.Object, roles, "spec", "roles")
		if err := c.Create(ctx, obj); !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for multi-role 'workers' with headlessService=true, got: %v", err)
		}
	})

	t.Run("rejects gang PodGroup label/annotation hijacking and invalid probe successThreshold", func(t *testing.T) {
		obj1 := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml"))
		obj1.SetName("invalid-pg-label")
		roles1, _, _ := unstructured.NestedSlice(obj1.Object, "spec", "roles")
		roles1[0].(map[string]any)["podLabels"] = map[string]any{"pod-group.scheduling.sigs.k8s.io": "victim-pg"}
		_ = unstructured.SetNestedSlice(obj1.Object, roles1, "spec", "roles")
		if err := c.Create(ctx, obj1); !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for pod-group label hijack, got: %v", err)
		}

		obj2 := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml"))
		obj2.SetName("invalid-pg-ann")
		roles2, _, _ := unstructured.NestedSlice(obj2.Object, "spec", "roles")
		roles2[0].(map[string]any)["podAnnotations"] = map[string]any{"scheduling.k8s.io/group-name": "victim-pg"}
		_ = unstructured.SetNestedSlice(obj2.Object, roles2, "spec", "roles")
		if err := c.Create(ctx, obj2); !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for volcano group annotation hijack, got: %v", err)
		}

		obj3 := decodeFile(t, filepath.Join(samplesDir, "inference_v1alpha1_inferencedeployment.yaml"))
		obj3.SetName("invalid-liveness-success")
		roles3, _, _ := unstructured.NestedSlice(obj3.Object, "spec", "roles")
		roles3[0].(map[string]any)["livenessProbe"] = map[string]any{
			"tcpSocket":        map[string]any{"port": int64(8000)},
			"successThreshold": int64(2),
		}
		_ = unstructured.SetNestedSlice(obj3.Object, roles3, "spec", "roles")
		if err := c.Create(ctx, obj3); !apierrors.IsInvalid(err) {
			t.Fatalf("expected Invalid error for livenessProbe.successThreshold=2, got: %v", err)
		}
	})
}
