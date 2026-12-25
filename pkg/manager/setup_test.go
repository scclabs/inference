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

package manager_test

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	inferencemanager "github.com/scclabs/inference/pkg/manager"
)

func firstEnvTestBinaryDir() string {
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

// TestRegisterControllersEmbeddable verifies that a downstream Go host importing only
// public packages (api/v1alpha1 and pkg/manager) can embed and run the controller.
func TestRegisterControllersEmbeddable(t *testing.T) {
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("add client-go scheme: %v", err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatalf("add v1alpha1 scheme: %v", err)
	}

	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	if dir := firstEnvTestBinaryDir(); dir != "" {
		env.BinaryAssetsDirectory = dir
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:  s,
		Cache:   inferencemanager.CacheOptions(inferencemanager.CacheConfig{}),
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}

	if err := inferencemanager.RegisterControllers(mgr, inferencemanager.Options{
		DefaultEPPEnabled: false,
	}); err != nil {
		t.Fatalf("RegisterControllers: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		_ = mgr.Start(ctx)
	}()

	cl, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "embed-demo", Namespace: "default"},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: "vllm/vllm-openai:v0.9.2",
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("8"),
					corev1.ResourceMemory: resource.MustParse("32Gi"),
					"nvidia.com/gpu":      resource.MustParse("2"),
				},
			}},
		},
	}
	if err := cl.Create(ctx, svc); err != nil {
		t.Fatalf("create InferenceDeployment: %v", err)
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		var dep appsv1.Deployment
		if err := cl.Get(ctx, types.NamespacedName{Namespace: "default", Name: "embed-demo"}, &dep); err == nil {
			var gotSvc v1.InferenceDeployment
			if err := cl.Get(ctx, types.NamespacedName{Namespace: "default", Name: "embed-demo"}, &gotSvc); err == nil &&
				gotSvc.Status.ResolvedTotalGPUs == 2 &&
				len(gotSvc.Status.Endpoints) > 0 {
				return
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for embedded controller reconciliation")
}
