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
	"path/filepath"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// TestReconcileWithoutModelHubCRD starts a dedicated envtest control plane that
// serves no modelhub.scclabs.dev kinds. A modelRef.name whose ModelArtifact
// cannot be resolved therefore reaches the reconciler through the real
// RESTMapper "no such kind" path, exactly like a cluster without ModelHub (#77).
func TestReconcileWithoutModelHubCRD(t *testing.T) {
	env := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	if dir := getFirstFoundEnvTestBinaryDir(); dir != "" {
		env.BinaryAssetsDirectory = dir
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })

	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(v1.AddToScheme(s))
	c, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	ctx := context.Background()
	r := &InferenceDeploymentReconciler{Client: c, APIReader: c, Scheme: s,
		Now: func() time.Time { return time.Unix(0, 0) }}

	newService := func(name string, src v1.ModelSource) *v1.InferenceDeployment {
		return &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				DesiredState: v1.DesiredStateRunning,
				ModelSource:  src,
				Engine:       v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
				Topology: v1.InferTopologySpec{
					Mode:               v1.TopologySingleNode,
					Replicas:           1,
					ResourcesPerWorker: v1.WorkerResources{GPUs: 1, CPU: "4", Memory: "16Gi"},
				},
			},
		}
	}
	reconcile := func(name string) v1.InferenceDeployment {
		t.Helper()
		key := types.NamespacedName{Namespace: "default", Name: name}
		if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatalf("reconcile %s: %v", name, err)
		}
		var cur v1.InferenceDeployment
		if err := c.Get(ctx, key, &cur); err != nil {
			t.Fatalf("get %s: %v", name, err)
		}
		return cur
	}

	t.Run("externalRef without ModelHub and without pvc renders no workload", func(t *testing.T) {
		svc := newService("missing-model", v1.ModelSource{
			ExternalRef: &v1.ExternalModelRef{Name: "qwen3-32b-instruct-bf16"},
		})
		if err := c.Create(ctx, svc); err != nil {
			t.Fatalf("create InferenceDeployment: %v", err)
		}

		cur := reconcile(svc.Name)

		var dep appsv1.Deployment
		err := c.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: svc.Name}, &dep)
		if !apierrors.IsNotFound(err) {
			t.Fatalf("Deployment get err = %v, want NotFound: no workload may be rendered without a model source", err)
		}
		if cur.Status.Phase != v1.DeploymentPhaseDegraded {
			t.Fatalf("phase = %q, want %q", cur.Status.Phase, v1.DeploymentPhaseDegraded)
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "CacheReady")
		if cond == nil {
			t.Fatalf("CacheReady condition missing: %+v", cur.Status.Conditions)
		}
		if cond.Status != metav1.ConditionFalse || cond.Reason != modelSourceUnavailableReason {
			t.Fatalf("CacheReady = %s/%s, want False/%s", cond.Status, cond.Reason, modelSourceUnavailableReason)
		}
		if !strings.Contains(cond.Message, "pvc") {
			t.Fatalf("CacheReady message %q must tell the user that modelSource.pvc is missing", cond.Message)
		}
		if !strings.Contains(cond.Message, "not installed") && !strings.Contains(cond.Message, "not available") {
			t.Fatalf("CacheReady message %q must say ModelHub is unavailable", cond.Message)
		}
	})

	t.Run("pvc without ModelHub still renders the workload", func(t *testing.T) {
		svc := newService("pvc-model", v1.ModelSource{
			ExternalRef: &v1.ExternalModelRef{Name: "qwen3-32b-instruct-bf16"},
			PVC:         &v1.PVCModelSource{ClaimName: "shared-models"},
		})
		if err := c.Create(ctx, svc); err != nil {
			t.Fatalf("create InferenceDeployment: %v", err)
		}

		cur := reconcile(svc.Name)

		var dep appsv1.Deployment
		if err := c.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: svc.Name}, &dep); err != nil {
			t.Fatalf("Deployment get: %v, want the direct PVC workload rendered", err)
		}
		cond := meta.FindStatusCondition(cur.Status.Conditions, "CacheReady")
		if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != "ModelReady" {
			t.Fatalf("CacheReady = %+v, want True/ModelReady for a configured pvcName", cond)
		}
	})
}
