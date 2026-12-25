/*
Copyright 2026 SCC Labs.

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
	"errors"
	"strings"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

func TestInferencePoolApplyResultTreatsOnlyNoKindMatchAsCRDAbsent(t *testing.T) {
	gk := schema.GroupKind{Group: "inference.networking.k8s.io", Kind: "InferencePool"}
	boom := errors.New("admission webhook denied the request")

	cases := []struct {
		name        string
		applyErr    error
		wantApplied bool
		wantErr     error
	}{
		{name: "applied", applyErr: nil, wantApplied: true},
		{name: "no kind match means CRD absent", applyErr: &meta.NoKindMatchError{GroupKind: gk}, wantApplied: false},
		{name: "not found is a real error", applyErr: apierrors.NewNotFound(schema.GroupResource{Group: gk.Group, Resource: "inferpools"}, "x"), wantErr: apierrors.NewNotFound(schema.GroupResource{Group: gk.Group, Resource: "inferpools"}, "x")},
		{name: "other apply error surfaces", applyErr: boom, wantErr: boom},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			applied, err := inferencePoolApplyResult(tc.applyErr)
			if applied != tc.wantApplied {
				t.Fatalf("applied = %v, want %v", applied, tc.wantApplied)
			}
			if (err != nil) != (tc.wantErr != nil) {
				t.Fatalf("err = %v, want %v", err, tc.wantErr)
			}
			if err != nil && err != tc.applyErr {
				t.Errorf("err = %v, want the original apply error %v", err, tc.applyErr)
			}
		})
	}
}

func TestInferencePoolConditionReportsRealApplyError(t *testing.T) {
	conds := []metav1.Condition{}
	applyErr := errors.New(`admission webhook "vpool.example.io" denied the request: spec.endpointPickerRef.port is required`)

	setInferencePoolCondition(&conds, 7, false, applyErr)

	c := findCondition(t, conds, "InferencePoolReady")
	if c.Status != metav1.ConditionFalse {
		t.Errorf("status = %s, want False", c.Status)
	}
	if c.Reason != "InferencePoolApplyFailed" {
		t.Errorf("reason = %q, want InferencePoolApplyFailed", c.Reason)
	}
	if c.ObservedGeneration != 7 {
		t.Errorf("observedGeneration = %d, want 7", c.ObservedGeneration)
	}
	if want := applyErr.Error(); !strings.Contains(c.Message, want) {
		t.Errorf("message = %q, want it to carry the real error %q", c.Message, want)
	}
}

func TestInferencePoolConditionCRDAbsentReportsFalseWithFallbackReason(t *testing.T) {
	conds := []metav1.Condition{}
	setInferencePoolCondition(&conds, 3, false, nil)

	c := findCondition(t, conds, "InferencePoolReady")
	if c.Status != metav1.ConditionFalse || c.Reason != "InferencePoolCRDAbsent" {
		t.Errorf("got %s/%s, want False/InferencePoolCRDAbsent", c.Status, c.Reason)
	}
}

func TestInferencePoolConditionSyncedWhenApplied(t *testing.T) {
	conds := []metav1.Condition{}
	setInferencePoolCondition(&conds, 1, true, nil)

	c := findCondition(t, conds, "InferencePoolReady")
	if c.Status != metav1.ConditionTrue || c.Reason != "InferencePoolSynced" {
		t.Errorf("got %s/%s, want True/InferencePoolSynced", c.Status, c.Reason)
	}
}

func findCondition(t *testing.T, conds []metav1.Condition, typ string) metav1.Condition {
	t.Helper()
	c := meta.FindStatusCondition(conds, typ)
	if c == nil {
		t.Fatalf("condition %s not set", typ)
	}
	return *c
}

// The envtest InferencePool CRD serves only v1 (testdata/crds), as the cluster does.
var _ = Describe("InferencePool on the served v1 schema", func() {
	It("creates an inference.networking.k8s.io/v1 InferencePool and reports InferencePoolSynced", func() {
		minRep := int32(1)
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pool-v1",
				Namespace: "default",
				Labels:    map[string]string{"kueue.x-k8s.io/queue-name": "alpha"},
			},
			Spec: v1.InferenceDeploymentSpec{
				Engine: v1.InferEngineSpec{
					Type:  v1.EngineVLLM,
					Image: testEngineImage,
				},
				Roles: []v1.RoleSpec{{
					Name:     "serving",
					Kind:     v1.RoleKindServing,
					Replicas: 1,
					Resources: corev1.ResourceList{
						"nvidia.com/gpu": resource.MustParse("1"),
					},
					Autoscaling: &v1.AutoscalingSpec{MinReplicas: &minRep, MaxReplicas: 2},
				}},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, svc)
		})

		Eventually(func(g Gomega) {
			pool := &unstructured.Unstructured{}
			pool.SetGroupVersionKind(schema.GroupVersionKind{
				Group: "inference.networking.k8s.io", Version: "v1", Kind: "InferencePool",
			})
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{
				Name: compiler.InferencePoolName(svc.Name), Namespace: svc.Namespace,
			}, pool)).To(Succeed())
			g.Expect(pool.GetAPIVersion()).To(Equal("inference.networking.k8s.io/v1"))
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: svc.Namespace}, &cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, "InferencePoolReady")
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(cond.Reason).To(Equal("InferencePoolSynced"))
		}, testTimeout, testInterval).Should(Succeed())
	})
})
