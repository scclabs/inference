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
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/spi"
)

var _ = Describe("Model source gate", func() {
	const missingNS = "default"

	newService := func(name string, src v1.ModelSource) *v1.InferenceDeployment {
		return &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: missingNS},
			Spec: v1.InferenceDeploymentSpec{
				ModelSource: src,
				Engine:      v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
				Roles: []v1.RoleSpec{{
					Name:     "serving",
					Kind:     v1.RoleKindServing,
					Replicas: 1,
					Resources: corev1.ResourceList{
						corev1.ResourceCPU:    resource.MustParse("4"),
						corev1.ResourceMemory: resource.MustParse("16Gi"),
						"nvidia.com/gpu":      resource.MustParse("1"),
					},
				}},
			},
		}
	}

	It("degrades without a workload when externalRef has no configured SPI ModelSourceResolver and no pvc is set", func() {
		name := "absent-ext-model-llm"
		svc := newService(name, v1.ModelSource{
			ExternalRef: &v1.ExternalModelRef{
				APIGroup: "registry.example.com",
				Kind:     "ClusterModel",
				Name:     "no-such-model",
			},
		})
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: missingNS},
			})
		})

		key := types.NamespacedName{Name: name, Namespace: missingNS}
		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.DeploymentPhaseDegraded))
		}, testTimeout, testInterval).Should(Succeed())

		var cur v1.InferenceDeployment
		Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())

		var dep appsv1.Deployment
		err := k8sClient.Get(ctx, key, &dep)
		By(fmt.Sprintf("OBSERVED Deployment get err=%v", err))
		Expect(apierrors.IsNotFound(err)).To(BeTrue(),
			"no workload may be rendered when externalRef cannot be resolved and no pvc is set")

		cond := meta.FindStatusCondition(cur.Status.Conditions, "CacheReady")
		Expect(cond).NotTo(BeNil())
		Expect(cond.Status).To(Equal(metav1.ConditionFalse))
		Expect(cond.Reason).To(Equal(spi.ReasonModelSourceUnavailable))
	})

	It("renders the direct PVC workload cleanly", func() {
		name := "direct-pvc-llm"
		svc := newService(name, v1.ModelSource{
			PVC: &v1.PVCModelSource{ClaimName: "shared-models", SubPath: "qwen3"},
		})
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: missingNS},
			})
		})

		key := types.NamespacedName{Name: name, Namespace: missingNS}
		Eventually(func(g Gomega) {
			var dep appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, key, &dep)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())
			cond := meta.FindStatusCondition(cur.Status.Conditions, "CacheReady")
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionTrue))
			g.Expect(cond.Reason).To(Equal("ModelReady"))
		}, testTimeout, testInterval).Should(Succeed())
	})
})
