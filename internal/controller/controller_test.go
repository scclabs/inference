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
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

const (
	testEngineImage = "vllm/vllm-openai:latest"
	testTimeout     = 15 * time.Second
	testInterval    = 100 * time.Millisecond
)

var _ = Describe("Inference controllers", func() {
	It("reconciles InferenceDeployment deployments, EPP, KEDA-absent condition (no CPU HPA), and stop", func() {
		minRep := int32(2)
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "llama-chat",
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
					Replicas: 2,
					Resources: corev1.ResourceList{
						"nvidia.com/gpu": resource.MustParse("1"),
					},
					Autoscaling: &v1.AutoscalingSpec{
						MinReplicas:                &minRep,
						MaxReplicas:                4,
						ScaleUpQueueDepthThreshold: 8,
					},
				}},
				Rollout: &v1.RolloutSpec{
					MaxSurge:       1,
					MaxUnavailable: 0,
				},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, svc)
		})

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: svc.Namespace}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.DeploymentPhaseStarting))
			g.Expect(cur.Status.DesiredReplicas).To(Equal(int32(2)))
			g.Expect(cur.Status.ResolvedTotalGPUs).To(Equal(int32(2)))
			g.Expect(cur.Status.InferencePoolName).To(Equal("ipool-llama-chat"))
			cond := meta.FindStatusCondition(cur.Status.Conditions, condAutoscalingReady)
			g.Expect(cond).NotTo(BeNil())
			g.Expect(cond.Status).To(Equal(metav1.ConditionFalse))
			g.Expect(cond.Reason).To(Equal("KEDACRDAbsent"))
		}, testTimeout, testInterval).Should(Succeed())

		var dep appsv1.Deployment
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: svc.Namespace}, &dep)
		}, testTimeout, testInterval).Should(Succeed())
		Expect(*dep.Spec.Replicas).To(Equal(int32(2)))

		var eppSvc corev1.Service
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: compiler.EPPName(svc.Name), Namespace: svc.Namespace}, &eppSvc)
		}, testTimeout, testInterval).Should(Succeed())

		var eppSA corev1.ServiceAccount
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: compiler.EPPName(svc.Name), Namespace: svc.Namespace}, &eppSA)
		}, testTimeout, testInterval).Should(Succeed())
		var eppRole rbacv1.Role
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: compiler.EPPName(svc.Name), Namespace: svc.Namespace}, &eppRole)
		}, testTimeout, testInterval).Should(Succeed())

		// Verify NO broken CPU HPA fallback was created when KEDA CRD is absent.
		var hpa autoscalingv2.HorizontalPodAutoscaler
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: svc.Namespace}, &hpa))).To(BeTrue())

		Eventually(func() error {
			var cur v1.InferenceDeployment
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: svc.Namespace}, &cur); err != nil {
				return err
			}
			cur.Spec.Suspend = true
			return k8sClient.Update(ctx, &cur)
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: svc.Namespace}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.DeploymentPhaseStopped))
			g.Expect(cur.Status.DesiredReplicas).To(Equal(int32(0)))
		}, testTimeout, testInterval).Should(Succeed())
	})

	It("reconciles InferenceRoute", func() {
		servingSvc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "qwen-serving-pool", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				Engine: v1.InferEngineSpec{Image: testEngineImage},
				Roles:  []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
			},
		}
		Expect(k8sClient.Create(ctx, servingSvc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, servingSvc) })

		// Mark the Deployment ready so the InferenceDeployment transitions to Ready.
		Eventually(func(g Gomega) {
			var dep appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: servingSvc.Name, Namespace: servingSvc.Namespace}, &dep)).To(Succeed())
			dep.Status.Replicas = 1
			dep.Status.ReadyReplicas = 1
			dep.Status.UpdatedReplicas = 1
			g.Expect(k8sClient.Status().Update(ctx, &dep)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		mroute := &v1.InferenceRoute{
			ObjectMeta: metav1.ObjectMeta{Name: "qwen-public", Namespace: "default"},
			Spec: v1.InferenceRouteSpec{
				ModelNames: []string{"qwen-72b"},
				Backends: []v1.RouteBackend{
					{DeploymentRef: v1.ObjectRef{Name: servingSvc.Name}, Weight: 100},
				},
			},
		}
		Expect(k8sClient.Create(ctx, mroute)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, mroute) })

		Eventually(func(g Gomega) {
			var cur v1.InferenceRoute
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: mroute.Name, Namespace: mroute.Namespace}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.InferenceRouteReady))
			g.Expect(cur.Status.HTTPRouteName).To(Equal("iroute-qwen-public"))
		}, testTimeout, testInterval).Should(Succeed())
	})
})
