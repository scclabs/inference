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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

const (
	testEngineImage = "vllm/vllm-openai:latest"
	testTimeout     = 15 * time.Second
	testInterval    = 100 * time.Millisecond
)

var _ = Describe("InferSvc controllers", func() {
	It("reconciles InferenceService deployments, EPP, canary, KEDA-absent condition (no CPU HPA), and stop", func() {
		minRep := int32(2)
		svc := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "llama-chat",
				Namespace: "default",
				Labels:    map[string]string{v1.LabelWorkspaceName: "ws-alpha"},
			},
			Spec: v1.InferenceServiceSpec{
				PoolMode:     v1.PoolModeDedicatedTenant,
				InstanceType: "gpu.h100.1x",
				Engine: v1.InferEngineSpec{
					Type:  v1.EngineVLLM,
					Image: testEngineImage,
				},
				Topology: v1.InferTopologySpec{
					Mode:     v1.TopologySingleNode,
					Replicas: 2,
					ResourcesPerWorker: v1.WorkerResources{
						GPUs: 1,
					},
				},
				Autoscaling: &v1.AutoscalingSpec{
					MinReplicas:                &minRep,
					MaxReplicas:                4,
					ScaleUpQueueDepthThreshold: 8,
				},
				Rollout: &v1.RolloutSpec{
					Strategy:     v1.RolloutCanary,
					CanaryWeight: 20,
				},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, svc)
		})

		Eventually(func(g Gomega) {
			var cur v1.InferenceService
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: svc.Namespace}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.ServicePhaseStarting))
			g.Expect(cur.Status.DesiredReplicas).To(Equal(int32(2)))
			g.Expect(cur.Status.InferencePoolName).To(Equal("ipool-llama-chat"))
			g.Expect(cur.Status.CanaryRevision).NotTo(BeEmpty())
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

		var canaryDep appsv1.Deployment
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name + "-canary", Namespace: svc.Namespace}, &canaryDep)
		}, testTimeout, testInterval).Should(Succeed())

		var eppSvc corev1.Service
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: inferpack.EPPName(svc.Name), Namespace: svc.Namespace}, &eppSvc)
		}, testTimeout, testInterval).Should(Succeed())

		var eppSA corev1.ServiceAccount
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: inferpack.EPPName(svc.Name), Namespace: svc.Namespace}, &eppSA)
		}, testTimeout, testInterval).Should(Succeed())
		var eppRole rbacv1.Role
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: inferpack.EPPName(svc.Name), Namespace: svc.Namespace}, &eppRole)
		}, testTimeout, testInterval).Should(Succeed())

		// Verify NO broken CPU HPA fallback was created when KEDA CRD is absent.
		var hpa autoscalingv2.HorizontalPodAutoscaler
		Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: svc.Namespace}, &hpa))).To(BeTrue())

		Eventually(func() error {
			var cur v1.InferenceService
			if err := k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: svc.Namespace}, &cur); err != nil {
				return err
			}
			cur.Spec.DesiredState = v1.DesiredStateStopped
			cur.Spec.Rollout = &v1.RolloutSpec{Strategy: v1.RolloutCanary, CanaryWeight: 0, Action: "rollback"}
			return k8sClient.Update(ctx, &cur)
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var cur v1.InferenceService
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: svc.Namespace}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.ServicePhaseStopped))
			g.Expect(cur.Status.DesiredReplicas).To(Equal(int32(0)))
			g.Expect(cur.Status.CanaryRevision).To(BeEmpty())
		}, testTimeout, testInterval).Should(Succeed())
	})

	It("reconciles LoRABinding for SharedMultiLoRA and rejects non-MultiLoRA targets", func() {
		baseSvc := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "lora-base", Namespace: "default"},
			Spec: v1.InferenceServiceSpec{
				PoolMode: v1.PoolModeSharedMultiLoRA,
				Engine:   v1.InferEngineSpec{Image: testEngineImage},
				MultiLoRA: &v1.MultiLoRASpec{
					Enabled:                  true,
					MaxActiveLoRAsPerReplica: 8,
					MaxLoRARank:              64,
				},
			},
		}
		Expect(k8sClient.Create(ctx, baseSvc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, baseSvc) })

		binding := &v1.LoRABinding{
			ObjectMeta: metav1.ObjectMeta{Name: "finance-lora", Namespace: "default"},
			Spec: v1.LoRABindingSpec{
				ExposedModelName:     "llama-finance-v1",
				AdapterArtifactRef:   v1.ObjectRef{Name: "finance-adapter"},
				TargetBaseServiceRef: v1.ObjectRef{Name: baseSvc.Name},
			},
		}
		Expect(k8sClient.Create(ctx, binding)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, binding) })

		Eventually(func(g Gomega) {
			var cur v1.LoRABinding
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: binding.Name, Namespace: binding.Namespace}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.LoRAPhaseActive))
			g.Expect(cur.Status.RegisteredInEPP).To(BeTrue())
		}, testTimeout, testInterval).Should(Succeed())

		var cm corev1.ConfigMap
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: baseSvc.Name + "-lora-bindings", Namespace: "default"}, &cm)
		}, testTimeout, testInterval).Should(Succeed())
		Expect(cm.Data["adapters.json"]).To(ContainSubstring("llama-finance-v1"))

		badBinding := &v1.LoRABinding{
			ObjectMeta: metav1.ObjectMeta{Name: "missing-target-lora", Namespace: "default"},
			Spec: v1.LoRABindingSpec{
				ExposedModelName:     "orphan-lora",
				AdapterArtifactRef:   v1.ObjectRef{Name: "orphan-adapter"},
				TargetBaseServiceRef: v1.ObjectRef{Name: "nonexistent-svc"},
			},
		}
		Expect(k8sClient.Create(ctx, badBinding)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, badBinding) })

		Eventually(func(g Gomega) {
			var cur v1.LoRABinding
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: badBinding.Name, Namespace: badBinding.Namespace}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.LoRAPhaseFailed))
		}, testTimeout, testInterval).Should(Succeed())
	})

	It("reconciles RolloutChannel and ModelRoute", func() {
		rlSvc := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "rl-actor-pool", Namespace: "default"},
			Spec: v1.InferenceServiceSpec{
				PoolMode: v1.PoolModeRLRollout,
				Engine:   v1.InferEngineSpec{Image: testEngineImage},
			},
		}
		Expect(k8sClient.Create(ctx, rlSvc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, rlSvc) })

		rchan := &v1.RolloutChannel{
			ObjectMeta: metav1.ObjectMeta{Name: "grpo-sync", Namespace: "default"},
			Spec: v1.RolloutChannelSpec{
				TrainTaskRef:        v1.ObjectRef{Name: "grpo-step-1"},
				RolloutServiceRef:   v1.ObjectRef{Name: rlSvc.Name},
				TargetPolicyVersion: "step-100",
				CheckpointPath:      "/checkpoints/step-100",
				Transport: v1.RolloutTransportSpec{
					Protocol:   "nccl-rdma",
					SleepLevel: 2,
				},
			},
		}
		Expect(k8sClient.Create(ctx, rchan)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, rchan) })

		Eventually(func(g Gomega) {
			var cur v1.RolloutChannel
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: rchan.Name, Namespace: rchan.Namespace}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.RolloutChannelServing))
			g.Expect(cur.Status.ActivePolicyVersion).To(Equal("step-100"))
			g.Expect(cur.Status.SyncedEndpoints).To(Equal(int32(1)))
			g.Expect(cur.Status.TotalSyncCount).To(Equal(int64(1)))
		}, testTimeout, testInterval).Should(Succeed())

		mroute := &v1.ModelRoute{
			ObjectMeta: metav1.ObjectMeta{Name: "qwen-public", Namespace: "default"},
			Spec: v1.ModelRouteSpec{
				ModelName:  "qwen-72b",
				Visibility: v1.RouteVisibilityPublic,
				Backends: []v1.RouteBackend{
					{ServiceRef: v1.ObjectRef{Name: rlSvc.Name}, Weight: 100},
				},
			},
		}
		Expect(k8sClient.Create(ctx, mroute)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, mroute) })

		Eventually(func(g Gomega) {
			var cur v1.ModelRoute
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: mroute.Name, Namespace: mroute.Namespace}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.ModelRouteReady))
			g.Expect(cur.Status.HTTPRouteName).To(Equal("mroute-qwen-public"))
		}, testTimeout, testInterval).Should(Succeed())
	})
})
