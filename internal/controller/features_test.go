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
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

func newFeaturesScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("add client-go scheme: %v", err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatalf("add v1alpha1 scheme: %v", err)
	}
	return s
}

var _ = Describe("Recommended features envtest", func() {
	It("reconciles PDB, NetworkPolicy, Canary Service, StorageURI, and cleans up on disable/promote", func() {
		const name = "qwen-ha-e2e"
		svc := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: v1.InferenceServiceSpec{
				DesiredState: v1.DesiredStateRunning,
				ModelRef:     v1.ModelRef{StorageURI: "s3://bucket/qwen"},
				Engine:       v1.InferEngineSpec{Type: v1.EngineVLLM, Image: "vllm/vllm-openai:v0.9.2"},
				Topology:     v1.InferTopologySpec{Mode: v1.TopologySingleNode, Replicas: 2},
				Availability: &v1.InferAvailabilitySpec{
					PDB: &v1.InferPDBSpec{Enabled: true, MinAvailable: "1"},
				},
				NetworkPolicy: &v1.InferNetworkPolicySpec{
					Enabled:                  true,
					AllowedIngressNamespaces: []string{"gateway-ns"},
				},
				Rollout: &v1.RolloutSpec{Strategy: v1.RolloutCanary, CanaryWeight: 25},
				Autoscaling: &v1.AutoscalingSpec{
					MaxReplicas: 4,
					CronSchedules: []v1.InferCronSchedule{
						{Name: "peak", StartHourUTC: 9, EndHourUTC: 18},
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		Eventually(func(g Gomega) {
			var pdb policyv1.PodDisruptionBudget
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: inferpack.PDBName(name, "serving")}, &pdb)).To(Succeed())
			var np networkingv1.NetworkPolicy
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: inferpack.NetworkPolicyName(name)}, &np)).To(Succeed())
			var canarySvc corev1.Service
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: inferpack.CanaryServiceName(name)}, &canarySvc)).To(Succeed())
			var dep appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: name}, &dep)).To(Succeed())
			g.Expect(dep.Spec.Template.Spec.InitContainers).To(HaveLen(1))
			g.Expect(dep.Spec.Template.Spec.InitContainers[0].Name).To(Equal("model-fetcher"))
		}, testTimeout, testInterval).Should(Succeed())

		// Disable PDB/NetworkPolicy and promote canary -> verify cleanup.
		Eventually(func(g Gomega) {
			var cur v1.InferenceService
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: name}, &cur)).To(Succeed())
			cur.Spec.Availability.PDB.Enabled = false
			cur.Spec.NetworkPolicy.Enabled = false
			cur.Spec.Rollout.Action = "promote"
			g.Expect(k8sClient.Update(ctx, &cur)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var pdb policyv1.PodDisruptionBudget
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: inferpack.PDBName(name, "serving")}, &pdb))).To(BeTrue())
			var np networkingv1.NetworkPolicy
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: inferpack.NetworkPolicyName(name)}, &np))).To(BeTrue())
			var canarySvc corev1.Service
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: inferpack.CanaryServiceName(name)}, &canarySvc))).To(BeTrue())
			var canaryDep appsv1.Deployment
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: name + "-canary"}, &canaryDep))).To(BeTrue())
		}, testTimeout, testInterval).Should(Succeed())
	})

	It("transitions to ScaledToZero when minReplicas is 0", func() {
		const name = "qwen-s2z-e2e"
		zero := int32(0)
		svc := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: v1.InferenceServiceSpec{
				DesiredState: v1.DesiredStateRunning,
				ModelRef:     v1.ModelRef{PVCName: "models"},
				Engine:       v1.InferEngineSpec{Type: v1.EngineVLLM, Image: "vllm/vllm-openai:v0.9.2"},
				Autoscaling:  &v1.AutoscalingSpec{MinReplicas: &zero, MaxReplicas: 4},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		Eventually(func(g Gomega) {
			var cur v1.InferenceService
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: name}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.ServicePhaseScaledToZero))
		}, testTimeout, testInterval).Should(Succeed())
	})
})

func TestNextServiceCronRequeue(t *testing.T) {
	now := time.Date(2026, 6, 1, 8, 30, 0, 0, time.UTC)
	svc := &v1.InferenceService{
		Spec: v1.InferenceServiceSpec{
			DesiredState: v1.DesiredStateRunning,
			Autoscaling: &v1.AutoscalingSpec{
				MaxReplicas: 4,
				CronSchedules: []v1.InferCronSchedule{
					{Name: "peak", StartHourUTC: 9, EndHourUTC: 18},
				},
			},
		},
	}
	d, ok := nextServiceCronRequeue(svc, now)
	if !ok || d != 30*time.Minute {
		t.Errorf("nextServiceCronRequeue = (%v, %v), want (30m, true)", d, ok)
	}
}

func TestAllAdmissionWebhooks(t *testing.T) {
	ctx := context.Background()

	// InferenceServiceDefaulter preserves instanceTypeRef without mutating resources.
	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "s1", Namespace: "default"},
		Spec: v1.InferenceServiceSpec{
			InstanceTypeRef: "h800-8x",
			Engine:          v1.InferEngineSpec{Image: "vllm/vllm-openai:v0.9.2"},
		},
	}
	if err := (&InferenceServiceDefaulter{}).Default(ctx, svc); err != nil {
		t.Fatalf("Default: %v", err)
	}
	if svc.Spec.DesiredState != v1.DesiredStateRunning || svc.Spec.Engine.Type != v1.EngineVLLM || svc.Spec.Topology.ResourcesPerWorker.GPUs != 0 {
		t.Errorf("unexpected defaulted svc: %+v", svc.Spec)
	}

	// InferenceServiceValidator rejects bad gpuMemoryUtilization.
	badSvc := svc.DeepCopy()
	badSvc.Spec.Engine.GPUMemoryUtilization = "1.5"
	if _, err := (&InferenceServiceValidator{}).ValidateCreate(ctx, badSvc); err == nil {
		t.Errorf("expected InferenceServiceValidator to reject gpuMemoryUtilization=1.5")
	}

	// ModelRouteValidator rejects zero total weight.
	if _, err := (&ModelRouteValidator{}).ValidateCreate(ctx, &v1.ModelRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: "default"},
		Spec: v1.ModelRouteSpec{
			ModelName: "m",
			Backends:  []v1.RouteBackend{{ServiceRef: v1.ObjectRef{Name: "s1"}, Weight: 0}},
		},
	}); err == nil {
		t.Errorf("expected ModelRouteValidator to reject total weight 0")
	}
}
