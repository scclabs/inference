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

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

func newFeaturesScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("add client-go scheme: %v", err)
	}
	if err := v1.AddToScheme(s); err != nil {
		t.Fatalf("add v1alpha2 scheme: %v", err)
	}
	return s
}

var _ = Describe("Recommended features envtest", func() {
	It("reconciles PDB, NetworkPolicy, StorageURI, and cleans up on disable", func() {
		const name = "qwen-ha-e2e"
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				ModelSource: v1.ModelSource{StorageURI: "s3://bucket/qwen"},
				Engine:      v1.InferEngineSpec{Type: v1.EngineVLLM, Image: "vllm/vllm-openai:v0.9.2"},
				Roles:       []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 2}},
				Availability: &v1.InferAvailabilitySpec{
					PDB: &v1.InferPDBSpec{Enabled: true, MinAvailable: "1"},
				},
				Ports: []v1.ContainerPortSpec{{Name: "nixl", ContainerPort: 29500}},
				NetworkPolicy: &v1.InferNetworkPolicySpec{
					Enabled:                  true,
					AllowedIngressNamespaces: []string{"gateway-ns"},
					ExtraIngressRules: []v1.InferNetworkPeerRule{{
						Namespace: "training-jobs",
						PodSelector: &metav1.LabelSelector{
							MatchLabels: map[string]string{"trainer.example.com/task": "grpo-run-1"},
						},
						AllowExtraPorts: true,
					}},
				},
				Rollout: &v1.RolloutSpec{MaxSurge: 1, MaxUnavailable: 0},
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
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: compiler.PDBName(name, "serving", true)}, &pdb)).To(Succeed())
			var np networkingv1.NetworkPolicy
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: compiler.NetworkPolicyName(name)}, &np)).To(Succeed())
			var eppNP networkingv1.NetworkPolicy
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: compiler.EPPNetworkPolicyName(name)}, &eppNP)).To(Succeed())
			var dep appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: name}, &dep)).To(Succeed())
			g.Expect(dep.Spec.Template.Spec.InitContainers).To(HaveLen(1))
			g.Expect(dep.Spec.Template.Spec.InitContainers[0].Name).To(Equal("model-fetcher"))
		}, testTimeout, testInterval).Should(Succeed())

		// Disable PDB/NetworkPolicy -> verify cleanup.
		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: name}, &cur)).To(Succeed())
			cur.Spec.Availability.PDB.Enabled = false
			cur.Spec.NetworkPolicy.Enabled = false
			g.Expect(k8sClient.Update(ctx, &cur)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var pdb policyv1.PodDisruptionBudget
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: compiler.PDBName(name, "serving", true)}, &pdb))).To(BeTrue())
			var np networkingv1.NetworkPolicy
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: compiler.NetworkPolicyName(name)}, &np))).To(BeTrue())
			var eppNP networkingv1.NetworkPolicy
			g.Expect(apierrors.IsNotFound(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: compiler.EPPNetworkPolicyName(name)}, &eppNP))).To(BeTrue())
		}, testTimeout, testInterval).Should(Succeed())
	})

	It("transitions to ScaledToZero when minReplicas is 0", func() {
		const name = "qwen-s2z-e2e"
		zero := int32(0)
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				ModelSource: v1.ModelSource{PVC: &v1.PVCModelSource{ClaimName: "models"}},
				Engine:      v1.InferEngineSpec{Type: v1.EngineVLLM, Image: "vllm/vllm-openai:v0.9.2"},
				Roles:       []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
				Autoscaling: &v1.AutoscalingSpec{MinReplicas: &zero, MaxReplicas: 4},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: name}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.DeploymentPhaseScaledToZero))
		}, testTimeout, testInterval).Should(Succeed())
	})
})

func TestAllAdmissionWebhooks(t *testing.T) {
	ctx := context.Background()

	// InferenceDeploymentDefaulter preserves flavorRef without mutating resources.
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "s1", Namespace: "default"},
		Spec: v1.InferenceDeploymentSpec{
			FlavorRef: &v1.TypedObjectRef{Name: "h800-8x"},
			Engine:    v1.InferEngineSpec{Image: "vllm/vllm-openai:v0.9.2"},
			Roles:     []v1.RoleSpec{{Name: "serving"}},
		},
	}
	if err := (&InferenceDeploymentDefaulter{}).Default(ctx, svc); err != nil {
		t.Fatalf("Default: %v", err)
	}
	if svc.Spec.Suspend ||
		svc.Spec.Engine.Type != v1.EngineVLLM ||
		svc.Spec.Scheduling.CapacityPolicy != v1.CapacityPolicyGuaranteed ||
		svc.Spec.Roles[0].Kind != v1.RoleKindServing ||
		svc.Spec.Roles[0].WorkloadMode != v1.RoleWorkloadAuto ||
		svc.Spec.Roles[0].Replicas != 1 ||
		len(svc.Spec.Resources) != 0 ||
		len(svc.Spec.Roles[0].Resources) != 0 {
		t.Errorf("unexpected defaulted svc: %+v", svc.Spec)
	}

	// InferenceDeploymentValidator rejects bad gpuMemoryUtilization.
	badSvc := svc.DeepCopy()
	badSvc.Spec.Engine.GPUMemoryUtilization = "1.5"
	if _, err := (&InferenceDeploymentValidator{}).ValidateCreate(ctx, badSvc); err == nil {
		t.Errorf("expected InferenceDeploymentValidator to reject gpuMemoryUtilization=1.5")
	}

	// InferenceRouteValidator rejects zero total weight.
	if _, err := (&InferenceRouteValidator{}).ValidateCreate(ctx, &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "r1", Namespace: "default"},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"m"},
			Backends:   []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Name: "s1"}, Weight: 0}},
		},
	}); err == nil {
		t.Errorf("expected InferenceRouteValidator to reject total weight 0")
	}
}
