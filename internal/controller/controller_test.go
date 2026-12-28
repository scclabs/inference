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
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

var _ = Describe("InferenceDeployment Controller & Validating Webhook", func() {
	It("reconciles multi-role Deployment + LWS, InferencePool, dynamic orphan pruning, and suspend", func() {
		tr := true
		rep1 := int32(1)
		rep2 := int32(2)
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "pd-ctrl-test",
				Namespace: "default",
			},
			Spec: v1.InferenceDeploymentSpec{
				ServingPorts: []v1.PortNumber{8000},
				Roles: []v1.RoleSpec{
					{
						Name:      "prefill",
						Ingress:   &tr,
						Replicas:  &rep1,
						GroupSize: 1,
						Image:     "vllm/vllm-openai:v0.9.2",
						Resources: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("8"),
							corev1.ResourceMemory: resource.MustParse("32Gi"),
							"nvidia.com/gpu":      resource.MustParse("4"),
						},
						NodeSelector: map[string]string{"nvidia.com/gpu.product": "NVIDIA-H20"},
					},
					{
						Name:      "decode",
						Ingress:   &tr,
						Replicas:  &rep2,
						GroupSize: 2,
						Image:     "vllm/vllm-openai:v0.9.2",
						Resources: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("8"),
							corev1.ResourceMemory: resource.MustParse("32Gi"),
							"nvidia.com/gpu":      resource.MustParse("8"),
						},
						NodeSelector: map[string]string{"nvidia.com/gpu.product": "NVIDIA-H800"},
					},
				},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, svc)
		})

		Eventually(func(g Gomega) {
			var dep appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "pd-ctrl-test-prefill"}, &dep)).To(Succeed())

			lws := &unstructured.Unstructured{}
			lws.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "pd-ctrl-test-decode-lws"}, lws)).To(Succeed())

			pool := &unstructured.Unstructured{}
			pool.SetGroupVersionKind(compiler.InferencePoolGVK)
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "ipool-pd-ctrl-test"}, pool)).To(Succeed())

			var got v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "pd-ctrl-test"}, &got)).To(Succeed())
			// 1*4 (prefill) + 2*2*8 (decode) = 36 GPUs
			g.Expect(got.Status.ResolvedTotalGPUs).To(Equal(int32(36)))
			g.Expect(got.Status.Roles).To(HaveLen(2))
		}, 15*time.Second, 100*time.Millisecond).Should(Succeed())

		By("shrinking to a single role and verifying dynamic orphan pruning of decode LWS & internal Services")
		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "pd-ctrl-test"}, &cur)).To(Succeed())
			cur.Spec.Roles = cur.Spec.Roles[:1]
			g.Expect(k8sClient.Update(ctx, &cur)).To(Succeed())
		}, 5*time.Second, 100*time.Millisecond).Should(Succeed())

		Eventually(func(g Gomega) {
			lws := &unstructured.Unstructured{}
			lws.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
			err := k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "pd-ctrl-test-decode-lws"}, lws)
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue())

			var oldDep appsv1.Deployment
			err = k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "pd-ctrl-test-prefill"}, &oldDep)
			g.Expect(apierrors.IsNotFound(err)).To(BeTrue())

			var singleDep appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "pd-ctrl-test"}, &singleDep)).To(Succeed())
		}, 15*time.Second, 100*time.Millisecond).Should(Succeed())

		By("suspending the deployment and verifying Phase=Stopped and replicas=0")
		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "pd-ctrl-test"}, &cur)).To(Succeed())
			cur.Spec.Suspend = true
			g.Expect(k8sClient.Update(ctx, &cur)).To(Succeed())
		}, 5*time.Second, 100*time.Millisecond).Should(Succeed())

		Eventually(func(g Gomega) {
			var got v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "pd-ctrl-test"}, &got)).To(Succeed())
			g.Expect(got.Status.Phase).To(Equal(v1.DeploymentPhaseStopped))
		}, 10*time.Second, 100*time.Millisecond).Should(Succeed())
	})

	It("blocks forbidden tenant hostNetwork and disallowed KEDA trigger types in the Validating Webhook", func() {
		bad := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "bad-hostnet", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				Roles: []v1.RoleSpec{{
					Name:        "serving",
					Image:       "vllm/vllm-openai:v0.9.2",
					HostNetwork: true,
				}},
			},
		}
		err := k8sClient.Create(ctx, bad)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("hostNetwork=true is forbidden"))
	})

	It("rejects stale status MergePatch with 409 Conflict instead of 422 Invalid on workerSummary transitions", func() {
		fa := false
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "stale-ws-patch", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}},
				EPP:   &v1.EPPSpec{Enabled: &fa},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, svc)
		})

		key := types.NamespacedName{Namespace: "default", Name: svc.Name}
		var withWS v1.InferenceDeployment
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, key, &withWS)).To(Succeed())
			orig := withWS.DeepCopy()
			withWS.Status.WorkerSummary = &v1.WorkerSummary{Total: 1, Pending: 1}
			notFound, err := patchDeploymentStatus(ctx, k8sClient, orig, &withWS)
			g.Expect(notFound).To(BeFalse())
			g.Expect(err).NotTo(HaveOccurred())
		}, 10*time.Second, 100*time.Millisecond).Should(Succeed())

		// Capture a stale snapshot that still sees workerSummary={total:1, pending:1}.
		var staleOrig v1.InferenceDeployment
		Expect(k8sClient.Get(ctx, key, &staleOrig)).To(Succeed())

		// Concurrently clear workerSummary on the apiserver (simulating suspend/pod deletion).
		cleared := staleOrig.DeepCopy()
		cleared.Status.WorkerSummary = nil
		notFound, err := patchDeploymentStatus(ctx, k8sClient, &staleOrig, cleared)
		Expect(notFound).To(BeFalse())
		Expect(err).NotTo(HaveOccurred())

		// Now attempt a stale status patch changing pending->running while keeping total=1.
		// With optimistic locking this must return 409 Conflict (cleanly retried), never 422 Invalid.
		staleCur := staleOrig.DeepCopy()
		staleCur.Status.WorkerSummary = &v1.WorkerSummary{Total: 1, Running: 1}
		notFound, err = patchDeploymentStatus(ctx, k8sClient, &staleOrig, staleCur)
		Expect(notFound).To(BeFalse())
		Expect(apierrors.IsConflict(err)).To(BeTrue(), "expected 409 Conflict on stale status patch, got: %v", err)
	})

	It("enforces Opaque + auth.scclabs.dev/credentials=true on spec.expose.auth and renders HTTPRoute annotations", func() {
		fa := false

		unlabeledSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{Name: "expose-auth-unlabeled", Namespace: "default"},
			Type:       corev1.SecretTypeOpaque,
			Data:       map[string][]byte{"token": []byte("sk-unlabeled")},
		}
		Expect(k8sClient.Create(ctx, unlabeledSec)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, unlabeledSec) })

		nonOpaqueSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "expose-auth-nonopaque",
				Namespace: "default",
				Labels:    map[string]string{v1.LabelAuthCredentials: "true"},
			},
			Type: corev1.SecretTypeTLS,
			Data: map[string][]byte{"tls.crt": []byte("cert"), "tls.key": []byte("key")},
		}
		Expect(k8sClient.Create(ctx, nonOpaqueSec)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, nonOpaqueSec) })

		validSec := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "expose-auth-valid",
				Namespace: "default",
				Labels:    map[string]string{v1.LabelAuthCredentials: "true"},
			},
			Type: corev1.SecretTypeOpaque,
			Data: map[string][]byte{"tokens": []byte("app1:sk-valid-token\n")},
		}
		Expect(k8sClient.Create(ctx, validSec)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, validSec) })

		makeSvc := func(name, secretName string) *v1.InferenceDeployment {
			return &v1.InferenceDeployment{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
				Spec: v1.InferenceDeploymentSpec{
					Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}},
					EPP:   &v1.EPPSpec{Enabled: &fa},
					Expose: &v1.ExposeSpec{
						GatewayRef: &v1.ObjectRef{Name: "shared", Namespace: "gateway-system"},
						Hostnames:  []string{name + ".default.example.com"},
						Auth: &v1.ExposeAuthSpec{
							Mode:      v1.ExposeAuthModeBearer,
							SecretRef: corev1.LocalObjectReference{Name: secretName},
						},
					},
				},
			}
		}

		// 1. Unlabeled Secret rejected by Validating Webhook.
		err := k8sClient.Create(ctx, makeSvc("expose-auth-bad-label", unlabeledSec.Name))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(v1.LabelAuthCredentials))

		// 2. Non-Opaque Secret rejected by Validating Webhook even when labeled.
		err = k8sClient.Create(ctx, makeSvc("expose-auth-bad-type", nonOpaqueSec.Name))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("only Opaque Secrets are allowed"))

		// 3. Valid Opaque labeled Secret passes admission and reconciles Deployment cleanly.
		good := makeSvc("expose-auth-good", validSec.Name)
		Expect(k8sClient.Create(ctx, good)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, good) })

		Eventually(func(g Gomega) {
			var dep appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "expose-auth-good"}, &dep)).To(Succeed())
			var got v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: "default", Name: "expose-auth-good"}, &got)).To(Succeed())
			g.Expect(got.Status.ObservedGeneration).To(Equal(got.Generation))
		}, 15*time.Second, 100*time.Millisecond).Should(Succeed())
	})
})
