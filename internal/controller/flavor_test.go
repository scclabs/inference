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
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

var flavorTestCounter int

var _ = Describe("ClusterInferenceFlavor and native OCIImage", func() {
	var cif *v1.ClusterInferenceFlavor

	BeforeEach(func() {
		flavorTestCounter++
		cif = &v1.ClusterInferenceFlavor{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("gpu-flavor-%d-%d", GinkgoRandomSeed(), flavorTestCounter),
			},
			Spec: v1.ClusterInferenceFlavorSpec{
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("64"),
					corev1.ResourceMemory: resource.MustParse("256Gi"),
					"nvidia.com/gpu":      resource.MustParse("8"),
					"rdma/hca":            resource.MustParse("1"),
				},
				ShmRatio: "0.25",
				RDMAMode: v1.RDMAModeHostNetwork,
				NodeSelector: map[string]string{
					"pool":                   "bare-metal",
					"nvidia.com/gpu.product": "NVIDIA-GeForce-RTX-4090",
				},
				Tolerations: []corev1.Toleration{
					{Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule},
					{Key: "bare-metal", Operator: corev1.TolerationOpExists},
				},
			},
		}
		Expect(k8sClient.Create(ctx, cif)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, cif) })
	})

	It("applies the flavor read-only in memory, renders native ImageVolume, and re-reconciles on update", func() {
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "flavored-oci-svc", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				FlavorRef: &v1.TypedObjectRef{Name: cif.Name},
				ModelSource: v1.ModelSource{
					OCIImage:           "ghcr.io/models/qwen3-8b:fp8",
					OCIImagePullPolicy: corev1.PullIfNotPresent,
				},
				Engine: v1.InferEngineSpec{Image: testEngineImage},
				Roles:  []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
				Scheduling: v1.InferSchedulingSpec{
					NodeSelector: map[string]string{"topology.kubernetes.io/zone": "z1"},
				},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		var dep appsv1.Deployment
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &dep)
		}, testTimeout, testInterval).Should(Succeed())

		c := dep.Spec.Template.Spec.Containers[0]
		Expect(c.Resources.Requests.Cpu().String()).To(Equal("64"))
		Expect(c.Resources.Requests.Memory().String()).To(Equal("256Gi"))
		Expect(c.Resources.Requests).To(HaveKeyWithValue(corev1.ResourceName("nvidia.com/gpu"), resource.MustParse("8")))
		Expect(c.Resources.Requests).To(HaveKeyWithValue(corev1.ResourceName("rdma/hca"), resource.MustParse("1")))

		podSpec := dep.Spec.Template.Spec
		Expect(podSpec.NodeSelector).To(HaveKeyWithValue("pool", "bare-metal"))
		Expect(podSpec.NodeSelector).To(HaveKeyWithValue("topology.kubernetes.io/zone", "z1"))
		Expect(podSpec.NodeSelector).To(HaveKeyWithValue("nvidia.com/gpu.product", "NVIDIA-GeForce-RTX-4090"))
		Expect(podSpec.HostNetwork).To(BeTrue(), "ClusterInferenceFlavor HostNetwork must reach the pod spec")
		Expect(podSpec.Tolerations).To(ContainElement(corev1.Toleration{
			Key: "bare-metal", Operator: corev1.TolerationOpExists,
		}))
		Expect(podSpec.InitContainers).To(BeEmpty(), "native OCI ImageVolume must not spawn model-fetcher")
		Expect(podSpec.Volumes).To(ContainElement(And(
			HaveField("Name", "model-weights"),
			HaveField("VolumeSource.Image", And(
				Not(BeNil()),
				HaveField("Reference", "ghcr.io/models/qwen3-8b:fp8"),
				HaveField("PullPolicy", corev1.PullIfNotPresent),
			)),
		)))
		Expect(dep.Spec.Template.Labels).To(HaveKeyWithValue(v1.LabelFlavor, cif.Name))

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &cur)).To(Succeed())
			g.Expect(cur.Status.Flavor).To(Equal(cif.Name))
			g.Expect(cur.Status.ResolvedTotalGPUs).To(Equal(int32(8)))
			g.Expect(cur.Spec.Resources).To(BeEmpty(), "stored spec must remain untouched")
			g.Expect(cur.Spec.Roles[0].Resources).To(BeEmpty(), "stored role spec must remain untouched")
			g.Expect(cur.Status.Conditions).To(ContainElement(And(
				HaveField("Type", "FlavorReady"),
				HaveField("Status", metav1.ConditionTrue),
				HaveField("Reason", "FlavorResolved"),
			)))
		}, testTimeout, testInterval).Should(Succeed())

		By("re-reconciling automatically when ClusterInferenceFlavor changes")
		Eventually(func(g Gomega) {
			var curCIF v1.ClusterInferenceFlavor
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: cif.Name}, &curCIF)).To(Succeed())
			curCIF.Spec.Resources[corev1.ResourceCPU] = resource.MustParse("48")
			g.Expect(k8sClient.Update(ctx, &curCIF)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var updated appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &updated)).To(Succeed())
			g.Expect(updated.Spec.Template.Spec.Containers[0].Resources.Requests.Cpu().String()).To(Equal("48"))
		}, testTimeout, testInterval).Should(Succeed())
	})

	It("renders a Multus flavor without host networking", func() {
		Eventually(func(g Gomega) {
			var curCIF v1.ClusterInferenceFlavor
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: cif.Name}, &curCIF)).To(Succeed())
			curCIF.Spec.RDMAMode = v1.RDMAModeMultus
			curCIF.Spec.PodAnnotations = map[string]string{"k8s.v1.cni.cncf.io/networks": "rdma-net"}
			g.Expect(k8sClient.Update(ctx, &curCIF)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "multus-cif-svc", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				Engine:    v1.InferEngineSpec{Image: testEngineImage},
				Roles:     []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
				FlavorRef: &v1.TypedObjectRef{Name: cif.Name},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		var dep appsv1.Deployment
		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &dep)).To(Succeed())
			g.Expect(dep.Spec.Template.Annotations).To(HaveKeyWithValue("k8s.v1.cni.cncf.io/networks", "rdma-net"))
		}, testTimeout, testInterval).Should(Succeed())

		Expect(dep.Spec.Template.Spec.HostNetwork).To(BeFalse(), "Multus must not share the host network")
		Expect(dep.Spec.Template.Spec.DNSPolicy).To(Equal(corev1.DNSClusterFirst))
	})

	It("degrades on a missing flavor and recovers when it appears", func() {
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "missing-cif-svc", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				Engine:    v1.InferEngineSpec{Image: testEngineImage},
				Roles:     []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
				FlavorRef: &v1.TypedObjectRef{Name: cif.Name + "-absent"},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.DeploymentPhaseDegraded))
			g.Expect(cur.Status.Conditions).To(ContainElement(And(
				HaveField("Type", "FlavorReady"),
				HaveField("Reason", "FlavorUnavailable"),
			)))
		}, testTimeout, testInterval).Should(Succeed())

		var dep appsv1.Deployment
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &dep)).
			To(HaveOccurred(), "no worker deployment may be rendered without a resolved flavor")

		By("recovering once flavorRef points to an existing ClusterInferenceFlavor")
		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &cur)).To(Succeed())
			cur.Spec.FlavorRef.Name = cif.Name
			g.Expect(k8sClient.Update(ctx, &cur)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &dep)).To(Succeed())
			g.Expect(dep.Spec.Template.Spec.NodeSelector).To(HaveKeyWithValue("pool", "bare-metal"))
		}, testTimeout, testInterval).Should(Succeed())
	})
})
