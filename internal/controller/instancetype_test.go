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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/adapters/workspace"
)

// instanceTypeFixture is the cluster-scoped flavor the specs below reference.
// It mirrors the object workspace 0.14.2 stores (int-or-string cpu kept as a
// string, gpuModel, an rdma object, a tolerations list), and its shape
// deliberately differs from the CRD defaults so the assertions prove the flavor
// wins.
func instanceTypeFixture(name, cpu string, gpu int64) *unstructured.Unstructured {
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "workspace.scclabs.dev/v1alpha1",
		"kind":       "InstanceType",
		"metadata":   map[string]any{"name": name},
		"spec": map[string]any{
			"cpu":      cpu,
			"memory":   "256Gi",
			"gpu":      gpu,
			"gpuModel": "rtx-4090",
			"nodeSelector": map[string]any{
				"scclabs.dev/pool":       "bare-metal",
				"nvidia.com/gpu.product": "NVIDIA-GeForce-RTX-4090",
			},
			"rdma": map[string]any{
				"mode":      "HostNetwork",
				"resources": map[string]any{"rdma/hca": int64(1)},
			},
			"tolerations": []any{
				map[string]any{"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"},
				map[string]any{"key": "scclabs.dev/bare-metal", "operator": "Exists"},
			},
		},
	}}
	obj.SetGroupVersionKind(workspace.InstanceTypeGVK)
	return obj
}

var instanceTypeCounter int

var _ = Describe("InferenceDeployment instanceTypeRef", func() {
	var flavor *unstructured.Unstructured

	BeforeEach(func() {
		instanceTypeCounter++
		flavor = instanceTypeFixture(fmt.Sprintf("flavor-%d-%d", GinkgoRandomSeed(), instanceTypeCounter), "64", 8)
		Expect(k8sClient.Create(ctx, flavor)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, flavor) })
	})

	It("applies the flavor to workers and records it in status", func() {
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "flavored-svc", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				Engine: v1.InferEngineSpec{Image: testEngineImage},
				FlavorRef: &v1.TypedObjectRef{
					APIGroup: workspace.InstanceTypeGVK.Group,
					Kind:     workspace.InstanceTypeGVK.Kind,
					Name:     flavor.GetName(),
				},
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

		container := dep.Spec.Template.Spec.Containers[0]
		Expect(container.Resources.Requests.Cpu().String()).To(Equal("64"))
		Expect(container.Resources.Requests.Memory().String()).To(Equal("256Gi"))
		gpu := container.Resources.Requests[corev1.ResourceName("nvidia.com/gpu")]
		Expect(gpu.Value()).To(Equal(int64(8)))
		Expect(container.Resources.Requests).To(HaveKeyWithValue(
			corev1.ResourceName("rdma/hca"), resource.MustParse("1")))

		podSpec := dep.Spec.Template.Spec
		Expect(podSpec.NodeSelector).To(HaveKeyWithValue("scclabs.dev/pool", "bare-metal"))
		Expect(podSpec.NodeSelector).To(HaveKeyWithValue("topology.kubernetes.io/zone", "z1"))
		// The flavor's own nodeSelector wins over the gpuModel slug.
		Expect(podSpec.NodeSelector).To(HaveKeyWithValue("nvidia.com/gpu.product", "NVIDIA-GeForce-RTX-4090"))
		Expect(podSpec.HostNetwork).To(BeTrue(), "rdma mode HostNetwork must reach the pod spec")
		Expect(podSpec.Tolerations).To(ContainElement(corev1.Toleration{
			Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule,
		}))
		Expect(podSpec.Tolerations).To(ContainElement(corev1.Toleration{
			Key: "scclabs.dev/bare-metal", Operator: corev1.TolerationOpExists,
		}))
		Expect(dep.Spec.Template.Labels).To(HaveKeyWithValue(v1.LabelFlavor, flavor.GetName()))
		Expect(dep.Spec.Template.Labels).To(HaveKeyWithValue(workspace.LabelInstanceType, flavor.GetName()))

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &cur)).To(Succeed())
			g.Expect(cur.Status.Flavor).To(Equal(flavor.GetName()))
			g.Expect(cur.Spec.FlavorRef.Name).To(Equal(flavor.GetName()))
			g.Expect(cur.Spec.Topology.ResourcesPerWorker.CPU).To(Equal("8"),
				"the stored spec must keep the user's bytes, not the resolved flavor")
			g.Expect(cur.Spec.Topology.ResourcesPerWorker.Memory).To(Equal("32Gi"))
		}, testTimeout, testInterval).Should(Succeed())
	})

	It("renders a Multus flavor without host networking", func() {
		// A Multus fabric attaches a secondary CNI through pod annotations
		// instead of sharing the host namespace (#80).
		Expect(unstructured.SetNestedMap(flavor.Object, map[string]any{
			"mode":      "Multus",
			"resources": map[string]any{"rdma/hca": int64(1)},
			"annotations": map[string]any{
				"k8s.v1.cni.cncf.io/networks": "rdma-net",
			},
		}, "spec", "rdma")).To(Succeed())
		Expect(k8sClient.Update(ctx, flavor)).To(Succeed())

		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "multus-svc", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				Engine: v1.InferEngineSpec{Image: testEngineImage},
				FlavorRef: &v1.TypedObjectRef{
					APIGroup: workspace.InstanceTypeGVK.Group,
					Kind:     workspace.InstanceTypeGVK.Kind,
					Name:     flavor.GetName(),
				},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		var dep appsv1.Deployment
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &dep)
		}, testTimeout, testInterval).Should(Succeed())

		podSpec := dep.Spec.Template.Spec
		Expect(podSpec.HostNetwork).To(BeFalse(), "Multus must not share the host network")
		// The API server stamps the default ClusterFirst onto the template; it
		// must not become ClusterFirstWithHostNet.
		Expect(podSpec.DNSPolicy).To(Equal(corev1.DNSClusterFirst), "Multus keeps the cluster's default DNS policy")
		Expect(dep.Spec.Template.Annotations).To(HaveKeyWithValue(
			"k8s.v1.cni.cncf.io/networks", "rdma-net"))
		Expect(dep.Spec.Template.Spec.Containers[0].Resources.Requests).To(HaveKeyWithValue(
			corev1.ResourceName("rdma/hca"), resource.MustParse("1")))
	})

	It("degrades on a missing flavor and recovers when it appears", func() {
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "missing-flavor-svc", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				Engine: v1.InferEngineSpec{Image: testEngineImage},
				FlavorRef: &v1.TypedObjectRef{
					APIGroup: workspace.InstanceTypeGVK.Group,
					Kind:     workspace.InstanceTypeGVK.Kind,
					Name:     flavor.GetName() + "-absent",
				},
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
		err := k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &dep)
		Expect(err).To(HaveOccurred(), "no worker deployment may be rendered without a resolved flavor")

		By("recovering once the reference names an existing flavor")
		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &cur)).To(Succeed())
			cur.Spec.FlavorRef.Name = flavor.GetName()
			g.Expect(k8sClient.Update(ctx, &cur)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &dep)).To(Succeed())
			g.Expect(dep.Spec.Template.Spec.NodeSelector).To(HaveKeyWithValue("scclabs.dev/pool", "bare-metal"))
		}, testTimeout, testInterval).Should(Succeed())
	})
})

var _ = Describe("ClusterInferenceFlavor and native OCIImage (WS-5)", func() {
	It("expands built-in ClusterInferenceFlavor read-only in memory, renders native ImageVolume, and degrades when absent", func() {
		cif := &v1.ClusterInferenceFlavor{
			ObjectMeta: metav1.ObjectMeta{Name: "gpu-amd-efa-2x"},
			Spec: v1.ClusterInferenceFlavorSpec{
				CPU:      "32",
				Memory:   "128Gi",
				ShmRatio: "0.25",
				Accelerator: &v1.AcceleratorSpec{
					ResourceName:      "amd.com/gpu",
					Count:             2,
					ProductLabelKey:   "amd.com/gpu.product-name",
					ProductLabelValue: "MI300X",
				},
				NetworkDevice: &v1.NetworkDeviceSpec{
					ResourceName: "vpc.amazonaws.com/efa",
					Count:        2,
					Mode:         v1.RDMAModeIB,
					EnvOverrides: map[string]string{"FI_PROVIDER": "efa"},
				},
				NodeSelector: map[string]string{"pool": "mi300x"},
				Tolerations: []corev1.Toleration{{
					Key: "amd.com/gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule,
				}},
			},
		}
		Expect(k8sClient.Create(ctx, cif)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, cif) })

		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "oci-cif-svc", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				FlavorRef: &v1.TypedObjectRef{Name: cif.Name},
				ModelSource: v1.ModelSource{
					OCIImage:           "ghcr.io/models/qwen3-8b:fp8",
					OCIImagePullPolicy: corev1.PullIfNotPresent,
				},
				Engine: v1.InferEngineSpec{Image: testEngineImage},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		var dep appsv1.Deployment
		Eventually(func() error {
			return k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &dep)
		}, testTimeout, testInterval).Should(Succeed())

		c := dep.Spec.Template.Spec.Containers[0]
		Expect(c.Resources.Requests.Cpu().String()).To(Equal("32"))
		Expect(c.Resources.Requests.Memory().String()).To(Equal("128Gi"))
		Expect(c.Resources.Requests).To(HaveKeyWithValue(corev1.ResourceName("amd.com/gpu"), resource.MustParse("2")))
		Expect(c.Resources.Requests).To(HaveKeyWithValue(corev1.ResourceName("vpc.amazonaws.com/efa"), resource.MustParse("2")))
		Expect(c.Env).To(ContainElement(corev1.EnvVar{Name: "FI_PROVIDER", Value: "efa"}))
		Expect(dep.Spec.Template.Spec.InitContainers).To(BeEmpty(), "native OCI ImageVolume must not spawn model-fetcher")
		Expect(dep.Spec.Template.Spec.Volumes).To(ContainElement(And(
			HaveField("Name", "model-weights"),
			HaveField("VolumeSource.Image", And(
				Not(BeNil()),
				HaveField("Reference", "ghcr.io/models/qwen3-8b:fp8"),
				HaveField("PullPolicy", corev1.PullIfNotPresent),
			)),
		)))
		Expect(dep.Spec.Template.Labels).To(HaveKeyWithValue(v1.LabelFlavor, cif.Name))
		Expect(dep.Spec.Template.Spec.NodeSelector).To(HaveKeyWithValue("pool", "mi300x"))
		Expect(dep.Spec.Template.Spec.NodeSelector).To(HaveKeyWithValue("amd.com/gpu.product-name", "MI300X"))

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &cur)).To(Succeed())
			g.Expect(cur.Status.Flavor).To(Equal(cif.Name))
			g.Expect(cur.Spec.Topology.ResourcesPerWorker.CPU).To(Equal("8"),
				"stored spec must remain untouched")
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
			curCIF.Spec.CPU = "48"
			g.Expect(k8sClient.Update(ctx, &curCIF)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var updated appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: svc.Name, Namespace: "default"}, &updated)).To(Succeed())
			g.Expect(updated.Spec.Template.Spec.Containers[0].Resources.Requests.Cpu().String()).To(Equal("48"))
		}, testTimeout, testInterval).Should(Succeed())

		By("degrading with FlavorUnavailable when ClusterInferenceFlavor is missing")
		missingSvc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "missing-cif-svc", Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				FlavorRef: &v1.TypedObjectRef{Name: "does-not-exist-cif"},
				Engine:    v1.InferEngineSpec{Image: testEngineImage},
			},
		}
		Expect(k8sClient.Create(ctx, missingSvc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, missingSvc) })

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: missingSvc.Name, Namespace: "default"}, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.DeploymentPhaseDegraded))
			g.Expect(cur.Status.Conditions).To(ContainElement(And(
				HaveField("Type", "FlavorReady"),
				HaveField("Status", metav1.ConditionFalse),
				HaveField("Reason", "FlavorUnavailable"),
			)))
		}, testTimeout, testInterval).Should(Succeed())

		var missingDep appsv1.Deployment
		Expect(k8sClient.Get(ctx, types.NamespacedName{Name: missingSvc.Name, Namespace: "default"}, &missingDep)).
			To(HaveOccurred(), "missing ClusterInferenceFlavor must not render workload")
	})
})
