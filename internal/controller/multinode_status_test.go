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
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

var leaderWorkerSetGVK = schema.GroupVersionKind{
	Group: "leaderworkerset.x-k8s.io", Version: "v1", Kind: "LeaderWorkerSet",
}

var _ = Describe("MultiNode replica status", func() {
	It("reports desired and ready replicas in Pod units", func() {
		const (
			name = "multi-node-pod-units"
			ns   = "default"
		)
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1.InferenceDeploymentSpec{
				Engine: v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
				Roles: []v1.RoleSpec{{
					Name:         "serving",
					Kind:         v1.RoleKindServing,
					WorkloadMode: v1.RoleWorkloadMultiNode,
					Replicas:     2,
					Parallelism:  &v1.ParallelismSpec{TP: 4, PP: 2},
					Resources: corev1.ResourceList{
						"nvidia.com/gpu": resource.MustParse("8"),
					},
				}},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		By("rendering the LeaderWorkerSet with group count and group size")
		lws := getLeaderWorkerSet(compiler.LeaderWorkerSetName(name), ns)
		groups, found, err := unstructured.NestedInt64(lws.Object, "spec", "replicas")
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeTrue())
		Expect(groups).To(Equal(int64(2)), "spec.replicas stays in group units")
		size, found, err := unstructured.NestedInt64(lws.Object, "spec", "leaderWorkerTemplate", "size")
		Expect(err).NotTo(HaveOccurred())
		Expect(found).To(BeTrue())
		Expect(size).To(Equal(int64(2)))

		By("starting with 2 groups desired and no group ready")
		Eventually(func(g Gomega) {
			cur := getInferenceDeployment(name, ns)
			g.Expect(cur.Status.DesiredReplicas).To(Equal(int32(4)), "2 groups x 2 Pods")
			g.Expect(cur.Status.ReadyReplicas).To(Equal(int32(0)))
			g.Expect(cur.Status.Phase).To(Equal(v1.DeploymentPhaseStarting))
		}, testTimeout, testInterval).Should(Succeed())

		By("reporting one ready group as two ready Pods while still Starting")
		setLeaderWorkerSetReadyGroups(compiler.LeaderWorkerSetName(name), ns, 1)
		Eventually(func(g Gomega) {
			cur := getInferenceDeployment(name, ns)
			g.Expect(cur.Status.ReadyReplicas).To(Equal(int32(2)), "1 ready group x 2 Pods")
			g.Expect(cur.Status.DesiredReplicas).To(Equal(int32(4)))
			g.Expect(cur.Status.Phase).To(Equal(v1.DeploymentPhaseStarting))
		}, testTimeout, testInterval).Should(Succeed())

		By("becoming Ready when every desired Pod is ready")
		setLeaderWorkerSetReadyGroups(compiler.LeaderWorkerSetName(name), ns, 2)
		Eventually(func(g Gomega) {
			cur := getInferenceDeployment(name, ns)
			g.Expect(cur.Status.ReadyReplicas).To(Equal(int32(4)))
			g.Expect(cur.Status.Phase).To(Equal(v1.DeploymentPhaseReady))
			g.Expect(cur.Status.ReadySince).NotTo(BeNil())
		}, testTimeout, testInterval).Should(Succeed())
	})
})

func getInferenceDeployment(name, namespace string) *v1.InferenceDeployment {
	var cur v1.InferenceDeployment
	Expect(k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, &cur)).To(Succeed())
	return &cur
}

func getLeaderWorkerSet(name, namespace string) *unstructured.Unstructured {
	lws := &unstructured.Unstructured{}
	lws.SetGroupVersionKind(leaderWorkerSetGVK)
	Eventually(func() error {
		return k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, lws)
	}, testTimeout, testInterval).Should(Succeed())
	return lws
}

// setLeaderWorkerSetReadyGroups writes status.readyReplicas (in groups) and then
// relies on the controller's LeaderWorkerSet watch to observe it (no manual poke).
func setLeaderWorkerSetReadyGroups(name, namespace string, groups int64) {
	Eventually(func() error {
		lws := &unstructured.Unstructured{}
		lws.SetGroupVersionKind(leaderWorkerSetGVK)
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: name, Namespace: namespace}, lws); err != nil {
			return err
		}
		if err := unstructured.SetNestedField(lws.Object, groups, "status", "readyReplicas"); err != nil {
			return err
		}
		return k8sClient.Status().Update(ctx, lws)
	}, testTimeout, testInterval).Should(Succeed())
}
