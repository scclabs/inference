package controller

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/adapters/modelhub"
)

// Issue #24: while the ModelCache is not Ready the service is in WarmingCache
// and must not render workloads until the cache is ready.
var _ = Describe("Warmup gate (issue #24)", func() {
	const (
		warmNS       = "default"
		warmArtifact = "warmup-artifact"
		warmCache    = "warmup-cache"
		warmSvcName  = "warmup-llm"
	)

	It("renders no workload while a ModelCache is not Ready", func() {
		artifact := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": modelhub.APIGroup + "/" + modelhub.APIVersion,
			"kind":       "ModelArtifact",
			"metadata":   map[string]any{"name": warmArtifact, "namespace": warmNS},
			"spec":       map[string]any{"ociDigest": "sha256:0123456789abcdef"},
		}}
		artifact.SetGroupVersionKind(inferServicGVK("ModelArtifact"))
		Expect(k8sClient.Create(ctx, artifact)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, artifact) })

		cache := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": modelhub.APIGroup + "/" + modelhub.APIVersion,
			"kind":       "ModelCache",
			"metadata":   map[string]any{"name": warmCache, "namespace": warmNS},
			"spec": map[string]any{
				"artifactRef": map[string]any{"name": warmArtifact},
			},
			"status": map[string]any{"phase": "WarmingUp"},
		}}
		cache.SetGroupVersionKind(inferServicGVK("ModelCache"))
		Expect(k8sClient.Create(ctx, cache)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, cache) })

		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: warmSvcName, Namespace: warmNS},
			Spec: v1.InferenceDeploymentSpec{
				ModelSource: v1.ModelSource{ExternalRef: &v1.ExternalModelRef{Name: warmArtifact}},
				Engine:      v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
				Topology: v1.InferTopologySpec{
					Mode:               v1.TopologySingleNode,
					Replicas:           2,
					ResourcesPerWorker: v1.WorkerResources{GPUs: 1},
				},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })

		key := types.NamespacedName{Name: warmSvcName, Namespace: warmNS}

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.DeploymentPhaseWarmingCache))
		}, testTimeout, testInterval).Should(Succeed())

		var cur v1.InferenceDeployment
		Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())

		var dep appsv1.Deployment
		err := k8sClient.Get(ctx, key, &dep)
		By(fmt.Sprintf("OBSERVED Deployment get err=%v", err))
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "workload must not be rendered while WarmingCache")
		Expect(cur.Status.DesiredReplicas).To(Equal(int32(2)))
	})

	It("keeps a running workload reconciled when its ModelCache starts warming again", func() {
		const (
			liveArtifact = "live-artifact"
			liveCache    = "live-cache"
			liveSvcName  = "live-llm"
		)
		artifact := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": modelhub.APIGroup + "/" + modelhub.APIVersion,
			"kind":       "ModelArtifact",
			"metadata":   map[string]any{"name": liveArtifact, "namespace": warmNS},
			"spec":       map[string]any{"ociDigest": "sha256:fedcba9876543210"},
		}}
		artifact.SetGroupVersionKind(inferServicGVK("ModelArtifact"))
		Expect(k8sClient.Create(ctx, artifact)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, artifact) })

		cache := &unstructured.Unstructured{Object: map[string]any{
			"apiVersion": modelhub.APIGroup + "/" + modelhub.APIVersion,
			"kind":       "ModelCache",
			"metadata":   map[string]any{"name": liveCache, "namespace": warmNS},
			"spec": map[string]any{
				"artifactRef": map[string]any{"name": liveArtifact},
			},
			"status": map[string]any{
				"phase":     "Ready",
				"mountSpec": map[string]any{"claimName": "live-pvc"},
			},
		}}
		cache.SetGroupVersionKind(inferServicGVK("ModelCache"))
		Expect(k8sClient.Create(ctx, cache)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, cache) })

		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: liveSvcName, Namespace: warmNS},
			Spec: v1.InferenceDeploymentSpec{
				ModelSource: v1.ModelSource{ExternalRef: &v1.ExternalModelRef{Name: liveArtifact}},
				Engine:      v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage},
				Topology: v1.InferTopologySpec{
					Mode:               v1.TopologySingleNode,
					Replicas:           2,
					ResourcesPerWorker: v1.WorkerResources{GPUs: 1},
				},
			},
		}
		Expect(k8sClient.Create(ctx, svc)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, svc) })
		DeferCleanup(func() {
			_ = k8sClient.Delete(ctx, &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: liveSvcName, Namespace: warmNS}})
		})

		key := types.NamespacedName{Name: liveSvcName, Namespace: warmNS}

		Eventually(func(g Gomega) {
			var dep appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, key, &dep)).To(Succeed())
			dep.Status.Replicas = 2
			dep.Status.ReadyReplicas = 2
			g.Expect(k8sClient.Status().Update(ctx, &dep)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())
		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.DeploymentPhaseReady))
			g.Expect(cur.Status.ReadyReplicas).To(Equal(int32(2)))
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var c unstructured.Unstructured
			c.SetGroupVersionKind(inferServicGVK("ModelCache"))
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Namespace: warmNS, Name: liveCache}, &c)).To(Succeed())
			g.Expect(unstructured.SetNestedField(c.Object, "WarmingUp", "status", "phase")).To(Succeed())
			g.Expect(k8sClient.Update(ctx, &c)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())
			cur.Spec.Topology.Replicas = 3
			g.Expect(k8sClient.Update(ctx, &cur)).To(Succeed())
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var cur v1.InferenceDeployment
			g.Expect(k8sClient.Get(ctx, key, &cur)).To(Succeed())
			g.Expect(cur.Status.Phase).To(Equal(v1.DeploymentPhaseWarmingCache))
			g.Expect(cur.Status.DesiredReplicas).To(Equal(int32(3)))
			g.Expect(cur.Status.ReadyReplicas).To(Equal(int32(2)))
		}, testTimeout, testInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			var dep appsv1.Deployment
			g.Expect(k8sClient.Get(ctx, key, &dep)).To(Succeed())
			g.Expect(dep.Status.ReadyReplicas).To(Equal(int32(2)))
			g.Expect(dep.Spec.Replicas).NotTo(BeNil())
			g.Expect(*dep.Spec.Replicas).To(Equal(int32(3)))
		}, testTimeout, testInterval).Should(Succeed())
	})
})
