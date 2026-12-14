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
	"strings"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/adapters/modelhub"
)

// adapterArtifact builds a ModelArtifact fixture. An empty baseDigest omits
// spec.baseModelRef entirely, as an artifact without a declared base would.
func adapterArtifact(name string, rank int64, baseDigest string) *unstructured.Unstructured {
	spec := map[string]any{"loraSpec": map[string]any{"rank": rank}}
	if baseDigest != "" {
		spec["baseModelRef"] = map[string]any{"ociDigest": baseDigest}
	}
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": modelhub.APIGroup + "/" + modelhub.APIVersion,
		"kind":       "ModelArtifact",
		"metadata":   map[string]any{"name": name, "namespace": "team-a"},
		"spec":       spec,
	}}
	obj.SetGroupVersionKind(inferServicGVK("ModelArtifact"))
	return obj
}

// loraBaseService builds a SharedMultiLoRA base whose status reports the
// digest of the model it is running.
func loraBaseService(runningDigest string) *v1.InferenceService {
	return &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "base", Namespace: "team-a"},
		Spec: v1.InferenceServiceSpec{
			PoolMode:  v1.PoolModeSharedMultiLoRA,
			MultiLoRA: &v1.MultiLoRASpec{Enabled: true, MaxLoRARank: 64},
		},
		Status: v1.InferenceServiceStatus{ActiveModelDigest: runningDigest},
	}
}

func loraBinding(adapterName string) *v1.LoRABinding {
	return &v1.LoRABinding{
		ObjectMeta: metav1.ObjectMeta{Name: "b", Namespace: "team-a"},
		Spec: v1.LoRABindingSpec{
			ExposedModelName:     "acme/finance:v1",
			AdapterArtifactRef:   v1.ObjectRef{Name: adapterName},
			TargetBaseServiceRef: v1.ObjectRef{Name: "base"},
		},
	}
}

func bindingValidator(t *testing.T, objs ...client.Object) *LoRABindingValidator {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(modelhubScheme(t)).WithObjects(objs...).Build()
	return &LoRABindingValidator{Reader: c}
}

func TestLoRABindingWebhookRejectsRankAboveBase(t *testing.T) {
	v := bindingValidator(t,
		loraBaseService(""),
		adapterArtifact("adapter", 65, ""),
	)
	_, err := v.ValidateCreate(context.Background(), loraBinding("adapter"))
	if !apierrors.IsInvalid(err) {
		t.Fatalf("want Invalid error, got %v", err)
	}
	if !strings.Contains(err.Error(), "maxLoRARank 64") {
		t.Fatalf("error should name the base limit, got %v", err)
	}
}

func TestLoRABindingWebhookAdmitsRankEqualToBase(t *testing.T) {
	v := bindingValidator(t,
		loraBaseService(""),
		adapterArtifact("adapter", 64, ""),
	)
	if _, err := v.ValidateCreate(context.Background(), loraBinding("adapter")); err != nil {
		t.Fatalf("rank equal to maxLoRARank must be admitted, got %v", err)
	}
}

func TestLoRABindingWebhookRejectsBaseDigestMismatch(t *testing.T) {
	v := bindingValidator(t,
		loraBaseService("sha256:base-a"),
		adapterArtifact("adapter", 16, "sha256:base-b"),
	)
	_, err := v.ValidateCreate(context.Background(), loraBinding("adapter"))
	if !apierrors.IsInvalid(err) {
		t.Fatalf("want Invalid error on digest mismatch, got %v", err)
	}
}

func TestLoRABindingWebhookAdmitsMatchingBaseDigest(t *testing.T) {
	v := bindingValidator(t,
		loraBaseService("sha256:base-a"),
		adapterArtifact("adapter", 16, "sha256:base-a"),
	)
	if _, err := v.ValidateCreate(context.Background(), loraBinding("adapter")); err != nil {
		t.Fatalf("matching base digest must be admitted, got %v", err)
	}
}

// The base digest is only known after the base has been reconciled. Until then
// there is nothing to compare against, so the check is skipped.
func TestLoRABindingWebhookSkipsDigestWhenBaseNotReconciled(t *testing.T) {
	v := bindingValidator(t,
		loraBaseService(""),
		adapterArtifact("adapter", 16, "sha256:base-b"),
	)
	if _, err := v.ValidateCreate(context.Background(), loraBinding("adapter")); err != nil {
		t.Fatalf("digest check must be skipped when base digest is unknown, got %v", err)
	}
}

// An artifact that does not declare its base is not checked against the base digest.
func TestLoRABindingWebhookSkipsDigestWhenAdapterDeclaresNoBase(t *testing.T) {
	v := bindingValidator(t,
		loraBaseService("sha256:base-a"),
		adapterArtifact("adapter", 16, ""),
	)
	if _, err := v.ValidateCreate(context.Background(), loraBinding("adapter")); err != nil {
		t.Fatalf("digest check must be skipped when adapter declares no base, got %v", err)
	}
}

// Mirrors the reconciler: a missing ModelArtifact is not an admission error.
func TestLoRABindingWebhookAdmitsMissingArtifact(t *testing.T) {
	v := bindingValidator(t, loraBaseService("sha256:base-a"))
	if _, err := v.ValidateCreate(context.Background(), loraBinding("absent")); err != nil {
		t.Fatalf("missing ModelArtifact must not be an admission error, got %v", err)
	}
}

// Mirrors the reconciler: a missing or non-SharedMultiLoRA target is reported
// in status by the controller, so admission does not reject it.
func TestLoRABindingWebhookDefersTargetProblemsToController(t *testing.T) {
	missingBase := bindingValidator(t, adapterArtifact("adapter", 128, ""))
	if _, err := missingBase.ValidateCreate(context.Background(), loraBinding("adapter")); err != nil {
		t.Fatalf("missing target must be admitted, got %v", err)
	}

	dedicated := loraBaseService("sha256:base-a")
	dedicated.Spec.PoolMode = v1.PoolModeDedicatedTenant
	dedicated.Spec.MultiLoRA = nil
	v := bindingValidator(t, dedicated, adapterArtifact("adapter", 128, "sha256:base-b"))
	if _, err := v.ValidateCreate(context.Background(), loraBinding("adapter")); err != nil {
		t.Fatalf("non-SharedMultiLoRA target must be admitted, got %v", err)
	}
}

func TestLoRABindingWebhookValidatesUpdatedAdapter(t *testing.T) {
	v := bindingValidator(t,
		loraBaseService(""),
		adapterArtifact("small", 8, ""),
		adapterArtifact("large", 128, ""),
	)
	updated := loraBinding("large")
	_, err := v.ValidateUpdate(context.Background(), loraBinding("small"), updated)
	if !apierrors.IsInvalid(err) {
		t.Fatalf("update to over-rank adapter must be rejected, got %v", err)
	}
}

func TestLoRABindingWebhookIgnoresDelete(t *testing.T) {
	v := bindingValidator(t, loraBaseService(""))
	if _, err := v.ValidateDelete(context.Background(), loraBinding("adapter")); err != nil {
		t.Fatalf("delete must not be validated, got %v", err)
	}
}

// --- envtest: the webhook is served by the manager and called by the API server.

var _ = Describe("LoRABinding ValidatingWebhook", func() {
	createArtifact := func(name string, rank int64, baseDigest string) {
		obj := adapterArtifact(name, rank, baseDigest)
		obj.SetNamespace("default")
		Expect(k8sClient.Create(ctx, obj)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, obj) })
	}

	// Each spec owns its base: sibling Describes delete their fixtures in
	// DeferCleanup, and Ginkgo does not run top-level containers in file order.
	createMultiLoRABase := func(name, modelRef string) *v1.InferenceService {
		base := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: v1.InferenceServiceSpec{
				PoolMode:  v1.PoolModeSharedMultiLoRA,
				Engine:    v1.InferEngineSpec{Image: testEngineImage},
				ModelRef:  v1.ModelRef{Name: modelRef},
				MultiLoRA: &v1.MultiLoRASpec{Enabled: true, MaxActiveLoRAsPerReplica: 8, MaxLoRARank: 64},
			},
		}
		Expect(k8sClient.Create(ctx, base)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, base) })
		return base
	}

	newBinding := func(name, adapter, target string) *v1.LoRABinding {
		return &v1.LoRABinding{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: v1.LoRABindingSpec{
				ExposedModelName:     name + "-model",
				AdapterArtifactRef:   v1.ObjectRef{Name: adapter},
				TargetBaseServiceRef: v1.ObjectRef{Name: target},
			},
		}
	}

	It("rejects a binding whose adapter rank exceeds the base maxLoRARank", func() {
		base := createMultiLoRABase("wh-rank-base", "")
		createArtifact("wh-rank-over", 128, "")
		b := newBinding("wh-rank-over-binding", "wh-rank-over", base.Name)
		err := k8sClient.Create(ctx, b)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "got %v", err)
		Expect(err.Error()).To(ContainSubstring("maxLoRARank 64"))
	})

	It("admits a binding whose adapter rank is within the base maxLoRARank", func() {
		base := createMultiLoRABase("wh-rank-ok-base", "")
		createArtifact("wh-rank-ok", 32, "")
		b := newBinding("wh-rank-ok-binding", "wh-rank-ok", base.Name)
		Expect(k8sClient.Create(ctx, b)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, b) })
	})

	It("admits a binding whose adapter ModelArtifact does not exist", func() {
		base := createMultiLoRABase("wh-no-artifact-base", "")
		b := newBinding("wh-no-artifact-binding", "wh-no-such-adapter", base.Name)
		Expect(k8sClient.Create(ctx, b)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, b) })
	})

	It("rejects an update that points the binding at an over-rank adapter", func() {
		base := createMultiLoRABase("wh-update-base", "")
		createArtifact("wh-update-small", 8, "")
		createArtifact("wh-update-large", 128, "")
		b := newBinding("wh-update-binding", "wh-update-small", base.Name)
		Expect(k8sClient.Create(ctx, b)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, b) })

		// The reconciler writes status concurrently, so re-read on conflict.
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var cur v1.LoRABinding
			if getErr := k8sClient.Get(ctx, types.NamespacedName{Name: b.Name, Namespace: b.Namespace}, &cur); getErr != nil {
				return getErr
			}
			cur.Spec.AdapterArtifactRef = v1.ObjectRef{Name: "wh-update-large"}
			return k8sClient.Update(ctx, &cur)
		})
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "got %v", err)
	})

	It("rejects a binding whose adapter base digest differs from the running base", func() {
		// The base runs the model described by base-model-artifact; the
		// controller records its digest in status.activeModelDigest.
		baseArt := adapterArtifact("wh-base-model", 0, "")
		baseArt.SetNamespace("default")
		baseArt.Object["spec"] = map[string]any{"ociDigest": "sha256:base-a"}
		Expect(k8sClient.Create(ctx, baseArt)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, baseArt) })

		base := createMultiLoRABase("wh-digest-base", "wh-base-model")
		Eventually(func(g Gomega) {
			var cur v1.InferenceService
			g.Expect(k8sClient.Get(ctx, types.NamespacedName{Name: base.Name, Namespace: "default"}, &cur)).To(Succeed())
			g.Expect(cur.Status.ActiveModelDigest).To(Equal("sha256:base-a"))
		}, testTimeout, testInterval).Should(Succeed())

		createArtifact("wh-adapter-other-base", 16, "sha256:base-b")
		b := newBinding("wh-digest-mismatch-binding", "wh-adapter-other-base", base.Name)
		err := k8sClient.Create(ctx, b)
		Expect(apierrors.IsInvalid(err)).To(BeTrue(), "got %v", err)

		createArtifact("wh-adapter-same-base", 16, "sha256:base-a")
		ok := newBinding("wh-digest-match-binding", "wh-adapter-same-base", base.Name)
		Expect(k8sClient.Create(ctx, ok)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, ok) })
	})
})
