package controller

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

func TestSyncCompiledPlanInitializesMissingFingerprintCache(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "cache-init", Namespace: "default", UID: "uid-cache-init", Generation: 1},
		Spec:       v1.InferenceDeploymentSpec{Roles: []v1.RoleSpec{{Name: "serving", Image: "example.invalid/engine:v1"}}},
	}
	cl := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1.InferenceDeployment{}).WithObjects(svc).Build()
	r := &InferenceDeploymentReconciler{
		Client: cl, Scheme: scheme,
		DisableGangIntegration: true, DisableLWSIntegration: true,
		DisableGatewayIntegration: true, DisableKEDAIntegration: true,
	}
	plans := compiler.BuildRolePlans(svc)
	if _, _, _, _, err := r.syncCompiledPlan(context.Background(), svc, &svc.Status, plans, compiler.RevisionHash(svc), false, false, false); err != nil {
		t.Fatalf("syncCompiledPlan returned error: %v", err)
	}
	if r.Fingerprints == nil {
		t.Fatal("syncCompiledPlan did not initialize the fingerprint cache")
	}
}
