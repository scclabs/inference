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
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/metrics"
	"github.com/scclabs/inference/pkg/compiler"
)

func TestLWSGroupWideHardwareFaultIsolation(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)

	healthyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-healthy"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	faultyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-bad-gpu"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				{Type: "GPUProblem", Status: corev1.ConditionTrue, Reason: "XID79"},
			},
		},
	}

	// Group 0: Leader on healthy node, headless Worker on faulty node!
	leaderG0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ds-decode-lws-0",
			Namespace: "ai",
			UID:       "uid-leader-0",
			Labels: map[string]string{
				v1.LabelDeployment: "ds",
				v1.LabelRole:       "decode",
				v1.LabelLWSNode:    v1.LabelLWSNodeLeader,
				v1.LabelServing:    v1.LabelServingValue,
				lwsNameLabel:       "ds-decode-lws",
				lwsGroupIndexLabel: "0",
			},
		},
		Spec:   corev1.PodSpec{NodeName: "node-healthy"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	workerG0 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ds-decode-lws-0-1",
			Namespace: "ai",
			UID:       "uid-worker-0-1",
			Labels: map[string]string{
				v1.LabelDeployment: "ds",
				v1.LabelRole:       "decode",
				v1.LabelLWSNode:    v1.LabelLWSNodeWorker,
				lwsNameLabel:       "ds-decode-lws",
				lwsGroupIndexLabel: "0",
			},
		},
		Spec:   corev1.PodSpec{NodeName: "node-bad-gpu"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	// Group 1 Leader on healthy node must NOT be touched!
	leaderG1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "ds-decode-lws-1",
			Namespace: "ai",
			UID:       "uid-leader-1",
			Labels: map[string]string{
				v1.LabelDeployment: "ds",
				v1.LabelRole:       "decode",
				v1.LabelLWSNode:    v1.LabelLWSNodeLeader,
				v1.LabelServing:    v1.LabelServingValue,
				lwsNameLabel:       "ds-decode-lws",
				lwsGroupIndexLabel: "1",
			},
		},
		Spec:   corev1.PodSpec{NodeName: "node-healthy"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "ds", Namespace: "ai"},
		Spec: v1.InferenceDeploymentSpec{
			Availability: &v1.AvailabilitySpec{
				HardwareFaultHealing: &v1.HardwareFaultHealingSpec{
					AutoEvict: true,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(healthyNode, faultyNode, leaderG0, workerG0, leaderG1, svc).
		Build()

	rec := events.NewFakeRecorder(16)
	reconciler := &InferenceDeploymentReconciler{
		Client:   cl,
		Scheme:   s,
		Recorder: rec,
	}

	pods := []corev1.Pod{*leaderG0, *workerG0, *leaderG1}
	isolated, summary, err := reconciler.reconcileHardwareFaultHealing(context.Background(), svc, pods)
	if err != nil {
		t.Fatalf("reconcileHardwareFaultHealing failed: %v", err)
	}
	if isolated != 2 || summary == "" {
		t.Fatalf("isolated = %d, summary = %q; want 2 (faulty worker + group-0 leader)", isolated, summary)
	}

	var gotLeader0 corev1.Pod
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ai", Name: "ds-decode-lws-0"}, &gotLeader0); err != nil {
		t.Fatalf("get group-0 leader: %v", err)
	}
	if gotLeader0.Labels[v1.LabelServing] != "" || gotLeader0.Labels[v1.LabelIsolate] != "true" {
		t.Fatalf("expected group-0 leader to have serving stripped and isolated=true, got labels: %v", gotLeader0.Labels)
	}

	var gotLeader1 corev1.Pod
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ai", Name: "ds-decode-lws-1"}, &gotLeader1); err != nil {
		t.Fatalf("get group-1 leader: %v", err)
	}
	if gotLeader1.Labels[v1.LabelServing] != v1.LabelServingValue {
		t.Fatalf("expected healthy group-1 leader to keep serving=true, got labels: %v", gotLeader1.Labels)
	}
}

func TestDiagnoseServicePodsCategories(t *testing.T) {
	pods := []corev1.Pod{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:   "p-oom",
				Labels: map[string]string{v1.LabelRole: "serving"},
			},
			Spec: corev1.PodSpec{NodeName: "n1"},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name: "engine",
					State: corev1.ContainerState{
						Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"},
					},
					LastTerminationState: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"},
					},
				}},
			},
		},
	}
	got := DiagnoseServicePods(pods)
	if got.FailureCategory != DiagnosisCategoryOOMKilled {
		t.Fatalf("FailureCategory = %q, want OOMKilled", got.FailureCategory)
	}
	if got.WorkerSummary == nil || got.WorkerSummary.Total != 1 {
		t.Fatalf("unexpected WorkerSummary: %+v", got.WorkerSummary)
	}
}

func TestFingerprintCacheDriftLifecycle(t *testing.T) {
	fc := NewFingerprintCacheWithCapacity(4)
	uid := types.UID("u-1")
	fp := computeDeploymentFingerprint(deploymentFingerprintInput{
		Generation: 1,
		EPPEnabled: true,
	})
	fc.Set(uid, fp)
	if !fc.Matches(uid, fp) {
		t.Fatal("expected fingerprint hit")
	}
	fc.MarkDrift(uid)
	if fc.Matches(uid, fp) {
		t.Fatal("expected MarkDrift to invalidate cached fingerprint")
	}
	if !fc.ConsumeDrift(uid) {
		t.Fatal("expected ConsumeDrift to return true once")
	}
	if fc.ConsumeDrift(uid) {
		t.Fatal("expected ConsumeDrift to clear drift marker")
	}
}

func TestReconcileDefersFingerprintCommitOnStatusPatchErrorAndPreservesAbsentPool(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "fp-retry",
			Namespace:  "default",
			UID:        "uid-fp-retry",
			Generation: 1,
		},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: "vllm/vllm-openai:v0.9.2",
			}},
		},
	}

	failStatusOnce := true
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.InferenceDeployment{}).
		WithObjects(svc).
		WithInterceptorFuncs(interceptor.Funcs{
			Apply: func(
				ctx context.Context,
				c client.WithWatch,
				obj runtime.ApplyConfiguration,
				opts ...client.ApplyOption,
			) error {
				if u, ok := obj.(interface{ GetKind() string }); ok && u.GetKind() == compiler.InferencePoolGVK.Kind {
					return &meta.NoKindMatchError{
						GroupKind:        compiler.InferencePoolGVK.GroupKind(),
						SearchedVersions: []string{compiler.InferencePoolGVK.Version},
					}
				}
				return c.Apply(ctx, obj, opts...)
			},
			SubResourcePatch: func(
				ctx context.Context,
				c client.Client,
				subResourceName string,
				obj client.Object,
				patch client.Patch,
				opts ...client.SubResourcePatchOption,
			) error {
				if subResourceName == "status" && failStatusOnce {
					failStatusOnce = false
					return fmt.Errorf("injected transient status patch error")
				}
				return c.SubResource(subResourceName).Patch(ctx, obj, patch, opts...)
			},
		}).
		Build()

	fc := NewFingerprintCache()
	fc.MarkDrift(svc.UID)
	r := &InferenceDeploymentReconciler{
		Client:            cl,
		Scheme:            s,
		Recorder:          events.NewFakeRecorder(16),
		DefaultEPPEnabled: true,
		Fingerprints:      fc,
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "fp-retry"}}
	if _, err := r.Reconcile(context.Background(), req); err == nil {
		t.Fatal("expected first Reconcile to fail on injected status patch error")
	}
	if fc.Len() != 0 {
		t.Fatalf("FingerprintCache must not commit before status patch succeeds, len=%d", fc.Len())
	}

	// Second Reconcile succeeds and MUST NOT lose Endpoints or InferencePoolCRDAbsent state.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("second Reconcile failed: %v", err)
	}
	var got v1.InferenceDeployment
	if err := cl.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatalf("get InferenceDeployment: %v", err)
	}
	if len(got.Status.Endpoints) == 0 {
		t.Fatal("expected Status.Endpoints to be populated after retry")
	}
	if got.Status.InferencePoolName != "" {
		t.Fatalf("expected InferencePoolName empty when CRD absent, got %q", got.Status.InferencePoolName)
	}

	// Third Reconcile hits FingerprintCache and MUST keep InferencePoolName empty when CRD absent.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("third Reconcile (fingerprintHit) failed: %v", err)
	}
	if err := cl.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatalf("get InferenceDeployment after hit: %v", err)
	}
	if got.Status.InferencePoolName != "" {
		t.Fatalf("fingerprintHit overwrote InferencePoolName=%q despite InferencePoolCRDAbsent", got.Status.InferencePoolName)
	}
}

func TestHardwareFaultIsolationTransitionsReadyDeploymentToDegradedAndCountsCumulative(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)

	fa := false
	tr := true
	healthyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-ok"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	faultyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-xid"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				{Type: "GPUProblem", Status: corev1.ConditionTrue, Reason: "XID79"},
			},
		},
	}

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "single-iso",
			Namespace:  "default",
			UID:        "uid-single-iso",
			Generation: 1,
		},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: "vllm/vllm-openai:v0.9.2",
			}},
			EPP: &v1.EPPSpec{Enabled: &fa},
			Availability: &v1.AvailabilitySpec{
				HardwareFaultHealing: &v1.HardwareFaultHealingSpec{
					AutoIsolate: &tr,
					AutoEvict:   false,
				},
			},
		},
	}

	// Pod-1 on healthyNode was already isolated earlier; Pod-2 on faultyNode is Ready and about to be isolated.
	pod1 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "single-iso-prev",
			Namespace: "default",
			UID:       "uid-p1",
			Labels: map[string]string{
				v1.LabelDeployment: "single-iso",
				v1.LabelRole:       "serving",
				v1.LabelIsolate:    "true",
			},
		},
		Spec:   corev1.PodSpec{NodeName: "node-ok"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	pod2 := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "single-iso-cur",
			Namespace: "default",
			UID:       "uid-p2",
			Labels: map[string]string{
				v1.LabelDeployment: "single-iso",
				v1.LabelRole:       "serving",
				v1.LabelServing:    v1.LabelServingValue,
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-xid"},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.InferenceDeployment{}, &appsv1.Deployment{}).
		WithObjects(healthyNode, faultyNode, svc, pod1, pod2).
		Build()

	r := &InferenceDeploymentReconciler{
		Client:            cl,
		Scheme:            s,
		Recorder:          events.NewFakeRecorder(16),
		DefaultEPPEnabled: false,
		Fingerprints:      NewFingerprintCache(),
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "single-iso"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("first Reconcile: %v", err)
	}

	// Mark Deployment status ReadyReplicas=1 (container probe still passing while pod is isolated from Service).
	var dep appsv1.Deployment
	if err := cl.Get(context.Background(), req.NamespacedName, &dep); err != nil {
		t.Fatalf("get Deployment: %v", err)
	}
	dep.Status.ObservedGeneration = dep.Generation
	dep.Status.Replicas, dep.Status.ReadyReplicas, dep.Status.UpdatedReplicas = 1, 1, 1
	if err := cl.Status().Update(context.Background(), &dep); err != nil {
		t.Fatalf("update Deployment status: %v", err)
	}

	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	var got v1.InferenceDeployment
	if err := cl.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatalf("get InferenceDeployment: %v", err)
	}
	if got.Status.IsolatedPods != 2 {
		t.Fatalf("IsolatedPods = %d, want cumulative 2", got.Status.IsolatedPods)
	}
	if got.Status.Phase != v1.DeploymentPhaseDegraded {
		t.Fatalf("Phase = %q, want Degraded when ready pod is hardware-isolated", got.Status.Phase)
	}
	readyCond := meta.FindStatusCondition(got.Status.Conditions, condReady)
	if readyCond == nil || readyCond.Reason != v1.ReasonHardwareFaultIsolated {
		t.Fatalf("Ready condition = %+v, want Reason=%s", readyCond, v1.ReasonHardwareFaultIsolated)
	}
}

func TestLWSRollingOutDetectionAndSidecarOOMDiagnosis(t *testing.T) {
	// 1. replicas=1 surge rollout (total=2, updated=1, ready=1) -> rollingOut=true.
	if !isLWSRollingOut(2, 2, true, 1, 1, 1, 2, true) {
		t.Error("expected replicas=1 LWS surge rollout (total=2, updated=1) to report rollingOut=true")
	}
	// 2. replicas=2 first group updating (ready=2, updated=0, hasUpdated=true) -> rollingOut=true.
	if !isLWSRollingOut(2, 2, true, 2, 2, 0, 2, true) {
		t.Error("expected replicas=2 LWS with explicit updated=0 < ready=2 to report rollingOut=true")
	}
	// 3. Steady-state ready without updatedReplicas populated in synthetic envtest -> rollingOut=false.
	if isLWSRollingOut(1, 0, false, 2, 2, 0, 0, false) {
		t.Error("expected synthetic LWS with unset updatedReplicas to report rollingOut=false")
	}

	// 4. Native sidecar (in InitContainerStatuses) OOMKilled in CrashLoopBackOff -> DiagnosisCategoryOOMKilled.
	pods := []corev1.Pod{{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "p-sidecar-oom",
			Labels: map[string]string{v1.LabelRole: "decode"},
		},
		Spec: corev1.PodSpec{NodeName: "n1"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			InitContainerStatuses: []corev1.ContainerStatus{{
				Name:  "routing-proxy",
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
				LastTerminationState: corev1.ContainerState{
					Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled"},
				},
			}},
		},
	}}
	diag := DiagnoseServicePods(pods)
	if diag.FailureCategory != DiagnosisCategoryOOMKilled {
		t.Fatalf("sidecar CrashLoopBackOff after OOM: FailureCategory = %q, want OOMKilled", diag.FailureCategory)
	}
}

func TestDedicatedEPPRBACForbiddenFallsBackToDirectServiceAndPrunesPartialRBAC(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)

	tr := true
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "epp-forbid",
			Namespace:  "restricted-ns",
			UID:        "uid-epp-forbid",
			Generation: 1,
		},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: "vllm/vllm-openai:v0.9.2",
			}},
			EPP:    &v1.EPPSpec{Enabled: &tr},
			Expose: &v1.ExposeSpec{ModelNames: []string{"epp-forbid"}},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.InferenceDeployment{}).
		WithObjects(svc).
		WithInterceptorFuncs(interceptor.Funcs{
			Apply: func(
				ctx context.Context,
				c client.WithWatch,
				obj runtime.ApplyConfiguration,
				opts ...client.ApplyOption,
			) error {
				if u, ok := obj.(interface{ GetKind() string }); ok && u.GetKind() == "RoleBinding" {
					return apierrors.NewForbidden(
						schema.GroupResource{Group: rbacv1.GroupName, Resource: "rolebindings"},
						"epp-forbid-epp",
						fmt.Errorf("denied by cluster admission policy"),
					)
				}
				return c.Apply(ctx, obj, opts...)
			},
		}).
		Build()

	r := &InferenceDeploymentReconciler{
		Client:             cl,
		Scheme:             s,
		Recorder:           events.NewFakeRecorder(16),
		DefaultEPPEnabled:  false,
		DefaultGatewayName: "shared",
		Fingerprints:       NewFingerprintCache(),
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "restricted-ns", Name: "epp-forbid"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("expected graceful fallback on RoleBinding 403 Forbidden, got error: %v", err)
	}

	// Partial ServiceAccount and Role created before RoleBinding Forbidden must be cleaned up.
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "restricted-ns", Name: "epp-forbid-epp"}, &corev1.ServiceAccount{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected partial EPP ServiceAccount to be pruned, err=%v", err)
	}
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "restricted-ns", Name: "epp-forbid-epp"}, &rbacv1.Role{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected partial EPP Role to be pruned, err=%v", err)
	}

	var got v1.InferenceDeployment
	if err := cl.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatalf("get InferenceDeployment: %v", err)
	}
	if got.Status.ObservedGeneration != 1 {
		t.Fatalf("ObservedGeneration = %d, want 1", got.Status.ObservedGeneration)
	}
	if got.Status.InferencePoolName != "" || got.Status.EPPServiceEndpoint != "" {
		t.Fatalf("expected empty InferencePoolName and EPPServiceEndpoint, got pool=%q epp=%q",
			got.Status.InferencePoolName, got.Status.EPPServiceEndpoint)
	}
	poolCond := meta.FindStatusCondition(got.Status.Conditions, "InferencePoolReady")
	if poolCond == nil || poolCond.Status != metav1.ConditionFalse || poolCond.Reason != v1.ReasonEPPRBACForbidden {
		t.Fatalf("expected InferencePoolReady=False/EPPRBACForbidden, got %+v", poolCond)
	}

	// Subsequent fingerprintHit reconcile must keep InferencePoolName and EPPServiceEndpoint cleared.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("second Reconcile failed: %v", err)
	}
	if err := cl.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatalf("get InferenceDeployment after hit: %v", err)
	}
	if got.Status.InferencePoolName != "" || got.Status.EPPServiceEndpoint != "" {
		t.Fatalf("fingerprintHit restored stale EPP endpoints: pool=%q epp=%q",
			got.Status.InferencePoolName, got.Status.EPPServiceEndpoint)
	}
}

func TestInferencePoolCRDAbsentFallsBackHTTPRouteToServiceAndPrunesEPP(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)
	s.AddKnownTypeWithName(compiler.HTTPRouteGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(
		schema.GroupVersionKind{Group: compiler.HTTPRouteGVK.Group, Version: compiler.HTTPRouteGVK.Version, Kind: "HTTPRouteList"},
		&unstructured.UnstructuredList{},
	)

	tr := true
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "pool-absent-expose",
			Namespace:  "ns-absent",
			UID:        "uid-pool-absent",
			Generation: 1,
		},
		Spec: v1.InferenceDeploymentSpec{
			Roles:  []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}},
			EPP:    &v1.EPPSpec{Enabled: &tr},
			Expose: &v1.ExposeSpec{ModelNames: []string{"demo"}},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.InferenceDeployment{}).
		WithObjects(svc).
		WithInterceptorFuncs(interceptor.Funcs{
			Apply: func(
				ctx context.Context,
				c client.WithWatch,
				obj runtime.ApplyConfiguration,
				opts ...client.ApplyOption,
			) error {
				if u, ok := obj.(interface{ GetKind() string }); ok && u.GetKind() == compiler.InferencePoolGVK.Kind {
					return &meta.NoKindMatchError{
						GroupKind:        compiler.InferencePoolGVK.GroupKind(),
						SearchedVersions: []string{compiler.InferencePoolGVK.Version},
					}
				}
				return c.Apply(ctx, obj, opts...)
			},
		}).
		Build()

	r := &InferenceDeploymentReconciler{
		Client:             cl,
		Scheme:             s,
		Recorder:           events.NewFakeRecorder(16),
		DefaultEPPEnabled:  true,
		DefaultGatewayName: "shared",
		Fingerprints:       NewFingerprintCache(),
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns-absent", Name: "pool-absent-expose"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}

	// EPP Deployment must be pruned rather than crash-looping against a missing InferencePool CRD.
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ns-absent", Name: compiler.EPPName(svc.Name)}, &appsv1.Deployment{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected EPP Deployment to be pruned when InferencePool CRD is absent, err=%v", err)
	}

	// HTTPRoute must fall back to the main ClusterIP Service (no InferencePool kind).
	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(compiler.HTTPRouteGVK)
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ns-absent", Name: "ideploy-route-pool-absent-expose"}, hr); err != nil {
		t.Fatalf("get fallback HTTPRoute: %v", err)
	}
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	if len(rules) == 0 {
		t.Fatalf("expected HTTPRoute rules")
	}
	backends, _, _ := unstructured.NestedSlice(rules[0].(map[string]any), "backendRefs")
	if len(backends) != 1 {
		t.Fatalf("expected 1 backendRef, got %+v", backends)
	}
	b0 := backends[0].(map[string]any)
	if b0["name"] != "pool-absent-expose" || b0["kind"] != nil {
		t.Fatalf("expected Service backendRef fallback, got %+v", b0)
	}

	var got v1.InferenceDeployment
	if err := cl.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatalf("get InferenceDeployment: %v", err)
	}
	if got.Status.InferencePoolName != "" || got.Status.EPPServiceEndpoint != "" {
		t.Fatalf("expected empty pool & EPP endpoints, got pool=%q epp=%q",
			got.Status.InferencePoolName, got.Status.EPPServiceEndpoint)
	}
	poolCond := meta.FindStatusCondition(got.Status.Conditions, condInferencePoolReady)
	if poolCond == nil || poolCond.Reason != "InferencePoolCRDAbsent" {
		t.Fatalf("expected InferencePoolCRDAbsent condition, got %+v", poolCond)
	}

	// Second reconcile (fingerprintHit) must keep EPPServiceEndpoint cleared too.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("second Reconcile failed: %v", err)
	}
	if err := cl.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatalf("get InferenceDeployment after hit: %v", err)
	}
	if got.Status.InferencePoolName != "" || got.Status.EPPServiceEndpoint != "" {
		t.Fatalf("fingerprintHit restored stale endpoints: pool=%q epp=%q",
			got.Status.InferencePoolName, got.Status.EPPServiceEndpoint)
	}
}

func TestHardwareFaultNoDoubleCountAndTerminatingPodIgnored(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)

	faultyNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-bad"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{
				{Type: corev1.NodeReady, Status: corev1.ConditionTrue},
				{Type: "GPUProblem", Status: corev1.ConditionTrue, Reason: "XID79"},
			},
		},
	}

	// Worker appears BEFORE Leader in slice, and BOTH are on faultyNode.
	worker := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "lws-0-1",
			Namespace: "ai",
			UID:       "uid-w",
			Labels: map[string]string{
				v1.LabelDeployment: "ds",
				v1.LabelRole:       "decode",
				v1.LabelLWSNode:    v1.LabelLWSNodeWorker,
				lwsNameLabel:       "ds-lws",
				lwsGroupIndexLabel: "0",
			},
		},
		Spec:   corev1.PodSpec{NodeName: "node-bad"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	leader := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "lws-0",
			Namespace: "ai",
			UID:       "uid-l",
			Labels: map[string]string{
				v1.LabelDeployment: "ds",
				v1.LabelRole:       "decode",
				v1.LabelLWSNode:    v1.LabelLWSNodeLeader,
				v1.LabelServing:    v1.LabelServingValue,
				lwsNameLabel:       "ds-lws",
				lwsGroupIndexLabel: "0",
			},
		},
		Spec:   corev1.PodSpec{NodeName: "node-bad"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	now := metav1.NewTime(time.Now())
	terminatingIsolated := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "old-evicted",
			Namespace:         "ai",
			UID:               "uid-old",
			DeletionTimestamp: &now,
			Finalizers:        []string{"test/hold"},
			Labels: map[string]string{
				v1.LabelDeployment: "ds",
				v1.LabelRole:       "decode",
				v1.LabelIsolate:    "true",
			},
		},
		Spec:   corev1.PodSpec{NodeName: "node-bad"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "ds", Namespace: "ai"},
		Spec: v1.InferenceDeploymentSpec{
			Availability: &v1.AvailabilitySpec{
				HardwareFaultHealing: &v1.HardwareFaultHealingSpec{},
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(faultyNode, worker, leader, terminatingIsolated, svc).Build()
	r := &InferenceDeploymentReconciler{Client: cl, Scheme: s, Recorder: events.NewFakeRecorder(16)}

	pods := []corev1.Pod{*worker, *leader, *terminatingIsolated}
	isolated, _, err := r.reconcileHardwareFaultHealing(context.Background(), svc, pods)
	if err != nil {
		t.Fatalf("reconcileHardwareFaultHealing: %v", err)
	}
	if isolated != 2 {
		t.Fatalf("isolated = %d, want exactly 2 (no double count, terminating ignored)", isolated)
	}
	diag := DiagnoseServicePods(pods)
	if diag.IsolatedPods != 2 {
		t.Fatalf("DiagnoseServicePods.IsolatedPods = %d, want 2 (terminating pod excluded)", diag.IsolatedPods)
	}
}

func TestAutoscaledReplicaPatchTargetEdgeCases(t *testing.T) {
	zero := int64(0)
	// Scale-to-zero preserved when SSA drops field ownership and K8s defaults replicas to 1.
	if target, ok := autoscaledReplicaPatchTarget(1, true, &zero, compiler.RolePlan{MinReplicas: 0, DesiredReplicas: 0}, false); !ok || target != 0 {
		t.Fatalf("scale-to-zero restore = (%d, %v), want (0, true)", target, ok)
	}
	// Resuming suspended deployment with minReplicas=3 when SSA defaults replicas to 1 must patch up to 3.
	if target, ok := autoscaledReplicaPatchTarget(1, true, &zero, compiler.RolePlan{MinReplicas: 3, DesiredReplicas: 3}, false); !ok || target != 3 {
		t.Fatalf("resume below minReplicas = (%d, %v), want (3, true)", target, ok)
	}
}

func TestStatusHelpersOptimisticLockFloatQtyDeterministicGPUAndTrimRunning(t *testing.T) {
	// 1. extractLWSResourcesAndGPUType handles float64 quantities.
	lws := &unstructured.Unstructured{
		Object: map[string]any{
			"spec": map[string]any{
				"leaderWorkerTemplate": map[string]any{
					"leaderTemplate": map[string]any{
						"spec": map[string]any{
							"containers": []any{
								map[string]any{
									"name": "engine",
									"resources": map[string]any{
										"limits": map[string]any{
											"cpu":            float64(1.5),
											"nvidia.com/gpu": int64(4),
										},
									},
								},
							},
						},
					},
				},
			},
		},
	}
	res, _ := extractLWSResourcesAndGPUType(lws)
	if gotCPU := res[corev1.ResourceCPU]; !gotCPU.Equal(resource.MustParse("1500m")) {
		t.Fatalf("float64 cpu = %s, want 1500m", gotCPU.String())
	}

	// 2. extractGPUTypeFromNodeSelector is deterministic across multiple custom suffix keys.
	sel := map[string]string{
		"z.example.io/gpu-model": "Z-GPU",
		"a.example.io/gpu-model": "A-GPU",
	}
	for range 20 {
		if got := extractGPUTypeFromNodeSelector(sel); got != "A-GPU" {
			t.Fatalf("extractGPUTypeFromNodeSelector = %q, want deterministic A-GPU", got)
		}
	}

	// 3. trimContainerStatuses keeps Running && !Ready init/sidecar containers for StartingStep.
	trimmed := trimContainerStatuses([]corev1.ContainerStatus{
		{Name: "sidecar-starting", Ready: false, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
		{Name: "sidecar-ready", Ready: true, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}},
	})
	if len(trimmed) != 1 || trimmed[0].Name != "sidecar-starting" {
		t.Fatalf("trimContainerStatuses = %+v, want only sidecar-starting", trimmed)
	}

	// 4. Status patch NotFound cleans up metrics & FingerprintCache rather than leaking them.
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)
	fa := false
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "deleted-mid-reconcile", Namespace: "ns-leak-check", UID: "uid-del", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}},
			EPP:   &v1.EPPSpec{Enabled: &fa},
		},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.InferenceDeployment{}).
		WithObjects(svc).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(
				context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption,
			) error {
				return apierrors.NewNotFound(schema.GroupResource{Group: v1.GroupVersion.Group, Resource: "inferencedeployments"}, svc.Name)
			},
		}).
		Build()
	fc := NewFingerprintCache()
	r := &InferenceDeploymentReconciler{Client: cl, Scheme: s, Fingerprints: fc}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns-leak-check", Name: svc.Name}}); err != nil {
		t.Fatalf("Reconcile on mid-flight NotFound: %v", err)
	}
	if fc.Len() != 0 {
		t.Fatalf("FingerprintCache leaked deleted UID, len=%d", fc.Len())
	}
	if got := testutil.ToFloat64(metrics.DeploymentsByPhase.WithLabelValues("ns-leak-check", string(v1.DeploymentPhaseStarting))); got != 0 {
		t.Fatalf("DeploymentsByPhase leaked deleted deployment: %v", got)
	}

	// 5. observeDeploymentRoleReadiness propagates non-NotFound errors instead of swallowing them.
	errCl := fake.NewClientBuilder().
		WithScheme(s).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
				return fmt.Errorf("apiserver timeout")
			},
		}).
		Build()
	rErr := &InferenceDeploymentReconciler{Client: errCl, Scheme: s}
	out := workloadReadiness{}
	if err := rErr.observeDeploymentRoleReadiness(context.Background(), "default", compiler.RolePlan{WorkloadName: "d1"}, false, &out); err == nil {
		t.Fatal("expected observeDeploymentRoleReadiness to propagate non-NotFound Get error")
	}

	// 6. applyOwnedTyped / applyOwnedLWS must not skip SSA when static replicas drifted offline.
	wantRep3 := int32(3)
	gotRep99 := int32(99)
	if typedReplicasMatch(
		&appsv1.Deployment{Spec: appsv1.DeploymentSpec{Replicas: &gotRep99}},
		&appsv1.Deployment{Spec: appsv1.DeploymentSpec{Replicas: &wantRep3}},
	) {
		t.Fatal("typedReplicasMatch must return false when Deployment replicas drifted offline")
	}
	if lwsReplicasMatch(
		&unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"replicas": int64(99)}}},
		&compiler.LeaderWorkerSet{Spec: compiler.LeaderWorkerSetSpec{Replicas: &wantRep3}},
	) {
		t.Fatal("lwsReplicasMatch must return false when LWS replicas drifted offline")
	}

	// 7. Reconcile treats 409 Conflict on status patch as a graceful requeue without error spam or premature fingerprint commit.
	conflictSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "conflict-requeue", Namespace: "ns-conflict", UID: "uid-conf", Generation: 1, ResourceVersion: "10"},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}},
			EPP:   &v1.EPPSpec{Enabled: &fa},
		},
	}
	conflictCl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.InferenceDeployment{}).
		WithObjects(conflictSvc).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourcePatch: func(
				context.Context, client.Client, string, client.Object, client.Patch, ...client.SubResourcePatchOption,
			) error {
				return apierrors.NewConflict(
					schema.GroupResource{Group: v1.GroupVersion.Group, Resource: "inferencedeployments"},
					conflictSvc.Name,
					fmt.Errorf("stale resourceVersion"),
				)
			},
		}).
		Build()
	conflictFC := NewFingerprintCache()
	rConf := &InferenceDeploymentReconciler{Client: conflictCl, Scheme: s, Fingerprints: conflictFC}
	confRes, err := rConf.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ns-conflict", Name: conflictSvc.Name}})
	if err != nil {
		t.Fatalf("expected nil error on status 409 Conflict requeue, got: %v", err)
	}
	if confRes.RequeueAfter <= 0 {
		t.Fatalf("expected positive RequeueAfter on status 409 Conflict, got %+v", confRes)
	}
	if conflictFC.Len() != 0 {
		t.Fatalf("expected FingerprintCache rolled back on status 409 Conflict, len=%d", conflictFC.Len())
	}
}

func TestFingerprintSensitiveToRenderOptionsAndOptionalGAIECRDs(t *testing.T) {
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "fp-opts", Namespace: "default", Generation: 1},
		Spec:       v1.InferenceDeploymentSpec{Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}}},
	}

	base := func() *InferenceDeploymentReconciler {
		return &InferenceDeploymentReconciler{
			DefaultWorkerCPU:    "8",
			DefaultWorkerMemory: "32Gi",
			DefaultShmSize:      "8Gi",
		}
	}
	baseFP := base().buildDeploymentFingerprint(svc, false, false, "")

	mutations := []struct {
		name   string
		mutate func(*InferenceDeploymentReconciler)
	}{
		{"UseExecPreStop", func(r *InferenceDeploymentReconciler) { r.UseExecPreStop = true }},
		{"OmitDefaultResources", func(r *InferenceDeploymentReconciler) { r.OmitDefaultResources = true }},
		{"DefaultWorkerCPU", func(r *InferenceDeploymentReconciler) { r.DefaultWorkerCPU = "16" }},
		{"DefaultWorkerMemory", func(r *InferenceDeploymentReconciler) { r.DefaultWorkerMemory = "64Gi" }},
		{"DefaultShmSize", func(r *InferenceDeploymentReconciler) { r.DefaultShmSize = "16Gi" }},
		{"RequireNonRoot", func(r *InferenceDeploymentReconciler) { r.SecurityPolicy.RequireNonRoot = true }},
	}
	for _, tc := range mutations {
		t.Run(tc.name, func(t *testing.T) {
			r := base()
			tc.mutate(r)
			if got := r.buildDeploymentFingerprint(svc, false, false, ""); got == baseFP {
				t.Fatalf("changing %s did not change deployment fingerprint (%s)", tc.name, got.Hex())
			}
		})
	}

	// Verify InferenceObjective and InferenceModelRewrite CRDs set distinct mask bits.
	mapperWithObj := meta.NewDefaultRESTMapper([]schema.GroupVersion{compiler.InferenceObjectiveGVK.GroupVersion()})
	mapperWithObj.Add(compiler.InferenceObjectiveGVK, meta.RESTScopeNamespace)
	rObj := base()
	rObj.RESTMapper = mapperWithObj

	mapperWithRewrite := meta.NewDefaultRESTMapper([]schema.GroupVersion{compiler.InferenceModelRewriteGVK.GroupVersion()})
	mapperWithRewrite.Add(compiler.InferenceModelRewriteGVK, meta.RESTScopeNamespace)
	rRewrite := base()
	rRewrite.RESTMapper = mapperWithRewrite

	if rObj.installedOptionalCRDMask() == 0 || rRewrite.installedOptionalCRDMask() == 0 ||
		rObj.installedOptionalCRDMask() == rRewrite.installedOptionalCRDMask() {
		t.Fatalf("expected distinct non-zero CRD mask bits for InferenceObjective (%d) and InferenceModelRewrite (%d)",
			rObj.installedOptionalCRDMask(), rRewrite.installedOptionalCRDMask())
	}
}

func TestApplyPlanEPPObjectsUsesDirectAPIReaderForRBACAndServiceAccount(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)

	tr := true
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "epp-direct-read", Namespace: "default", UID: "uid-epp-direct", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}},
			EPP:   &v1.EPPSpec{Enabled: &tr},
		},
	}

	plan, err := compiler.Compile(svc, compiler.CompileInput{
		DefaultEPPEnabled: true,
		EnableGateway:     true,
		IncludeWorkloads:  true,
	})
	if err != nil {
		t.Fatalf("Compile: %v", err)
	}

	var cachedRBACGets int
	var directRBACGets int
	cachedCl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(svc).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				switch obj.(type) {
				case *corev1.ServiceAccount, *rbacv1.Role, *rbacv1.RoleBinding:
					cachedRBACGets++
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()
	apiReader := fake.NewClientBuilder().
		WithScheme(s).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				switch obj.(type) {
				case *corev1.ServiceAccount, *rbacv1.Role, *rbacv1.RoleBinding:
					directRBACGets++
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()

	r := &InferenceDeploymentReconciler{
		Client:    cachedCl,
		APIReader: apiReader,
		Scheme:    s,
	}
	forbidErr, err := r.applyPlanEPPObjects(context.Background(), svc, plan, false)
	if err != nil || forbidErr != nil {
		t.Fatalf("applyPlanEPPObjects failed: forbidErr=%v err=%v", forbidErr, err)
	}
	if cachedRBACGets != 0 {
		t.Fatalf("expected 0 cached Client.Get calls for SA/Role/RoleBinding, got %d", cachedRBACGets)
	}
	if directRBACGets != 3 {
		t.Fatalf("expected 3 direct APIReader.Get calls for SA/Role/RoleBinding, got %d", directRBACGets)
	}
}

func TestDisableGatewayIntegrationSkipsExposeAuthSecretLookup(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "gw-off", Namespace: "default", UID: "uid-gw-off", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}},
			Expose: &v1.ExposeSpec{
				Hostnames: []string{"gw-off.example.com"},
				Auth: &v1.ExposeAuthSpec{
					Mode:      v1.ExposeAuthModeBearer,
					SecretRef: corev1.LocalObjectReference{Name: "some-auth-secret"},
				},
			},
		},
	}

	forbidSecrets := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.InferenceDeployment{}).
		WithObjects(svc).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.Secret); ok {
					return apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, key.Name, fmt.Errorf("secrets RBAC trimmed"))
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()

	v := &InferenceDeploymentValidator{
		Reader:                    forbidSecrets,
		DisableGatewayIntegration: true,
	}
	if _, err := v.ValidateCreate(context.Background(), svc); err != nil {
		t.Fatalf("webhook must skip expose auth Secret lookup when gateway integration is disabled, got: %v", err)
	}

	r := &InferenceDeploymentReconciler{
		Client:                    forbidSecrets,
		APIReader:                 forbidSecrets,
		Scheme:                    s,
		DisableGatewayIntegration: true,
		Fingerprints:              NewFingerprintCache(),
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: svc.Name}}); err != nil {
		t.Fatalf("reconciler must skip expose auth Secret lookup when gateway integration is disabled, got: %v", err)
	}
}

func TestSecretPolicyFailureRequeuesAndDeduplicatesEvents(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)

	fa := false
	sec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "unlabeled-auth", Namespace: "ns-sec-retry"},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{"tokens": []byte("sk-1\n")},
	}
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "sec-retry", Namespace: "ns-sec-retry", UID: "uid-sec-retry", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{Name: "serving", Image: "vllm/vllm-openai:v0.9.2"}},
			EPP:   &v1.EPPSpec{Enabled: &fa},
			Expose: &v1.ExposeSpec{
				GatewayRef: &v1.ObjectRef{Name: "shared", Namespace: "gateway-system"},
				Hostnames:  []string{"sec-retry.example.com"},
				Auth: &v1.ExposeAuthSpec{
					Mode:      v1.ExposeAuthModeBearer,
					SecretRef: corev1.LocalObjectReference{Name: sec.Name},
				},
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.InferenceDeployment{}).
		WithObjects(sec, svc).
		Build()
	rec := events.NewFakeRecorder(16)
	r := &InferenceDeploymentReconciler{
		Client:                    cl,
		APIReader:                 cl,
		Scheme:                    s,
		Recorder:                  rec,
		DefaultEPPEnabled:         false,
		DisableGatewayIntegration: false,
		Fingerprints:              NewFingerprintCache(),
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: sec.Namespace, Name: svc.Name}}

	res1, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("first Reconcile err=%v", err)
	}
	if res1.RequeueAfter != secretValidationTTL {
		t.Fatalf("RequeueAfter = %v, want %v for mutable Secret validation failure", res1.RequeueAfter, secretValidationTTL)
	}
	if got := len(rec.Events); got != 1 {
		t.Fatalf("expected 1 Warning Event after first failure, got %d", got)
	}

	// Second reconcile with identical error must NOT emit a duplicate Warning Event.
	res2, err := r.Reconcile(context.Background(), req)
	if err != nil {
		t.Fatalf("second Reconcile err=%v", err)
	}
	if res2.RequeueAfter != secretValidationTTL {
		t.Fatalf("second RequeueAfter = %v, want %v", res2.RequeueAfter, secretValidationTTL)
	}
	if got := len(rec.Events); got != 1 {
		t.Fatalf("expected deduplicated Warning Event count=1, got %d", got)
	}

	// Label the Secret; next requeued reconcile must recover cleanly.
	sec.Labels = map[string]string{v1.LabelAuthCredentials: "true"}
	if err := cl.Update(context.Background(), sec); err != nil {
		t.Fatalf("label secret: %v", err)
	}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("recovery Reconcile err=%v", err)
	}
	var got v1.InferenceDeployment
	if err := cl.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatalf("get InferenceDeployment: %v", err)
	}
	if got.Status.Phase == v1.DeploymentPhaseDegraded {
		t.Fatalf("expected deployment to recover from Degraded after Secret labeled, got %+v", got.Status)
	}
}

func TestPartialWorkloadFailureDegradesAndStoppedAutoscaledIgnoresStaleCache(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)

	// 1. Multi-role partial failure (prefill Ready=1, decode CrashLoopBackOff Ready=0, not rollingOut) -> Degraded.
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "partial-fail", Namespace: "default", Generation: 1},
		Spec:       v1.InferenceDeploymentSpec{Roles: []v1.RoleSpec{{Name: "prefill", Image: "vllm:v1"}, {Name: "decode", Image: "vllm:v1"}}},
	}
	r := &InferenceDeploymentReconciler{}
	r.updateServiceStatus(
		svc, &v1.InferenceDeploymentStatus{}, false, false, applyPlanResult{},
		workloadReadiness{readyReplicas: 1, desiredPods: 2, hasPositiveRole: true, allRolesReady: false, rollingOut: false},
		2,
		PodHealthSummary{FailureCategory: DiagnosisCategoryImagePullFailure, FailureMessage: "Pod decode-0 ImagePullBackOff"},
		"", false, "", "", time.Now(),
	)
	if svc.Status.Phase != v1.DeploymentPhaseDegraded {
		t.Fatalf("partial non-rollout failure Phase = %q, want Degraded", svc.Status.Phase)
	}
	if c := meta.FindStatusCondition(svc.Status.Conditions, condReady); c == nil || c.Reason != DiagnosisCategoryImagePullFailure {
		t.Fatalf("Ready condition = %+v, want Reason=%s", c, DiagnosisCategoryImagePullFailure)
	}

	// During an active rolling update with readyReplicas > 0, keep Phase=Updating.
	svcUpdating := svc.DeepCopy()
	r.updateServiceStatus(
		svcUpdating, &v1.InferenceDeploymentStatus{}, false, false, applyPlanResult{},
		workloadReadiness{readyReplicas: 1, desiredPods: 2, hasPositiveRole: true, allRolesReady: false, rollingOut: true},
		2,
		PodHealthSummary{FailureCategory: DiagnosisCategoryImagePullFailure, FailureMessage: "new pod pulling bad tag"},
		"", false, "", "", time.Now(),
	)
	if svcUpdating.Status.Phase != v1.DeploymentPhaseUpdating {
		t.Fatalf("rollingOut with readyReplicas > 0 Phase = %q, want Updating", svcUpdating.Status.Phase)
	}

	// 2. Autoscaled deployment transitioning to Stopped must ignore stale cached spec.replicas=3.
	staleRep := int32(3)
	staleDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "as-stop", Namespace: "default"},
		Spec: appsv1.DeploymentSpec{
			Replicas: &staleRep,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{{
						Name: "engine",
						Resources: corev1.ResourceRequirements{
							Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("2")},
						},
					}},
				},
			},
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(staleDep).Build()
	rObs := &InferenceDeploymentReconciler{Client: cl, Scheme: s}
	stoppedSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "as-stop", Namespace: "default"},
		Spec: v1.InferenceDeploymentSpec{
			Suspend: true,
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: "vllm:v1",
				Autoscaling: &v1.AutoscalingSpec{
					MaxReplicas: 4,
					Triggers:    []v1.KEDATriggerSpec{{Type: "cpu", Metadata: map[string]string{"value": "80"}}},
				},
			}},
		},
	}
	plans := compiler.BuildRolePlansWithState(stoppedSvc, true)
	w, err := rObs.observeWorkloadReadiness(context.Background(), stoppedSvc, plans, true)
	if err != nil {
		t.Fatalf("observeWorkloadReadiness: %v", err)
	}
	if w.desiredPods != 0 || w.resolvedTotalGPUs != 0 || w.roles[0].DesiredReplicas != 0 {
		t.Fatalf("stopped autoscaled deployment leaked stale replicas/GPUs: desiredPods=%d gpus=%d role=%+v",
			w.desiredPods, w.resolvedTotalGPUs, w.roles[0])
	}

	// 3. scheduler-plugins PodGroup phase PreScheduling is recognized as queued.
	s.AddKnownTypeWithName(compiler.SchedulerPluginsPodGroupGVK, &unstructured.Unstructured{})
	pg := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": compiler.SchedulerPluginsPodGroupGVK.GroupVersion().String(),
		"kind":       compiler.SchedulerPluginsPodGroupGVK.Kind,
		"metadata":   map[string]any{"name": "sp-svc-pg", "namespace": "default"},
		"status":     map[string]any{"phase": "PreScheduling"},
	}}
	pgCl := fake.NewClientBuilder().WithScheme(s).WithObjects(pg).Build()
	rPG := &InferenceDeploymentReconciler{Client: pgCl, Scheme: s}
	spSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "sp-svc", Namespace: "default"},
		Spec: v1.InferenceDeploymentSpec{
			GangScheduling: &v1.GangSchedulingSpec{Provider: compiler.GangProviderSchedulerPlugins},
		},
	}
	if pending, msg := rPG.observePodGroupQueuePending(context.Background(), spSvc); !pending || msg == "" {
		t.Fatalf("expected scheduler-plugins PreScheduling to be queued, got pending=%v msg=%q", pending, msg)
	}
}

func TestFaultHealingNotFoundDoesNotEmitFakeEventsOrMetrics(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)

	// Client does NOT contain pod (simulating concurrent deletion -> 404 NotFound on Patch & Delete).
	cl := fake.NewClientBuilder().WithScheme(s).Build()
	rec := events.NewFakeRecorder(8)
	r := &InferenceDeploymentReconciler{Client: cl, Scheme: s, Recorder: rec}

	svc := &v1.InferenceDeployment{ObjectMeta: metav1.ObjectMeta{Name: "gone-svc", Namespace: "ns-notfound"}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gone-pod",
			Namespace: "ns-notfound",
			Labels: map[string]string{
				v1.LabelDeployment: "gone-svc",
				v1.LabelRole:       "serving",
				v1.LabelServing:    v1.LabelServingValue,
			},
		},
		Spec:   corev1.PodSpec{NodeName: "node-bad"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	isoBefore := testutil.ToFloat64(metrics.HardwareFaultIsolations.WithLabelValues("ns-notfound", "isolate", "GPUProblem"))
	evictBefore := testutil.ToFloat64(metrics.HardwareFaultIsolations.WithLabelValues("ns-notfound", "evict", "GPUProblem"))

	isolated, err := r.healFaultyPod(context.Background(), svc, pod, "node-bad", "NodeCondition GPUProblem=True (XID79)", true, true)
	if err != nil {
		t.Fatalf("healFaultyPod on NotFound returned error: %v", err)
	}
	if isolated {
		t.Fatal("expected isolated=false when Pod Patch returned NotFound")
	}
	if pod.Labels[v1.LabelIsolate] != "" {
		t.Fatalf("expected pod.Labels untouched on NotFound, got %v", pod.Labels)
	}
	if len(rec.Events) != 0 {
		t.Fatalf("expected 0 Events on NotFound, got %d", len(rec.Events))
	}
	if got := testutil.ToFloat64(metrics.HardwareFaultIsolations.WithLabelValues("ns-notfound", "isolate", "GPUProblem")); got != isoBefore {
		t.Fatalf("isolate metric incremented on NotFound: %v -> %v", isoBefore, got)
	}
	if got := testutil.ToFloat64(metrics.HardwareFaultIsolations.WithLabelValues("ns-notfound", "evict", "GPUProblem")); got != evictBefore {
		t.Fatalf("evict metric incremented on NotFound: %v -> %v", evictBefore, got)
	}
}

func TestExternalEPPServiceAccountDeploysCleanlyWithoutRBACPermissions(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)
	for _, gvk := range []schema.GroupVersionKind{
		compiler.InferencePoolGVK,
		compiler.HTTPRouteGVK,
	} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(
			schema.GroupVersionKind{Group: gvk.Group, Version: gvk.Version, Kind: gvk.Kind + "List"},
			&unstructured.UnstructuredList{},
		)
	}

	tr := true
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "ext-epp-sa",
			Namespace:  "tenant-a",
			UID:        "uid-ext-epp-sa",
			Generation: 1,
		},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: "vllm/vllm-openai:v0.9.2",
			}},
			EPP:    &v1.EPPSpec{Enabled: &tr},
			Expose: &v1.ExposeSpec{ModelNames: []string{"ext-epp-sa"}},
		},
	}

	isRBACOrSAObj := func(obj any) (schema.GroupResource, bool) {
		switch obj.(type) {
		case *corev1.ServiceAccount:
			return schema.GroupResource{Group: "", Resource: "serviceaccounts"}, true
		case *rbacv1.Role:
			return schema.GroupResource{Group: rbacv1.GroupName, Resource: "roles"}, true
		case *rbacv1.RoleBinding:
			return schema.GroupResource{Group: rbacv1.GroupName, Resource: "rolebindings"}, true
		default:
			if u, ok := obj.(interface{ GetKind() string }); ok {
				switch u.GetKind() {
				case "ServiceAccount":
					return schema.GroupResource{Group: "", Resource: "serviceaccounts"}, true
				case "Role":
					return schema.GroupResource{Group: rbacv1.GroupName, Resource: "roles"}, true
				case "RoleBinding":
					return schema.GroupResource{Group: rbacv1.GroupName, Resource: "rolebindings"}, true
				}
			}
			return schema.GroupResource{}, false
		}
	}

	var writeAttempts int
	var directRBACReads int
	forbidRBAC := interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if gr, match := isRBACOrSAObj(obj); match {
				return apierrors.NewForbidden(gr, key.Name, fmt.Errorf("operator RBAC omits %s", gr.Resource))
			}
			return c.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if gr, match := isRBACOrSAObj(obj); match {
				writeAttempts++
				return apierrors.NewForbidden(gr, obj.GetName(), fmt.Errorf("operator RBAC omits %s", gr.Resource))
			}
			return c.Create(ctx, obj, opts...)
		},
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if gr, match := isRBACOrSAObj(obj); match {
				writeAttempts++
				return apierrors.NewForbidden(gr, "", fmt.Errorf("operator RBAC omits %s", gr.Resource))
			}
			return c.Apply(ctx, obj, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if gr, match := isRBACOrSAObj(obj); match {
				writeAttempts++
				return apierrors.NewForbidden(gr, obj.GetName(), fmt.Errorf("operator RBAC omits %s", gr.Resource))
			}
			return c.Delete(ctx, obj, opts...)
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.InferenceDeployment{}).
		WithObjects(svc).
		WithInterceptorFuncs(forbidRBAC).
		Build()
	apiReader := fake.NewClientBuilder().
		WithScheme(s).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if gr, match := isRBACOrSAObj(obj); match {
					directRBACReads++
					return apierrors.NewForbidden(gr, key.Name, fmt.Errorf("operator RBAC omits %s", gr.Resource))
				}
				return c.Get(ctx, key, obj, opts...)
			},
		}).
		Build()

	r := &InferenceDeploymentReconciler{
		Client:                cl,
		APIReader:             apiReader,
		Scheme:                s,
		Recorder:              events.NewFakeRecorder(16),
		DefaultEPPEnabled:     true,
		EPPServiceAccountName: "custom-epp-viewer",
		DefaultGatewayName:    "shared",
		Fingerprints:          NewFingerprintCache(),
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "tenant-a", Name: "ext-epp-sa"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("Reconcile with external EPP ServiceAccount failed: %v", err)
	}
	if writeAttempts != 0 {
		t.Fatalf("expected 0 SA/Role/RoleBinding write attempts, got %d", writeAttempts)
	}
	if directRBACReads != 3 {
		t.Fatalf("expected 3 direct APIReader prune probes (RB/Role/SA tolerating 403), got %d", directRBACReads)
	}

	var eppDep appsv1.Deployment
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-a", Name: compiler.EPPName(svc.Name)}, &eppDep); err != nil {
		t.Fatalf("expected EPP Deployment to be created: %v", err)
	}
	if got := eppDep.Spec.Template.Spec.ServiceAccountName; got != "custom-epp-viewer" {
		t.Fatalf("EPP Deployment ServiceAccountName = %q, want custom-epp-viewer", got)
	}

	var eppSvc corev1.Service
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-a", Name: compiler.EPPName(svc.Name)}, &eppSvc); err != nil {
		t.Fatalf("expected EPP Service to be created: %v", err)
	}

	pool := &unstructured.Unstructured{}
	pool.SetGroupVersionKind(compiler.InferencePoolGVK)
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "tenant-a", Name: compiler.InferencePoolName(svc.Name)}, pool); err != nil {
		t.Fatalf("expected InferencePool to be created: %v", err)
	}

	var got v1.InferenceDeployment
	if err := cl.Get(context.Background(), req.NamespacedName, &got); err != nil {
		t.Fatalf("get InferenceDeployment: %v", err)
	}
	if got.Status.InferencePoolName != compiler.InferencePoolName(svc.Name) {
		t.Fatalf("status.InferencePoolName = %q, want %q", got.Status.InferencePoolName, compiler.InferencePoolName(svc.Name))
	}
	if got.Status.EPPServiceEndpoint != compiler.EPPServiceEndpoint(&got, true) {
		t.Fatalf("status.EPPServiceEndpoint = %q, want %q", got.Status.EPPServiceEndpoint, compiler.EPPServiceEndpoint(&got, true))
	}
	poolCond := meta.FindStatusCondition(got.Status.Conditions, condInferencePoolReady)
	if poolCond == nil || poolCond.Status != metav1.ConditionTrue || poolCond.Reason != "InferencePoolSynced" {
		t.Fatalf("expected InferencePoolReady=True/InferencePoolSynced, got %+v", poolCond)
	}
}

func TestSwitchingToExternalEPPServiceAccountReconcilesAndPrunesOwnedRBAC(t *testing.T) {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = v1.AddToScheme(s)
	s.AddKnownTypeWithName(compiler.InferencePoolGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(
		schema.GroupVersionKind{Group: compiler.InferencePoolGVK.Group, Version: compiler.InferencePoolGVK.Version, Kind: "InferencePoolList"},
		&unstructured.UnstructuredList{},
	)

	tr := true
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "switch-epp-sa",
			Namespace:  "tenant-b",
			UID:        "uid-switch-epp-sa",
			Generation: 1,
		},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: "vllm/vllm-openai:v0.9.2",
			}},
			EPP: &v1.EPPSpec{Enabled: &tr},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithStatusSubresource(&v1.InferenceDeployment{}).
		WithObjects(svc).
		Build()

	r := &InferenceDeploymentReconciler{
		Client:            cl,
		APIReader:         cl,
		Scheme:            s,
		Recorder:          events.NewFakeRecorder(16),
		DefaultEPPEnabled: true,
		Fingerprints:      NewFingerprintCache(),
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "tenant-b", Name: "switch-epp-sa"}}
	eppKey := types.NamespacedName{Namespace: "tenant-b", Name: compiler.EPPName(svc.Name)}

	// Phase 1: default mode creates per-deployment SA, Role, RoleBinding, Deployment, and Service.
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("default Reconcile failed: %v", err)
	}
	for _, obj := range []client.Object{&corev1.ServiceAccount{}, &rbacv1.Role{}, &rbacv1.RoleBinding{}} {
		if err := cl.Get(context.Background(), eppKey, obj); err != nil {
			t.Fatalf("expected default EPP %T to exist: %v", obj, err)
		}
	}
	var eppDep appsv1.Deployment
	if err := cl.Get(context.Background(), eppKey, &eppDep); err != nil {
		t.Fatalf("get default EPP Deployment: %v", err)
	}
	if eppDep.Spec.Template.Spec.ServiceAccountName != eppKey.Name {
		t.Fatalf("default EPP SA = %q, want %q", eppDep.Spec.Template.Spec.ServiceAccountName, eppKey.Name)
	}
	fpBefore := r.buildDeploymentFingerprint(svc, false, true, "")

	// Phase 2: switch to external pre-existing SA with the SAME warm FingerprintCache.
	r.EPPServiceAccountName = "custom-epp-viewer"
	fpAfter := r.buildDeploymentFingerprint(svc, false, true, "")
	if fpBefore == fpAfter {
		t.Fatal("expected deployment fingerprint to change when EPPServiceAccountName changes")
	}

	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("external SA Reconcile failed: %v", err)
	}
	if err := cl.Get(context.Background(), eppKey, &eppDep); err != nil {
		t.Fatalf("get updated EPP Deployment: %v", err)
	}
	if eppDep.Spec.Template.Spec.ServiceAccountName != "custom-epp-viewer" {
		t.Fatalf("updated EPP SA = %q, want custom-epp-viewer", eppDep.Spec.Template.Spec.ServiceAccountName)
	}
	for _, obj := range []client.Object{&rbacv1.RoleBinding{}, &rbacv1.Role{}, &corev1.ServiceAccount{}} {
		if err := cl.Get(context.Background(), eppKey, obj); !apierrors.IsNotFound(err) {
			t.Fatalf("expected previously owned EPP %T to be pruned, err=%v", obj, err)
		}
	}
}
