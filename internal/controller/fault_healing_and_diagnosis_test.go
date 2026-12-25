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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
