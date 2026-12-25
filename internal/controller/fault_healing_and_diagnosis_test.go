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

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/inference/api/v1alpha1"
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
