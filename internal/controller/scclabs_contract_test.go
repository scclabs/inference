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
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/adapters/modelhub"
	"github.com/scclabs/inference/internal/adapters/workspace"
	"github.com/scclabs/inference/pkg/compiler"
)

// TestQueuedRoleStatusesAndPreemptionAutoFailover verifies M2 white-box observability
// (Queued -> Starting -> Ready, per-role status.roles, standardized Ready Condition Reasons)
// and zero-leak Preemptible -> Guaranteed autoFailover on DisruptionTarget preemption signals.
func TestQueuedRoleStatusesAndPreemptionAutoFailover(t *testing.T) {
	ctx := context.Background()
	s := newFeaturesScheme(t)
	s.AddKnownTypeWithName(compiler.HTTPRouteGVK, &unstructured.Unstructured{})
	s.AddKnownTypeWithName(compiler.LeaderWorkerSetGVK, &unstructured.Unstructured{})

	flavorA := &v1.ClusterInferenceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-l20-2x", ResourceVersion: "1"},
		Spec: v1.ClusterInferenceFlavorSpec{
			CPU: "16", Memory: "64Gi",
			Accelerator: &v1.AcceleratorSpec{ResourceName: "nvidia.com/gpu", Count: 2},
		},
	}
	flavorB := &v1.ClusterInferenceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h800-8x", ResourceVersion: "1"},
		Spec: v1.ClusterInferenceFlavorSpec{
			CPU: "64", Memory: "512Gi",
			Accelerator: &v1.AcceleratorSpec{ResourceName: "nvidia.com/gpu", Count: 8},
		},
	}

	primary := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen-spot-pd", Namespace: "ai", UID: "uid-primary", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			DesiredState: v1.DesiredStateRunning,
			Engine:       v1.InferEngineSpec{Image: testEngineImage},
			Topology: v1.InferTopologySpec{
				Mode: v1.TopologyDisaggregated,
				PrefillPool: &v1.InferDisaggRoleSpec{
					Replicas:           2,
					TensorParallelSize: 2,
					FlavorRef:          &v1.TypedObjectRef{Name: "gpu-l20-2x"},
				},
				DecodePool: &v1.InferDisaggRoleSpec{
					Replicas:             1,
					TensorParallelSize:   8,
					PipelineParallelSize: 2, // MultiNode Decode LWS!
					FlavorRef:            &v1.TypedObjectRef{Name: "gpu-h800-8x"},
				},
				DisaggregatedRouter: &v1.InferDisaggRouterSpec{Enabled: new(true), Replicas: 1},
			},
			Scheduling: v1.InferSchedulingSpec{CapacityPolicy: v1.CapacityPolicyPreemptible},
		},
	}
	backup := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen-guaranteed", Namespace: "ai", UID: "uid-backup", Generation: 1},
		Spec: v1.InferenceDeploymentSpec{
			DesiredState: v1.DesiredStateRunning,
			Engine:       v1.InferEngineSpec{Image: testEngineImage},
			Scheduling:   v1.InferSchedulingSpec{CapacityPolicy: v1.CapacityPolicyGuaranteed},
		},
		Status: v1.InferenceDeploymentStatus{
			Phase:              v1.DeploymentPhaseReady,
			ReadyReplicas:      2,
			DesiredReplicas:    2,
			ObservedGeneration: 1,
		},
	}
	unschedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "qwen-spot-pd-prefill-0",
			Namespace: "ai",
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: primary.Name,
				v1.LabelRole:       "prefill",
			},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type:    corev1.PodScheduled,
				Status:  corev1.ConditionFalse,
				Reason:  corev1.PodReasonUnschedulable,
				Message: "0/6 nodes are available: 6 Insufficient nvidia.com/gpu",
			}},
		},
	}
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen-prod", Namespace: "ai", UID: "uid-route", Generation: 1},
		Spec: v1.InferenceRouteSpec{
			ModelNames:            []string{"qwen3-235b"},
			Backends:              []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Name: primary.Name}, Weight: 100}},
			FallbackDeploymentRef: &v1.ObjectRef{Name: backup.Name},
			AutoFailover:          new(true),
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(flavorA, flavorB, primary, backup, unschedPod, route).
		WithStatusSubresource(primary, backup, route).
		Build()

	depRec := &InferenceDeploymentReconciler{
		Client:             cl,
		APIReader:          cl,
		Scheme:             s,
		Recorder:           events.NewFakeRecorder(32),
		DefaultEPPMode:     v1.EPPModeDisabled,
		DefaultGatewayName: "ai-gw",
		Fingerprints:       NewFingerprintCache(),
	}
	routeRec := &InferenceRouteReconciler{
		Client:             cl,
		APIReader:          cl,
		Scheme:             s,
		Recorder:           events.NewFakeRecorder(32),
		DefaultEPPMode:     v1.EPPModeDisabled,
		DefaultGatewayName: "ai-gw",
	}

	pReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai", Name: primary.Name}}
	rReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai", Name: route.Name}}

	// 1. Unschedulable Pod -> Phase=Queued, Ready=False/Unschedulable, and 3 role statuses populated.
	if _, err := depRec.Reconcile(ctx, pReq); err != nil {
		t.Fatalf("reconcile queued primary: %v", err)
	}
	var got v1.InferenceDeployment
	_ = cl.Get(ctx, pReq.NamespacedName, &got)
	if got.Status.Phase != v1.DeploymentPhaseQueued {
		t.Fatalf("Phase = %q, want Queued (msg=%s)", got.Status.Phase, got.Status.Message)
	}
	if got.Status.Flavor != "prefill=gpu-l20-2x,decode=gpu-h800-8x" {
		t.Fatalf("Status.Flavor = %q, want prefill=gpu-l20-2x,decode=gpu-h800-8x", got.Status.Flavor)
	}
	// User spec must never be mutated by flavor expansion.
	if got.Spec.Topology.PrefillPool.ResourcesPerWorker.Accelerator != nil {
		t.Fatal("user spec was mutated by flavor expansion")
	}
	readyCond := meta.FindStatusCondition(got.Status.Conditions, condReady)
	if readyCond == nil || readyCond.Status != metav1.ConditionFalse || readyCond.Reason != v1.ReasonUnschedulable {
		t.Fatalf("Ready condition = %+v, want False/Unschedulable", readyCond)
	}
	if len(got.Status.Roles) != 3 ||
		got.Status.Roles[0].Name != "prefill" || got.Status.Roles[0].WorkloadKind != "Deployment" ||
		got.Status.Roles[1].Name != "decode" || got.Status.Roles[1].WorkloadKind != "LeaderWorkerSet" ||
		got.Status.Roles[2].Name != "pd-router" {
		t.Fatalf("Status.Roles = %+v", got.Status.Roles)
	}

	// 2. Schedule & mark all roles Ready -> Phase=Ready, Ready=True/DeploymentReady.
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: unschedPod.Name}, unschedPod); err != nil {
		t.Fatalf("get unschedPod: %v", err)
	}
	unschedPod.Spec.NodeName = "gpu-node-1"
	if err := cl.Update(ctx, unschedPod); err != nil {
		t.Fatalf("update unschedPod spec: %v", err)
	}
	unschedPod.Status.Phase = corev1.PodRunning
	unschedPod.Status.Conditions = nil
	if err := cl.Status().Update(ctx, unschedPod); err != nil {
		t.Fatalf("update unschedPod status: %v", err)
	}

	var prefillDep, routerDep appsv1.Deployment
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: "qwen-spot-pd-prefill"}, &prefillDep)
	prefillDep.Status.ReadyReplicas = 2
	prefillDep.Status.UpdatedReplicas = 2
	_ = cl.Status().Update(ctx, &prefillDep)

	_ = cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: "qwen-spot-pd-pd-router"}, &routerDep)
	routerDep.Status.ReadyReplicas = 1
	routerDep.Status.UpdatedReplicas = 1
	_ = cl.Status().Update(ctx, &routerDep)

	decodeLWS := &unstructured.Unstructured{}
	decodeLWS.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: "qwen-spot-pd-decode-lws"}, decodeLWS)
	_ = unstructured.SetNestedField(decodeLWS.Object, int64(1), "status", "readyReplicas")
	_ = cl.Update(ctx, decodeLWS)

	if _, err := depRec.Reconcile(ctx, pReq); err != nil {
		t.Fatalf("reconcile ready primary: %v", err)
	}
	_ = cl.Get(ctx, pReq.NamespacedName, &got)
	if got.Status.Phase != v1.DeploymentPhaseReady || got.Status.ReadyReplicas != 4 {
		t.Fatalf("Phase=%q ReadyReplicas=%d, want Ready/4", got.Status.Phase, got.Status.ReadyReplicas)
	}
	readyCond = meta.FindStatusCondition(got.Status.Conditions, condReady)
	if readyCond == nil || readyCond.Status != metav1.ConditionTrue || readyCond.Reason != v1.ReasonDeploymentReady {
		t.Fatalf("Ready condition = %+v, want True/DeploymentReady", readyCond)
	}

	// Route initially directs 100% traffic to primary (ActiveFailover=false).
	if _, err := routeRec.Reconcile(ctx, rReq); err != nil {
		t.Fatalf("reconcile route steady: %v", err)
	}
	var gotRoute v1.InferenceRoute
	_ = cl.Get(ctx, rReq.NamespacedName, &gotRoute)
	if gotRoute.Status.ActiveFailover {
		t.Fatal("expected ActiveFailover=false when primary is Ready")
	}

	// 3. Inject Kueue/scheduler preemption DisruptionTarget=True on 1 Pod -> instant Preempting + 100% failover!
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: unschedPod.Name}, unschedPod); err != nil {
		t.Fatalf("get unschedPod before preemption: %v", err)
	}
	unschedPod.Status.Conditions = []corev1.PodCondition{{
		Type:   corev1.DisruptionTarget,
		Status: corev1.ConditionTrue,
		Reason: "PreemptionByScheduler",
	}}
	if err := cl.Status().Update(ctx, unschedPod); err != nil {
		t.Fatalf("update unschedPod preemption status: %v", err)
	}

	if _, err := depRec.Reconcile(ctx, pReq); err != nil {
		t.Fatalf("reconcile preempting primary: %v", err)
	}
	_ = cl.Get(ctx, pReq.NamespacedName, &got)
	if got.Status.Phase != v1.DeploymentPhasePreempting {
		t.Fatalf("Phase = %q, want Preempting", got.Status.Phase)
	}

	if _, err := routeRec.Reconcile(ctx, rReq); err != nil {
		t.Fatalf("reconcile route failover: %v", err)
	}
	_ = cl.Get(ctx, rReq.NamespacedName, &gotRoute)
	if !gotRoute.Status.ActiveFailover {
		t.Fatal("expected ActiveFailover=true on Preempting primary")
	}
	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(compiler.HTTPRouteGVK)
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: compiler.HTTPRouteName(route.Name)}, hr)
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	brefs := rules[0].(map[string]any)["backendRefs"].([]any)
	if brefs[0].(map[string]any)["weight"].(int64) != 0 || brefs[1].(map[string]any)["weight"].(int64) != 100 {
		t.Fatalf("expected 0/100 zero-leak failover weights, got %+v", brefs)
	}
}

// TestInferenceRouteRequestMirrorAndCrossNamespaceContract verifies M3 shadow traffic
// RequestMirror rendering, automatic omission of Stopped mirror targets, and fail-closed
// cross-namespace authorization.
func TestInferenceRouteRequestMirrorAndCrossNamespaceContract(t *testing.T) {
	ctx := context.Background()
	s := newFeaturesScheme(t)
	s.AddKnownTypeWithName(compiler.HTTPRouteGVK, &unstructured.Unstructured{})

	prod := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "prod-v1", Namespace: "ai"},
		Spec:       v1.InferenceDeploymentSpec{Engine: v1.InferEngineSpec{Image: testEngineImage, ServingPort: 8000}},
		Status:     v1.InferenceDeploymentStatus{Phase: v1.DeploymentPhaseReady, ReadyReplicas: 1},
	}
	shadow := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "shadow-v2", Namespace: "ai"},
		Spec:       v1.InferenceDeploymentSpec{DesiredState: v1.DesiredStateRunning, Engine: v1.InferEngineSpec{Image: testEngineImage, ServingPort: 8088}},
		Status:     v1.InferenceDeploymentStatus{Phase: v1.DeploymentPhaseReady, ReadyReplicas: 1},
	}
	victim := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "secret-model", Namespace: "other-tenant"},
		Spec:       v1.InferenceDeploymentSpec{Engine: v1.InferEngineSpec{Image: testEngineImage}},
	}
	pct := int32(15)
	route := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "mirror-route", Namespace: "ai", Generation: 1},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"qwen3-32b"},
			Backends:   []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Name: prod.Name}, Weight: 100}},
			Mirrors: []v1.RouteMirrorBackend{{
				DeploymentRef: v1.ObjectRef{Name: shadow.Name},
				Percent:       &pct,
			}},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(prod, shadow, victim, route).
		WithStatusSubresource(prod, shadow, victim, route).
		Build()
	rec := &InferenceRouteReconciler{
		Client:             cl,
		APIReader:          cl,
		Scheme:             s,
		Recorder:           events.NewFakeRecorder(16),
		DefaultEPPMode:     v1.EPPModeDisabled,
		DefaultGatewayName: "ai-gw",
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "ai", Name: route.Name}}

	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile mirror route: %v", err)
	}
	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(compiler.HTTPRouteGVK)
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: compiler.HTTPRouteName(route.Name)}, hr); err != nil {
		t.Fatalf("get HTTPRoute: %v", err)
	}
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	filters, found, _ := unstructured.NestedSlice(rules[0].(map[string]any), "filters")
	if !found || len(filters) != 1 {
		t.Fatalf("expected 1 RequestMirror filter, got %+v", rules[0])
	}
	rm := filters[0].(map[string]any)["requestMirror"].(map[string]any)
	bref := rm["backendRef"].(map[string]any)
	if bref["name"] != shadow.Name || bref["port"].(int64) != 8088 || rm["percent"].(int64) != 15 {
		t.Fatalf("unexpected requestMirror filter: %+v", rm)
	}

	// Stopping shadow-v2 automatically removes the mirror filter so Gateway never targets a dead backend.
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: shadow.Name}, shadow); err != nil {
		t.Fatalf("get shadow: %v", err)
	}
	shadow.Spec.DesiredState = v1.DesiredStateStopped
	if err := cl.Update(ctx, shadow); err != nil {
		t.Fatalf("update shadow: %v", err)
	}
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile stopped mirror: %v", err)
	}
	_ = cl.Get(ctx, types.NamespacedName{Namespace: "ai", Name: compiler.HTTPRouteName(route.Name)}, hr)
	rules, _, _ = unstructured.NestedSlice(hr.Object, "spec", "rules")
	if _, hasFilters, _ := unstructured.NestedSlice(rules[0].(map[string]any), "filters"); hasFilters {
		t.Fatalf("expected Stopped mirror target to be omitted, got %+v", rules[0])
	}

	// Unauthorized cross-namespace mirror is rejected fail-closed.
	if err := cl.Get(ctx, req.NamespacedName, route); err != nil {
		t.Fatalf("get route: %v", err)
	}
	route.Spec.Mirrors = []v1.RouteMirrorBackend{{
		DeploymentRef: v1.ObjectRef{Namespace: "other-tenant", Name: victim.Name},
	}}
	if err := cl.Update(ctx, route); err != nil {
		t.Fatalf("update route: %v", err)
	}
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile cross-ns mirror: %v", err)
	}
	var gotRoute v1.InferenceRoute
	_ = cl.Get(ctx, req.NamespacedName, &gotRoute)
	if gotRoute.Status.Phase != v1.InferenceRouteDegraded {
		t.Fatalf("expected Degraded on unauthorized cross-namespace mirror, got %q", gotRoute.Status.Phase)
	}
}

// TestSCCLabsSiblingContracts verifies the 5 zero-code-dependency integration contracts
// across workspace, modelhub, training (TrainTask), nodehealth, and metering.
func TestSCCLabsSiblingContracts(t *testing.T) {
	ctx := context.Background()
	s := workspaceIntegrationScheme(t)
	for _, gvk := range []schema.GroupVersionKind{
		workspace.InstanceTypeGVK,
		compiler.LeaderWorkerSetGVK,
		compiler.VolcanoPodGroupGVK,
	} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(
			schema.GroupVersionKind{Group: gvk.Group, Version: gvk.Version, Kind: gvk.Kind + "List"},
			&unstructured.UnstructuredList{},
		)
	}

	clusterModelGVK := schema.GroupVersionKind{Group: modelhub.APIGroup, Version: modelhub.APIVersion, Kind: modelhub.KindClusterModel}
	poolGVK := schema.GroupVersionKind{Group: modelhub.APIGroup, Version: modelhub.APIVersion, Kind: modelhub.KindClusterModelPool}

	// 1. workspace InstanceType + 2. modelhub ClusterModel + 3. training Headless/NetworkPolicy + 5. metering labels
	wsFlavor := &unstructured.Unstructured{}
	wsFlavor.SetGroupVersionKind(workspace.InstanceTypeGVK)
	wsFlavor.SetName("h800-8x-rdma")
	wsFlavor.SetResourceVersion("10")
	wsFlavor.Object["spec"] = map[string]any{
		"cpu":      int64(64),
		"memory":   "512Gi",
		"gpu":      int64(8),
		"gpuModel": "NVIDIA-H800-80GB",
		"rdma": map[string]any{
			"mode":      "HostNetwork",
			"resources": map[string]any{"rdma/hca": "1"},
		},
	}

	nsObj := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "team-rl",
			Labels: map[string]string{"modelhub.scclabs.dev/enabled": "true"},
		},
	}
	poolObj := &unstructured.Unstructured{}
	poolObj.SetGroupVersionKind(poolGVK)
	poolObj.SetName("nvme-pool")
	poolObj.Object["spec"] = map[string]any{
		"purpose": "Public",
		"namespaceSelector": map[string]any{
			"matchLabels": map[string]any{"modelhub.scclabs.dev/enabled": "true"},
		},
	}

	cm := &unstructured.Unstructured{}
	cm.SetGroupVersionKind(clusterModelGVK)
	cm.SetName("qwen3-rl-base")
	cm.Object["spec"] = map[string]any{
		"poolRef":        "nvme-pool",
		"defaultVersion": "v1",
		"versions": []any{map[string]any{
			"version": "v1",
			"state":   "Preparing",
		}},
	}

	dep := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rl-rollout",
			Namespace: "team-rl",
			UID:       "uid-rl",
			Labels: map[string]string{
				"workspace.scclabs.dev/name": "ws-rl",
			},
			Generation: 1,
		},
		Spec: v1.InferenceDeploymentSpec{
			DesiredState: v1.DesiredStateRunning,
			FlavorRef: &v1.TypedObjectRef{
				APIGroup: "workspace.scclabs.dev",
				Kind:     "InstanceType",
				Name:     "h800-8x-rdma",
			},
			ModelSource: v1.ModelSource{
				ExternalRef: &v1.ExternalModelRef{
					APIGroup: "modelhub.scclabs.dev",
					Kind:     "ClusterModel",
					Name:     "qwen3-rl-base",
				},
			},
			Engine: v1.InferEngineSpec{Type: v1.EngineSGLang, Image: "lmsysorg/sglang:v0.4.5"},
			Topology: v1.InferTopologySpec{
				Mode:                 v1.TopologyMultiNode,
				Replicas:             1,
				TensorParallelSize:   8,
				PipelineParallelSize: 2,
			},
			ExtraPorts: []v1.InferPort{{Name: "nixl", Port: 29500}},
			Discovery:  &v1.InferDiscoverySpec{HeadlessService: true, PublishNotReadyAddresses: true},
			Availability: &v1.InferAvailabilitySpec{
				HardwareFaultHealing: &v1.InferHardwareFaultHealingSpec{
					Enabled:     true,
					AutoIsolate: new(true),
					AutoEvict:   true,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(wsFlavor, nsObj, poolObj, cm, dep).
		WithStatusSubresource(dep).
		Build()

	rec := &InferenceDeploymentReconciler{
		Client:                 cl,
		APIReader:              cl,
		Scheme:                 s,
		Recorder:               events.NewFakeRecorder(32),
		DefaultEPPMode:         v1.EPPModeDedicated,
		ModelResolver:          &modelhub.Resolver{Reader: cl},
		PropagateLabelPrefixes: []string{"workspace.scclabs.dev/", "kueue.x-k8s.io/"},
		SecurityPolicy:         compiler.SecurityPolicy{DenyTenantHostNetwork: true},
		Fingerprints:           NewFingerprintCache(),
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-rl", Name: dep.Name}}

	// ModelHub Preparing -> WarmingCache (no workload created yet).
	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile warming cache: %v", err)
	}
	var got v1.InferenceDeployment
	_ = cl.Get(ctx, req.NamespacedName, &got)
	if got.Status.Phase != v1.DeploymentPhaseWarmingCache {
		t.Fatalf("Phase = %q, want WarmingCache (msg=%s)", got.Status.Phase, got.Status.Message)
	}

	// Project Shadow PVC & mark ClusterModel Ready -> LWS, Headless Workers Service, and NetworkPolicy rendered!
	shadowPVC := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: modelhub.ShadowPVCName("nvme-pool"), Namespace: "team-rl"},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	if err := cl.Create(ctx, shadowPVC); err != nil {
		t.Fatalf("create shadowPVC: %v", err)
	}

	if err := cl.Get(ctx, types.NamespacedName{Name: cm.GetName()}, cm); err != nil {
		t.Fatalf("get cm: %v", err)
	}
	cm.Object["spec"] = map[string]any{
		"poolRef":        "nvme-pool",
		"defaultVersion": "v1",
		"versions": []any{map[string]any{
			"version": "v1",
			"state":   "Ready",
			"digest":  "sha256:deadbeef",
		}},
	}
	if err := cl.Update(ctx, cm); err != nil {
		t.Fatalf("update cm: %v", err)
	}

	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile modelhub ready: %v", err)
	}

	// Verify LWS inherits Workspace InstanceType HostNetwork & GPU product label + metering labels.
	lws := &unstructured.Unstructured{}
	lws.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "team-rl", Name: "rl-rollout-lws"}, lws); err != nil {
		t.Fatalf("get LWS: %v", err)
	}
	leaderLabels, _, _ := unstructured.NestedStringMap(lws.Object,
		"spec", "leaderWorkerTemplate", "leaderTemplate", "metadata", "labels")
	if leaderLabels[v1.LabelAppName] != "rl-rollout" ||
		leaderLabels[v1.LabelAppComponent] != "serving" ||
		leaderLabels[v1.LabelFlavor] != "h800-8x-rdma" ||
		leaderLabels["workspace.scclabs.dev/name"] != "ws-rl" ||
		leaderLabels[workspace.LabelInstanceType] != "h800-8x-rdma" {
		t.Fatalf("metering & workspace labels incomplete: %v", leaderLabels)
	}
	hostNet, _, _ := unstructured.NestedBool(lws.Object,
		"spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "hostNetwork")
	if !hostNet {
		t.Fatal("expected HostNetwork inherited from admin Workspace InstanceType")
	}

	// Verify training (TrainTask) contract: <name>-workers Headless Service & peer NetworkPolicy.
	var workersSvc corev1.Service
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "team-rl", Name: "rl-rollout-workers"}, &workersSvc); err != nil {
		t.Fatalf("get headless workers service: %v", err)
	}
	if workersSvc.Spec.ClusterIP != corev1.ClusterIPNone ||
		workersSvc.Spec.Selector[v1.LabelEngineWorker] != v1.LabelEngineWorkerValue ||
		workersSvc.Spec.Selector[v1.LabelDeployment] != "rl-rollout" {
		t.Fatalf("unexpected headless workers selector: %+v", workersSvc.Spec)
	}

	depWithNetPol := dep.DeepCopy()
	depWithNetPol.Spec.NetworkPolicy = &v1.InferNetworkPolicySpec{
		Enabled: true,
		ExtraIngressRules: []v1.InferNetworkPeerRule{{
			Namespace: "training-jobs",
			PodSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"training.scclabs.dev/task": "grpo-run-1"},
			},
			AllowExtraPorts: true,
		}},
	}
	netpol := compiler.RenderNetworkPolicy(depWithNetPol)
	if netpol == nil {
		t.Fatal("expected NetworkPolicy to be rendered")
	}
	foundTrainerPort := false
	for _, ing := range netpol.Spec.Ingress {
		for _, p := range ing.Ports {
			if p.Port != nil && p.Port.IntVal == 29500 {
				foundTrainerPort = true
			}
		}
	}
	if !foundTrainerPort {
		t.Fatalf("expected extraPort 29500 granted to training.scclabs.dev/task peer: %+v", netpol.Spec.Ingress)
	}

	// 4. Verify nodehealth contract: unhealthy GPUProblem Node Condition isolates & evicts Pod.
	faultNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-bad-node"},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{
				Type:   "GPUProblem",
				Status: corev1.ConditionTrue,
				Reason: "Xid79FallenOffBus",
			}},
		},
	}
	victimPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "rl-rollout-lws-0",
			Namespace: "team-rl",
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: "rl-rollout",
				v1.LabelRole:       "serving",
				v1.LabelServing:    v1.LabelServingValue,
			},
		},
		Spec:   corev1.PodSpec{NodeName: "gpu-bad-node"},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	_ = cl.Create(ctx, faultNode)
	_ = cl.Create(ctx, victimPod)

	if _, err := rec.Reconcile(ctx, req); err != nil {
		t.Fatalf("reconcile nodehealth fault: %v", err)
	}
	var afterPod corev1.Pod
	err := cl.Get(ctx, types.NamespacedName{Namespace: "team-rl", Name: victimPod.Name}, &afterPod)
	if err == nil && slices.Contains([]string{afterPod.Labels[v1.LabelServing]}, v1.LabelServingValue) {
		t.Fatalf("expected faulty node Pod to be isolated and evicted, still serving: %+v", afterPod.Labels)
	}
}
