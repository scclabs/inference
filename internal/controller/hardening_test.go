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
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/adapters/modelhub"
	"github.com/scclabs/infersvc/internal/rollout"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

func hardeningTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(v1.AddToScheme(s))
	for _, gvk := range []schema.GroupVersionKind{
		{Group: "gateway.networking.k8s.io", Version: "v1", Kind: "HTTPRoute"},
		{Group: "inference.networking.k8s.io", Version: "v1", Kind: "InferencePool"},
		{Group: modelhub.APIGroup, Version: modelhub.APIVersion, Kind: modelhub.KindModelArtifact},
	} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(schema.GroupVersionKind{Group: gvk.Group, Version: gvk.Version, Kind: gvk.Kind + "List"}, &unstructured.UnstructuredList{})
	}
	return s
}

func TestFingerprintGateSkipsSteadyStateWrites(t *testing.T) {
	s := hardeningTestScheme(t)
	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "fp-svc",
			Namespace:  "team-a",
			UID:        types.UID("uid-fp-1"),
			Generation: 1,
		},
		Spec: v1.InferenceServiceSpec{
			Engine: v1.InferEngineSpec{Type: v1.EngineVLLM, Image: "vllm/vllm-openai:v0.9.2"},
			Topology: v1.InferTopologySpec{
				Mode:     v1.TopologySingleNode,
				Replicas: 1,
			},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
		},
	}

	var applyCount atomic.Int64
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(svc).
		WithStatusSubresource(svc).
		WithInterceptorFuncs(interceptor.Funcs{
			Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				applyCount.Add(1)
				return c.Apply(ctx, obj, opts...)
			},
		}).
		Build()

	r := &InferenceServiceReconciler{
		Client:                    cl,
		Scheme:                    s,
		Fingerprints:              NewFingerprintCache(),
		DisableModelHubAdapter:    true,
		DisableWorkspaceAdapter:   true,
		DisableGatewayIntegration: true,
		Now:                       func() time.Time { return time.Unix(1700000000, 0) },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "team-a", Name: "fp-svc"}}
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("first reconcile: %v", err)
	}
	firstWrites := applyCount.Load()
	if firstWrites == 0 {
		t.Fatal("expected initial reconcile to apply child resources")
	}

	applyCount.Store(0)
	if _, err := r.Reconcile(context.Background(), req); err != nil {
		t.Fatalf("second steady-state reconcile: %v", err)
	}
	if got := applyCount.Load(); got != 0 {
		t.Fatalf("steady-state reconcile performed %d APIServer applies, want 0 (FingerprintCache hit)", got)
	}
}

func TestLoRABindingWorksWhenModelHubAdapterDisabled(t *testing.T) {
	s := hardeningTestScheme(t)
	base := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "base-pool", Namespace: "team-a", UID: "uid-base"},
		Spec: v1.InferenceServiceSpec{
			PoolMode:  v1.PoolModeSharedMultiLoRA,
			Engine:    v1.InferEngineSpec{Image: "vllm/vllm-openai:v0.9.2"},
			MultiLoRA: &v1.MultiLoRASpec{Enabled: true, MaxLoRARank: 64},
		},
		Status: v1.InferenceServiceStatus{ReadyReplicas: 2},
	}
	binding := &v1.LoRABinding{
		ObjectMeta: metav1.ObjectMeta{Name: "lora-pvc", Namespace: "team-a", Generation: 1},
		Spec: v1.LoRABindingSpec{
			ExposedModelName:     "team-a/finance-v1",
			AdapterSource:        &v1.LoRAAdapterSource{PVCName: "adapters-pvc", SubPath: "finance-v1"},
			TargetBaseServiceRef: v1.ObjectRef{Name: "base-pool"},
		},
	}

	// Simulate RBAC denying modelhub.scclabs.dev when integration is disabled (BUG-03).
	forbidModelHub := interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if obj.GetObjectKind().GroupVersionKind().Group == modelhub.APIGroup {
				return apierrors.NewForbidden(schema.GroupResource{Group: modelhub.APIGroup, Resource: "modelartifacts"}, key.Name, errors.New("forbidden"))
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}
	cl := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(base, binding).
		WithStatusSubresource(binding).
		WithIndex(&v1.LoRABinding{}, loRABindingBaseIndex, indexLoRABindingBase).
		WithInterceptorFuncs(forbidModelHub).
		Build()

	r := &LoRABindingReconciler{
		Client:                 cl,
		APIReader:              cl,
		Scheme:                 s,
		DisableModelHubAdapter: true,
	}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "team-a", Name: "lora-pvc"},
	}); err != nil {
		t.Fatalf("LoRABinding reconcile with ModelHub disabled: %v", err)
	}
	var updated v1.LoRABinding
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "lora-pvc"}, &updated); err != nil {
		t.Fatal(err)
	}
	if updated.Status.Phase != v1.LoRAPhaseActive {
		t.Fatalf("phase = %s (%s), want Active", updated.Status.Phase, updated.Status.Message)
	}

	// Validator with DisableModelHubAdapter=true must also admit without touching ModelHub.
	val := &LoRABindingValidator{Reader: cl, DisableModelHubAdapter: true}
	if _, err := val.ValidateCreate(context.Background(), binding); err != nil {
		t.Fatalf("LoRABindingValidator with ModelHub disabled rejected valid binding: %v", err)
	}
}

func TestCanaryReadinessDoesNotPollutePrimaryAndPDRouterGatesReady(t *testing.T) {
	s := hardeningTestScheme(t)

	t.Run("BUG-04 canary ready replicas never mark 0-ready primary as Ready", func(t *testing.T) {
		svc := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "canary-svc", Namespace: "team-a", UID: "uid-c1", Generation: 1},
			Spec: v1.InferenceServiceSpec{
				Engine:          v1.InferEngineSpec{Image: "vllm/vllm-openai:v0.9.2"},
				Topology:        v1.InferTopologySpec{Mode: v1.TopologySingleNode, Replicas: 2},
				RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
				Rollout: &v1.RolloutSpec{
					Strategy:     v1.RolloutCanary,
					CanaryWeight: 50,
				},
			},
		}
		primaryDep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "canary-svc", Namespace: "team-a"},
			Status:     appsv1.DeploymentStatus{ReadyReplicas: 0},
		}
		canaryDep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "canary-svc-canary", Namespace: "team-a"},
			Status:     appsv1.DeploymentStatus{ReadyReplicas: 2},
		}
		cl := fake.NewClientBuilder().
			WithScheme(s).
			WithObjects(svc, primaryDep, canaryDep).
			WithStatusSubresource(svc, primaryDep, canaryDep).
			Build()
		r := &InferenceServiceReconciler{
			Client:                    cl,
			Scheme:                    s,
			DisableModelHubAdapter:    true,
			DisableWorkspaceAdapter:   true,
			DisableGatewayIntegration: true,
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{
			NamespacedName: types.NamespacedName{Namespace: "team-a", Name: "canary-svc"},
		}); err != nil {
			t.Fatal(err)
		}
		var cur v1.InferenceService
		_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "canary-svc"}, &cur)
		if cur.Status.Phase == v1.ServicePhaseReady || cur.Status.ReadyReplicas != 0 || cur.Status.CanaryReadyReplicas != 2 {
			t.Fatalf("got phase=%s ready=%d canaryReady=%d, want Starting/0/2",
				cur.Status.Phase, cur.Status.ReadyReplicas, cur.Status.CanaryReadyReplicas)
		}
	})

	t.Run("BUG-05 disaggregated router 0/1 blocks Ready phase", func(t *testing.T) {
		enabled := true
		svc := &v1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{Name: "pd-svc", Namespace: "team-a", UID: "uid-pd1", Generation: 1},
			Spec: v1.InferenceServiceSpec{
				Engine:          v1.InferEngineSpec{Image: "vllm/vllm-openai:v0.9.2"},
				RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
				Topology: v1.InferTopologySpec{
					Mode:                v1.TopologyDisaggregated,
					PrefillPool:         &v1.InferDisaggRoleSpec{Replicas: 1},
					DecodePool:          &v1.InferDisaggRoleSpec{Replicas: 1},
					DisaggregatedRouter: &v1.InferDisaggRouterSpec{Enabled: &enabled, Replicas: 1},
				},
			},
		}
		prefillDep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "pd-svc-prefill", Namespace: "team-a"},
			Status:     appsv1.DeploymentStatus{ReadyReplicas: 1},
		}
		decodeDep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "pd-svc-decode", Namespace: "team-a"},
			Status:     appsv1.DeploymentStatus{ReadyReplicas: 1},
		}
		routerDep := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: "pd-svc-pd-router", Namespace: "team-a"},
			Status:     appsv1.DeploymentStatus{ReadyReplicas: 0},
		}
		cl := fake.NewClientBuilder().
			WithScheme(s).
			WithObjects(svc, prefillDep, decodeDep, routerDep).
			WithStatusSubresource(svc, prefillDep, decodeDep, routerDep).
			Build()
		r := &InferenceServiceReconciler{
			Client:                    cl,
			Scheme:                    s,
			DisableModelHubAdapter:    true,
			DisableWorkspaceAdapter:   true,
			DisableGatewayIntegration: true,
		}
		if _, err := r.Reconcile(context.Background(), ctrl.Request{
			NamespacedName: types.NamespacedName{Namespace: "team-a", Name: "pd-svc"},
		}); err != nil {
			t.Fatal(err)
		}
		var cur v1.InferenceService
		_ = cl.Get(context.Background(), types.NamespacedName{Namespace: "team-a", Name: "pd-svc"}, &cur)
		if cur.Status.Phase == v1.ServicePhaseReady {
			t.Fatalf("expected PD service with 0/1 router to NOT be Ready, got Ready")
		}
	})
}

func TestModelRouteResolvesCustomServingPortAndZeroFallbackWeight(t *testing.T) {
	s := hardeningTestScheme(t)
	primary := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "custom-8080", Namespace: "ai"},
		Spec:       v1.InferenceServiceSpec{Engine: v1.InferEngineSpec{Image: "img", ServingPort: 8080}},
		Status:     v1.InferenceServiceStatus{Phase: v1.ServicePhaseReady, ReadyReplicas: 1},
	}
	backup := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "backup-9090", Namespace: "ai"},
		Spec:       v1.InferenceServiceSpec{Engine: v1.InferEngineSpec{Image: "img", ServingPort: 9090}},
		Status:     v1.InferenceServiceStatus{Phase: v1.ServicePhaseReady, ReadyReplicas: 1},
	}
	route := &v1.ModelRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "rt-port", Namespace: "ai", Generation: 1},
		Spec: v1.ModelRouteSpec{
			ModelName: "custom-model",
			Backends: []v1.RouteBackend{
				{ServiceRef: v1.ObjectRef{Name: "custom-8080"}, BackendKind: v1.RouteBackendService, Weight: 100},
			},
			FallbackServiceRef:  &v1.ObjectRef{Name: "backup-9090"},
			FallbackBackendKind: v1.RouteBackendService,
		},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(primary, backup, route).WithStatusSubresource(route).Build()
	r := &ModelRouteReconciler{Client: cl, APIReader: cl, Scheme: s}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "ai", Name: "rt-port"},
	}); err != nil {
		t.Fatalf("ModelRoute reconcile: %v", err)
	}
	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(schema.GroupVersionKind{Group: "gateway.networking.k8s.io", Version: "v1", Kind: "HTTPRoute"})
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ai", Name: inferpack.HTTPRouteName("rt-port")}, hr); err != nil {
		t.Fatal(err)
	}
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	brefs := rules[0].(map[string]any)["backendRefs"].([]any)
	if brefs[0].(map[string]any)["port"] != int64(8080) {
		t.Fatalf("primary port = %v, want 8080", brefs[0].(map[string]any)["port"])
	}
	if brefs[1].(map[string]any)["port"] != int64(9090) || brefs[1].(map[string]any)["weight"] != int64(0) {
		t.Fatalf("fallback = %+v, want port=9090 weight=0", brefs[1])
	}
}

func TestRolloutChannelRejectsFQDNAndPreservesConfigMapOnTransientFault(t *testing.T) {
	s := hardeningTestScheme(t)
	pool := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "rl-pool", Namespace: "rl"},
		Spec:       v1.InferenceServiceSpec{PoolMode: v1.PoolModeRLRollout, Engine: v1.InferEngineSpec{Image: "img", ServingPort: 8000}},
	}
	ready := true
	fqdnSlice := &discoveryv1.EndpointSlice{
		ObjectMeta:  metav1.ObjectMeta{Name: "rl-pool-fqdn", Namespace: "rl", Labels: map[string]string{discoveryv1.LabelServiceName: "rl-pool"}},
		AddressType: discoveryv1.AddressTypeFQDN,
		Endpoints:   []discoveryv1.Endpoint{{Addresses: []string{"169.254.169.254.evil.local"}, Conditions: discoveryv1.EndpointConditions{Ready: &ready}}},
	}
	ipSlice := &discoveryv1.EndpointSlice{
		ObjectMeta:  metav1.ObjectMeta{Name: "rl-pool-ip", Namespace: "rl", Labels: map[string]string{discoveryv1.LabelServiceName: "rl-pool"}},
		AddressType: discoveryv1.AddressTypeIPv4,
		Endpoints: []discoveryv1.Endpoint{{
			Addresses:  []string{"10.244.0.9"},
			Conditions: discoveryv1.EndpointConditions{Ready: &ready},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Name: "rl-pool-0"},
		}},
	}
	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(pool, fqdnSlice, ipSlice).Build()
	r := &RolloutChannelReconciler{Client: cl, APIReader: cl, Scheme: s}
	eps, err := r.resolveRolloutEndpoints(context.Background(), "rl", pool)
	if err != nil {
		t.Fatal(err)
	}
	if len(eps) != 1 || eps[0] != "http://10.244.0.9:8000" {
		t.Fatalf("endpoints = %v, want only IPv4 Pod IP [http://10.244.0.9:8000]", eps)
	}

	// Transient Drain error must preserve existing <name>-rollout ConfigMap and requeue.
	ch := &v1.RolloutChannel{
		ObjectMeta: metav1.ObjectMeta{Name: "ch1", Namespace: "rl", UID: "uid-ch1", Generation: 1},
		Spec: v1.RolloutChannelSpec{
			TrainTaskRef:        v1.ObjectRef{Name: "job-1"},
			RolloutServiceRef:   v1.ObjectRef{Name: "rl-pool"},
			TargetPolicyVersion: "step-2",
		},
	}
	existingCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "ch1-rollout",
			Namespace:       "rl",
			OwnerReferences: []metav1.OwnerReference{{APIVersion: "infer.scclabs.dev/v1alpha1", Kind: "RolloutChannel", Name: "ch1", UID: "uid-ch1", Controller: new(true)}},
		},
		Data: map[string]string{"channel.json": `{"policyVersion":"step-1"}`},
	}
	cl2 := fake.NewClientBuilder().WithScheme(s).WithObjects(pool, ipSlice, ch, existingCM).WithStatusSubresource(ch).Build()
	r2 := &RolloutChannelReconciler{Client: cl2, APIReader: cl2, Scheme: s, Coordinator: failingRolloutCoord{}}
	res, err := r2.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "rl", Name: "ch1"}})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.RequeueAfter <= 0 {
		t.Fatalf("expected transient retry RequeueAfter > 0")
	}
	var stillThere corev1.ConfigMap
	if err := cl2.Get(context.Background(), types.NamespacedName{Namespace: "rl", Name: "ch1-rollout"}, &stillThere); err != nil {
		t.Fatalf("expected existing rollout ConfigMap to be preserved on transient fault: %v", err)
	}
}

type failingRolloutCoord struct{}

func (failingRolloutCoord) Drain(context.Context, rollout.SyncRequest) error {
	return errors.New("timeout")
}
func (failingRolloutCoord) SyncWeights(context.Context, rollout.SyncRequest) error { return nil }
func (failingRolloutCoord) FlushCache(context.Context, rollout.SyncRequest) error  { return nil }

func TestPodAndNodeIndexesConcurrentO1AndShardOrdinal(t *testing.T) {
	if got := ResolveShardID(-1, "infersvc-3"); got != 3 {
		t.Fatalf("ResolveShardID(-1, infersvc-3) = %d, want 3", got)
	}
	if got := ResolveShardID(2, "infersvc-0"); got != 2 {
		t.Fatalf("ResolveShardID(2, infersvc-0) = %d, want 2", got)
	}

	podIdx := NewPodHealthIndex()
	podIdx.MarkInitialized()
	nodeIdx := NewNodeHealthIndex()
	nodeIdx.MarkInitialized()

	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 50 {
				nodeName := fmt.Sprintf("node-%d", i%5)
				svcName := fmt.Sprintf("svc-%d", (worker*50+i)%20)
				pod := &corev1.Pod{
					ObjectMeta: metav1.ObjectMeta{
						Name:      fmt.Sprintf("pod-%d-%d", worker, i),
						Namespace: "ns-a",
						Labels: map[string]string{
							v1.LabelService: svcName,
							v1.LabelRole:    "serving",
						},
					},
					Spec:   corev1.PodSpec{NodeName: nodeName},
					Status: corev1.PodStatus{Phase: corev1.PodRunning},
				}
				podIdx.Upsert(pod)
				nodeIdx.Upsert(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: nodeName}})
				_, _ = podIdx.Summary("ns-a", svcName)
				_ = podIdx.ServicesOnNode(nodeName)
				_, _ = nodeIdx.Get(nodeName)
			}
		}(g)
	}
	wg.Wait()

	if len(podIdx.ServicesOnNode("node-0")) == 0 {
		t.Fatal("expected services indexed on node-0")
	}
}

func BenchmarkPodHealthIndexSummary_10000Pods(b *testing.B) {
	idx := NewPodHealthIndex()
	idx.MarkInitialized()
	for i := range 10000 {
		idx.Upsert(&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("pod-%d", i),
				Namespace: fmt.Sprintf("ns-%d", i%50),
				Labels: map[string]string{
					v1.LabelService: fmt.Sprintf("svc-%d", i%2500),
					v1.LabelRole:    "serving",
				},
			},
			Spec:   corev1.PodSpec{NodeName: fmt.Sprintf("node-%d", i%100)},
			Status: corev1.PodStatus{Phase: corev1.PodRunning},
		})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_, nodes := idx.Summary("ns-0", "svc-0")
		if len(nodes) == 0 {
			b.Fatal("expected host nodes")
		}
	}
}
