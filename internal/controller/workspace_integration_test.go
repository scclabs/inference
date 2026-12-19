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
	"encoding/json"
	"errors"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/adapters/modelhub"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// workspaceServicePolicyInterceptor simulates Workspace's workspace-service-policy
// ValidatingAdmissionPolicy, rejecting any non-ClusterIP Service (such as Shared EPP
// cross-namespace ExternalName bridge Services) with 403 Forbidden.
func workspaceServicePolicyInterceptor(applyCounter *atomic.Int64) interceptor.Funcs {
	return interceptor.Funcs{
		Apply: func(ctx context.Context, c client.WithWatch, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
			if applyCounter != nil {
				applyCounter.Add(1)
			}
			raw, err := json.Marshal(obj)
			if err == nil {
				var probe struct {
					Kind     string `json:"kind"`
					Metadata struct {
						Name string `json:"name"`
					} `json:"metadata"`
					Spec struct {
						Type string `json:"type"`
					} `json:"spec"`
				}
				if json.Unmarshal(raw, &probe) == nil &&
					probe.Kind == "Service" &&
					probe.Spec.Type != "" &&
					probe.Spec.Type != string(corev1.ServiceTypeClusterIP) {
					return apierrors.NewForbidden(
						schema.GroupResource{Group: "", Resource: "services"},
						probe.Metadata.Name,
						errors.New("Only ClusterIP Services are allowed in Workspace namespaces; expose services via platform Ingress or Gateway"),
					)
				}
			}
			return c.Apply(ctx, obj, opts...)
		},
	}
}

func workspaceIntegrationScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := modelhubScheme(t)
	for _, gvk := range []schema.GroupVersionKind{
		{Group: "gateway.networking.k8s.io", Version: "v1", Kind: "HTTPRoute"},
		{Group: "inference.networking.k8s.io", Version: "v1", Kind: "InferencePool"},
		{Group: "inference.networking.x-k8s.io", Version: "v1alpha2", Kind: "InferenceObjective"},
	} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(
			schema.GroupVersionKind{Group: gvk.Group, Version: gvk.Version, Kind: gvk.Kind + "List"},
			&unstructured.UnstructuredList{},
		)
	}
	return s
}

// PLAT-011 + PLAT-009 + PLAT-010 end-to-end Workspace integration test:
//  1. While ClusterModel is Preparing, Reconcile persists WarmingCache + RequeueAfter=15s
//     BEFORE attempting any EPP/Service/Deployment/InferencePool applies (even when
//     EPPMode=Shared and workspace-service-policy forbids ExternalName Services).
//  2. Once ClusterModel becomes Ready, Shared EPP ExternalName Service Forbidden triggers
//     graceful fallback to EPPMode=Disabled (Warning Event SharedEPPBlockedByPolicy,
//     ClusterIP Service + Deployment created, no InferencePool, empty EPP/Pool status).
//  3. Steady-state fingerprint-hit reconciles preserve empty Pool/EPP status with 0 applies.
//  4. ModelRoute targeting that InferenceService with omitted backendKind automatically
//     renders a Service backendRef (not a nonexistent InferencePool) and emits parentRefs[0]
//     with gateway-system/shared + sectionName: https!
func TestWorkspaceEndToEndWarmingCacheSharedEPPFallbackAndModelRoute(t *testing.T) {
	ctx := context.Background()
	s := workspaceIntegrationScheme(t)

	ns := &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "infra-llm",
			Labels: map[string]string{"modelhub.scclabs.dev/enabled": "true"},
		},
	}
	pool := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": modelhub.APIGroup + "/" + modelhub.APIVersion,
		"kind":       modelhub.KindClusterModelPool,
		"metadata":   map[string]any{"name": "public-vast"},
		"spec": map[string]any{
			"purpose": "Public",
			"namespaceSelector": map[string]any{
				"matchLabels": map[string]any{"modelhub.scclabs.dev/enabled": "true"},
			},
		},
	}}
	pool.SetGroupVersionKind(inferServicGVK(modelhub.KindClusterModelPool))

	cm := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": modelhub.APIGroup + "/" + modelhub.APIVersion,
		"kind":       modelhub.KindClusterModel,
		"metadata":   map[string]any{"name": "qwen4-35b-a3b"},
		"spec": map[string]any{
			"displayName": "Qwen4-35B-A3B",
			"poolRef":     "public-vast",
			"versions": []any{
				map[string]any{"version": "v1", "state": "Preparing"},
			},
		},
	}}
	cm.SetGroupVersionKind(inferServicGVK(modelhub.KindClusterModel))

	svc := &v1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen4-35b-a3b-eval", Namespace: "infra-llm", UID: "uid-eval", Generation: 1},
		Spec: v1.InferenceServiceSpec{
			DesiredState: v1.DesiredStateRunning,
			PoolMode:     v1.PoolModeDedicatedTenant,
			ModelRef:     v1.ModelRef{Name: "qwen4-35b-a3b", Version: "v1"},
			Engine:       v1.InferEngineSpec{Type: v1.EngineVLLM, Image: testEngineImage, ServingPort: 8000},
			Topology:     v1.InferTopologySpec{Mode: v1.TopologySingleNode, Replicas: 1, ResourcesPerWorker: v1.WorkerResources{GPUs: 4}},
		},
	}

	route := &v1.ModelRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "infra-llm-route", Namespace: "infra-llm", UID: "uid-route", Generation: 1},
		Spec: v1.ModelRouteSpec{
			ModelName:  "infra-llm/qwen4-35b-a3b",
			Visibility: v1.RouteVisibilityPublic,
			GatewayRef: &v1.ObjectRef{Name: "shared", Namespace: "gateway-system"},
			Hostnames:  []string{"qwen4.infra-llm.dev1.bz1.paratera.com"},
			Backends: []v1.RouteBackend{
				{ServiceRef: v1.ObjectRef{Name: "qwen4-35b-a3b-eval"}, Weight: 100},
			},
		},
	}

	var applies atomic.Int64
	cl := fake.NewClientBuilder().WithScheme(s).
		WithStatusSubresource(svc, route).
		WithIndex(&v1.LoRABinding{}, loRABindingBaseIndex, indexLoRABindingBase).
		WithIndex(&corev1.Pod{}, podServiceIndex, indexPodService).
		WithObjects(ns, pool, cm, svc, route).
		WithInterceptorFuncs(workspaceServicePolicyInterceptor(&applies)).
		Build()

	recorder := events.NewFakeRecorder(16)
	svcRec := &InferenceServiceReconciler{
		Client:                  cl,
		APIReader:               cl,
		Scheme:                  s,
		Recorder:                recorder,
		Fingerprints:            NewFingerprintCache(),
		DefaultEPPMode:          v1.EPPModeShared,
		SharedEPPServiceRef:     &v1.ObjectRef{Namespace: "infersvc-system", Name: "infersvc-shared-epp"},
		DisableWorkspaceAdapter: true,
		DisableKEDAIntegration:  true,
		DisableGangIntegration:  true,
		Now:                     func() time.Time { return time.Unix(1700000000, 0) },
	}
	svcReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "infra-llm", Name: "qwen4-35b-a3b-eval"}}

	// --- Step 1 (PLAT-011): ClusterModel Preparing -> WarmingCache persisted with 0 applies ---
	res, err := svcRec.Reconcile(ctx, svcReq)
	if err != nil {
		t.Fatalf("PLAT-011 reconcile while Preparing failed: %v", err)
	}
	if res.RequeueAfter != warmingCacheRequeue {
		t.Fatalf("RequeueAfter = %v, want %v", res.RequeueAfter, warmingCacheRequeue)
	}
	if got := applies.Load(); got != 0 {
		t.Fatalf("expected 0 child resource applies while WarmingCache with no existing workload, got %d", got)
	}
	var gotSvc v1.InferenceService
	if err := cl.Get(ctx, svcReq.NamespacedName, &gotSvc); err != nil {
		t.Fatalf("get svc: %v", err)
	}
	if gotSvc.Status.Phase != v1.ServicePhaseWarmingCache {
		t.Fatalf("phase = %q, want %q", gotSvc.Status.Phase, v1.ServicePhaseWarmingCache)
	}
	if gotSvc.Status.InferencePoolName != "" || gotSvc.Status.EPPServiceEndpoint != "" {
		t.Fatalf("expected empty InferencePool/EPP status during WarmingCache, got pool=%q epp=%q",
			gotSvc.Status.InferencePoolName, gotSvc.Status.EPPServiceEndpoint)
	}

	// --- Step 2 (PLAT-009): ClusterModel Ready -> ExternalName Forbidden triggers graceful fallback ---
	cm.Object["spec"].(map[string]any)["defaultVersion"] = "v1"
	cm.Object["spec"].(map[string]any)["versions"] = []any{
		map[string]any{"version": "v1", "state": "Ready", "digest": "sha256:qwen4v1"},
	}
	if err := cl.Update(ctx, cm); err != nil {
		t.Fatalf("update ClusterModel Ready: %v", err)
	}

	if _, err := svcRec.Reconcile(ctx, svcReq); err != nil {
		t.Fatalf("PLAT-009 reconcile with SharedEPP Forbidden failed: %v", err)
	}
	if err := cl.Get(ctx, svcReq.NamespacedName, &gotSvc); err != nil {
		t.Fatalf("get svc after Ready: %v", err)
	}
	if gotSvc.Status.Phase != v1.ServicePhaseStarting {
		t.Fatalf("phase = %q, want Starting", gotSvc.Status.Phase)
	}
	if gotSvc.Status.InferencePoolName != "" || gotSvc.Status.EPPServiceEndpoint != "" {
		t.Fatalf("expected empty pool/epp after SharedEPP fallback, got pool=%q epp=%q",
			gotSvc.Status.InferencePoolName, gotSvc.Status.EPPServiceEndpoint)
	}
	poolCond := meta.FindStatusCondition(gotSvc.Status.Conditions, "InferencePoolReady")
	if poolCond == nil || poolCond.Status != metav1.ConditionFalse || poolCond.Reason != condReasonSharedEPPBlocked {
		t.Fatalf("InferencePoolReady = %+v, want False/%s", poolCond, condReasonSharedEPPBlocked)
	}

	// Warning event emitted for SharedEPPBlockedByPolicy.
	var sawBlockedEvent bool
	for len(recorder.Events) > 0 {
		ev := <-recorder.Events
		if strings.Contains(ev, condReasonSharedEPPBlocked) {
			sawBlockedEvent = true
		}
	}
	if !sawBlockedEvent {
		t.Fatalf("expected Warning Event containing %s", condReasonSharedEPPBlocked)
	}

	// ClusterIP Service and Deployment created; ExternalName Service and InferencePool NOT created.
	var clusterIPSvc corev1.Service
	if err := cl.Get(ctx, svcReq.NamespacedName, &clusterIPSvc); err != nil {
		t.Fatalf("expected ClusterIP Service created: %v", err)
	}
	var dep appsv1.Deployment
	if err := cl.Get(ctx, svcReq.NamespacedName, &dep); err != nil {
		t.Fatalf("expected Deployment created: %v", err)
	}
	var extSvc corev1.Service
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "infra-llm", Name: inferpack.EPPName(svc.Name)}, &extSvc); !apierrors.IsNotFound(err) {
		t.Fatalf("expected ExternalName Service absent, got err=%v", err)
	}
	ipool := &unstructured.Unstructured{}
	ipool.SetGroupVersionKind(inferencePoolGVK)
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "infra-llm", Name: inferpack.InferencePoolName(svc.Name)}, ipool); !apierrors.IsNotFound(err) {
		t.Fatalf("expected InferencePool absent after SharedEPP fallback, got err=%v", err)
	}

	// --- Step 3: Steady-state fingerprint-hit reconcile preserves empty pool/epp with 0 applies ---
	applies.Store(0)
	if _, err := svcRec.Reconcile(ctx, svcReq); err != nil {
		t.Fatalf("steady-state reconcile: %v", err)
	}
	if got := applies.Load(); got != 0 {
		t.Fatalf("expected 0 applies on steady-state fingerprint hit, got %d", got)
	}
	if err := cl.Get(ctx, svcReq.NamespacedName, &gotSvc); err != nil {
		t.Fatalf("get svc steady-state: %v", err)
	}
	if gotSvc.Status.InferencePoolName != "" || gotSvc.Status.EPPServiceEndpoint != "" {
		t.Fatalf("steady-state reconcile clobbered empty pool/epp: pool=%q epp=%q",
			gotSvc.Status.InferencePoolName, gotSvc.Status.EPPServiceEndpoint)
	}

	// --- Step 4 (PLAT-009 + PLAT-010): ModelRoute renders Service backend + parentRef sectionName ---
	routeRec := &ModelRouteReconciler{
		Client:                    cl,
		APIReader:                 cl,
		Scheme:                    s,
		DefaultEPPMode:            v1.EPPModeShared,
		DefaultGatewayName:        "shared",
		DefaultGatewayNamespace:   "gateway-system",
		DefaultGatewaySectionName: "https",
	}
	routeReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "infra-llm", Name: "infra-llm-route"}}
	if _, err := routeRec.Reconcile(ctx, routeReq); err != nil {
		t.Fatalf("ModelRoute reconcile failed: %v", err)
	}
	var gotRoute v1.ModelRoute
	if err := cl.Get(ctx, routeReq.NamespacedName, &gotRoute); err != nil {
		t.Fatalf("get ModelRoute: %v", err)
	}
	if gotRoute.Status.Phase != v1.ModelRouteReady {
		t.Fatalf("ModelRoute phase = %q (%s), want Ready", gotRoute.Status.Phase, gotRoute.Status.Message)
	}

	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(schema.GroupVersionKind{Group: "gateway.networking.k8s.io", Version: "v1", Kind: "HTTPRoute"})
	if err := cl.Get(ctx, types.NamespacedName{Namespace: "infra-llm", Name: inferpack.HTTPRouteName(route.Name)}, hr); err != nil {
		t.Fatalf("get HTTPRoute: %v", err)
	}
	parentRefs, _, _ := unstructured.NestedSlice(hr.Object, "spec", "parentRefs")
	if len(parentRefs) != 1 {
		t.Fatalf("parentRefs = %+v, want 1", parentRefs)
	}
	p0 := parentRefs[0].(map[string]any)
	if p0["name"] != "shared" || p0["namespace"] != "gateway-system" || p0["sectionName"] != "https" {
		t.Fatalf("parentRefs[0] = %+v, want shared/gateway-system sectionName=https", p0)
	}
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	brefs := rules[0].(map[string]any)["backendRefs"].([]any)
	b0 := brefs[0].(map[string]any)
	if b0["name"] != "qwen4-35b-a3b-eval" || b0["kind"] != nil {
		t.Fatalf("backendRefs[0] = %+v, want ClusterIP Service fallback (no InferencePool kind)", b0)
	}
}

func TestHelmChartGatewayDefaultFlags(t *testing.T) {
	helmBin, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm binary not found in PATH")
	}
	chartDir := filepath.Join("..", "..", "charts", "infersvc")
	cmd := exec.Command(helmBin, "template", "infersvc", chartDir,
		"--namespace", "infersvc-system",
		"--set", "gateway.defaultName=shared",
		"--set", "gateway.defaultNamespace=gateway-system",
		"--set", "gateway.defaultSectionName=https",
		"-s", "templates/deployment.yaml",
	)
	out, cmdErr := cmd.CombinedOutput()
	if cmdErr != nil {
		t.Fatalf("helm template failed: %v\n%s", cmdErr, string(out))
	}
	rendered := string(out)
	for _, want := range []string{
		"--default-gateway-name=shared",
		"--default-gateway-namespace=gateway-system",
		"--default-gateway-section-name=https",
	} {
		if !strings.Contains(rendered, want) {
			t.Errorf("rendered deployment missing %q", want)
		}
	}
}
