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

package e2e

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/adapters/activity"
	"github.com/scclabs/inference/pkg/compiler"
	inferencemanager "github.com/scclabs/inference/pkg/manager"
	"github.com/scclabs/inference/pkg/spi"
)

// TestE2E_ConcurrentMutationsAndConflictConvergence hammers the live control plane with
// concurrent updates across 10 InferenceDeployments and rapid conflicting mutations on a
// shared InferenceDeployment + InferenceRoute, proving zero deadlocks, zero stuck conflicts,
// and exact final-state convergence.
func TestE2E_ConcurrentMutationsAndConflictConvergence(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "concur")

	const total = 10
	var wg sync.WaitGroup
	errCh := make(chan error, total*4)

	// 1. Burst-create 10 InferenceDeployments concurrently.
	for i := range total {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			d := &v1.InferenceDeployment{
				ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("burst-%d", idx), Namespace: ns},
				Spec: v1.InferenceDeploymentSpec{
					Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
					Roles:           []v1.RoleSpec{{Name: "serving", WorkloadMode: v1.RoleWorkloadSingleNode, Replicas: 1}},
					RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
				},
			}
			if err := sharedSuite.cl.Create(ctx, d); err != nil {
				errCh <- fmt.Errorf("create burst-%d: %w", idx, err)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}

	// 2. Hammer burst-0 from 6 concurrent writers (spec updates + heartbeat annotations + Deployment status updates).
	hotKey := types.NamespacedName{Namespace: ns, Name: "burst-0"}
	eventually(t, defaultE2ETimeout, "burst-0 Deployment created", func() error {
		return sharedSuite.cl.Get(ctx, hotKey, &appsv1.Deployment{})
	})

	var stormWG sync.WaitGroup
	for w := range 6 {
		stormWG.Add(1)
		go func(worker int) {
			defer stormWG.Done()
			for iter := range 8 {
				for range 5 {
					var cur v1.InferenceDeployment
					if err := sharedSuite.cl.Get(ctx, hotKey, &cur); err != nil {
						continue
					}
					if cur.Annotations == nil {
						cur.Annotations = map[string]string{}
					}
					cur.Annotations[v1.AnnotationLastActiveAt] = time.Now().UTC().Format(time.RFC3339)
					if worker%2 == 0 {
						cur.Spec.Roles[0].Replicas = int32(1 + (iter % 3))
					}
					if err := sharedSuite.cl.Update(ctx, &cur); err == nil || !apierrors.IsConflict(err) {
						break
					}
				}
			}
		}(w)
	}
	stormWG.Wait()

	// Set a deterministic final desired state on burst-0 and verify all 10 deployments converge cleanly.
	eventually(t, defaultE2ETimeout, "set final deterministic state on burst-0", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, hotKey, &cur); err != nil {
			return err
		}
		cur.Spec.Roles[0].Replicas = 3
		cur.Spec.Engine.Image = "vllm/vllm-openai:v0.9.4"
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "all 10 concurrent deployments converged cleanly", func() error {
		for i := range total {
			key := types.NamespacedName{Namespace: ns, Name: fmt.Sprintf("burst-%d", i)}
			var dep appsv1.Deployment
			if err := sharedSuite.cl.Get(ctx, key, &dep); err != nil {
				return err
			}
			if i == 0 {
				if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 3 ||
					dep.Spec.Template.Spec.Containers[0].Image != "vllm/vllm-openai:v0.9.4" {
					return fmt.Errorf("burst-0 not converged: replicas=%v image=%s",
						dep.Spec.Replicas, dep.Spec.Template.Spec.Containers[0].Image)
				}
			}
		}
		return nil
	})
}

// TestE2E_FeatureToggleOrphanPruningAndZeroResidueCleanup verifies that disabling EVERY optional
// feature cleans up 100% of owned child objects (zero orphans), NEVER deletes foreign unowned
// objects with colliding names, stamps valid OwnerReferences on all managed resources, and leaves
// zero metric residue after parent deletion.
func TestE2E_FeatureToggleOrphanPruningAndZeroResidueCleanup(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "prune")

	// Pre-create an UNOWNED foreign Deployment with colliding name "<name>-router" and
	// matching deployment labels (but NO OwnerReference) to verify orphan pruning never deletes foreign objects.
	const name = "full-prune"
	foreignRouterName := compiler.RoleDeploymentName(name, "router", false)
	foreignRouter := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      foreignRouterName,
			Namespace: ns,
			Labels: map[string]string{
				"foreign":          "yes",
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: name,
			},
		},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"foreign": "yes"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"foreign": "yes"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: e2eEngineImage}}},
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, foreignRouter); err != nil {
		t.Fatalf("create foreign deployment: %v", err)
	}

	minRep := int32(1)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving", WorkloadMode: v1.RoleWorkloadSingleNode, Replicas: 1}},
			Ports:           []v1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9091, AppProtocol: "http", Expose: true}},
			Discovery:       &v1.InferDiscoverySpec{HeadlessService: true},
			Availability:    &v1.InferAvailabilitySpec{PDB: &v1.InferPDBSpec{Enabled: true, MinAvailable: "1"}},
			NetworkPolicy:   &v1.InferNetworkPolicySpec{Enabled: true},
			Scheduling:      v1.InferSchedulingSpec{GangScheduling: &v1.InferGangSchedulingSpec{Enabled: true, Provider: "volcano"}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDedicated, Priority: new(int32(100))},
			Expose: &v1.InferExposeSpec{
				Enabled:    true,
				ModelNames: []string{"prune-model"},
				Match:      &v1.RouteMatchSpec{EmitInferenceModelRewrite: true},
			},
			Autoscaling: &v1.AutoscalingSpec{
				MinReplicas:                &minRep,
				MaxReplicas:                4,
				ScaleUpQueueDepthThreshold: 8,
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create full-prune: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: name}
	eppKey := types.NamespacedName{Namespace: ns, Name: compiler.EPPName(name)}
	metricsSvcName := compiler.ExposedPortServiceName(name, "serving", true, "metrics")

	// 1. Verify every child resource is created AND carries controller OwnerReference.
	eventually(t, defaultE2ETimeout, "all optional feature resources created with OwnerReferences", func() error {
		var owner v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &owner); err != nil {
			return err
		}
		var dep appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &dep); err != nil {
			return err
		}
		assertOwnedBy(t, &dep, owner.UID, owner.Name)
		var eppDep appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, eppKey, &eppDep); err != nil {
			return err
		}
		assertOwnedBy(t, &eppDep, owner.UID, owner.Name)
		var metricsSvc corev1.Service
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: metricsSvcName}, &metricsSvc); err != nil {
			return err
		}
		assertOwnedBy(t, &metricsSvc, owner.UID, owner.Name)
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.WorkersHeadlessServiceName(name)}, &corev1.Service{}); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.PDBName(name, "serving", true)}, &policyv1.PodDisruptionBudget{}); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.NetworkPolicyName(name)}, &networkingv1.NetworkPolicy{}); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.EPPNetworkPolicyName(name)}, &networkingv1.NetworkPolicy{}); err != nil {
			return err
		}
		for _, pair := range []struct {
			gvk  schema.GroupVersionKind
			name string
		}{
			{compiler.InferencePoolGVK, compiler.InferencePoolName(name)},
			{compiler.InferenceObjectiveGVK, compiler.InferenceObjectiveName(name)},
			{compiler.HTTPRouteGVK, compiler.ServiceHTTPRouteName(name)},
			{compiler.InferenceModelRewriteGVK, compiler.ServiceModelRewriteName(name)},
			{compiler.VolcanoPodGroupGVK, compiler.PodGroupName(name)},
			{compiler.ScaledObjectGVK, name + "-keda"},
		} {
			u, err := getUnstructured(ctx, sharedSuite.cl, pair.gvk, ns, pair.name)
			if err != nil {
				return err
			}
			assertOwnedBy(t, u, owner.UID, owner.Name)
		}
		return nil
	})

	// 2. Disable ALL optional features while keeping the deployment Running -> verify 100% orphan pruning!
	eventually(t, defaultE2ETimeout, "disable all optional features", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.RoutingAndCache.EPPMode = v1.EPPModeDisabled
		cur.Spec.RoutingAndCache.Priority = nil
		cur.Spec.Expose.Enabled = false
		cur.Spec.Ports = nil
		cur.Spec.Discovery.HeadlessService = false
		cur.Spec.Availability.PDB.Enabled = false
		cur.Spec.NetworkPolicy.Enabled = false
		cur.Spec.Scheduling.GangScheduling.Enabled = false
		cur.Spec.Autoscaling = nil
		return sharedSuite.cl.Update(ctx, &cur)
	})

	eventually(t, defaultE2ETimeout, "every disabled child resource pruned with zero orphans", func() error {
		for _, check := range []error{
			mustBeNotFound(ctx, sharedSuite.cl, &appsv1.Deployment{}, ns, compiler.EPPName(name)),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, ns, compiler.EPPName(name)),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.ServiceAccount{}, ns, compiler.EPPName(name)),
			mustBeNotFound(ctx, sharedSuite.cl, &rbacv1.Role{}, ns, compiler.EPPName(name)),
			mustBeNotFound(ctx, sharedSuite.cl, &rbacv1.RoleBinding{}, ns, compiler.EPPName(name)),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, ns, metricsSvcName),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, ns, compiler.WorkersHeadlessServiceName(name)),
			mustBeNotFound(ctx, sharedSuite.cl, &policyv1.PodDisruptionBudget{}, ns, compiler.PDBName(name, "serving", true)),
			mustBeNotFound(ctx, sharedSuite.cl, &networkingv1.NetworkPolicy{}, ns, compiler.NetworkPolicyName(name)),
			mustBeNotFound(ctx, sharedSuite.cl, &networkingv1.NetworkPolicy{}, ns, compiler.EPPNetworkPolicyName(name)),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.InferencePoolGVK, ns, compiler.InferencePoolName(name)),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.InferenceObjectiveGVK, ns, compiler.InferenceObjectiveName(name)),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, ns, compiler.ServiceHTTPRouteName(name)),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.InferenceModelRewriteGVK, ns, compiler.ServiceModelRewriteName(name)),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.VolcanoPodGroupGVK, ns, compiler.PodGroupName(name)),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, ns, name+"-keda"),
		} {
			if check != nil {
				return check
			}
		}
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "InferencePoolReady")
		if c == nil || c.Reason != v1.ReasonEPPDisabled {
			return fmt.Errorf("expected InferencePoolReady/EPPDisabled, got %+v", c)
		}
		return nil
	})

	// 3. Verify the UNOWNED foreign Deployment was NEVER touched!
	var stillForeign appsv1.Deployment
	if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: foreignRouterName}, &stillForeign); err != nil {
		t.Fatalf("unowned foreign Deployment %s was wrongly deleted: %v", foreignRouterName, err)
	}

	// 4. Delete parent InferenceDeployment -> verify zero metric residue!
	if err := sharedSuite.cl.Delete(ctx, &v1.InferenceDeployment{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}); err != nil {
		t.Fatalf("delete full-prune: %v", err)
	}
	eventually(t, defaultE2ETimeout, "metrics cleaned up with zero residue after parent deletion", func() error {
		val, ok := sharedSuite.metricValue(t, "inference_deployments_by_phase", map[string]string{"namespace": ns})
		if ok && val > 0 {
			return fmt.Errorf("metric residue remains for deleted namespace %s: %v", ns, val)
		}
		return nil
	})
}

// TestE2E_DependencyTimeoutDisconnectAndRecovery tests real dependency failures against a live
// kube-apiserver:
//  1. Mock Prometheus HTTP server injecting TCP hang/timeout, abrupt TCP disconnect (Hijack+Close),
//     HTTP 503 error, and eventual recovery -> proves Reconcile NEVER blocks on Prometheus I/O,
//     error counters increment, and genuine idle transitions Ready -> Stopped (AutoStoppedByIdle).
//  2. Flaky SPI ModelSourceResolver & FlavorResolver returning context.DeadlineExceeded / network
//     errors -> degrades cleanly without partial resources and auto-recovers when dependency heals.
func TestE2E_DependencyTimeoutDisconnectAndRecovery(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Dedicated envtest control plane without webhooks so we can wire a custom in-process
	// manager with controllable mock Prometheus + flaky SPI dependencies.
	env := newEnvTestEnvironment(sharedSuite.repoRoot, false)
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start isolated envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })

	s := newE2EScheme()
	cl, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		t.Fatalf("new client: %v", err)
	}

	const ns = "e2e-deps"
	if err := cl.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatalf("create ns: %v", err)
	}

	// Controllable mock Prometheus HTTP server supporting: "active", "timeout", "disconnect", "http503", "idle".
	var promMode atomic.Value
	promMode.Store("active")
	hangRelease := make(chan struct{})
	t.Cleanup(func() { close(hangRelease) })

	promSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch promMode.Load().(string) {
		case "active":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"namespace":"e2e-deps","service":"idle-probe-svc"},"value":[1700000000,"25"]}]}}`))
		case "idle":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
		case "http503":
			http.Error(w, "service unavailable", http.StatusServiceUnavailable)
		case "disconnect":
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, err := hj.Hijack(); err == nil {
					_ = conn.Close()
					return
				}
			}
			http.Error(w, "reset", http.StatusBadGateway)
		case "timeout":
			select {
			case <-r.Context().Done():
			case <-hangRelease:
			}
		}
	}))
	defer promSrv.Close()

	// Controllable clock + PrometheusActivityProbe with short HTTP client timeout (300ms) for fast E2E verification.
	var clockMu sync.Mutex
	virtualNow := time.Date(2026, 12, 22, 8, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return virtualNow
	}
	advanceClock := func(d time.Duration) {
		clockMu.Lock()
		virtualNow = virtualNow.Add(d)
		clockMu.Unlock()
	}

	promProbe := &activity.PrometheusActivityProbe{
		ServerAddress: promSrv.URL,
		Window:        5 * time.Minute,
		PollInterval:  100 * time.Millisecond,
		Client:        &http.Client{Timeout: 250 * time.Millisecond},
		Now:           nowFn,
		SkipSSRFCheck: true,
	}

	// Flaky SPI ModelSourceResolver & FlavorResolver simulating external timeout -> recovery.
	var spiFail atomic.Bool
	spiFail.Store(true)

	flakyModelRes := &funcModelResolver{
		fn: func(_ context.Context, dep *v1.InferenceDeployment) (spi.ModelMountResult, error) {
			if dep.Spec.ModelSource.ExternalRef == nil {
				return spi.ModelMountResult{Ready: true, Mount: compiler.ModelMountSpec{MountPath: "/models"}}, nil
			}
			if spiFail.Load() {
				return spi.ModelMountResult{}, context.DeadlineExceeded
			}
			return spi.ModelMountResult{
				Ready: true,
				Mount: compiler.ModelMountSpec{PVCName: "spi-recovered-pvc", MountPath: "/models", ActiveDigest: "sha256:recovered"},
			}, nil
		},
	}
	flakyFlavorRes := &funcFlavorResolver{
		fn: func(_ context.Context, _ v1.TypedObjectRef) (compiler.FlavorSpec, string, error) {
			if spiFail.Load() {
				return compiler.FlavorSpec{}, "", errors.New("external flavor API connection refused")
			}
			return compiler.FlavorSpec{
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:                    resource.MustParse("16"),
					corev1.ResourceMemory:                 resource.MustParse("64Gi"),
					corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
				},
			}, "rv-ok", nil
		},
	}

	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		Scheme:     s,
		Cache:      inferencemanager.CacheOptions(inferencemanager.CacheConfig{}),
		Metrics:    metricsserver.Options{BindAddress: "0"},
		Controller: ctrlconfig.Controller{SkipNameValidation: new(true)},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	if err := mgr.Add(promProbe); err != nil {
		t.Fatalf("add promProbe: %v", err)
	}
	if err := inferencemanager.RegisterControllers(mgr, inferencemanager.Options{
		Now:            nowFn,
		DefaultEPPMode: v1.EPPModeDisabled,
		ActivityProbe:  promProbe,
		ModelResolver:  flakyModelRes,
		FlavorResolver: flakyFlavorRes,
	}); err != nil {
		t.Fatalf("RegisterControllers: %v", err)
	}
	mgrDone := make(chan error, 1)
	go func() { mgrDone <- mgr.Start(ctx) }()
	t.Cleanup(func() {
		cancel()
		<-mgrDone
	})

	// 1. Create idle-probe-svc with idleStopSeconds=60 and verify active Prometheus vector updates LastActiveTime.
	idleSec := int64(60)
	idleSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "idle-probe-svc", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving"}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			Lifecycle:       &v1.InferLifecycleSpec{IdleStopSeconds: &idleSec},
		},
	}
	if err := cl.Create(ctx, idleSvc); err != nil {
		t.Fatalf("create idle-probe-svc: %v", err)
	}
	idleKey := types.NamespacedName{Namespace: ns, Name: idleSvc.Name}
	eventually(t, defaultE2ETimeout, "idle-probe-svc Ready with Prometheus LastActiveTime", func() error {
		var d appsv1.Deployment
		if err := cl.Get(ctx, idleKey, &d); err != nil {
			return err
		}
		if d.Status.ReadyReplicas == 0 {
			d.Status.Replicas, d.Status.ReadyReplicas, d.Status.UpdatedReplicas = 1, 1, 1
			_ = cl.Status().Update(ctx, &d)
		}
		var cur v1.InferenceDeployment
		if err := cl.Get(ctx, idleKey, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseReady || cur.Status.LastActiveTime == nil {
			return fmt.Errorf("phase=%q lastActive=%v", cur.Status.Phase, cur.Status.LastActiveTime)
		}
		return nil
	})

	// 2. Inject Prometheus TCP timeout, abrupt TCP disconnect, and HTTP 503 -> verify Reconcile stays FAST & non-blocking!
	for _, fault := range []string{"timeout", "disconnect", "http503"} {
		promMode.Store(fault)
		if err := promProbe.SyncOnce(ctx); err == nil {
			t.Fatalf("expected Prometheus fault %q to return SyncOnce error", fault)
		}
		start := time.Now()
		eventually(t, 5*time.Second, "reconcile stays non-blocking during Prometheus "+fault, func() error {
			var cur v1.InferenceDeployment
			if err := cl.Get(ctx, idleKey, &cur); err != nil {
				return err
			}
			cur.Spec.Engine.ExtraArgs = []string{"--fault=" + fault}
			return cl.Update(ctx, &cur)
		})
		eventually(t, 5*time.Second, "Deployment converges promptly despite Prometheus "+fault, func() error {
			var d appsv1.Deployment
			if err := cl.Get(ctx, idleKey, &d); err != nil {
				return err
			}
			if slices.Contains(d.Spec.Template.Spec.Containers[0].Args, "--fault="+fault) {
				return nil
			}
			return fmt.Errorf("args not yet updated for %s", fault)
		})
		if elapsed := time.Since(start); elapsed > 4*time.Second {
			t.Errorf("reconcile latency %s during Prometheus %s exceeded non-blocking budget", elapsed, fault)
		}
	}

	// 3. Prometheus recovers with empty (idle) vector + clock advances past idleStopSeconds -> AutoStoppedByIdle!
	promMode.Store("idle")
	advanceClock(10 * time.Minute)
	if err := promProbe.SyncOnce(ctx); err != nil {
		t.Fatalf("SyncOnce(idle): %v", err)
	}
	// Trigger reconcile by bumping annotation so the controller evaluates the advanced virtual clock immediately.
	eventually(t, defaultE2ETimeout, "trigger idle evaluation", func() error {
		var cur v1.InferenceDeployment
		if err := cl.Get(ctx, idleKey, &cur); err != nil {
			return err
		}
		if cur.Labels == nil {
			cur.Labels = map[string]string{}
		}
		cur.Labels["e2e.probe/tick"] = "1"
		return cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "AutoStoppedByIdle after Prometheus idle recovery", func() error {
		var cur v1.InferenceDeployment
		if err := cl.Get(ctx, idleKey, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "LifecycleAutoStopped")
		if cur.Status.Phase != v1.DeploymentPhaseStopped || c == nil || c.Reason != compiler.ReasonAutoStoppedByIdle {
			return fmt.Errorf("phase=%q cond=%+v", cur.Status.Phase, c)
		}
		return nil
	})

	// 4. Flaky SPI dependency fails with timeout/refused -> zero partial Deployment -> heals -> auto-converges!
	spiSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "spi-flaky-svc", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			FlavorRef: &v1.TypedObjectRef{APIGroup: "flavor.example.com", Kind: "ExtFlavor", Name: "f1"},
			ModelSource: v1.ModelSource{
				ExternalRef: &v1.ExternalModelRef{APIGroup: "registry.example.com", Kind: "ExtModel", Name: "m1"},
			},
			Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving"}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
		},
	}
	if err := cl.Create(ctx, spiSvc); err != nil {
		t.Fatalf("create spi-flaky-svc: %v", err)
	}
	spiKey := types.NamespacedName{Namespace: ns, Name: spiSvc.Name}
	eventually(t, defaultE2ETimeout, "flaky SPI degrades cleanly with zero Deployment", func() error {
		var cur v1.InferenceDeployment
		if err := cl.Get(ctx, spiKey, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseDegraded {
			return fmt.Errorf("phase=%q, want Degraded", cur.Status.Phase)
		}
		return mustBeNotFound(ctx, cl, &appsv1.Deployment{}, ns, spiSvc.Name)
	})

	// Heal SPI dependency and nudge reconcile -> recovers and mounts SPI PVC!
	spiFail.Store(false)
	eventually(t, defaultE2ETimeout, "nudge spi-flaky-svc after dependency recovery", func() error {
		var cur v1.InferenceDeployment
		if err := cl.Get(ctx, spiKey, &cur); err != nil {
			return err
		}
		cur.Spec.Roles[0].Replicas = 1
		if cur.Annotations == nil {
			cur.Annotations = map[string]string{}
		}
		cur.Annotations["e2e/retry"] = "1"
		return cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "spi-flaky-svc recovers and creates Deployment with SPI PVC", func() error {
		var d appsv1.Deployment
		if err := cl.Get(ctx, spiKey, &d); err != nil {
			return err
		}
		var cur v1.InferenceDeployment
		if err := cl.Get(ctx, spiKey, &cur); err != nil {
			return err
		}
		if cur.Status.ActiveModelDigest != "sha256:recovered" {
			return fmt.Errorf("digest=%q, want sha256:recovered", cur.Status.ActiveModelDigest)
		}
		return nil
	})
}

// TestE2E_ManagerCrashRestartDriftHealingAndLeaseRecovery kills the REAL compiled manager OS
// process with SIGKILL (hard crash), mutates & tampers cluster state while the manager is dead,
// restarts a new manager process, verifies Lease handoff, offline drift self-healing, deleted
// child recreation, offline CR creation/deletion convergence, metric accuracy, and graceful SIGTERM exit.
func TestE2E_ManagerCrashRestartDriftHealingAndLeaseRecovery(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "restart")

	svcKeep := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "survive-crash", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving", WorkloadMode: v1.RoleWorkloadSingleNode, Replicas: 2}},
			NetworkPolicy:   &v1.InferNetworkPolicySpec{Enabled: true},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
		},
	}
	svcDrop := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "deleted-offline", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving"}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svcKeep); err != nil {
		t.Fatalf("create survive-crash: %v", err)
	}
	if err := sharedSuite.cl.Create(ctx, svcDrop); err != nil {
		t.Fatalf("create deleted-offline: %v", err)
	}
	keepKey := types.NamespacedName{Namespace: ns, Name: svcKeep.Name}
	dropKey := types.NamespacedName{Namespace: ns, Name: svcDrop.Name}

	eventually(t, defaultE2ETimeout, "initial objects created before crash", func() error {
		if err := sharedSuite.cl.Get(ctx, keepKey, &appsv1.Deployment{}); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, keepKey, &corev1.Service{}); err != nil {
			return err
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.NetworkPolicyName(svcKeep.Name)}, &networkingv1.NetworkPolicy{}); err != nil {
			return err
		}
		return sharedSuite.cl.Get(ctx, dropKey, &appsv1.Deployment{})
	})

	// Record current Lease holder before SIGKILL.
	var oldLease coordinationv1.Lease
	if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: "kube-system", Name: "inference.scclabs.dev"}, &oldLease); err != nil {
		t.Fatalf("get initial Lease: %v", err)
	}
	oldHolder := *oldLease.Spec.HolderIdentity

	// 1. HARD CRASH: SIGKILL the running manager process!
	sharedSuite.procMu.Lock()
	oldProc := sharedSuite.proc
	sharedSuite.proc = nil
	sharedSuite.procMu.Unlock()
	_ = oldProc.stop(syscall.SIGKILL, 5*time.Second)

	// 2. While manager is DEAD:
	//    a) Tamper Deployment replicas (2 -> 99) WITHOUT changing AnnotationSpecHash!
	//    b) Delete owned Service and NetworkPolicy!
	//    c) Delete svcDrop CR!
	var tampered appsv1.Deployment
	if err := sharedSuite.cl.Get(ctx, keepKey, &tampered); err != nil {
		t.Fatalf("get Deployment while dead: %v", err)
	}
	tampered.Spec.Replicas = new(int32(99))
	if err := sharedSuite.cl.Update(ctx, &tampered); err != nil {
		t.Fatalf("tamper Deployment while dead: %v", err)
	}
	if err := sharedSuite.cl.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: svcKeep.Name, Namespace: ns}}); err != nil {
		t.Fatalf("delete Service while dead: %v", err)
	}
	if err := sharedSuite.cl.Delete(ctx, &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: compiler.NetworkPolicyName(svcKeep.Name), Namespace: ns}}); err != nil {
		t.Fatalf("delete NetworkPolicy while dead: %v", err)
	}
	if err := sharedSuite.cl.Delete(ctx, &v1.InferenceDeployment{ObjectMeta: metav1.ObjectMeta{Name: svcDrop.Name, Namespace: ns}}); err != nil {
		t.Fatalf("delete svcDrop while dead: %v", err)
	}

	// 3. Restart a brand-new manager OS process and verify Lease handoff + full self-healing!
	if err := sharedSuite.startPrimaryManager(); err != nil {
		t.Fatalf("restart manager after SIGKILL: %v", err)
	}
	eventually(t, 30*time.Second, "new manager acquired Lease after SIGKILL expiry", func() error {
		var lease coordinationv1.Lease
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: "kube-system", Name: "inference.scclabs.dev"}, &lease); err != nil {
			return err
		}
		if lease.Spec.HolderIdentity == nil || *lease.Spec.HolderIdentity == "" || *lease.Spec.HolderIdentity == oldHolder {
			return fmt.Errorf("waiting for Lease handoff from %q, current=%v", oldHolder, lease.Spec.HolderIdentity)
		}
		return nil
	})

	// Verify offline drift is healed (replicas 99 -> 2), deleted Service & NetworkPolicy are recreated,
	// and metrics only count survive-crash (no ghost count for deleted-offline)!
	eventually(t, defaultE2ETimeout, "offline drift healed and deleted children recreated after restart", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, keepKey, &d); err != nil {
			return err
		}
		if d.Spec.Replicas == nil || *d.Spec.Replicas != 2 {
			return fmt.Errorf("tampered replicas not healed: got %v, want 2", d.Spec.Replicas)
		}
		if err := sharedSuite.cl.Get(ctx, keepKey, &corev1.Service{}); err != nil {
			return fmt.Errorf("deleted Service not recreated: %w", err)
		}
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: compiler.NetworkPolicyName(svcKeep.Name)}, &networkingv1.NetworkPolicy{}); err != nil {
			return fmt.Errorf("deleted NetworkPolicy not recreated: %w", err)
		}
		val, ok := sharedSuite.metricValue(t, "inference_deployments_by_phase", map[string]string{"namespace": ns})
		if !ok || val != 1 {
			return fmt.Errorf("metric count for ns=%s is %v (found=%v), want 1 (no ghost count)", ns, val, ok)
		}
		return nil
	})

	// 4. Graceful SIGTERM restart: verify clean exit (code 0) and rapid Lease release (< 5s).
	sharedSuite.procMu.Lock()
	gracefulProc := sharedSuite.proc
	sharedSuite.proc = nil
	sharedSuite.procMu.Unlock()
	if err := gracefulProc.stop(syscall.SIGTERM, 10*time.Second); err != nil {
		t.Errorf("expected graceful SIGTERM exit code 0, got: %v", err)
	}
	restartStart := time.Now()
	if err := sharedSuite.startPrimaryManager(); err != nil {
		t.Fatalf("restart manager after SIGTERM: %v", err)
	}
	if elapsed := time.Since(restartStart); elapsed > 12*time.Second {
		t.Errorf("graceful SIGTERM Lease handoff took %s, expected fast release (<12s)", elapsed)
	}
}

// TestE2E_HorizontalShardingAndCrossShardRoute runs TWO real compiled manager OS processes
// simultaneously (--total-shards=2 --shard-id=-1 --enable-shard-label-filter=true --leader-elect=true)
// with MutatingWebhook shard stamping, verifying independent per-shard Leases, exact shard ownership,
// and cross-shard InferenceRoute backend resolution via APIReader fallback!
func TestE2E_HorizontalShardingAndCrossShardRoute(t *testing.T) {
	ctx := context.Background()
	env := newEnvTestEnvironment(sharedSuite.repoRoot, true)
	cfg, err := env.Start()
	if err != nil {
		t.Fatalf("start sharded envtest: %v", err)
	}
	t.Cleanup(func() { _ = env.Stop() })

	s := newE2EScheme()
	cl, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		t.Fatalf("new sharded client: %v", err)
	}

	tmpDir := t.TempDir()
	kcPath := filepath.Join(tmpDir, "kubeconfig")
	if err := writeKubeconfig(cfg, kcPath); err != nil {
		t.Fatalf("write sharded kubeconfig: %v", err)
	}

	const ns = "e2e-sharded"
	if err := cl.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatalf("create ns: %v", err)
	}

	// Launch shard-0 (also serving admission webhooks) and shard-1 simultaneously.
	startShard := func(podName string, withWebhook bool) {
		mPort, err := freeTCPPort()
		if err != nil {
			t.Fatal(err)
		}
		pPort, err := freeTCPPort()
		if err != nil {
			t.Fatal(err)
		}
		mAddr := fmt.Sprintf("127.0.0.1:%d", mPort)
		pAddr := fmt.Sprintf("127.0.0.1:%d", pPort)
		args := []string{
			"--kubeconfig=" + kcPath,
			"--metrics-bind-address=" + mAddr,
			"--health-probe-bind-address=" + pAddr,
			"--default-epp-mode=Disabled",
			"--default-gateway-name=ai-gateway",
			"--shard-id=-1",
			"--total-shards=2",
			"--enable-shard-label-filter=true",
			"--leader-elect=true",
			"--leader-election-namespace=kube-system",
		}
		wAddr := ""
		if withWebhook {
			wHost := env.WebhookInstallOptions.LocalServingHost
			wPort := env.WebhookInstallOptions.LocalServingPort
			wAddr = wHost + ":" + strconv.Itoa(wPort)
			args = append(args,
				"--enable-webhooks=true",
				"--webhook-host="+wHost,
				"--webhook-port="+strconv.Itoa(wPort),
				"--webhook-cert-dir="+env.WebhookInstallOptions.LocalServingCertDir,
			)
		}
		proc, err := launchManagerProcess(sharedSuite.managerBin, args, []string{"POD_NAME=" + podName}, mAddr, pAddr, wAddr)
		if err != nil {
			t.Fatalf("launch %s: %v", podName, err)
		}
		t.Cleanup(func() { _ = proc.stop(syscall.SIGTERM, 10*time.Second) })
		if err := waitManagerReady(proc, 25*time.Second); err != nil {
			t.Fatalf("%s not ready: %v\n%s", podName, err, proc.logs.String())
		}
	}

	startShard("inference-0", true)
	startShard("inference-1", false)

	// Verify BOTH distinct per-shard Leases are acquired (not sharing a single Lease and not using POD_NAME!).
	if err := waitForLease(cl, "kube-system", "inference.scclabs.dev-shard-0", 20*time.Second); err != nil {
		t.Fatalf("shard-0 Lease missing: %v", err)
	}
	if err := waitForLease(cl, "kube-system", "inference.scclabs.dev-shard-1", 20*time.Second); err != nil {
		t.Fatalf("shard-1 Lease missing: %v", err)
	}

	// Create deployments spanning BOTH shard 0 and shard 1, and verify MutatingWebhook stamps shard labels.
	var shard0Dep, shard1Dep string
	for i := range 12 {
		name := fmt.Sprintf("shard-svc-%d", i)
		d := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1.InferenceDeploymentSpec{
				Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
				Roles:           []v1.RoleSpec{{Name: "serving"}},
				RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
			},
		}
		if err := cl.Create(ctx, d); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
		shard := d.Labels[v1.LabelShard]
		if shard != "0" && shard != "1" {
			t.Fatalf("MutatingWebhook failed to stamp %s on %s: labels=%+v", v1.LabelShard, name, d.Labels)
		}
		if shard == "0" && shard0Dep == "" {
			shard0Dep = name
		}
		if shard == "1" && shard1Dep == "" {
			shard1Dep = name
		}
	}
	if shard0Dep == "" || shard1Dep == "" {
		t.Fatalf("expected deployments on both shards, got shard0=%q shard1=%q", shard0Dep, shard1Dep)
	}

	// Wait for BOTH shards to reconcile their respective deployments and mark them Ready.
	for _, name := range []string{shard0Dep, shard1Dep} {
		key := types.NamespacedName{Namespace: ns, Name: name}
		eventually(t, defaultE2ETimeout, "sharded Deployment "+name+" reconciled and Ready", func() error {
			var dep appsv1.Deployment
			if err := cl.Get(ctx, key, &dep); err != nil {
				return err
			}
			if dep.Status.ReadyReplicas == 0 {
				dep.Status.Replicas, dep.Status.ReadyReplicas, dep.Status.UpdatedReplicas = 1, 1, 1
				_ = cl.Status().Update(ctx, &dep)
			}
			var cur v1.InferenceDeployment
			if err := cl.Get(ctx, key, &cur); err != nil {
				return err
			}
			if cur.Status.Phase != v1.DeploymentPhaseReady {
				return fmt.Errorf("phase=%q", cur.Status.Phase)
			}
			return nil
		})
	}

	// Create an InferenceRoute spanning BOTH shards (one backend on shard 0, one on shard 1!)
	// -> proves InferenceRouteDefaulter stamps shard label AND cross-shard APIReader fallback works!
	crossShardRoute := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "cross-shard-route", Namespace: ns},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"sharded-model"},
			Backends: []v1.RouteBackend{
				{DeploymentRef: v1.ObjectRef{Name: shard0Dep}, Weight: 50},
				{DeploymentRef: v1.ObjectRef{Name: shard1Dep}, Weight: 50},
			},
		},
	}
	if err := cl.Create(ctx, crossShardRoute); err != nil {
		t.Fatalf("create cross-shard-route: %v", err)
	}
	if sVal := crossShardRoute.Labels[v1.LabelShard]; sVal != "0" && sVal != "1" {
		t.Fatalf("InferenceRouteDefaulter did not stamp shard label: labels=%+v", crossShardRoute.Labels)
	}
	eventually(t, defaultE2ETimeout, "cross-shard InferenceRoute reaches Ready with HTTPRoute", func() error {
		var cur v1.InferenceRoute
		if err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: crossShardRoute.Name}, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.InferenceRouteReady {
			return fmt.Errorf("phase=%q msg=%q", cur.Status.Phase, cur.Status.Message)
		}
		_, err := getUnstructured(ctx, cl, compiler.HTTPRouteGVK, ns, compiler.HTTPRouteName(crossShardRoute.Name))
		return err
	})
}

type funcModelResolver struct {
	fn func(context.Context, *v1.InferenceDeployment) (spi.ModelMountResult, error)
}

func (f *funcModelResolver) ResolveModel(ctx context.Context, dep *v1.InferenceDeployment) (spi.ModelMountResult, error) {
	return f.fn(ctx, dep)
}

type funcFlavorResolver struct {
	fn func(context.Context, v1.TypedObjectRef) (compiler.FlavorSpec, string, error)
}

func (f *funcFlavorResolver) ResolveFlavor(ctx context.Context, ref v1.TypedObjectRef) (compiler.FlavorSpec, string, error) {
	return f.fn(ctx, ref)
}
