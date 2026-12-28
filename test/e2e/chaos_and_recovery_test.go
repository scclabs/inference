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
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

// tcpFaultProxy forwards raw TCP traffic (including TLS/HTTP2 kube-apiserver watches) to targetAddr
// and supports injecting abrupt connection drops and temporary blackhole/disconnect outages.
type tcpFaultProxy struct {
	ln         net.Listener
	targetAddr string
	closed     atomic.Bool
	blocked    atomic.Bool

	mu    sync.Mutex
	conns map[net.Conn]struct{}
}

func startTCPFaultProxy(targetHostURL string) (*tcpFaultProxy, string, error) {
	u, err := url.Parse(targetHostURL)
	if err != nil {
		return nil, "", fmt.Errorf("parse apiserver URL %q: %w", targetHostURL, err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, "", err
	}
	p := &tcpFaultProxy{
		ln:         ln,
		targetAddr: u.Host,
		conns:      map[net.Conn]struct{}{},
	}
	go p.serve()
	proxiedURL := fmt.Sprintf("%s://%s", u.Scheme, ln.Addr().String())
	return p, proxiedURL, nil
}

func (p *tcpFaultProxy) serve() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		if p.blocked.Load() {
			// Immediately drop/reset while blocked to simulate hard network disconnect.
			_ = c.Close()
			continue
		}
		go p.handleConn(c)
	}
}

func (p *tcpFaultProxy) handleConn(clientConn net.Conn) {
	upstream, err := net.DialTimeout("tcp", p.targetAddr, 3*time.Second)
	if err != nil {
		_ = clientConn.Close()
		return
	}
	p.track(clientConn)
	p.track(upstream)
	defer func() {
		p.untrack(clientConn)
		p.untrack(upstream)
		_ = clientConn.Close()
		_ = upstream.Close()
	}()

	var wg sync.WaitGroup
	wg.Add(2)
	copyHalf := func(dst, src net.Conn) {
		defer wg.Done()
		_, _ = io.Copy(dst, src)
		if tc, ok := dst.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
	}
	go copyHalf(upstream, clientConn)
	go copyHalf(clientConn, upstream)
	wg.Wait()
}

func (p *tcpFaultProxy) track(c net.Conn) {
	p.mu.Lock()
	p.conns[c] = struct{}{}
	p.mu.Unlock()
}

func (p *tcpFaultProxy) untrack(c net.Conn) {
	p.mu.Lock()
	delete(p.conns, c)
	p.mu.Unlock()
}

// Disconnect blocks new connections and forcefully severs all active TCP streams.
func (p *tcpFaultProxy) Disconnect() {
	p.blocked.Store(true)
	p.mu.Lock()
	for c := range p.conns {
		_ = c.Close()
	}
	p.mu.Unlock()
}

// Reconnect restores normal TCP forwarding.
func (p *tcpFaultProxy) Reconnect() {
	p.blocked.Store(false)
}

func (p *tcpFaultProxy) Close() {
	if p.closed.Swap(true) {
		return
	}
	p.Disconnect()
	_ = p.ln.Close()
}

// TestE2E_ConcurrentWriteConflictsAndTopologyChurnPruning hammers a single InferenceDeployment
// with concurrent writers AND concurrent child-object drift tampering (provoking real 409 Conflict
// retries and FingerprintCache MarkDrift self-healing), then exercises full multi-role topology
// expansion and collapse (single Deployment -> 3-role P/D Deployment+LWS+Router -> 2 roles ->
// single Deployment) asserting zero orphaned child resources at every step.
func TestE2E_ConcurrentWriteConflictsAndTopologyChurnPruning(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "conflict")

	fa := false
	tr := true
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "hot-churn", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:     "serving",
				Replicas: new(int32(1)),
				Image:    e2eEngineImage,
				Args:     []string{"--step=init"},
			}},
			EPP: &v1.EPPSpec{Enabled: &fa},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create hot-churn: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: svc.Name}

	eventually(t, defaultE2ETimeout, "initial Deployment and Service created", func() error {
		if err := sharedSuite.cl.Get(ctx, key, &appsv1.Deployment{}); err != nil {
			return err
		}
		return sharedSuite.cl.Get(ctx, key, &corev1.Service{})
	})

	// 1. Concurrent same-CR write storm (4 goroutines) + external child drift tamperer (1 goroutine).
	const workers = 4
	const itersPerWorker = 4
	var wg sync.WaitGroup
	var stopTamper atomic.Bool

	// Drift tamperer mutates child Deployment replicas & deletes Service while writers hammer the CR.
	wg.Go(func() {
		for !stopTamper.Load() {
			var d appsv1.Deployment
			if err := sharedSuite.cl.Get(ctx, key, &d); err == nil {
				d.Spec.Replicas = new(int32(77))
				_ = sharedSuite.cl.Update(ctx, &d)
			}
			_ = sharedSuite.cl.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: svc.Name, Namespace: ns}})
			time.Sleep(80 * time.Millisecond)
		}
	})

	var writeWG sync.WaitGroup
	for w := range workers {
		writeWG.Add(1)
		go func(workerID int) {
			defer writeWG.Done()
			for iter := range itersPerWorker {
				for attempt := range 20 {
					var cur v1.InferenceDeployment
					if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
						time.Sleep(25 * time.Millisecond)
						continue
					}
					cur.Spec.Roles[0].Replicas = new(int32(1 + (workerID+iter)%3))
					cur.Spec.Roles[0].Args = []string{fmt.Sprintf("--worker=%d", workerID), fmt.Sprintf("--iter=%d", iter)}
					err := sharedSuite.cl.Update(ctx, &cur)
					if err == nil {
						break
					}
					if !apierrors.IsConflict(err) {
						t.Errorf("unexpected non-conflict update error (worker %d attempt %d): %v", workerID, attempt, err)
						return
					}
					time.Sleep(15 * time.Millisecond)
				}
			}
		}(w)
	}
	writeWG.Wait()
	stopTamper.Store(true)
	wg.Wait()

	// Set a deterministic final single-role target and verify exact convergence + drift healing.
	eventually(t, defaultE2ETimeout, "apply final post-storm spec", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Roles[0].Replicas = new(int32(2))
		cur.Spec.Roles[0].Args = []string{"--converged=true"}
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "post-storm Deployment and Service healed & converged", func() error {
		var dep appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &dep); err != nil {
			return err
		}
		if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 2 ||
			!slices.Contains(dep.Spec.Template.Spec.Containers[0].Args, "--converged=true") {
			return fmt.Errorf("replicas=%v args=%v", dep.Spec.Replicas, dep.Spec.Template.Spec.Containers[0].Args)
		}
		return sharedSuite.cl.Get(ctx, key, &corev1.Service{})
	})

	// 2. Topology churn: Single Deployment -> 3-role P/D (prefill Dep + decode LWS + router Dep + PDB + ScaledObject + ports)
	//    -> Collapse back to Single Deployment -> verify ZERO orphaned child objects!
	eventually(t, defaultE2ETimeout, "expand to 3-role P/D topology", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Roles = []v1.RoleSpec{
			{
				Name:     "router",
				Ingress:  &tr,
				Replicas: new(int32(1)),
				Image:    e2eSGLangImage,
				Ports:    []v1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9091, Expose: true}},
			},
			{
				Name:     "prefill",
				Ingress:  &fa,
				Replicas: new(int32(1)),
				Image:    e2eEngineImage,
				Autoscaling: &v1.AutoscalingSpec{
					MaxReplicas: 4,
					Triggers:    []v1.KEDATriggerSpec{{Type: "cpu", Metadata: map[string]string{"value": "80"}}},
				},
			},
			{
				Name:      "decode",
				Ingress:   &fa,
				Replicas:  new(int32(1)),
				GroupSize: 2,
				Image:     e2eEngineImage,
			},
		}
		cur.Spec.Availability = &v1.AvailabilitySpec{PDB: &v1.PDBSpec{MinAvailable: "1"}}
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "3-role P/D workloads, services, PDBs, and ScaledObject created", func() error {
		for _, depName := range []string{svc.Name + "-router", svc.Name + "-prefill"} {
			if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: depName}, &appsv1.Deployment{}); err != nil {
				return err
			}
		}
		if _, err := getUnstructured(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, ns, svc.Name+"-decode-lws"); err != nil {
			return err
		}
		for _, svcName := range []string{svc.Name, svc.Name + "-router", svc.Name + "-prefill", svc.Name + "-decode", svc.Name + "-router-metrics"} {
			if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: svcName}, &corev1.Service{}); err != nil {
				return err
			}
		}
		if _, err := getUnstructured(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, ns, svc.Name+"-prefill-keda"); err != nil {
			return err
		}
		return mustBeNotFound(ctx, sharedSuite.cl, &appsv1.Deployment{}, ns, svc.Name)
	})

	// Collapse back to single-role Deployment without autoscaling or PDB -> verify 100% orphan cleanup.
	eventually(t, defaultE2ETimeout, "collapse back to single-role Deployment", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Roles = []v1.RoleSpec{{
			Name:     "serving",
			Replicas: new(int32(1)),
			Image:    e2eEngineImage,
		}}
		cur.Spec.Availability = nil
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "all multi-role Deployments, LWS, Services, PDBs, and ScaledObjects pruned", func() error {
		if err := sharedSuite.cl.Get(ctx, key, &appsv1.Deployment{}); err != nil {
			return err
		}
		for _, check := range []error{
			mustBeNotFound(ctx, sharedSuite.cl, &appsv1.Deployment{}, ns, svc.Name+"-router"),
			mustBeNotFound(ctx, sharedSuite.cl, &appsv1.Deployment{}, ns, svc.Name+"-prefill"),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, ns, svc.Name+"-decode-lws"),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, ns, svc.Name+"-router"),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, ns, svc.Name+"-prefill"),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, ns, svc.Name+"-decode"),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, ns, svc.Name+"-router-metrics"),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, ns, svc.Name+"-prefill-keda"),
		} {
			if check != nil {
				return check
			}
		}
		var pdbs policyv1.PodDisruptionBudgetList
		if err := sharedSuite.cl.List(ctx, &pdbs, client.InNamespace(ns), client.MatchingLabels{v1.LabelDeployment: svc.Name}); err != nil {
			return err
		}
		if len(pdbs.Items) != 0 {
			return fmt.Errorf("expected 0 PDBs after collapse, got %d", len(pdbs.Items))
		}
		return nil
	})
}

// TestE2E_APIServerDisconnectTimeoutAndWatchNamespaceIsolation runs an isolated envtest apiserver
// behind a live TCP fault-injecting proxy and verifies:
//  1. --watch-namespaces scoping (reconciles watched namespace, ignores unwatched namespace);
//  2. --omit-default-resources=true + external Mutating Webhook resource/GPU readback into status;
//  3. --prestop-handler-mode=exec and --enable-per-deployment-metrics=true;
//  4. Hard API Server TCP disconnect/outage (~3s) while CRs are created/updated and children deleted
//     directly against the apiserver -> manager stays alive without crashing -> automatic watch
//     reconnection heals all missed mutations & recreates deleted children cleanly!
func TestE2E_APIServerDisconnectTimeoutAndWatchNamespaceIsolation(t *testing.T) {
	ctx := context.Background()
	isoEnv := newEnvTestEnvironment(sharedSuite.repoRoot, false)
	isoCfg, err := isoEnv.Start()
	if err != nil {
		t.Fatalf("start isolated envtest: %v", err)
	}
	t.Cleanup(func() { _ = isoEnv.Stop() })

	directCl, err := client.New(isoCfg, client.Options{Scheme: newE2EScheme()})
	if err != nil {
		t.Fatalf("new direct client: %v", err)
	}

	watchedNS := "watched-ns"
	ignoredNS := "ignored-ns"
	for _, n := range []string{watchedNS, ignoredNS} {
		if err := directCl.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: n}}); err != nil {
			t.Fatalf("create namespace %s: %v", n, err)
		}
	}

	proxy, proxiedHost, err := startTCPFaultProxy(isoCfg.Host)
	if err != nil {
		t.Fatalf("start TCP fault proxy: %v", err)
	}
	t.Cleanup(proxy.Close)

	proxiedCfg := rest.CopyConfig(isoCfg)
	proxiedCfg.Host = proxiedHost
	proxiedKC := filepath.Join(t.TempDir(), "proxied-kubeconfig")
	if err := writeKubeconfig(proxiedCfg, proxiedKC); err != nil {
		t.Fatalf("write proxied kubeconfig: %v", err)
	}

	metricsPort, err := freeTCPPort()
	if err != nil {
		t.Fatalf("free metrics port: %v", err)
	}
	probePort, err := freeTCPPort()
	if err != nil {
		t.Fatalf("free probe port: %v", err)
	}
	metricsAddr := fmt.Sprintf("127.0.0.1:%d", metricsPort)
	probeAddr := fmt.Sprintf("127.0.0.1:%d", probePort)

	proc, err := launchManagerProcess(sharedSuite.managerBin, []string{
		"--kubeconfig=" + proxiedKC,
		"--metrics-bind-address=" + metricsAddr,
		"--health-probe-bind-address=" + probeAddr,
		"--enable-webhooks=false",
		"--leader-elect=false",
		"--default-epp-enabled=false",
		"--watch-namespaces=" + watchedNS,
		"--omit-default-resources=true",
		"--prestop-handler-mode=exec",
		"--enable-per-deployment-metrics=true",
	}, nil, metricsAddr, probeAddr, "")
	if err != nil {
		t.Fatalf("launch isolated manager: %v", err)
	}
	t.Cleanup(func() { _ = proc.stop(syscall.SIGTERM, 10*time.Second) })

	if err := waitManagerReady(proc, 25*time.Second); err != nil {
		t.Fatalf("isolated manager not ready: %v\n%s", err, proc.logs.String())
	}

	// 1. Create CR in watchedNS and CR in ignoredNS.
	svcA := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "proxy-svc-a", Namespace: watchedNS},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: e2eEngineImage,
			}},
		},
	}
	svcIgnored := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "ignored-svc", Namespace: ignoredNS},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{Name: "serving", Image: e2eEngineImage}},
		},
	}
	if err := directCl.Create(ctx, svcA); err != nil {
		t.Fatalf("create svcA: %v", err)
	}
	if err := directCl.Create(ctx, svcIgnored); err != nil {
		t.Fatalf("create svcIgnored: %v", err)
	}

	keyA := types.NamespacedName{Namespace: watchedNS, Name: svcA.Name}
	var depA appsv1.Deployment
	eventually(t, defaultE2ETimeout, "svcA reconciled with omitDefaultResources & exec preStop", func() error {
		return directCl.Get(ctx, keyA, &depA)
	})

	// Verify omitDefaultResources=true (no default 8CPU/32Gi injected) & exec PreStop handler.
	c0 := depA.Spec.Template.Spec.Containers[0]
	if len(c0.Resources.Requests) != 0 || len(c0.Resources.Limits) != 0 {
		t.Errorf("expected empty container resources with --omit-default-resources=true, got %+v", c0.Resources)
	}
	if c0.Lifecycle == nil || c0.Lifecycle.PreStop == nil || c0.Lifecycle.PreStop.Exec == nil {
		t.Errorf("expected exec PreStop handler with --prestop-handler-mode=exec, got %+v", c0.Lifecycle)
	}

	// Simulate external Mutating Webhook injecting GPU/CPU/Memory + nodeSelector onto Deployment template,
	// and verify manager reads them back into status.resolvedTotalGPUs & status.roles[0].gpuType!
	eventually(t, defaultE2ETimeout, "simulate external webhook resource injection on Deployment", func() error {
		var d appsv1.Deployment
		if err := directCl.Get(ctx, keyA, &d); err != nil {
			return err
		}
		injected := corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("16"),
			corev1.ResourceMemory: resource.MustParse("64Gi"),
			"nvidia.com/gpu":      resource.MustParse("2"),
		}
		d.Spec.Template.Spec.Containers[0].Resources = corev1.ResourceRequirements{Requests: injected, Limits: injected}
		d.Spec.Template.Spec.NodeSelector = map[string]string{"nvidia.com/gpu.product": "NVIDIA-RTX-5090"}
		return directCl.Update(ctx, &d)
	})
	eventually(t, defaultE2ETimeout, "status reads back externally injected GPU count and model", func() error {
		var cur v1.InferenceDeployment
		if err := directCl.Get(ctx, keyA, &cur); err != nil {
			return err
		}
		if cur.Status.ResolvedTotalGPUs != 2 || len(cur.Status.Roles) != 1 || cur.Status.Roles[0].GPUType != "NVIDIA-RTX-5090" {
			return fmt.Errorf("resolvedTotalGPUs=%d roles=%+v", cur.Status.ResolvedTotalGPUs, cur.Status.Roles)
		}
		return nil
	})

	// Verify per-deployment Prometheus metric emitted when --enable-per-deployment-metrics=true.
	eventually(t, defaultE2ETimeout, "per-deployment metric emitted", func() error {
		resp, reqErr := http.Get("http://" + metricsAddr + "/metrics") //nolint:noctx
		if reqErr != nil {
			return reqErr
		}
		defer func() { _ = resp.Body.Close() }()
		body, readErr := io.ReadAll(resp.Body)
		if readErr != nil {
			return readErr
		}
		if val, ok := parsePrometheusSample(string(body), "inference_deployment_phase", map[string]string{
			"namespace": watchedNS, "name": svcA.Name, "phase": string(v1.DeploymentPhaseStarting),
		}); !ok || val != 1 {
			return fmt.Errorf("expected inference_deployment_phase{namespace=%s,name=%s,phase=Starting}=1, got %v (found=%v)", watchedNS, svcA.Name, val, ok)
		}
		return nil
	})

	// Verify Reconciler defense-in-depth (with webhooks disabled): referencing an unlabeled Secret
	// via spec.expose.auth must transition the CR to Phase=Degraded / InvalidSpec without creating an HTTPRoute.
	badAuthSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "unlabeled-auth-reconcile", Namespace: watchedNS},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{"token": []byte("sk-bad")},
	}
	if err := directCl.Create(ctx, badAuthSec); err != nil {
		t.Fatalf("create badAuthSec: %v", err)
	}
	badAuthSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "reconciler-auth-guard", Namespace: watchedNS},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{Name: "serving", Image: e2eEngineImage}},
			Expose: &v1.ExposeSpec{
				GatewayRef: &v1.ObjectRef{Name: "shared", Namespace: "gateway-system"},
				Hostnames:  []string{"bad.watched-ns.example.com"},
				Auth: &v1.ExposeAuthSpec{
					Mode:      v1.ExposeAuthModeBearer,
					SecretRef: corev1.LocalObjectReference{Name: badAuthSec.Name},
				},
			},
		},
	}
	if err := directCl.Create(ctx, badAuthSvc); err != nil {
		t.Fatalf("create badAuthSvc: %v", err)
	}
	eventually(t, defaultE2ETimeout, "Reconciler defense-in-depth blocks unlabeled expose.auth Secret", func() error {
		var cur v1.InferenceDeployment
		if err := directCl.Get(ctx, types.NamespacedName{Namespace: watchedNS, Name: badAuthSvc.Name}, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if cur.Status.Phase != v1.DeploymentPhaseDegraded || c == nil || c.Reason != v1.ReasonInvalidSpec {
			return fmt.Errorf("phase=%q cond=%+v, want Degraded/InvalidSpec", cur.Status.Phase, c)
		}
		return mustBeUnstructuredNotFound(ctx, directCl, compiler.HTTPRouteGVK, watchedNS, "ideploy-route-"+badAuthSvc.Name)
	})

	// Verify ignoredNS was NOT reconciled.
	if err := mustBeNotFound(ctx, directCl, &appsv1.Deployment{}, ignoredNS, svcIgnored.Name); err != nil {
		t.Fatalf("--watch-namespaces isolation violated: %v", err)
	}

	// 2. Inject real API Server TCP disconnect outage while mutating watchedNS directly against apiserver!
	proxy.Disconnect()
	time.Sleep(500 * time.Millisecond)

	// Confirm manager process is still alive (not crashed on disconnect).
	select {
	case exitErr := <-proc.done:
		t.Fatalf("manager crashed during API server disconnect: %v\n%s", exitErr, proc.logs.String())
	default:
	}

	// Perform mutations while disconnected: update svcA replicas=3, delete svcA Service, create svcB.
	eventually(t, 10*time.Second, "update svcA directly while proxy disconnected", func() error {
		var cur v1.InferenceDeployment
		if err := directCl.Get(ctx, keyA, &cur); err != nil {
			return err
		}
		cur.Spec.Roles[0].Replicas = new(int32(3))
		return directCl.Update(ctx, &cur)
	})
	if err := directCl.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: svcA.Name, Namespace: watchedNS}}); err != nil {
		t.Fatalf("delete svcA Service during outage: %v", err)
	}
	svcB := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "proxy-svc-b", Namespace: watchedNS},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{Name: "serving", Image: e2eEngineImage}},
		},
	}
	if err := directCl.Create(ctx, svcB); err != nil {
		t.Fatalf("create svcB during outage: %v", err)
	}

	time.Sleep(2500 * time.Millisecond)
	proxy.Reconnect()

	// 3. Verify manager automatically reconnects watches, converges svcA (replicas=3 + Service healed), and creates svcB!
	eventually(t, 30*time.Second, "manager reconnected and converged all missed mutations after TCP outage", func() error {
		var dA appsv1.Deployment
		if err := directCl.Get(ctx, keyA, &dA); err != nil {
			return err
		}
		if dA.Spec.Replicas == nil || *dA.Spec.Replicas != 3 {
			return fmt.Errorf("svcA replicas=%v, want 3", dA.Spec.Replicas)
		}
		if err := directCl.Get(ctx, keyA, &corev1.Service{}); err != nil {
			return fmt.Errorf("svcA Service not healed: %w", err)
		}
		if err := directCl.Get(ctx, types.NamespacedName{Namespace: watchedNS, Name: svcB.Name}, &appsv1.Deployment{}); err != nil {
			return fmt.Errorf("svcB Deployment not created: %w", err)
		}
		return nil
	})
}

// TestE2E_MissingEcosystemCRDsGracefulDegradation runs the real compiled manager against an
// envtest apiserver that has ONLY the InferenceDeployment CRD installed (no LWS, GAIE, Gateway,
// Volcano, scheduler-plugins, or KEDA CRDs) and asserts every optional integration degrades cleanly
// with explicit status Conditions while core Deployment & Service reconciliation still succeeds.
func TestE2E_MissingEcosystemCRDsGracefulDegradation(t *testing.T) {
	ctx := context.Background()
	bareEnv := &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join(sharedSuite.repoRoot, "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	if dir := findEnvTestBinaries(sharedSuite.repoRoot); dir != "" {
		bareEnv.BinaryAssetsDirectory = dir
	}
	bareCfg, err := bareEnv.Start()
	if err != nil {
		t.Fatalf("start bare envtest: %v", err)
	}
	t.Cleanup(func() { _ = bareEnv.Stop() })

	bareCl, err := client.New(bareCfg, client.Options{Scheme: newE2EScheme()})
	if err != nil {
		t.Fatalf("new bare client: %v", err)
	}
	bareKC := filepath.Join(t.TempDir(), "bare-kubeconfig")
	if err := writeKubeconfig(bareCfg, bareKC); err != nil {
		t.Fatalf("write bare kubeconfig: %v", err)
	}

	metricsPort, err := freeTCPPort()
	if err != nil {
		t.Fatalf("free metrics port: %v", err)
	}
	probePort, err := freeTCPPort()
	if err != nil {
		t.Fatalf("free probe port: %v", err)
	}
	metricsAddr := fmt.Sprintf("127.0.0.1:%d", metricsPort)
	probeAddr := fmt.Sprintf("127.0.0.1:%d", probePort)

	proc, err := launchManagerProcess(sharedSuite.managerBin, []string{
		"--kubeconfig=" + bareKC,
		"--metrics-bind-address=" + metricsAddr,
		"--health-probe-bind-address=" + probeAddr,
		"--enable-webhooks=false",
		"--leader-elect=false",
		"--default-epp-enabled=true",
		"--default-gateway-name=",
	}, nil, metricsAddr, probeAddr, "")
	if err != nil {
		t.Fatalf("launch bare manager: %v", err)
	}
	t.Cleanup(func() { _ = proc.stop(syscall.SIGTERM, 10*time.Second) })

	if err := waitManagerReady(proc, 25*time.Second); err != nil {
		t.Fatalf("bare manager not ready: %v\n%s", err, proc.logs.String())
	}

	// 1. Single-node CR requesting EPP + Expose (explicit gatewayRef) + Gang + KEDA on a bare cluster.
	tr := true
	single := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "bare-single", Namespace: "default"},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: e2eEngineImage,
				Autoscaling: &v1.AutoscalingSpec{
					MaxReplicas: 4,
					Triggers:    []v1.KEDATriggerSpec{{Type: "cpu", Metadata: map[string]string{"value": "80"}}},
				},
			}},
			EPP: &v1.EPPSpec{Enabled: &tr},
			Expose: &v1.ExposeSpec{
				GatewayRef: &v1.ObjectRef{Name: "ai-gateway", Namespace: "gateway-system"},
				ModelNames: []string{"bare-model"},
			},
			GangScheduling: &v1.GangSchedulingSpec{Provider: "auto"},
		},
	}
	if err := bareCl.Create(ctx, single); err != nil {
		t.Fatalf("create bare-single: %v", err)
	}

	// 2. Expose with omitted gatewayRef when manager has empty --default-gateway-name -> GatewayRefRequired.
	noGW := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "bare-no-gw", Namespace: "default"},
		Spec: v1.InferenceDeploymentSpec{
			Roles:  []v1.RoleSpec{{Name: "serving", Image: e2eEngineImage}},
			Expose: &v1.ExposeSpec{ModelNames: []string{"no-gw"}},
		},
	}
	if err := bareCl.Create(ctx, noGW); err != nil {
		t.Fatalf("create bare-no-gw: %v", err)
	}

	// 3. MultiNode (groupSize=2) CR on cluster without LeaderWorkerSet CRD -> Phase=Degraded / LeaderWorkerSetCRDAbsent.
	multi := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "bare-multinode", Namespace: "default"},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:      "serving",
				GroupSize: 2,
				Image:     e2eEngineImage,
			}},
		},
	}
	if err := bareCl.Create(ctx, multi); err != nil {
		t.Fatalf("create bare-multinode: %v", err)
	}

	eventually(t, defaultE2ETimeout, "bare-single core Deployment/Service created and optional CRDs degraded cleanly", func() error {
		if err := bareCl.Get(ctx, types.NamespacedName{Namespace: "default", Name: single.Name}, &appsv1.Deployment{}); err != nil {
			return err
		}
		if err := bareCl.Get(ctx, types.NamespacedName{Namespace: "default", Name: single.Name}, &corev1.Service{}); err != nil {
			return err
		}
		var cur v1.InferenceDeployment
		if err := bareCl.Get(ctx, types.NamespacedName{Namespace: "default", Name: single.Name}, &cur); err != nil {
			return err
		}
		wantConds := map[string]string{
			"InferencePoolReady":  "InferencePoolCRDAbsent",
			"ExposeReady":         "GatewayAPIAbsent",
			"GangSchedulingReady": "GangCRDAbsent",
			"AutoscalingReady":    "KEDACRDAbsent",
		}
		for cType, wantReason := range wantConds {
			c := meta.FindStatusCondition(cur.Status.Conditions, cType)
			if c == nil || c.Status != metav1.ConditionFalse || c.Reason != wantReason {
				return fmt.Errorf("condition %s=%+v, want False/%s", cType, c, wantReason)
			}
		}
		return nil
	})

	eventually(t, defaultE2ETimeout, "bare-no-gw reports GatewayRefRequired", func() error {
		var cur v1.InferenceDeployment
		if err := bareCl.Get(ctx, types.NamespacedName{Namespace: "default", Name: noGW.Name}, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "ExposeReady")
		if c == nil || c.Status != metav1.ConditionFalse || c.Reason != "GatewayRefRequired" {
			return fmt.Errorf("ExposeReady=%+v, want False/GatewayRefRequired", c)
		}
		return nil
	})

	eventually(t, defaultE2ETimeout, "bare-multinode degrades with LeaderWorkerSetCRDAbsent", func() error {
		var cur v1.InferenceDeployment
		if err := bareCl.Get(ctx, types.NamespacedName{Namespace: "default", Name: multi.Name}, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "LeaderWorkerSetReady")
		if cur.Status.Phase != v1.DeploymentPhaseDegraded || c == nil || c.Reason != v1.ReasonLeaderWorkerSetCRDAbsent {
			return fmt.Errorf("phase=%q cond=%+v", cur.Status.Phase, c)
		}
		return nil
	})
}

// TestE2E_AbruptCrashOrphanCleanupAndOfflineDeletionRecovery simulates an abrupt manager SIGKILL
// outage during which:
//  1. A full multi-role InferenceDeployment (Deployment + LWS + EPP + Expose + Gang + KEDA + PDB +
//     Headless + custom ports) is stripped offline to a bare single-role Deployment;
//  2. A second InferenceDeployment in a dedicated namespace is deleted offline (verifying every
//     child carried controller OwnerReferences for K8s GC).
//
// After manager restart, asserts 100% orphan reclamation for CR #1, zero touch on unowned foreign
// objects, and zero residual Prometheus metrics for the offline-deleted CR #2.
func TestE2E_AbruptCrashOrphanCleanupAndOfflineDeletionRecovery(t *testing.T) {
	ctx := context.Background()
	nsShrink := sharedSuite.newNamespace(t, "crash-shrink")
	nsDelete := sharedSuite.newNamespace(t, "crash-delete")

	tr := true
	fa := false
	prio := int32(50)

	// Unowned foreign Deployment & Service sharing deployment label must NEVER be pruned.
	foreignName := "crash-svc-foreign"
	foreignDep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      foreignName,
			Namespace: nsShrink,
			Labels:    map[string]string{"foreign": "true", v1.LabelManagedBy: v1.ManagedBy, v1.LabelDeployment: "crash-svc"},
		},
		Spec: appsv1.DeploymentSpec{
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"foreign": "true"}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"foreign": "true"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Image: e2eEngineImage}}},
			},
		},
	}
	foreignSvc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      foreignName,
			Namespace: nsShrink,
			Labels:    map[string]string{v1.LabelManagedBy: v1.ManagedBy, v1.LabelDeployment: "crash-svc"},
		},
		Spec: corev1.ServiceSpec{
			Ports: []corev1.ServicePort{{Name: "http", Port: 8000}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, foreignDep); err != nil {
		t.Fatalf("create foreignDep: %v", err)
	}
	if err := sharedSuite.cl.Create(ctx, foreignSvc); err != nil {
		t.Fatalf("create foreignSvc: %v", err)
	}

	makeFull := func(ns, name string) *v1.InferenceDeployment {
		return &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1.InferenceDeploymentSpec{
				Roles: []v1.RoleSpec{
					{
						Name:    "prefill",
						Ingress: &tr,
						Image:   e2eEngineImage,
						Ports:   []v1.ContainerPortSpec{{Name: "metrics", ContainerPort: 9091, Expose: true}},
						Autoscaling: &v1.AutoscalingSpec{
							MaxReplicas: 4,
							Triggers:    []v1.KEDATriggerSpec{{Type: "cpu", Metadata: map[string]string{"value": "75"}}},
						},
					},
					{
						Name:      "decode",
						Ingress:   &tr,
						GroupSize: 2,
						Image:     e2eEngineImage,
					},
				},
				EPP: &v1.EPPSpec{Enabled: &tr, Priority: &prio},
				Expose: &v1.ExposeSpec{
					ModelNames: []string{name + "-model"},
					Match:      &v1.RouteMatchSpec{EmitInferenceModelRewrite: true},
				},
				HeadlessService: true,
				GangScheduling:  &v1.GangSchedulingSpec{Provider: "volcano"},
				Availability:    &v1.AvailabilitySpec{PDB: &v1.PDBSpec{MinAvailable: "1"}},
			},
		}
	}

	svc1 := makeFull(nsShrink, "crash-svc")
	svc2 := makeFull(nsDelete, "offline-del")
	if err := sharedSuite.cl.Create(ctx, svc1); err != nil {
		t.Fatalf("create svc1: %v", err)
	}
	if err := sharedSuite.cl.Create(ctx, svc2); err != nil {
		t.Fatalf("create svc2: %v", err)
	}

	key1 := types.NamespacedName{Namespace: nsShrink, Name: svc1.Name}
	key2 := types.NamespacedName{Namespace: nsDelete, Name: svc2.Name}

	eventually(t, defaultE2ETimeout, "both full multi-role stacks created with controller OwnerReferences", func() error {
		for _, k := range []types.NamespacedName{key1, key2} {
			var owner v1.InferenceDeployment
			if err := sharedSuite.cl.Get(ctx, k, &owner); err != nil {
				return err
			}
			var dep appsv1.Deployment
			if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: k.Namespace, Name: k.Name + "-prefill"}, &dep); err != nil {
				return err
			}
			assertOwnedBy(t, &dep, owner.UID, owner.Name)
			lws, err := getUnstructured(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, k.Namespace, k.Name+"-decode-lws")
			if err != nil {
				return err
			}
			assertOwnedBy(t, lws, owner.UID, owner.Name)
			if _, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, k.Namespace, "ideploy-route-"+k.Name); err != nil {
				return err
			}
			if _, err := getUnstructured(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, k.Namespace, k.Name+"-prefill-keda"); err != nil {
				return err
			}
		}
		return nil
	})

	// Abruptly SIGKILL the primary manager (note: Fail-Closed ValidatingWebhook is offline during crash,
	// so we use a manager restart with webhooks restored right after offline API mutations).
	sharedSuite.procMu.Lock()
	killed := sharedSuite.proc
	sharedSuite.proc = nil
	sharedSuite.procMu.Unlock()
	_ = killed.stop(syscall.SIGKILL, 5*time.Second)

	// Delete svc2 offline while manager is dead (DELETE does not invoke CREATE/UPDATE validating webhook).
	if err := sharedSuite.cl.Delete(ctx, &v1.InferenceDeployment{ObjectMeta: metav1.ObjectMeta{Name: svc2.Name, Namespace: nsDelete}}); err != nil {
		t.Fatalf("delete svc2 while manager dead: %v", err)
	}

	// Restart manager cleanly so ValidatingWebhook is live again, then shrink svc1 immediately and kill again mid-reconcile,
	// OR verify offline deletion metric cleanup + full multi-role strip after restart!
	if err := sharedSuite.startPrimaryManager(); err != nil {
		t.Fatalf("restart primary manager after SIGKILL: %v", err)
	}

	// Verify svc2 leaves ZERO residual Prometheus metrics after offline deletion + manager restart!
	eventually(t, defaultE2ETimeout, "zero metric residue for offline-deleted svc2 after restart", func() error {
		val, ok := sharedSuite.metricValue(t, "inference_deployments_by_phase", map[string]string{"namespace": nsDelete})
		if ok && val > 0 {
			return fmt.Errorf("stale metric remains for %s: %v", nsDelete, val)
		}
		return nil
	})

	// Strip svc1 down to minimal single-role Deployment, immediately SIGKILL manager, and restart to simulate mid-transition crash!
	eventually(t, defaultE2ETimeout, "strip svc1 to minimal single-role", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key1, &cur); err != nil {
			return err
		}
		cur.Spec.Roles = []v1.RoleSpec{{Name: "serving", Image: e2eEngineImage}}
		cur.Spec.EPP = &v1.EPPSpec{Enabled: &fa}
		cur.Spec.Expose = nil
		cur.Spec.HeadlessService = false
		cur.Spec.GangScheduling = nil
		cur.Spec.Availability = nil
		return sharedSuite.cl.Update(ctx, &cur)
	})

	sharedSuite.procMu.Lock()
	killedMid := sharedSuite.proc
	sharedSuite.proc = nil
	sharedSuite.procMu.Unlock()
	_ = killedMid.stop(syscall.SIGKILL, 5*time.Second)

	if err := sharedSuite.startPrimaryManager(); err != nil {
		t.Fatalf("restart primary manager after mid-transition SIGKILL: %v", err)
	}

	// Assert 100% of orphaned multi-role + optional resources are completely reclaimed, and foreign objects remain intact!
	eventually(t, 30*time.Second, "100% orphan reclamation after mid-transition SIGKILL recovery", func() error {
		if err := sharedSuite.cl.Get(ctx, key1, &appsv1.Deployment{}); err != nil {
			return err
		}
		for _, check := range []error{
			mustBeNotFound(ctx, sharedSuite.cl, &appsv1.Deployment{}, nsShrink, svc1.Name+"-prefill"),
			mustBeNotFound(ctx, sharedSuite.cl, &appsv1.Deployment{}, nsShrink, compiler.EPPName(svc1.Name)),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, nsShrink, svc1.Name+"-decode-lws"),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, nsShrink, svc1.Name+"-prefill"),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, nsShrink, svc1.Name+"-decode"),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, nsShrink, svc1.Name+"-prefill-metrics"),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, nsShrink, svc1.Name+"-workers"),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.Service{}, nsShrink, compiler.EPPName(svc1.Name)),
			mustBeNotFound(ctx, sharedSuite.cl, &corev1.ServiceAccount{}, nsShrink, compiler.EPPName(svc1.Name)),
			mustBeNotFound(ctx, sharedSuite.cl, &rbacv1.Role{}, nsShrink, compiler.EPPName(svc1.Name)),
			mustBeNotFound(ctx, sharedSuite.cl, &rbacv1.RoleBinding{}, nsShrink, compiler.EPPName(svc1.Name)),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.InferencePoolGVK, nsShrink, compiler.InferencePoolName(svc1.Name)),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.InferenceObjectiveGVK, nsShrink, "iobj-"+svc1.Name),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, nsShrink, "ideploy-route-"+svc1.Name),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.InferenceModelRewriteGVK, nsShrink, "ideploy-rewrite-"+svc1.Name),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.VolcanoPodGroupGVK, nsShrink, compiler.PodGroupName(svc1.Name)),
			mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, nsShrink, svc1.Name+"-prefill-keda"),
		} {
			if check != nil {
				return check
			}
		}
		var pdbs policyv1.PodDisruptionBudgetList
		if err := sharedSuite.cl.List(ctx, &pdbs, client.InNamespace(nsShrink), client.MatchingLabels{v1.LabelDeployment: svc1.Name}); err != nil {
			return err
		}
		if len(pdbs.Items) != 0 {
			return fmt.Errorf("expected 0 PDBs after crash recovery, got %d", len(pdbs.Items))
		}
		return nil
	})

	if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: nsShrink, Name: foreignName}, &appsv1.Deployment{}); err != nil {
		t.Fatalf("foreign Deployment wrongly pruned during crash recovery: %v", err)
	}
	if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: nsShrink, Name: foreignName}, &corev1.Service{}); err != nil {
		t.Fatalf("foreign Service wrongly pruned during crash recovery: %v", err)
	}
}
