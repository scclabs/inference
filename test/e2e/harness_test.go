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

// Package e2e executes full-process end-to-end tests against a real Kubernetes
// API server + etcd control plane (envtest) with all inference CRDs, upstream
// ecosystem CRDs (LWS, GAIE, Gateway API, Volcano, KEDA), TLS admission webhooks,
// and the compiled cmd/main.go manager binary running as an external OS process.
package e2e

import (
	"bytes"
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

const (
	defaultE2ETimeout  = 25 * time.Second
	defaultE2EInterval = 100 * time.Millisecond
	e2eEngineImage     = "vllm/vllm-openai:v0.9.2"
	e2eSGLangImage     = "lmsysorg/sglang:v0.4.5"
	e2eFetcherImage    = "ghcr.io/example/storage-initializer:v1.0.0"
)

var (
	sharedSuite *e2eSuite
	nsSeq       atomic.Int64
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type managerProcess struct {
	cmd         *exec.Cmd
	logs        *lockedBuffer
	metricsAddr string
	probeAddr   string
	webhookAddr string
	done        chan error
}

func (p *managerProcess) stop(sig os.Signal, waitTimeout time.Duration) error {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return nil
	}
	_ = p.cmd.Process.Signal(sig)
	select {
	case err := <-p.done:
		return err
	case <-time.After(waitTimeout):
		_ = p.cmd.Process.Kill()
		return <-p.done
	}
}

type e2eSuite struct {
	repoRoot       string
	tmpDir         string
	managerBin     string
	kubeconfigPath string
	configYAMLPath string
	env            *envtest.Environment
	restCfg        *rest.Config
	scheme         *runtime.Scheme
	cl             client.Client

	procMu sync.Mutex
	proc   *managerProcess
}

func TestMain(m *testing.M) {
	logf.SetLogger(zap.New(zap.WriteTo(io.Discard)))
	suite, err := setupE2ESuite()
	if err != nil {
		fmt.Fprintf(os.Stderr, "E2E suite bootstrap failed: %v\n", err)
		os.Exit(1)
	}
	sharedSuite = suite
	code := m.Run()
	suite.teardown()
	os.Exit(code)
}

func setupE2ESuite() (*e2eSuite, error) {
	repoRoot, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		return nil, err
	}
	tmpDir, err := os.MkdirTemp("", "inference-e2e-*")
	if err != nil {
		return nil, err
	}
	cleanup := func() { _ = os.RemoveAll(tmpDir) }

	// Build the actual cmd/main.go binary once for all subprocess E2E tests.
	managerBin := filepath.Join(tmpDir, "manager")
	buildCmd := exec.Command("go", "build", "-o", managerBin, "./cmd")
	buildCmd.Dir = repoRoot
	if out, err := buildCmd.CombinedOutput(); err != nil {
		cleanup()
		return nil, fmt.Errorf("build manager binary: %w\n%s", err, string(out))
	}

	s := newE2EScheme()
	env := newEnvTestEnvironment(repoRoot, true)
	cfg, err := env.Start()
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("start envtest: %w", err)
	}

	kubeconfigPath := filepath.Join(tmpDir, "kubeconfig")
	if err := writeKubeconfig(cfg, kubeconfigPath); err != nil {
		_ = env.Stop()
		cleanup()
		return nil, err
	}

	// Write a real YAML --config file to verify config-file loading + CLI flag overrides E2E.
	configYAMLPath := filepath.Join(tmpDir, "manager-config.yaml")
	configYAML := fmt.Sprintf(`defaultEPPMode: Dedicated
defaultGatewayName: ai-gateway
defaultGatewayNamespace: gateway-system
defaultGatewaySectionName: https
defaultStorageInitializerImage: %s
enablePerDeploymentMetrics: false
allowTenantHostNetwork: false
allowCustomPrometheusAddress: false
allowCustomMetricQueries: false
requireSecretMountLabel: true
requireNonRoot: true
enforceCSIDriverAllowlist: true
allowedEngineImagePrefixes: "vllm/,lmsysorg/,ghcr.io/trusted/,nvcr.io/"
allowedSidecarImagePrefixes: "ghcr.io/trusted/,ghcr.io/llm-d/"
allowedCSIDrivers: "juicefs.csi.io,tos.csi.volcengine.com"
maxConcurrentReconciles: 8
kubeAPIQPS: 100
kubeAPIBurst: 200
`, e2eFetcherImage)
	if err := os.WriteFile(configYAMLPath, []byte(configYAML), 0o600); err != nil {
		_ = env.Stop()
		cleanup()
		return nil, err
	}

	cl, err := client.New(cfg, client.Options{Scheme: s})
	if err != nil {
		_ = env.Stop()
		cleanup()
		return nil, err
	}

	suite := &e2eSuite{
		repoRoot:       repoRoot,
		tmpDir:         tmpDir,
		managerBin:     managerBin,
		kubeconfigPath: kubeconfigPath,
		configYAMLPath: configYAMLPath,
		env:            env,
		restCfg:        cfg,
		scheme:         s,
		cl:             cl,
	}
	if err := suite.startPrimaryManager(); err != nil {
		suite.teardown()
		return nil, err
	}
	return suite, nil
}

func (s *e2eSuite) teardown() {
	s.procMu.Lock()
	proc := s.proc
	s.proc = nil
	s.procMu.Unlock()
	if proc != nil {
		_ = proc.stop(syscall.SIGTERM, 10*time.Second)
	}
	if s.env != nil {
		_ = s.env.Stop()
	}
	if s.tmpDir != "" {
		_ = os.RemoveAll(s.tmpDir)
	}
}

func (s *e2eSuite) startPrimaryManager() error {
	metricsPort, err := freeTCPPort()
	if err != nil {
		return err
	}
	probePort, err := freeTCPPort()
	if err != nil {
		return err
	}
	metricsAddr := fmt.Sprintf("127.0.0.1:%d", metricsPort)
	probeAddr := fmt.Sprintf("127.0.0.1:%d", probePort)
	webhookHost := s.env.WebhookInstallOptions.LocalServingHost
	webhookPort := s.env.WebhookInstallOptions.LocalServingPort
	webhookAddr := net.JoinHostPort(webhookHost, strconv.Itoa(webhookPort))

	args := []string{
		"--config=" + s.configYAMLPath,
		"--kubeconfig=" + s.kubeconfigPath,
		"--metrics-bind-address=" + metricsAddr,
		"--health-probe-bind-address=" + probeAddr,
		"--enable-webhooks=true",
		"--webhook-host=" + webhookHost,
		"--webhook-port=" + strconv.Itoa(webhookPort),
		"--webhook-cert-dir=" + s.env.WebhookInstallOptions.LocalServingCertDir,
		"--leader-elect=true",
		"--leader-election-namespace=kube-system",
		"--zap-devel=false",
	}
	proc, err := launchManagerProcess(s.managerBin, args, nil, metricsAddr, probeAddr, webhookAddr)
	if err != nil {
		return err
	}

	s.procMu.Lock()
	s.proc = proc
	s.procMu.Unlock()

	if err := waitManagerReady(proc, 30*time.Second); err != nil {
		return fmt.Errorf("primary manager failed to become ready: %w\n--- manager logs ---\n%s",
			err, proc.logs.String())
	}
	if err := waitForLease(s.cl, "kube-system", "inference.scclabs.dev", 25*time.Second); err != nil {
		return fmt.Errorf("primary manager failed to acquire leader Lease: %w\n--- manager logs ---\n%s",
			err, proc.logs.String())
	}
	return nil
}

func launchManagerProcess(
	bin string,
	args []string,
	extraEnv []string,
	metricsAddr, probeAddr, webhookAddr string,
) (*managerProcess, error) {
	logs := &lockedBuffer{}
	cmd := exec.Command(bin, args...)
	cmd.Env = append(os.Environ(), extraEnv...)
	cmd.Stdout = logs
	cmd.Stderr = logs
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("start manager process: %w", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- cmd.Wait()
	}()
	return &managerProcess{
		cmd:         cmd,
		logs:        logs,
		metricsAddr: metricsAddr,
		probeAddr:   probeAddr,
		webhookAddr: webhookAddr,
		done:        done,
	}, nil
}

func waitManagerReady(proc *managerProcess, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	httpClient := &http.Client{Timeout: 2 * time.Second}
	for time.Now().Before(deadline) {
		select {
		case err := <-proc.done:
			return fmt.Errorf("manager exited prematurely (%v)", err)
		default:
		}
		readyOK := probeHTTP200(httpClient, "http://"+proc.probeAddr+"/readyz")
		healthOK := probeHTTP200(httpClient, "http://"+proc.probeAddr+"/healthz")
		metricsOK := proc.metricsAddr == "" || probeHTTP200(httpClient, "http://"+proc.metricsAddr+"/metrics")
		webhookOK := true
		if proc.webhookAddr != "" {
			conn, err := tls.DialWithDialer(&net.Dialer{Timeout: time.Second}, "tcp", proc.webhookAddr,
				&tls.Config{InsecureSkipVerify: true}) //nolint:gosec // self-signed envtest webhook cert
			if err != nil {
				webhookOK = false
			} else {
				_ = conn.Close()
			}
		}
		if readyOK && healthOK && metricsOK && webhookOK {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for manager readyz/healthz/metrics/webhook")
}

func waitForLease(cl client.Client, ns, name string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var lease coordinationv1.Lease
		err := cl.Get(context.Background(), types.NamespacedName{Namespace: ns, Name: name}, &lease)
		if err == nil && lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity != "" {
			return nil
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for Lease %s/%s holder", ns, name)
}

func probeHTTP200(c *http.Client, rawURL string) bool {
	resp, err := c.Get(rawURL)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode == http.StatusOK
}

func (s *e2eSuite) currentProc() *managerProcess {
	s.procMu.Lock()
	defer s.procMu.Unlock()
	return s.proc
}

func (s *e2eSuite) scrapeMetrics(t *testing.T) string {
	t.Helper()
	proc := s.currentProc()
	if proc == nil {
		t.Fatal("primary manager process is not running")
	}
	resp, err := http.Get("http://" + proc.metricsAddr + "/metrics") //nolint:noctx
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read /metrics: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics HTTP %d: %s", resp.StatusCode, string(body))
	}
	return string(body)
}

// metricValue parses a Prometheus text exposition sample matching metricName and all wantLabels.
func (s *e2eSuite) metricValue(t *testing.T, metricName string, wantLabels map[string]string) (float64, bool) {
	t.Helper()
	text := s.scrapeMetrics(t)
	return parsePrometheusSample(text, metricName, wantLabels)
}

func parsePrometheusSample(text, metricName string, wantLabels map[string]string) (float64, bool) {
	for line := range strings.SplitSeq(text, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if !strings.HasPrefix(line, metricName) {
			continue
		}
		tail := line[len(metricName):]
		if len(tail) == 0 || (tail[0] != '{' && tail[0] != ' ') {
			continue
		}
		matched := true
		for k, v := range wantLabels {
			needle := fmt.Sprintf(`%s="%s"`, k, v)
			if !strings.Contains(tail, needle) {
				matched = false
				break
			}
		}
		if !matched {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		val, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err == nil {
			return val, true
		}
	}
	return 0, false
}

func (s *e2eSuite) newNamespace(t *testing.T, prefix string) string {
	t.Helper()
	ns := fmt.Sprintf("e2e-%s-%d", prefix, nsSeq.Add(1))
	obj := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}
	if err := s.cl.Create(context.Background(), obj); err != nil {
		t.Fatalf("create namespace %s: %v", ns, err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		// Clean up all InferenceDeployments and InferenceRoutes explicitly so metrics & caches drain cleanly.
		var deps v1.InferenceDeploymentList
		if err := s.cl.List(ctx, &deps, client.InNamespace(ns)); err == nil {
			for i := range deps.Items {
				_ = s.cl.Delete(ctx, &deps.Items[i])
			}
		}
		var routes v1.InferenceRouteList
		if err := s.cl.List(ctx, &routes, client.InNamespace(ns)); err == nil {
			for i := range routes.Items {
				_ = s.cl.Delete(ctx, &routes.Items[i])
			}
		}
		_ = s.cl.Delete(ctx, obj)
	})
	return ns
}

func (s *e2eSuite) createClusterFlavor(t *testing.T, flavor *v1.ClusterInferenceFlavor) {
	t.Helper()
	if err := s.cl.Create(context.Background(), flavor); err != nil {
		t.Fatalf("create ClusterInferenceFlavor %s: %v", flavor.Name, err)
	}
	t.Cleanup(func() {
		_ = s.cl.Delete(context.Background(), flavor)
	})
}

func (s *e2eSuite) createNode(t *testing.T, node *corev1.Node) {
	t.Helper()
	if err := s.cl.Create(context.Background(), node); err != nil {
		t.Fatalf("create Node %s: %v", node.Name, err)
	}
	t.Cleanup(func() {
		_ = s.cl.Delete(context.Background(), node)
	})
}

func eventually(t *testing.T, timeout time.Duration, desc string, check func() error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var lastErr error
	for time.Now().Before(deadline) {
		if err := check(); err == nil {
			return
		} else {
			lastErr = err
		}
		time.Sleep(defaultE2EInterval)
	}
	var logTail string
	if sharedSuite != nil {
		if proc := sharedSuite.currentProc(); proc != nil {
			raw := proc.logs.String()
			if len(raw) > 4000 {
				raw = raw[len(raw)-4000:]
			}
			logTail = "\n--- primary manager log tail ---\n" + raw
		}
	}
	t.Fatalf("eventually(%s) timed out after %s: %v%s", desc, timeout, lastErr, logTail)
}

func getUnstructured(ctx context.Context, cl client.Client, gvk schema.GroupVersionKind, ns, name string) (*unstructured.Unstructured, error) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	if err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, u); err != nil {
		return nil, err
	}
	return u, nil
}

func mustBeNotFound(ctx context.Context, cl client.Client, obj client.Object, ns, name string) error {
	err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, obj)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err == nil {
		return fmt.Errorf("%T %s/%s still exists (expected NotFound)", obj, ns, name)
	}
	return err
}

func mustBeUnstructuredNotFound(ctx context.Context, cl client.Client, gvk schema.GroupVersionKind, ns, name string) error {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	return mustBeNotFound(ctx, cl, u, ns, name)
}

func assertOwnedBy(t *testing.T, child metav1.Object, ownerUID types.UID, ownerName string) {
	t.Helper()
	for _, ref := range child.GetOwnerReferences() {
		if ref.UID == ownerUID && ref.Name == ownerName &&
			ref.Controller != nil && *ref.Controller &&
			ref.BlockOwnerDeletion != nil && *ref.BlockOwnerDeletion {
			return
		}
	}
	t.Errorf("object %s/%s missing controller OwnerReference to %s (uid=%s): %+v",
		child.GetNamespace(), child.GetName(), ownerName, ownerUID, child.GetOwnerReferences())
}

func newE2EScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(v1.AddToScheme(s))
	for _, gvk := range []schema.GroupVersionKind{
		compiler.LeaderWorkerSetGVK,
		compiler.InferencePoolGVK,
		compiler.InferenceObjectiveGVK,
		compiler.InferenceModelRewriteGVK,
		compiler.HTTPRouteGVK,
		compiler.VolcanoPodGroupGVK,
		compiler.ScaledObjectGVK,
		compiler.HTTPScaledObjectGVK,
		{Group: "gateway.networking.k8s.io", Version: "v1beta1", Kind: "ReferenceGrant"},
	} {
		s.AddKnownTypeWithName(gvk, &unstructured.Unstructured{})
		s.AddKnownTypeWithName(
			schema.GroupVersionKind{Group: gvk.Group, Version: gvk.Version, Kind: gvk.Kind + "List"},
			&unstructured.UnstructuredList{},
		)
	}
	return s
}

func newEnvTestEnvironment(repoRoot string, withWebhooks bool) *envtest.Environment {
	env := &envtest.Environment{
		CRDDirectoryPaths: []string{
			filepath.Join(repoRoot, "config", "crd", "bases"),
			filepath.Join(repoRoot, "internal", "controller", "testdata", "crds"),
			filepath.Join(repoRoot, "test", "e2e", "testdata", "crds"),
		},
		ErrorIfCRDPathMissing: true,
	}
	if withWebhooks {
		env.WebhookInstallOptions = envtest.WebhookInstallOptions{
			Paths: []string{filepath.Join(repoRoot, "config", "webhook")},
		}
	}
	if dir := findEnvTestBinaries(repoRoot); dir != "" {
		env.BinaryAssetsDirectory = dir
	}
	return env
}

func findEnvTestBinaries(repoRoot string) string {
	if os.Getenv("KUBEBUILDER_ASSETS") != "" {
		return ""
	}
	basePath := filepath.Join(repoRoot, "bin", "k8s")
	entries, err := os.ReadDir(basePath)
	if err != nil {
		return ""
	}
	for _, entry := range entries {
		if entry.IsDir() {
			return filepath.Join(basePath, entry.Name())
		}
	}
	return ""
}

func writeKubeconfig(cfg *rest.Config, dst string) error {
	apiCfg := clientcmdapi.NewConfig()
	apiCfg.Clusters["envtest"] = &clientcmdapi.Cluster{
		Server:                   cfg.Host,
		CertificateAuthorityData: cfg.CAData,
	}
	apiCfg.AuthInfos["admin"] = &clientcmdapi.AuthInfo{
		ClientCertificateData: cfg.CertData,
		ClientKeyData:         cfg.KeyData,
		Token:                 cfg.BearerToken,
		Username:              cfg.Username,
		Password:              cfg.Password,
	}
	apiCfg.Contexts["envtest"] = &clientcmdapi.Context{
		Cluster:  "envtest",
		AuthInfo: "admin",
	}
	apiCfg.CurrentContext = "envtest"
	return clientcmd.WriteToFile(*apiCfg, dst)
}

func freeTCPPort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = ln.Close() }()
	return ln.Addr().(*net.TCPAddr).Port, nil
}
