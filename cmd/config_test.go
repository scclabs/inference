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

package main

import (
	"flag"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestLoadConfigFileWithFlagOverrides_ArraysAndPrecedence(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	yamlBody := `defaultEPPEnabled: false
eppServiceAccountName: "from-file-sa"
maxConcurrentReconciles: 16
kubeAPIQPS: 150
watchNamespaces: ["ns-a", "ns-b"]
propagateLabelPrefixes: "kueue.x-k8s.io/,custom.io/"
allowedKEDATriggerTypes: ["prometheus", "cron"]
`
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	cfg := defaultManagerConfig()
	var parsedPath string
	bindFlags(fs, &cfg, &parsedPath)

	extraCalls := 0
	fs.Func("synthetic-zap", "test", func(string) error {
		extraCalls++
		return nil
	})

	if err := fs.Parse([]string{
		"--config=" + cfgPath,
		"--max-concurrent-reconciles=24",
		"--epp-service-account=from-cli-sa",
		"--synthetic-zap=debug",
	}); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	if extraCalls != 1 {
		t.Fatalf("expected extra flag Set() once, got %d", extraCalls)
	}

	loaded, err := loadConfigFileWithFlagOverrides(parsedPath, fs)
	if err != nil {
		t.Fatalf("loadConfigFileWithFlagOverrides: %v", err)
	}
	if extraCalls != 1 {
		t.Fatalf("loadConfigFileWithFlagOverrides re-invoked non-config flag: calls=%d", extraCalls)
	}
	if loaded.DefaultEPPEnabled {
		t.Fatalf("defaultEPPEnabled = true, want false")
	}
	if loaded.EPPServiceAccountName != "from-cli-sa" {
		t.Fatalf("eppServiceAccountName = %q, want CLI override from-cli-sa", loaded.EPPServiceAccountName)
	}
	if loaded.MaxConcurrentReconciles != 24 {
		t.Fatalf("maxConcurrentReconciles = %d, want CLI override 24", loaded.MaxConcurrentReconciles)
	}
	if loaded.KubeAPIQPS != 150 {
		t.Fatalf("kubeAPIQPS = %v, want 150", loaded.KubeAPIQPS)
	}
	if !slices.Equal([]string(loaded.WatchNamespaces), []string{"ns-a", "ns-b"}) {
		t.Fatalf("watchNamespaces = %v, want [ns-a ns-b]", loaded.WatchNamespaces)
	}
	if !slices.Equal([]string(loaded.PropagateLabelPrefixes), []string{"kueue.x-k8s.io/", "custom.io/"}) {
		t.Fatalf("propagateLabelPrefixes = %v, want [kueue.x-k8s.io/ custom.io/]", loaded.PropagateLabelPrefixes)
	}
	if !slices.Equal([]string(loaded.AllowedKEDATriggerTypes), []string{"prometheus", "cron"}) {
		t.Fatalf("allowedKEDATriggerTypes = %v, want [prometheus cron]", loaded.AllowedKEDATriggerTypes)
	}
}

func TestHelmConfigMapSchemaStrictlyMatchesManagerConfig(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	yamlBody := `metricsBindAddress: ":8080"
metricsSecure: false
enablePerDeploymentMetrics: false
healthProbeBindAddress: ":8081"
leaderElect: true
enableWebhooks: true
kubeAPIQPS: 100
kubeAPIBurst: 200
maxConcurrentReconciles: 8
prometheusAddress: "http://prometheus-operated.monitoring.svc:9090"
defaultEPPEnabled: true
eppServiceAccountName: "custom-epp-viewer"
defaultGatewayName: "shared"
defaultGatewayNamespace: "gateway-system"
defaultGatewaySectionName: "https"
defaultModelHeader: "X-Gateway-Model-Name"
watchNamespaces: []
enableGangIntegration: true
enableLWSIntegration: true
enableGatewayIntegration: true
enableKEDAIntegration: true
preStopHandlerMode: "sleep"
enableHardwareFaultHealing: true
unhealthyNodeTaints: ["nvidia.com/gpu=unhealthy","node.kubernetes.io/out-of-service"]
propagateLabelPrefixes: ["kueue.x-k8s.io/"]
propagateAnnotationPrefixes: ["kueue.x-k8s.io/"]
omitDefaultResources: false
defaultWorkerCPU: "8"
defaultWorkerMemory: "32Gi"
defaultShmSize: "8Gi"
allowedEngineImagePrefixes: []
allowedEPPImagePrefixes: []
allowedSidecarImagePrefixes: []
allowedKEDATriggerTypes: ["prometheus","cron","cpu","memory"]
allowedCSIDrivers: []
enforceCSIDriverAllowlist: false
allowCustomPrometheusAddress: false
allowTenantHostNetwork: false
requireSecretMountLabel: false
requireNonRoot: false
`
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	fs := flag.NewFlagSet("helm-schema", flag.ContinueOnError)
	cfg := defaultManagerConfig()
	var unused string
	bindFlags(fs, &cfg, &unused)
	loaded, err := loadConfigFileWithFlagOverrides(cfgPath, fs)
	if err != nil {
		t.Fatalf("Helm ConfigMap config.yaml failed strict parse: %v", err)
	}
	if err := validateManagerConfig(loaded); err != nil {
		t.Fatalf("Helm ConfigMap config.yaml failed validation: %v", err)
	}
}

func TestValidateManagerConfig(t *testing.T) {
	base := defaultManagerConfig()
	if err := validateManagerConfig(base); err != nil {
		t.Fatalf("default config failed: err=%v", err)
	}
	for _, validSA := range []string{"custom-epp-viewer", "epp.viewer.v1", "sa0"} {
		c := defaultManagerConfig()
		c.EPPServiceAccountName = validSA
		if err := validateManagerConfig(c); err != nil {
			t.Fatalf("valid --epp-service-account %q failed: %v", validSA, err)
		}
	}

	cases := []struct {
		name    string
		mutate  func(*managerConfig)
		wantErr string
	}{
		{
			name:    "invalid prestop-handler-mode",
			mutate:  func(c *managerConfig) { c.PreStopHandlerMode = "invalid" },
			wantErr: "prestop-handler-mode",
		},
		{
			name:    "invalid webhook port",
			mutate:  func(c *managerConfig) { c.EnableWebhooks = true; c.WebhookPort = 70000 },
			wantErr: "webhook-port",
		},
		{
			name:    "non-positive QPS",
			mutate:  func(c *managerConfig) { c.KubeAPIQPS = 0 },
			wantErr: "kube-api-qps",
		},
		{
			name:    "NaN QPS",
			mutate:  func(c *managerConfig) { c.KubeAPIQPS = math.NaN() },
			wantErr: "kube-api-qps",
		},
		{
			name:    "Inf QPS",
			mutate:  func(c *managerConfig) { c.KubeAPIQPS = math.Inf(1) },
			wantErr: "kube-api-qps",
		},
		{
			name:    "invalid default-worker-cpu quantity",
			mutate:  func(c *managerConfig) { c.DefaultWorkerCPU = "not-a-qty" },
			wantErr: "default-worker-cpu",
		},
		{
			name:    "non-positive default-shm-size quantity",
			mutate:  func(c *managerConfig) { c.DefaultShmSize = "0" },
			wantErr: "default-shm-size",
		},
		{
			name:    "invalid prometheus-address URL",
			mutate:  func(c *managerConfig) { c.PrometheusAddress = "ftp://bad" },
			wantErr: "prometheus-address",
		},
		{
			name:    "invalid epp-service-account uppercase",
			mutate:  func(c *managerConfig) { c.EPPServiceAccountName = "Bad-SA" },
			wantErr: "epp-service-account",
		},
		{
			name:    "invalid epp-service-account underscore",
			mutate:  func(c *managerConfig) { c.EPPServiceAccountName = "bad_sa" },
			wantErr: "epp-service-account",
		},
		{
			name:    "invalid epp-service-account whitespace",
			mutate:  func(c *managerConfig) { c.EPPServiceAccountName = "   " },
			wantErr: "epp-service-account",
		},
		{
			name:    "invalid epp-service-account leading hyphen",
			mutate:  func(c *managerConfig) { c.EPPServiceAccountName = "-bad" },
			wantErr: "epp-service-account",
		},
		{
			name:    "invalid epp-service-account too long",
			mutate:  func(c *managerConfig) { c.EPPServiceAccountName = strings.Repeat("a", 254) },
			wantErr: "epp-service-account",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := defaultManagerConfig()
			tc.mutate(&c)
			err := validateManagerConfig(c)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}
}
