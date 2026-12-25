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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestLoadConfigFileWithFlagOverrides_DurationArraysAndPrecedence(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	yamlBody := `defaultEPPMode: Disabled
activityProbeWindow: "7m30s"
maxConcurrentReconciles: 16
kubeAPIQPS: 150
watchNamespaces: ["ns-a", "ns-b"]
propagateLabelPrefixes: "kueue.x-k8s.io/,custom.io/"
`
	if err := os.WriteFile(cfgPath, []byte(yamlBody), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	cfg := defaultManagerConfig()
	var parsedPath string
	bindFlags(fs, &cfg, &parsedPath)

	// Register a synthetic non-config flag to ensure loadConfigFileWithFlagOverrides
	// never invokes its Set() a second time.
	extraCalls := 0
	fs.Func("synthetic-zap", "test", func(string) error {
		extraCalls++
		return nil
	})

	if err := fs.Parse([]string{
		"--config=" + cfgPath,
		"--max-concurrent-reconciles=24",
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
	if loaded.DefaultEPPMode != "Disabled" {
		t.Fatalf("defaultEPPMode = %q, want Disabled", loaded.DefaultEPPMode)
	}
	if loaded.ActivityProbeWindow.Duration() != 7*time.Minute+30*time.Second {
		t.Fatalf("activityProbeWindow = %s, want 7m30s", loaded.ActivityProbeWindow.Duration())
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
}

func TestHelmConfigMapSchemaStrictlyMatchesManagerConfig(t *testing.T) {
	// Representative full config.yaml matching charts/inference/templates/configmap.yaml.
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
defaultEPPMode: "Dedicated"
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
enablePrometheusActivityProbe: false
activityProbePromQL: ""
activityProbeWindow: "5m"
propagateLabelPrefixes: ["kueue.x-k8s.io/"]
propagateAnnotationPrefixes: ["kueue.x-k8s.io/"]
tenantLabelKey: ""
spotTolerationKey: "cloud.kubernetes.io/spot"
defaultRDMAMode: "IB"
defaultStorageInitializerImage: ""
omitDefaultResources: false
defaultWorkerCPU: "8"
defaultWorkerMemory: "32Gi"
defaultShmSize: "8Gi"
allowedEngineImagePrefixes: []
allowedFetcherImagePrefixes: []
allowedEPPImagePrefixes: []
allowedSidecarImagePrefixes: []
allowedPrometheusHosts: []
allowedCSIDrivers: []
enforceCSIDriverAllowlist: false
allowCustomPrometheusAddress: false
allowCustomMetricQueries: false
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

	cases := []struct {
		name    string
		mutate  func(*managerConfig)
		wantErr string
	}{
		{
			name:    "invalid default-epp-mode",
			mutate:  func(c *managerConfig) { c.DefaultEPPMode = "Shared" },
			wantErr: "default-epp-mode",
		},
		{
			name:    "invalid default-rdma-mode",
			mutate:  func(c *managerConfig) { c.DefaultRDMAMode = "BadMode" },
			wantErr: "default-rdma-mode",
		},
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
