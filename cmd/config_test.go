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
	"strings"
	"testing"
	"time"
)

func TestLoadConfigFileWithFlagOverrides_DurationAndPrecedence(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "config.yaml")
	yamlBody := `defaultEPPMode: Disabled
activityProbeWindow: "7m30s"
maxConcurrentReconciles: 16
kubeAPIQPS: 150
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
}

func TestValidateManagerConfig(t *testing.T) {
	base := defaultManagerConfig()
	if id, err := validateManagerConfig(base, ""); err != nil || id != 0 {
		t.Fatalf("default config failed: id=%d err=%v", id, err)
	}

	cases := []struct {
		name    string
		mutate  func(*managerConfig)
		podName string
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
			name:    "total-shards zero",
			mutate:  func(c *managerConfig) { c.TotalShards = 0 },
			wantErr: "total-shards",
		},
		{
			name:    "auto-shard missing POD_NAME ordinal",
			mutate:  func(c *managerConfig) { c.TotalShards = 4; c.ShardID = -1 },
			podName: "inference-7dd6944dc5-9f642",
			wantErr: "parse ordinal",
		},
		{
			name:    "auto-shard ordinal out of range",
			mutate:  func(c *managerConfig) { c.TotalShards = 2; c.ShardID = -1 },
			podName: "inference-3",
			wantErr: "out of range",
		},
		{
			name:    "explicit shard-id out of range",
			mutate:  func(c *managerConfig) { c.TotalShards = 2; c.ShardID = 2 },
			wantErr: "out of range",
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
			_, err := validateManagerConfig(c, tc.podName)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}

	// Valid StatefulSet auto-ordinal mode.
	sharded := defaultManagerConfig()
	sharded.TotalShards = 4
	sharded.ShardID = -1
	if id, err := validateManagerConfig(sharded, "inference-2"); err != nil || id != 2 {
		t.Fatalf("auto-shard valid case: id=%d err=%v, want 2, nil", id, err)
	}
}
