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
	"crypto/tls"
	"flag"
	"fmt"
	"os"
	"strings"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/webhook"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/metrics"
	"github.com/scclabs/inference/pkg/compiler"
	inferencemanager "github.com/scclabs/inference/pkg/manager"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("setup")
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1.AddToScheme(scheme))
}

func main() {
	cfg := defaultManagerConfig()
	var configPath string
	bindFlags(flag.CommandLine, &cfg, &configPath)

	zapOpts := zap.Options{Development: false}
	zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&zapOpts)))

	if configPath != "" {
		loaded, err := loadConfigFileWithFlagOverrides(configPath, flag.CommandLine)
		if err != nil {
			setupLog.Error(err, "Failed to load manager configuration", "config", configPath)
			os.Exit(1)
		}
		cfg = loaded
	}

	resolvedShardID, err := validateManagerConfig(cfg, os.Getenv("POD_NAME"))
	if err != nil {
		setupLog.Error(err, "Invalid manager configuration")
		os.Exit(1)
	}

	metrics.SetPerDeploymentMetricsEnabled(cfg.EnablePerDeploymentMetrics)

	var tlsOpts []func(*tls.Config)
	if !cfg.EnableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			c.NextProtos = []string{"http/1.1"}
		})
	}

	metricsOpts := metricsserver.Options{
		BindAddress:   cfg.MetricsAddr,
		SecureServing: cfg.SecureMetrics,
		TLSOpts:       tlsOpts,
	}
	if cfg.SecureMetrics {
		metricsOpts.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	restCfg := ctrl.GetConfigOrDie()
	restCfg.QPS = float32(cfg.KubeAPIQPS)
	restCfg.Burst = cfg.KubeAPIBurst

	leaderElectionID := "inference.scclabs.dev"
	if cfg.TotalShards > 1 {
		leaderElectionID = fmt.Sprintf("inference.scclabs.dev-shard-%d", resolvedShardID)
	}

	mgrOpts := ctrl.Options{
		Scheme: scheme,
		Cache: inferencemanager.CacheOptions(inferencemanager.CacheConfig{
			EnableNodeCache:        cfg.EnableHardwareFaultHealing,
			WatchNamespaces:        splitCSV(cfg.WatchNamespaces),
			ShardID:                resolvedShardID,
			TotalShards:            cfg.TotalShards,
			EnableShardLabelFilter: cfg.EnableShardLabelFilter,
		}),
		Metrics:                       metricsOpts,
		HealthProbeBindAddress:        cfg.ProbeAddr,
		LeaderElection:                cfg.EnableLeaderElection,
		LeaderElectionID:              leaderElectionID,
		LeaderElectionNamespace:       cfg.LeaderElectionNamespace,
		LeaderElectionReleaseOnCancel: true,
	}
	if cfg.EnableWebhooks {
		mgrOpts.WebhookServer = webhook.NewServer(webhook.Options{
			Host:    cfg.WebhookHost,
			Port:    cfg.WebhookPort,
			CertDir: cfg.WebhookCertDir,
			TLSOpts: tlsOpts,
		})
	}

	mgr, err := ctrl.NewManager(restCfg, mgrOpts)
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	if err := inferencemanager.RegisterControllers(mgr, inferencemanager.Options{
		MaxConcurrentReconciles:       cfg.MaxConcurrentReconciles,
		DefaultPrometheusAddress:      cfg.PrometheusAddress,
		DefaultEPPMode:                v1.EPPMode(cfg.DefaultEPPMode),
		DefaultGatewayName:            cfg.DefaultGatewayName,
		DefaultGatewayNamespace:       cfg.DefaultGatewayNamespace,
		DefaultGatewaySectionName:     cfg.DefaultGatewaySectionName,
		DefaultModelHeader:            cfg.DefaultModelHeader,
		ShardID:                       resolvedShardID,
		TotalShards:                   cfg.TotalShards,
		EnableShardLabelFilter:        cfg.EnableShardLabelFilter,
		EnableWebhooks:                cfg.EnableWebhooks,
		EnableGangIntegration:         cfg.EnableGangIntegration,
		EnableLWSIntegration:          cfg.EnableLWSIntegration,
		EnableGatewayIntegration:      cfg.EnableGatewayIntegration,
		EnableKEDAIntegration:         cfg.EnableKEDAIntegration,
		EnableHardwareFaultHealing:    cfg.EnableHardwareFaultHealing,
		EnablePrometheusActivityProbe: cfg.EnablePrometheusActivityProbe,
		ActivityProbePromQL:           cfg.ActivityProbePromQL,
		ActivityProbeWindow:           cfg.ActivityProbeWindow.Duration(),
		SecurityPolicy: compiler.SecurityPolicy{
			AllowedEngineImagePrefixes:  splitCSV(cfg.AllowedEnginePrefixes),
			AllowedFetcherImagePrefixes: splitCSV(cfg.AllowedFetcherPrefixes),
			AllowedEPPImagePrefixes:     splitCSV(cfg.AllowedEPPPrefixes),
			AllowedSidecarImagePrefixes: splitCSV(cfg.AllowedSidecarPrefixes),
			AllowedPrometheusHosts:      splitCSV(cfg.AllowedPromHosts),
			AllowedCSIDrivers:           splitCSV(cfg.AllowedCSIDrivers),
			EnforceCSIDriverAllowlist:   cfg.EnforceCSIDriverAllowlist || len(splitCSV(cfg.AllowedCSIDrivers)) > 0,
			DenyCustomPrometheusAddress: !cfg.AllowCustomPromAddr,
			DenyCustomMetricQueries:     !cfg.AllowCustomMetricQueries,
			DenyTenantHostNetwork:       !cfg.AllowTenantHostNetwork,
			RequireSecretMountLabel:     cfg.RequireSecretMountLabel,
			RequireNonRoot:              cfg.RequireNonRoot,
		},
		PropagateLabelPrefixes:         splitCSV(cfg.PropagateLabelPrefixes),
		PropagateAnnotationPrefixes:    splitCSV(cfg.PropagateAnnotationPrefixes),
		TenantLabelKey:                 cfg.TenantLabelKey,
		SpotTolerationKey:              cfg.SpotTolerationKey,
		DefaultRDMAMode:                cfg.DefaultRDMAMode,
		DefaultStorageInitializerImage: cfg.DefaultStorageInitializerImage,
		UseExecPreStop:                 cfg.PreStopHandlerMode == "exec",
		OmitDefaultResources:           cfg.OmitDefaultResources,
		DefaultWorkerCPU:               cfg.DefaultWorkerCPU,
		DefaultWorkerMemory:            cfg.DefaultWorkerMemory,
		DefaultShmSize:                 cfg.DefaultShmSize,
		UnhealthyNodeTaints:            splitCSV(cfg.UnhealthyNodeTaints),
	}); err != nil {
		setupLog.Error(err, "Failed to register controllers")
		os.Exit(1)
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "Failed to set up ready check")
		os.Exit(1)
	}

	setupLog.Info("Starting manager", "shardID", resolvedShardID, "totalShards", cfg.TotalShards)
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		setupLog.Error(err, "Failed to run manager")
		os.Exit(1)
	}
}

func splitCSV(raw string) []string {
	if strings.TrimSpace(raw) == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
