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
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"sigs.k8s.io/yaml"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
	inferencemanager "github.com/scclabs/inference/pkg/manager"
)

// configDuration decodes both Go duration strings (e.g. "5m") and integer nanoseconds
// in YAML/JSON config files while also implementing flag.Value for CLI flags.
type configDuration time.Duration

func (d *configDuration) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || string(b) == "null" {
		return nil
	}
	if b[0] == '"' {
		var raw string
		if err := json.Unmarshal(b, &raw); err != nil {
			return err
		}
		parsed, err := time.ParseDuration(strings.TrimSpace(raw))
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", raw, err)
		}
		*d = configDuration(parsed)
		return nil
	}
	var ns int64
	if err := json.Unmarshal(b, &ns); err != nil {
		return fmt.Errorf("duration must be a Go duration string or nanosecond integer: %w", err)
	}
	*d = configDuration(ns)
	return nil
}

func (d *configDuration) String() string {
	return time.Duration(*d).String()
}

func (d *configDuration) Set(s string) error {
	parsed, err := time.ParseDuration(strings.TrimSpace(s))
	if err != nil {
		return err
	}
	*d = configDuration(parsed)
	return nil
}

func (d configDuration) Duration() time.Duration {
	return time.Duration(d)
}

type managerConfig struct {
	MetricsAddr                    string         `json:"metricsBindAddress"`
	SecureMetrics                  bool           `json:"metricsSecure"`
	EnablePerDeploymentMetrics     bool           `json:"enablePerDeploymentMetrics"`
	ProbeAddr                      string         `json:"healthProbeBindAddress"`
	EnableLeaderElection           bool           `json:"leaderElect"`
	LeaderElectionNamespace        string         `json:"leaderElectionNamespace"`
	EnableHTTP2                    bool           `json:"enableHTTP2"`
	EnableWebhooks                 bool           `json:"enableWebhooks"`
	WebhookHost                    string         `json:"webhookHost"`
	WebhookPort                    int            `json:"webhookPort"`
	WebhookCertDir                 string         `json:"webhookCertDir"`
	KubeAPIQPS                     float64        `json:"kubeAPIQPS"`
	KubeAPIBurst                   int            `json:"kubeAPIBurst"`
	MaxConcurrentReconciles        int            `json:"maxConcurrentReconciles"`
	PrometheusAddress              string         `json:"prometheusAddress"`
	DefaultEPPMode                 string         `json:"defaultEPPMode"`
	DefaultGatewayName             string         `json:"defaultGatewayName"`
	DefaultGatewayNamespace        string         `json:"defaultGatewayNamespace"`
	DefaultGatewaySectionName      string         `json:"defaultGatewaySectionName"`
	DefaultModelHeader             string         `json:"defaultModelHeader"`
	ShardID                        int            `json:"shardID"`
	TotalShards                    int            `json:"totalShards"`
	EnableShardLabelFilter         bool           `json:"enableShardLabelFilter"`
	WatchNamespaces                string         `json:"watchNamespaces"`
	EnableGangIntegration          bool           `json:"enableGangIntegration"`
	EnableLWSIntegration           bool           `json:"enableLWSIntegration"`
	EnableGatewayIntegration       bool           `json:"enableGatewayIntegration"`
	EnableKEDAIntegration          bool           `json:"enableKEDAIntegration"`
	EnableHardwareFaultHealing     bool           `json:"enableHardwareFaultHealing"`
	EnablePrometheusActivityProbe  bool           `json:"enablePrometheusActivityProbe"`
	ActivityProbePromQL            string         `json:"activityProbePromQL"`
	ActivityProbeWindow            configDuration `json:"activityProbeWindow"`
	PropagateLabelPrefixes         string         `json:"propagateLabelPrefixes"`
	PropagateAnnotationPrefixes    string         `json:"propagateAnnotationPrefixes"`
	TenantLabelKey                 string         `json:"tenantLabelKey"`
	SpotTolerationKey              string         `json:"spotTolerationKey"`
	DefaultRDMAMode                string         `json:"defaultRDMAMode"`
	DefaultStorageInitializerImage string         `json:"defaultStorageInitializerImage"`
	PreStopHandlerMode             string         `json:"preStopHandlerMode"`
	OmitDefaultResources           bool           `json:"omitDefaultResources"`
	DefaultWorkerCPU               string         `json:"defaultWorkerCPU"`
	DefaultWorkerMemory            string         `json:"defaultWorkerMemory"`
	DefaultShmSize                 string         `json:"defaultShmSize"`
	UnhealthyNodeTaints            string         `json:"unhealthyNodeTaints"`
	AllowedEnginePrefixes          string         `json:"allowedEngineImagePrefixes"`
	AllowedFetcherPrefixes         string         `json:"allowedFetcherImagePrefixes"`
	AllowedEPPPrefixes             string         `json:"allowedEPPImagePrefixes"`
	AllowedSidecarPrefixes         string         `json:"allowedSidecarImagePrefixes"`
	AllowedPromHosts               string         `json:"allowedPrometheusHosts"`
	AllowedCSIDrivers              string         `json:"allowedCSIDrivers"`
	EnforceCSIDriverAllowlist      bool           `json:"enforceCSIDriverAllowlist"`
	AllowCustomPromAddr            bool           `json:"allowCustomPrometheusAddress"`
	AllowCustomMetricQueries       bool           `json:"allowCustomMetricQueries"`
	AllowTenantHostNetwork         bool           `json:"allowTenantHostNetwork"`
	RequireSecretMountLabel        bool           `json:"requireSecretMountLabel"`
	RequireNonRoot                 bool           `json:"requireNonRoot"`
}

func defaultManagerConfig() managerConfig {
	return managerConfig{
		MetricsAddr:                 "0",
		SecureMetrics:               false,
		EnablePerDeploymentMetrics:  false,
		ProbeAddr:                   ":8081",
		EnableLeaderElection:        false,
		EnableHTTP2:                 false,
		EnableWebhooks:              false,
		WebhookPort:                 9443,
		KubeAPIQPS:                  100,
		KubeAPIBurst:                200,
		MaxConcurrentReconciles:     8,
		PrometheusAddress:           compiler.DefaultPrometheusAddress,
		DefaultEPPMode:              string(v1.EPPModeDedicated),
		DefaultModelHeader:          compiler.DefaultModelHeaderName,
		ShardID:                     0,
		TotalShards:                 1,
		EnableGangIntegration:       true,
		EnableLWSIntegration:        true,
		EnableGatewayIntegration:    true,
		EnableKEDAIntegration:       true,
		EnableHardwareFaultHealing:  true,
		ActivityProbeWindow:         configDuration(5 * time.Minute),
		PropagateLabelPrefixes:      strings.Join(compiler.DefaultPropagateLabelPrefixes, ","),
		PropagateAnnotationPrefixes: strings.Join(compiler.DefaultPropagateAnnotationPrefixes, ","),
		SpotTolerationKey:           compiler.DefaultSpotTolerationKey,
		DefaultRDMAMode:             v1.RDMAModeIB,
		PreStopHandlerMode:          "sleep",
		DefaultWorkerCPU:            "8",
		DefaultWorkerMemory:         "32Gi",
		DefaultShmSize:              compiler.DefaultFallbackShmSize,
		UnhealthyNodeTaints:         strings.Join(inferencemanager.DefaultUnhealthyNodeTaints(), ","),
		AllowCustomPromAddr:         false,
		AllowCustomMetricQueries:    false,
		AllowTenantHostNetwork:      false,
		RequireSecretMountLabel:     false,
	}
}

func bindFlags(fs *flag.FlagSet, cfg *managerConfig, configPath *string) {
	fs.StringVar(configPath, "config", "",
		"Optional path to a YAML/JSON configuration file (explicit CLI flags override file values).")
	fs.StringVar(&cfg.MetricsAddr, "metrics-bind-address", cfg.MetricsAddr,
		"The address the metrics endpoint binds to.")
	fs.BoolVar(&cfg.SecureMetrics, "metrics-secure", cfg.SecureMetrics,
		"Serve metrics over HTTPS with Kubernetes TokenReview/SubjectAccessReview auth.")
	fs.BoolVar(&cfg.EnablePerDeploymentMetrics, "enable-per-deployment-metrics", cfg.EnablePerDeploymentMetrics,
		"Emit high-cardinality per-deployment Prometheus gauges alongside inference_deployments_by_phase.")
	fs.StringVar(&cfg.ProbeAddr, "health-probe-bind-address", cfg.ProbeAddr,
		"The address the probe endpoint binds to.")
	fs.BoolVar(&cfg.EnableLeaderElection, "leader-elect", cfg.EnableLeaderElection,
		"Enable leader election for controller manager.")
	fs.StringVar(&cfg.LeaderElectionNamespace, "leader-election-namespace", cfg.LeaderElectionNamespace,
		"Optional namespace for leader election Lease resources (required when running out-of-cluster).")
	fs.BoolVar(&cfg.EnableHTTP2, "enable-http2", cfg.EnableHTTP2,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers.")
	fs.BoolVar(&cfg.EnableWebhooks, "enable-webhooks", cfg.EnableWebhooks,
		"Serve admission webhooks (requires serving certs).")
	fs.StringVar(&cfg.WebhookHost, "webhook-host", cfg.WebhookHost,
		"Host address the admission webhook server binds to.")
	fs.IntVar(&cfg.WebhookPort, "webhook-port", cfg.WebhookPort,
		"Port the admission webhook server listens on.")
	fs.StringVar(&cfg.WebhookCertDir, "webhook-cert-dir", cfg.WebhookCertDir,
		"Directory containing tls.crt and tls.key for the admission webhook server.")
	fs.Float64Var(&cfg.KubeAPIQPS, "kube-api-qps", cfg.KubeAPIQPS,
		"Maximum sustained QPS to the Kubernetes API server.")
	fs.IntVar(&cfg.KubeAPIBurst, "kube-api-burst", cfg.KubeAPIBurst,
		"Maximum burst requests to the Kubernetes API server.")
	fs.IntVar(&cfg.MaxConcurrentReconciles, "max-concurrent-reconciles", cfg.MaxConcurrentReconciles,
		"Maximum concurrent reconciles per controller.")
	fs.StringVar(&cfg.PrometheusAddress, "prometheus-address", cfg.PrometheusAddress,
		"Default Prometheus server address for KEDA autoscaling triggers.")
	fs.StringVar(&cfg.DefaultEPPMode, "default-epp-mode", cfg.DefaultEPPMode,
		"Default EPP mode for InferenceDeployments: Dedicated or Disabled.")
	fs.StringVar(&cfg.DefaultGatewayName, "default-gateway-name", cfg.DefaultGatewayName,
		"Default Gateway name for InferenceRoute HTTPRoutes when spec.gatewayRef.name is omitted.")
	fs.StringVar(&cfg.DefaultGatewayNamespace, "default-gateway-namespace", cfg.DefaultGatewayNamespace,
		"Default Gateway namespace for InferenceRoute HTTPRoutes when spec.gatewayRef is omitted.")
	fs.StringVar(&cfg.DefaultGatewaySectionName, "default-gateway-section-name", cfg.DefaultGatewaySectionName,
		"Default parentRefs[0].sectionName for HTTPRoutes when gatewaySectionName is omitted.")
	fs.StringVar(&cfg.DefaultModelHeader, "default-model-header", cfg.DefaultModelHeader,
		"Default HTTP header key used to match logical model names in HTTPRoutes (use '-' to disable).")
	fs.IntVar(&cfg.ShardID, "shard-id", cfg.ShardID,
		"Zero-based shard index for horizontally sharded managers (-1 parses StatefulSet POD_NAME ordinal).")
	fs.IntVar(&cfg.TotalShards, "total-shards", cfg.TotalShards,
		"Total number of manager shards (1 disables sharding).")
	fs.BoolVar(&cfg.EnableShardLabelFilter, "enable-shard-label-filter", cfg.EnableShardLabelFilter,
		"Scope CRD informer caches to inference.scclabs.dev/shard=<shard-id> for linear 100k+ memory scaling.")
	fs.StringVar(&cfg.WatchNamespaces, "watch-namespaces", cfg.WatchNamespaces,
		"Optional comma-separated list of namespaces to watch (empty watches all namespaces).")
	fs.BoolVar(&cfg.EnableGangIntegration, "enable-gang-integration", cfg.EnableGangIntegration,
		"Enable Volcano / scheduler-plugins PodGroup gang scheduling integration.")
	fs.BoolVar(&cfg.EnableLWSIntegration, "enable-lws-integration", cfg.EnableLWSIntegration,
		"Enable LeaderWorkerSet multi-node workload integration.")
	fs.BoolVar(&cfg.EnableGatewayIntegration, "enable-gateway-integration", cfg.EnableGatewayIntegration,
		"Enable Gateway API HTTPRoute and GAIE InferencePool integration.")
	fs.BoolVar(&cfg.EnableKEDAIntegration, "enable-keda-integration", cfg.EnableKEDAIntegration,
		"Enable KEDA ScaledObject / HTTPScaledObject autoscaling integration.")
	fs.BoolVar(&cfg.EnableHardwareFaultHealing, "enable-hardware-fault-healing", cfg.EnableHardwareFaultHealing,
		"Enable Node health watching for GPU/RDMA hardware fault isolation and Spot preemption detection.")
	fs.BoolVar(&cfg.EnablePrometheusActivityProbe, "enable-prometheus-activity-probe", cfg.EnablePrometheusActivityProbe,
		"Query Prometheus in background batches to detect active traffic for spec.lifecycle.idleStopSeconds.")
	fs.StringVar(&cfg.ActivityProbePromQL, "activity-probe-promql", cfg.ActivityProbePromQL,
		"Optional batch PromQL template ({{window}}) returning active namespace/service series.")
	fs.Var(&cfg.ActivityProbeWindow, "activity-probe-window",
		"Lookback window used by PrometheusActivityProbe.")
	fs.StringVar(&cfg.PropagateLabelPrefixes, "propagate-label-prefixes", cfg.PropagateLabelPrefixes,
		"Comma-separated label prefixes propagated from InferenceDeployment metadata to workload Pods.")
	fs.StringVar(&cfg.PropagateAnnotationPrefixes, "propagate-annotation-prefixes", cfg.PropagateAnnotationPrefixes,
		"Comma-separated annotation prefixes propagated from InferenceDeployment metadata to workload Pods.")
	fs.StringVar(&cfg.TenantLabelKey, "tenant-label-key", cfg.TenantLabelKey,
		"Optional metadata label key used for TenantCacheSalt before falling back to namespace.")
	fs.StringVar(&cfg.SpotTolerationKey, "spot-toleration-key", cfg.SpotTolerationKey,
		"Node taint key automatically tolerated by capacityPolicy=Preemptible InferenceDeployments.")
	fs.StringVar(&cfg.DefaultRDMAMode, "default-rdma-mode", cfg.DefaultRDMAMode,
		"Default RDMA networking mode when WorkerResources.NetworkDevice.Mode is omitted (IB, Multus, or HostNetwork).")
	fs.StringVar(&cfg.DefaultStorageInitializerImage, "default-storage-initializer-image",
		cfg.DefaultStorageInitializerImage,
		"Default container image used for spec.modelSource.storageUri initialization when fetcherImage is omitted.")
	fs.StringVar(&cfg.PreStopHandlerMode, "prestop-handler-mode", cfg.PreStopHandlerMode,
		"PreStop handler rendering mode: sleep (Kubernetes native SleepAction) or exec (/bin/sh sleep for legacy webhooks).")
	fs.BoolVar(&cfg.OmitDefaultResources, "omit-default-resources", cfg.OmitDefaultResources,
		"Omit default CPU/memory fallback when roles leave resources empty (for external Mutating Webhook expansion).")
	fs.StringVar(&cfg.DefaultWorkerCPU, "default-worker-cpu", cfg.DefaultWorkerCPU,
		"Default CPU quantity applied to engine worker roles when resources.cpu is omitted.")
	fs.StringVar(&cfg.DefaultWorkerMemory, "default-worker-memory", cfg.DefaultWorkerMemory,
		"Default Memory quantity applied to engine worker roles when resources.memory is omitted.")
	fs.StringVar(&cfg.DefaultShmSize, "default-shm-size", cfg.DefaultShmSize,
		"Fallback /dev/shm sizeLimit used when worker memory is omitted.")
	fs.StringVar(&cfg.UnhealthyNodeTaints, "unhealthy-node-taints", cfg.UnhealthyNodeTaints,
		"Comma-separated node taint key[=value] rules treated as fatal hardware faults.")
	fs.StringVar(&cfg.AllowedEnginePrefixes, "allowed-engine-image-prefixes", cfg.AllowedEnginePrefixes,
		"Comma-separated allowlist of container image prefixes for engine, disaggregatedRouter, and OCI model images.")
	fs.StringVar(&cfg.AllowedFetcherPrefixes, "allowed-fetcher-image-prefixes", cfg.AllowedFetcherPrefixes,
		"Comma-separated allowlist of container image prefixes for spec.modelSource.fetcherImage.")
	fs.StringVar(&cfg.AllowedEPPPrefixes, "allowed-epp-image-prefixes", cfg.AllowedEPPPrefixes,
		"Comma-separated allowlist of container image prefixes for spec.routingAndCache.eppImage.")
	fs.StringVar(&cfg.AllowedSidecarPrefixes, "allowed-sidecar-image-prefixes", cfg.AllowedSidecarPrefixes,
		"Comma-separated allowlist of container image prefixes for spec.initContainers and spec.sidecars.")
	fs.StringVar(&cfg.AllowedPromHosts, "allowed-prometheus-hosts", cfg.AllowedPromHosts,
		"Comma-separated allowlist of hostnames allowed in spec.autoscaling.prometheusAddress.")
	fs.StringVar(&cfg.AllowedCSIDrivers, "allowed-csi-drivers", cfg.AllowedCSIDrivers,
		"Comma-separated allowlist of inline CSI drivers permitted in spec.volumes[].csi.driver.")
	fs.BoolVar(&cfg.EnforceCSIDriverAllowlist, "enforce-csi-driver-allowlist", cfg.EnforceCSIDriverAllowlist,
		"Reject inline CSI volumes unless their driver is listed in --allowed-csi-drivers.")
	fs.BoolVar(&cfg.AllowCustomPromAddr, "allow-custom-prometheus-address", cfg.AllowCustomPromAddr,
		"Allow InferenceDeployments to override spec.autoscaling.prometheusAddress.")
	fs.BoolVar(&cfg.AllowCustomMetricQueries, "allow-custom-metric-queries", cfg.AllowCustomMetricQueries,
		"Allow InferenceDeployments to supply custom PromQL in spec.autoscaling.customMetricQueries.")
	fs.BoolVar(&cfg.AllowTenantHostNetwork, "allow-tenant-host-network", cfg.AllowTenantHostNetwork,
		"Allow tenant InferenceDeployments to request networkDevice.mode=HostNetwork.")
	fs.BoolVar(&cfg.RequireSecretMountLabel, "require-secret-mount-label", cfg.RequireSecretMountLabel,
		"Require Secrets mounted by InferenceDeployment to carry inference.scclabs.dev/allow-mount=true.")
	fs.BoolVar(&cfg.RequireNonRoot, "require-non-root", cfg.RequireNonRoot,
		"Reject InferenceDeployments setting spec.securityContext.runAsNonRoot=false or runAsUser=0.")
}

func loadConfigFileWithFlagOverrides(path string, fs *flag.FlagSet) (managerConfig, error) {
	cfg := defaultManagerConfig()
	raw, err := os.ReadFile(path)
	if err != nil {
		return cfg, fmt.Errorf("read config file %q: %w", path, err)
	}
	if err := yaml.UnmarshalStrict(raw, &cfg); err != nil {
		return cfg, fmt.Errorf("parse config file %q: %w", path, err)
	}

	// Apply only explicitly set CLI flags onto the file-loaded config without re-invoking
	// non-config flags (such as --zap-*) that were already parsed on fs.
	var unusedPath string
	overrideFS := flag.NewFlagSet("override", flag.ContinueOnError)
	bindFlags(overrideFS, &cfg, &unusedPath)
	var setErr error
	fs.Visit(func(f *flag.Flag) {
		if setErr != nil || f.Name == "config" {
			return
		}
		if overrideFS.Lookup(f.Name) == nil {
			return
		}
		if err := overrideFS.Set(f.Name, f.Value.String()); err != nil {
			setErr = fmt.Errorf("apply CLI override --%s=%q: %w", f.Name, f.Value.String(), err)
		}
	})
	if setErr != nil {
		return cfg, setErr
	}
	return cfg, nil
}

func validateManagerConfig(cfg managerConfig, podName string) (int, error) {
	switch v1.EPPMode(cfg.DefaultEPPMode) {
	case "", v1.EPPModeDedicated, v1.EPPModeDisabled:
	default:
		return 0, fmt.Errorf("invalid --default-epp-mode %q: must be Dedicated or Disabled", cfg.DefaultEPPMode)
	}
	switch cfg.DefaultRDMAMode {
	case "", v1.RDMAModeIB, v1.RDMAModeMultus, v1.RDMAModeHostNetwork:
	default:
		return 0, fmt.Errorf("invalid --default-rdma-mode %q: must be IB, Multus, or HostNetwork", cfg.DefaultRDMAMode)
	}
	switch cfg.PreStopHandlerMode {
	case "", "sleep", "exec":
	default:
		return 0, fmt.Errorf("invalid --prestop-handler-mode %q: must be sleep or exec", cfg.PreStopHandlerMode)
	}
	if cfg.TotalShards < 1 {
		return 0, fmt.Errorf("invalid --total-shards %d: must be >= 1", cfg.TotalShards)
	}
	if cfg.KubeAPIQPS <= 0 {
		return 0, fmt.Errorf("invalid --kube-api-qps %v: must be > 0", cfg.KubeAPIQPS)
	}
	if cfg.KubeAPIBurst <= 0 {
		return 0, fmt.Errorf("invalid --kube-api-burst %d: must be > 0", cfg.KubeAPIBurst)
	}
	if cfg.MaxConcurrentReconciles < 1 {
		return 0, fmt.Errorf("invalid --max-concurrent-reconciles %d: must be >= 1", cfg.MaxConcurrentReconciles)
	}
	if cfg.EnableWebhooks && (cfg.WebhookPort < 1 || cfg.WebhookPort > 65535) {
		return 0, fmt.Errorf("invalid --webhook-port %d: must be between 1 and 65535", cfg.WebhookPort)
	}
	if cfg.ActivityProbeWindow.Duration() < 0 {
		return 0, fmt.Errorf("invalid --activity-probe-window %s: must be >= 0", cfg.ActivityProbeWindow.Duration())
	}

	resolvedShardID := 0
	if cfg.TotalShards > 1 {
		if cfg.ShardID < 0 {
			idx := strings.LastIndex(podName, "-")
			if idx < 0 || idx == len(podName)-1 {
				return 0, fmt.Errorf(
					"--shard-id=-1 with --total-shards=%d requires StatefulSet POD_NAME ending with -<ordinal>, got %q",
					cfg.TotalShards, podName,
				)
			}
			ord, err := strconv.Atoi(podName[idx+1:])
			if err != nil || ord < 0 {
				return 0, fmt.Errorf("--shard-id=-1 failed to parse ordinal from POD_NAME %q", podName)
			}
			resolvedShardID = ord
		} else {
			resolvedShardID = cfg.ShardID
		}
		if resolvedShardID < 0 || resolvedShardID >= cfg.TotalShards {
			return 0, fmt.Errorf("resolved shardID %d is out of range [0, %d)", resolvedShardID, cfg.TotalShards)
		}
	} else if cfg.ShardID > 0 {
		return 0, fmt.Errorf("invalid --shard-id %d for --total-shards=1: must be 0 or -1", cfg.ShardID)
	}
	return resolvedShardID, nil
}
