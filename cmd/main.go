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
	"os"
	"strings"
	"time"

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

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
	var metricsAddr string
	var secureMetrics bool
	var enablePerServiceMetrics bool
	var probeAddr string
	var enableLeaderElection bool
	var enableHTTP2 bool
	var enableWebhooks bool
	var kubeAPIQPS float64
	var kubeAPIBurst int
	var maxConcurrentReconciles int
	var prometheusAddress string
	var defaultEPPMode string
	var sharedEPPService string
	var defaultGatewayName string
	var defaultGatewayNamespace string
	var defaultGatewaySectionName string
	var defaultModelHeader string
	var shardID int
	var totalShards int
	var enableShardLabelFilter bool
	var watchNamespaces string
	var enableModelHubAdapter bool
	var enableWorkspaceAdapter bool
	var enableGangIntegration bool
	var enableLWSIntegration bool
	var enableGatewayIntegration bool
	var enableKEDAIntegration bool
	var enableHardwareFaultHealing bool
	var enablePrometheusActivityProbe bool
	var activityProbePromQL string
	var activityProbeWindow time.Duration
	var propagateLabelPrefixes string
	var propagateAnnotationPrefixes string
	var tenantLabelKey string
	var spotTolerationKey string
	var defaultRDMAMode string
	var defaultStorageInitializerImage string
	var unhealthyNodeTaints string
	var allowedFetcherPrefixes string
	var allowedEPPPrefixes string
	var allowedSidecarPrefixes string
	var allowedPromHosts string
	var allowedCSIDrivers string
	var enforceCSIDriverAllowlist bool
	var allowCustomPromAddr bool
	var allowCustomMetricQueries bool
	var allowTenantHostNetwork bool
	var requireSecretMountLabel bool

	flag.StringVar(&metricsAddr, "metrics-bind-address", "0", "The address the metrics endpoint binds to.")
	flag.BoolVar(&secureMetrics, "metrics-secure", false,
		"Serve metrics over HTTPS with Kubernetes TokenReview/SubjectAccessReview auth.")
	flag.BoolVar(&enablePerServiceMetrics, "enable-per-deployment-metrics", true,
		"Emit high-cardinality per-deployment Prometheus gauges alongside aggregated inference_services_by_phase.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false, "Enable leader election for controller manager.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false, "If set, HTTP/2 will be enabled for the metrics server.")
	flag.BoolVar(&enableWebhooks, "enable-webhooks", false, "Serve admission webhooks (requires serving certs).")
	flag.Float64Var(&kubeAPIQPS, "kube-api-qps", 100, "Maximum sustained QPS to the Kubernetes API server.")
	flag.IntVar(&kubeAPIBurst, "kube-api-burst", 200, "Maximum burst requests to the Kubernetes API server.")
	flag.IntVar(&maxConcurrentReconciles, "max-concurrent-reconciles", 8, "Maximum concurrent reconciles per controller.")
	flag.StringVar(&prometheusAddress, "prometheus-address", compiler.DefaultPrometheusAddress,
		"Default Prometheus server address for KEDA autoscaling triggers.")
	flag.StringVar(&defaultEPPMode, "default-epp-mode", string(v1.EPPModeDedicated),
		"Default EPP mode for InferenceDeployments: Dedicated, Shared, or Disabled.")
	flag.StringVar(&sharedEPPService, "shared-epp-service", "inference-system/inference-shared-epp",
		"Namespace/Name of the shared EPP Service when default-epp-mode or eppMode is Shared.")
	flag.StringVar(&defaultGatewayName, "default-gateway-name", "",
		"Default Gateway name for InferenceRoute HTTPRoutes when spec.gatewayRef.name is omitted.")
	flag.StringVar(&defaultGatewayNamespace, "default-gateway-namespace", "",
		"Default Gateway namespace for InferenceRoute HTTPRoutes when spec.gatewayRef is omitted.")
	flag.StringVar(&defaultGatewaySectionName, "default-gateway-section-name", "",
		"Default parentRefs[0].sectionName for HTTPRoutes when gatewaySectionName is omitted.")
	flag.StringVar(&defaultModelHeader, "default-model-header", compiler.DefaultModelHeaderName,
		"Default HTTP header key used to match logical model names in HTTPRoutes (use '-' to disable).")
	flag.IntVar(&shardID, "shard-id", 0,
		"Zero-based shard index for horizontally sharded managers (-1 parses StatefulSet POD_NAME ordinal).")
	flag.IntVar(&totalShards, "total-shards", 1, "Total number of manager shards (1 disables sharding).")
	flag.BoolVar(&enableShardLabelFilter, "enable-shard-label-filter", false,
		"Scope CRD informer caches to inference.scclabs.dev/shard=<shard-id> for linear 100k+ memory scaling.")
	flag.StringVar(&watchNamespaces, "watch-namespaces", "",
		"Optional comma-separated list of namespaces to watch (empty watches all namespaces).")
	flag.BoolVar(&enableModelHubAdapter, "enable-modelhub-adapter", false,
		"Enable optional ModelHub (ClusterModel/Model and legacy ModelArtifact/ModelCache) resolution adapter.")
	flag.BoolVar(&enableWorkspaceAdapter, "enable-workspace-adapter", false,
		"Enable optional Workspace cluster-scoped InstanceType resolution adapter.")
	flag.BoolVar(&enableGangIntegration, "enable-gang-integration", true,
		"Enable Volcano / scheduler-plugins PodGroup gang scheduling integration.")
	flag.BoolVar(&enableLWSIntegration, "enable-lws-integration", true,
		"Enable LeaderWorkerSet multi-node workload integration.")
	flag.BoolVar(&enableGatewayIntegration, "enable-gateway-integration", true,
		"Enable Gateway API HTTPRoute and GAIE InferencePool integration.")
	flag.BoolVar(&enableKEDAIntegration, "enable-keda-integration", true,
		"Enable KEDA ScaledObject / HTTPScaledObject autoscaling integration.")
	flag.BoolVar(&enableHardwareFaultHealing, "enable-hardware-fault-healing", true,
		"Enable Node health watching for GPU/RDMA hardware fault isolation and Spot preemption detection.")
	flag.BoolVar(&enablePrometheusActivityProbe, "enable-prometheus-activity-probe", false,
		"Query Prometheus to detect active request traffic for spec.lifecycle.idleStopSeconds.")
	flag.StringVar(&activityProbePromQL, "activity-probe-promql", "",
		"Optional PromQL template ({{service}}, {{namespace}}, {{window}}) used by PrometheusActivityProbe.")
	flag.DurationVar(&activityProbeWindow, "activity-probe-window", 5*time.Minute,
		"Lookback window used by PrometheusActivityProbe.")
	flag.StringVar(&propagateLabelPrefixes, "propagate-label-prefixes",
		strings.Join(compiler.DefaultPropagateLabelPrefixes, ","),
		"Comma-separated label prefixes propagated from InferenceDeployment metadata to workload Pods.")
	flag.StringVar(&propagateAnnotationPrefixes, "propagate-annotation-prefixes",
		strings.Join(compiler.DefaultPropagateAnnotationPrefixes, ","),
		"Comma-separated annotation prefixes propagated from InferenceDeployment metadata to workload Pods.")
	flag.StringVar(&tenantLabelKey, "tenant-label-key", "",
		"Optional metadata label key used for TenantCacheSalt before falling back to namespace.")
	flag.StringVar(&spotTolerationKey, "spot-toleration-key", compiler.DefaultSpotTolerationKey,
		"Node taint key automatically tolerated by capacityPolicy=Preemptible InferenceDeployments.")
	flag.StringVar(&defaultRDMAMode, "default-rdma-mode", v1.RDMAModeIB,
		"Default RDMA networking mode when WorkerResources.RDMAMode is omitted (IB, Multus, or HostNetwork).")
	flag.StringVar(
		&defaultStorageInitializerImage, "default-storage-initializer-image", compiler.DefaultModelFetcherImage,
		"Default container image used for spec.modelSource.storageUri initialization when fetcherImage is omitted.")
	flag.StringVar(&unhealthyNodeTaints, "unhealthy-node-taints",
		strings.Join(inferencemanager.DefaultUnhealthyNodeTaints(), ","),
		"Comma-separated node taint key[=value] rules treated as fatal hardware faults.")
	flag.StringVar(&allowedFetcherPrefixes, "allowed-fetcher-image-prefixes", "",
		"Comma-separated allowlist of container image prefixes for spec.modelSource.fetcherImage.")
	flag.StringVar(&allowedEPPPrefixes, "allowed-epp-image-prefixes", "",
		"Comma-separated allowlist of container image prefixes for spec.routingAndCache.eppImage.")
	flag.StringVar(&allowedSidecarPrefixes, "allowed-sidecar-image-prefixes", "",
		"Comma-separated allowlist of container image prefixes for spec.initContainers and spec.sidecars.")
	flag.StringVar(&allowedPromHosts, "allowed-prometheus-hosts", "",
		"Comma-separated allowlist of hostnames allowed in spec.autoscaling.prometheusAddress.")
	flag.StringVar(&allowedCSIDrivers, "allowed-csi-drivers", "",
		"Comma-separated allowlist of inline CSI drivers permitted in spec.volumes[].csi.driver.")
	flag.BoolVar(&enforceCSIDriverAllowlist, "enforce-csi-driver-allowlist", false,
		"Reject inline CSI volumes unless their driver is listed in --allowed-csi-drivers.")
	flag.BoolVar(&allowCustomPromAddr, "allow-custom-prometheus-address", true,
		"Allow InferenceDeployments to override spec.autoscaling.prometheusAddress.")
	flag.BoolVar(&allowCustomMetricQueries, "allow-custom-metric-queries", true,
		"Allow InferenceDeployments to supply custom PromQL in spec.autoscaling.customMetricQueries.")
	flag.BoolVar(&allowTenantHostNetwork, "allow-tenant-host-network", false,
		"Allow tenant InferenceDeployments to request rdmaMode=HostNetwork without a cluster-scoped flavorRef.")
	flag.BoolVar(&requireSecretMountLabel, "require-secret-mount-label", false,
		"Require Secrets mounted by InferenceDeployment to carry inference.scclabs.dev/allow-mount=true.")

	opts := zap.Options{Development: true}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	metrics.SetPerServiceMetricsEnabled(enablePerServiceMetrics)

	resolvedShardID := inferencemanager.ResolveShardID(shardID, os.Getenv("POD_NAME"))

	var tlsOpts []func(*tls.Config)
	if !enableHTTP2 {
		tlsOpts = append(tlsOpts, func(c *tls.Config) {
			c.NextProtos = []string{"http/1.1"}
		})
	}

	metricsOpts := metricsserver.Options{
		BindAddress:   metricsAddr,
		SecureServing: secureMetrics,
		TLSOpts:       tlsOpts,
	}
	if secureMetrics {
		metricsOpts.FilterProvider = filters.WithAuthenticationAndAuthorization
	}

	restCfg := ctrl.GetConfigOrDie()
	restCfg.QPS = float32(kubeAPIQPS)
	restCfg.Burst = kubeAPIBurst

	leaderElectionID := "inference.scclabs.dev"
	if totalShards > 1 {
		leaderElectionID = "inference.scclabs.dev-shard-" + strings.TrimSpace(os.Getenv("POD_NAME"))
		if leaderElectionID == "inference.scclabs.dev-shard-" {
			leaderElectionID = "inference.scclabs.dev-shard"
		}
	}

	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme: scheme,
		Cache: inferencemanager.CacheOptions(inferencemanager.CacheConfig{
			EnableNodeCache:        enableHardwareFaultHealing,
			WatchNamespaces:        splitCSV(watchNamespaces),
			ShardID:                resolvedShardID,
			TotalShards:            totalShards,
			EnableShardLabelFilter: enableShardLabelFilter,
		}),
		Metrics:                metricsOpts,
		HealthProbeBindAddress: probeAddr,
		LeaderElection:         enableLeaderElection,
		LeaderElectionID:       leaderElectionID,
	})
	if err != nil {
		setupLog.Error(err, "Failed to start manager")
		os.Exit(1)
	}

	var sharedEPPRef *v1.ObjectRef
	if parts := strings.SplitN(strings.TrimSpace(sharedEPPService), "/", 2); len(parts) == 2 && parts[1] != "" {
		sharedEPPRef = &v1.ObjectRef{Namespace: parts[0], Name: parts[1]}
	}

	if err := inferencemanager.RegisterControllers(mgr, inferencemanager.Options{
		MaxConcurrentReconciles:       maxConcurrentReconciles,
		DefaultPrometheusAddress:      prometheusAddress,
		DefaultEPPMode:                v1.EPPMode(defaultEPPMode),
		SharedEPPServiceRef:           sharedEPPRef,
		DefaultGatewayName:            defaultGatewayName,
		DefaultGatewayNamespace:       defaultGatewayNamespace,
		DefaultGatewaySectionName:     defaultGatewaySectionName,
		DefaultModelHeader:            defaultModelHeader,
		ShardID:                       resolvedShardID,
		TotalShards:                   totalShards,
		EnableShardLabelFilter:        enableShardLabelFilter,
		EnableWebhooks:                enableWebhooks,
		EnableModelHubAdapter:         enableModelHubAdapter,
		EnableWorkspaceAdapter:        enableWorkspaceAdapter,
		EnableGangIntegration:         enableGangIntegration,
		EnableLWSIntegration:          enableLWSIntegration,
		EnableGatewayIntegration:      enableGatewayIntegration,
		EnableKEDAIntegration:         enableKEDAIntegration,
		EnableHardwareFaultHealing:    enableHardwareFaultHealing,
		EnablePrometheusActivityProbe: enablePrometheusActivityProbe,
		ActivityProbePromQL:           activityProbePromQL,
		ActivityProbeWindow:           activityProbeWindow,
		SecurityPolicy: compiler.SecurityPolicy{
			AllowedFetcherImagePrefixes: splitCSV(allowedFetcherPrefixes),
			AllowedEPPImagePrefixes:     splitCSV(allowedEPPPrefixes),
			AllowedSidecarImagePrefixes: splitCSV(allowedSidecarPrefixes),
			AllowedPrometheusHosts:      splitCSV(allowedPromHosts),
			AllowedCSIDrivers:           splitCSV(allowedCSIDrivers),
			EnforceCSIDriverAllowlist:   enforceCSIDriverAllowlist || len(splitCSV(allowedCSIDrivers)) > 0,
			DenyCustomPrometheusAddress: !allowCustomPromAddr,
			DenyCustomMetricQueries:     !allowCustomMetricQueries,
			DenyTenantHostNetwork:       !allowTenantHostNetwork,
			RequireSecretMountLabel:     requireSecretMountLabel,
		},
		PropagateLabelPrefixes:         splitCSV(propagateLabelPrefixes),
		PropagateAnnotationPrefixes:    splitCSV(propagateAnnotationPrefixes),
		TenantLabelKey:                 tenantLabelKey,
		SpotTolerationKey:              spotTolerationKey,
		DefaultRDMAMode:                defaultRDMAMode,
		DefaultStorageInitializerImage: defaultStorageInitializerImage,
		UnhealthyNodeTaints:            splitCSV(unhealthyNodeTaints),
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

	setupLog.Info("Starting manager", "shardID", resolvedShardID, "totalShards", totalShards)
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
