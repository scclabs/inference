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

	_ "k8s.io/client-go/plugin/pkg/client/auth"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/filters"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/controller"
	"github.com/scclabs/infersvc/internal/metrics"
	"github.com/scclabs/infersvc/internal/rollout"
	"github.com/scclabs/infersvc/pkg/inferpack"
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
	var enableRolloutHTTP bool
	var rolloutTLSCAFile string
	var rolloutClientCertFile string
	var rolloutClientKeyFile string
	var rolloutBearerTokenFile string
	var rolloutMaxConcurrency int
	var defaultEPPMode string
	var sharedEPPService string
	var defaultGatewayName string
	var defaultGatewayNamespace string
	var defaultGatewaySectionName string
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
	var propagateLabelPrefixes string
	var propagateAnnotationPrefixes string
	var tenantLabelKey string
	var spotTolerationKey string
	var defaultRDMAMode string
	var unhealthyNodeTaints string
	var defaultTrainTaskGroup string
	var defaultTrainTaskKind string
	var allowedFetcherPrefixes string
	var allowedEPPPrefixes string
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
	flag.BoolVar(&enablePerServiceMetrics, "enable-per-service-metrics", true,
		"Emit high-cardinality per-service Prometheus gauges alongside aggregated infersvc_services_by_phase.")
	flag.StringVar(&probeAddr, "health-probe-bind-address", ":8081", "The address the probe endpoint binds to.")
	flag.BoolVar(&enableLeaderElection, "leader-elect", false, "Enable leader election for controller manager.")
	flag.BoolVar(&enableHTTP2, "enable-http2", false, "If set, HTTP/2 will be enabled for the metrics server.")
	flag.BoolVar(&enableWebhooks, "enable-webhooks", false, "Serve admission webhooks (requires serving certs).")
	flag.Float64Var(&kubeAPIQPS, "kube-api-qps", 100, "Maximum sustained QPS to the Kubernetes API server.")
	flag.IntVar(&kubeAPIBurst, "kube-api-burst", 200, "Maximum burst requests to the Kubernetes API server.")
	flag.IntVar(&maxConcurrentReconciles, "max-concurrent-reconciles", 8, "Maximum concurrent reconciles per controller.")
	flag.StringVar(&prometheusAddress, "prometheus-address", inferpack.DefaultPrometheusAddress,
		"Default Prometheus server address for KEDA autoscaling triggers.")
	flag.BoolVar(&enableRolloutHTTP, "enable-rollout-http-control", false,
		"Enable direct HTTP engine control calls (/sleep, /update_weights, /reset_prefix_cache, /wake_up) in RolloutChannel.")
	flag.StringVar(&rolloutTLSCAFile, "rollout-tls-ca-file", "",
		"Optional CA bundle file enabling HTTPS for RolloutChannel control calls.")
	flag.StringVar(&rolloutClientCertFile, "rollout-client-cert-file", "",
		"Optional mTLS client certificate file for RolloutChannel control calls.")
	flag.StringVar(&rolloutClientKeyFile, "rollout-client-key-file", "",
		"Optional mTLS client key file for RolloutChannel control calls.")
	flag.StringVar(&rolloutBearerTokenFile, "rollout-bearer-token-file", "",
		"Optional file containing a Bearer token for RolloutChannel control calls.")
	flag.IntVar(&rolloutMaxConcurrency, "rollout-max-concurrency", rollout.DefaultMaxBroadcastConcurrency,
		"Maximum concurrent HTTP control requests per RolloutChannel broadcast.")
	flag.StringVar(&defaultEPPMode, "default-epp-mode", string(v1.EPPModeDedicated),
		"Default EPP mode for InferenceServices: Dedicated, Shared, or Disabled.")
	flag.StringVar(&sharedEPPService, "shared-epp-service", "infersvc-system/infersvc-shared-epp",
		"Namespace/Name of the shared EPP Service when default-epp-mode or eppMode is Shared.")
	flag.StringVar(&defaultGatewayName, "default-gateway-name", "",
		"Default Gateway name for ModelRoute HTTPRoutes when spec.gatewayRef.name is omitted.")
	flag.StringVar(&defaultGatewayNamespace, "default-gateway-namespace", "",
		"Default Gateway namespace for ModelRoute HTTPRoutes when spec.gatewayRef is omitted.")
	flag.StringVar(&defaultGatewaySectionName, "default-gateway-section-name", "",
		"Default parentRefs[0].sectionName for ModelRoute HTTPRoutes when spec.gatewaySectionName is omitted.")
	flag.IntVar(&shardID, "shard-id", 0,
		"Zero-based shard index for horizontally sharded managers (-1 parses StatefulSet POD_NAME ordinal).")
	flag.IntVar(&totalShards, "total-shards", 1, "Total number of manager shards (1 disables sharding).")
	flag.BoolVar(&enableShardLabelFilter, "enable-shard-label-filter", false,
		"Scope CRD informer caches to infer.scclabs.dev/shard=<shard-id> for linear 100k+ memory scaling.")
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
	flag.StringVar(&propagateLabelPrefixes, "propagate-label-prefixes",
		strings.Join(inferpack.DefaultPropagateLabelPrefixes, ","),
		"Comma-separated label prefixes propagated from InferenceService metadata to workload Pods.")
	flag.StringVar(&propagateAnnotationPrefixes, "propagate-annotation-prefixes",
		strings.Join(inferpack.DefaultPropagateAnnotationPrefixes, ","),
		"Comma-separated annotation prefixes propagated from InferenceService metadata to workload Pods.")
	flag.StringVar(&tenantLabelKey, "tenant-label-key", v1.LabelWorkspaceName,
		"Optional metadata label key used for TenantCacheSalt before falling back to namespace.")
	flag.StringVar(&spotTolerationKey, "spot-toleration-key", inferpack.DefaultSpotTolerationKey,
		"Node taint key automatically tolerated by billingMode=Spot InferenceServices.")
	flag.StringVar(&defaultRDMAMode, "default-rdma-mode", v1.RDMAModeIB,
		"Default RDMA networking mode when WorkerResources.RDMAMode is omitted (IB, Multus, or HostNetwork).")
	flag.StringVar(&unhealthyNodeTaints, "unhealthy-node-taints",
		strings.Join(controller.DefaultUnhealthyNodeTaints, ","),
		"Comma-separated node taint key[=value] rules treated as fatal hardware faults.")
	flag.StringVar(&defaultTrainTaskGroup, "default-traintask-group", "trainjob.scclabs.dev",
		"Default upstream API group for RolloutChannel.spec.trainTaskRef when omitted.")
	flag.StringVar(&defaultTrainTaskKind, "default-traintask-kind", "TrainTask",
		"Default upstream Kind for RolloutChannel.spec.trainTaskRef when omitted.")
	flag.StringVar(&allowedFetcherPrefixes, "allowed-fetcher-image-prefixes", "",
		"Comma-separated allowlist of container image prefixes for spec.modelRef.fetcherImage.")
	flag.StringVar(&allowedEPPPrefixes, "allowed-epp-image-prefixes", "",
		"Comma-separated allowlist of container image prefixes for spec.routingAndCache.eppImage.")
	flag.StringVar(&allowedPromHosts, "allowed-prometheus-hosts", "",
		"Comma-separated allowlist of hostnames allowed in spec.autoscaling.prometheusAddress.")
	flag.StringVar(&allowedCSIDrivers, "allowed-csi-drivers", "",
		"Comma-separated allowlist of inline CSI drivers permitted in spec.volumes[].csi.driver.")
	flag.BoolVar(&enforceCSIDriverAllowlist, "enforce-csi-driver-allowlist", false,
		"Reject inline CSI volumes unless their driver is listed in --allowed-csi-drivers.")
	flag.BoolVar(&allowCustomPromAddr, "allow-custom-prometheus-address", true,
		"Allow InferenceServices to override spec.autoscaling.prometheusAddress.")
	flag.BoolVar(&allowCustomMetricQueries, "allow-custom-metric-queries", true,
		"Allow InferenceServices to supply custom PromQL in spec.autoscaling.customMetricQueries.")
	flag.BoolVar(&allowTenantHostNetwork, "allow-tenant-host-network", false,
		"Allow tenant InferenceServices to request rdmaMode=HostNetwork without a cluster-scoped instanceTypeRef.")
	flag.BoolVar(&requireSecretMountLabel, "require-secret-mount-label", false,
		"Require Secrets mounted by InferenceService to carry infer.scclabs.dev/allow-mount=true.")

	opts := zap.Options{Development: true}
	opts.BindFlags(flag.CommandLine)
	flag.Parse()

	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts)))
	metrics.SetPerServiceMetricsEnabled(enablePerServiceMetrics)

	resolvedShardID := controller.ResolveShardID(shardID, os.Getenv("POD_NAME"))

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

	leaderElectionID := "infer.scclabs.dev"
	if totalShards > 1 {
		leaderElectionID = "infer.scclabs.dev-shard-" + strings.TrimSpace(os.Getenv("POD_NAME"))
		if leaderElectionID == "infer.scclabs.dev-shard-" {
			leaderElectionID = "infer.scclabs.dev-shard"
		}
	}

	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme: scheme,
		Cache: controller.CacheOptions(controller.CacheConfig{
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

	secPolicy := inferpack.SecurityPolicy{
		AllowedFetcherImagePrefixes: splitCSV(allowedFetcherPrefixes),
		AllowedEPPImagePrefixes:     splitCSV(allowedEPPPrefixes),
		AllowedPrometheusHosts:      splitCSV(allowedPromHosts),
		AllowedCSIDrivers:           splitCSV(allowedCSIDrivers),
		EnforceCSIDriverAllowlist:   enforceCSIDriverAllowlist || len(splitCSV(allowedCSIDrivers)) > 0,
		DenyCustomPrometheusAddress: !allowCustomPromAddr,
		DenyCustomMetricQueries:     !allowCustomMetricQueries,
		DenyTenantHostNetwork:       !allowTenantHostNetwork,
		RequireSecretMountLabel:     requireSecretMountLabel,
	}

	recorder := mgr.GetEventRecorder("infersvc")
	var rolloutCoord rollout.Coordinator = rollout.NoopCoordinator{}
	if enableRolloutHTTP {
		rolloutCoord = &rollout.HTTPCoordinator{
			BearerTokenFile: rolloutBearerTokenFile,
			TLSCAFile:       rolloutTLSCAFile,
			TLSClientCert:   rolloutClientCertFile,
			TLSClientKey:    rolloutClientKeyFile,
			MaxConcurrency:  rolloutMaxConcurrency,
		}
	}

	var sharedEPPRef *v1.ObjectRef
	if parts := strings.SplitN(strings.TrimSpace(sharedEPPService), "/", 2); len(parts) == 2 && parts[1] != "" {
		sharedEPPRef = &v1.ObjectRef{Namespace: parts[0], Name: parts[1]}
	}

	if err := (&controller.InferenceServiceReconciler{
		Client:                      mgr.GetClient(),
		APIReader:                   mgr.GetAPIReader(),
		Scheme:                      mgr.GetScheme(),
		Recorder:                    recorder,
		MaxConcurrentReconciles:     maxConcurrentReconciles,
		DefaultPrometheusAddress:    prometheusAddress,
		DefaultEPPMode:              v1.EPPMode(defaultEPPMode),
		SharedEPPServiceRef:         sharedEPPRef,
		Fingerprints:                controller.NewFingerprintCache(),
		PodIndex:                    controller.NewPodHealthIndex(),
		NodeIndex:                   controller.NewNodeHealthIndex(),
		ShardID:                     resolvedShardID,
		TotalShards:                 totalShards,
		DisableModelHubAdapter:      !enableModelHubAdapter,
		DisableWorkspaceAdapter:     !enableWorkspaceAdapter,
		DisableGangIntegration:      !enableGangIntegration,
		DisableLWSIntegration:       !enableLWSIntegration,
		DisableGatewayIntegration:   !enableGatewayIntegration,
		DisableKEDAIntegration:      !enableKEDAIntegration,
		DisableHardwareFaultHealing: !enableHardwareFaultHealing,
		SecurityPolicy:              secPolicy,
		PropagateLabelPrefixes:      splitCSV(propagateLabelPrefixes),
		PropagateAnnotationPrefixes: splitCSV(propagateAnnotationPrefixes),
		TenantLabelKey:              tenantLabelKey,
		SpotTolerationKey:           spotTolerationKey,
		DefaultRDMAMode:             defaultRDMAMode,
		UnhealthyNodeTaints:         splitCSV(unhealthyNodeTaints),
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "inferenceservice")
		os.Exit(1)
	}
	if err := (&controller.LoRABindingReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		MaxConcurrentReconciles: maxConcurrentReconciles,
		ShardID:                 resolvedShardID,
		TotalShards:             totalShards,
		DisableModelHubAdapter:  !enableModelHubAdapter,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "lorabinding")
		os.Exit(1)
	}
	if err := (&controller.RolloutChannelReconciler{
		Client:                  mgr.GetClient(),
		APIReader:               mgr.GetAPIReader(),
		Scheme:                  mgr.GetScheme(),
		Recorder:                recorder,
		Coordinator:             rolloutCoord,
		MaxConcurrentReconciles: maxConcurrentReconciles,
		ShardID:                 resolvedShardID,
		TotalShards:             totalShards,
		DefaultTrainTaskGroup:   defaultTrainTaskGroup,
		DefaultTrainTaskKind:    defaultTrainTaskKind,
		UseTLS:                  rolloutTLSCAFile != "",
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "rolloutchannel")
		os.Exit(1)
	}
	if err := (&controller.ModelRouteReconciler{
		Client:                    mgr.GetClient(),
		APIReader:                 mgr.GetAPIReader(),
		Scheme:                    mgr.GetScheme(),
		Recorder:                  recorder,
		MaxConcurrentReconciles:   maxConcurrentReconciles,
		ShardID:                   resolvedShardID,
		TotalShards:               totalShards,
		DisableGatewayIntegration: !enableGatewayIntegration,
		DefaultEPPMode:            v1.EPPMode(defaultEPPMode),
		DefaultGatewayName:        defaultGatewayName,
		DefaultGatewayNamespace:   defaultGatewayNamespace,
		DefaultGatewaySectionName: defaultGatewaySectionName,
	}).SetupWithManager(mgr); err != nil {
		setupLog.Error(err, "Failed to create controller", "controller", "modelroute")
		os.Exit(1)
	}

	if enableWebhooks {
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.LoRABinding{}).
			WithValidator(&controller.LoRABindingValidator{
				Reader:                 mgr.GetAPIReader(),
				DisableModelHubAdapter: !enableModelHubAdapter,
			}).
			Complete(); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "lorabinding")
			os.Exit(1)
		}
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.InferenceService{}).
			WithDefaulter(&controller.InferenceServiceDefaulter{
				TotalShards:     totalShards,
				StampShardLabel: enableShardLabelFilter,
			}).
			WithValidator(&controller.InferenceServiceValidator{
				Reader:         mgr.GetAPIReader(),
				SecurityPolicy: secPolicy,
			}).
			Complete(); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "inferenceservice")
			os.Exit(1)
		}
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.ModelRoute{}).
			WithValidator(&controller.ModelRouteValidator{}).
			Complete(); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "modelroute")
			os.Exit(1)
		}
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.RolloutChannel{}).
			WithValidator(&controller.RolloutChannelValidator{}).
			Complete(); err != nil {
			setupLog.Error(err, "Failed to create webhook", "webhook", "rolloutchannel")
			os.Exit(1)
		}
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
