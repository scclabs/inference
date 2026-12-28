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
	"net/url"
	"os"
	"regexp"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	"sigs.k8s.io/yaml"

	"github.com/scclabs/inference/pkg/compiler"
	inferencemanager "github.com/scclabs/inference/pkg/manager"
)

// stringList decodes either a YAML/JSON array of strings or a comma-separated string,
// while also implementing flag.Value for CLI flags.
type stringList []string

func (l *stringList) UnmarshalJSON(b []byte) error {
	if len(b) == 0 || string(b) == "null" {
		*l = nil
		return nil
	}
	if b[0] == '"' {
		var raw string
		if err := json.Unmarshal(b, &raw); err != nil {
			return err
		}
		*l = splitCSV(raw)
		return nil
	}
	var items []string
	if err := json.Unmarshal(b, &items); err != nil {
		return err
	}
	out := make([]string, 0, len(items))
	for _, s := range items {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	*l = out
	return nil
}

func (l *stringList) String() string {
	if l == nil {
		return ""
	}
	return strings.Join(*l, ",")
}

func (l *stringList) Set(s string) error {
	*l = splitCSV(s)
	return nil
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

type managerConfig struct {
	MetricsAddr                 string     `json:"metricsBindAddress"`
	SecureMetrics               bool       `json:"metricsSecure"`
	EnablePerDeploymentMetrics  bool       `json:"enablePerDeploymentMetrics"`
	ProbeAddr                   string     `json:"healthProbeBindAddress"`
	EnableLeaderElection        bool       `json:"leaderElect"`
	LeaderElectionNamespace     string     `json:"leaderElectionNamespace"`
	EnableHTTP2                 bool       `json:"enableHTTP2"`
	EnableWebhooks              bool       `json:"enableWebhooks"`
	WebhookHost                 string     `json:"webhookHost"`
	WebhookPort                 int        `json:"webhookPort"`
	WebhookCertDir              string     `json:"webhookCertDir"`
	KubeAPIQPS                  float64    `json:"kubeAPIQPS"`
	KubeAPIBurst                int        `json:"kubeAPIBurst"`
	MaxConcurrentReconciles     int        `json:"maxConcurrentReconciles"`
	PrometheusAddress           string     `json:"prometheusAddress"`
	DefaultEPPEnabled           bool       `json:"defaultEPPEnabled"`
	DefaultEPPImage             string     `json:"defaultEPPImage"`
	DefaultGatewayName          string     `json:"defaultGatewayName"`
	DefaultGatewayNamespace     string     `json:"defaultGatewayNamespace"`
	DefaultGatewaySectionName   string     `json:"defaultGatewaySectionName"`
	DefaultGatewayBaseDomain    string     `json:"defaultGatewayBaseDomain"`
	DefaultGatewayScheme        string     `json:"defaultGatewayScheme"`
	DefaultGatewayPort          int        `json:"defaultGatewayPort"`
	DefaultModelHeader          string     `json:"defaultModelHeader"`
	WatchNamespaces             stringList `json:"watchNamespaces"`
	EnableGangIntegration       bool       `json:"enableGangIntegration"`
	EnableLWSIntegration        bool       `json:"enableLWSIntegration"`
	EnableGatewayIntegration    bool       `json:"enableGatewayIntegration"`
	EnableKEDAIntegration       bool       `json:"enableKEDAIntegration"`
	EnableHardwareFaultHealing  bool       `json:"enableHardwareFaultHealing"`
	PropagateLabelPrefixes      stringList `json:"propagateLabelPrefixes"`
	PropagateAnnotationPrefixes stringList `json:"propagateAnnotationPrefixes"`
	PreStopHandlerMode          string     `json:"preStopHandlerMode"`
	OmitDefaultResources        bool       `json:"omitDefaultResources"`
	DefaultWorkerCPU            string     `json:"defaultWorkerCPU"`
	DefaultWorkerMemory         string     `json:"defaultWorkerMemory"`
	DefaultShmSize              string     `json:"defaultShmSize"`
	UnhealthyNodeTaints         stringList `json:"unhealthyNodeTaints"`
	AllowedEnginePrefixes       stringList `json:"allowedEngineImagePrefixes"`
	AllowedEPPPrefixes          stringList `json:"allowedEPPImagePrefixes"`
	AllowedSidecarPrefixes      stringList `json:"allowedSidecarImagePrefixes"`
	AllowedKEDATriggerTypes     stringList `json:"allowedKEDATriggerTypes"`
	AllowedCSIDrivers           stringList `json:"allowedCSIDrivers"`
	EnforceCSIDriverAllowlist   bool       `json:"enforceCSIDriverAllowlist"`
	AllowCustomPromAddr         bool       `json:"allowCustomPrometheusAddress"`
	AllowTenantHostNetwork      bool       `json:"allowTenantHostNetwork"`
	RequireSecretMountLabel     bool       `json:"requireSecretMountLabel"`
	RequireNonRoot              bool       `json:"requireNonRoot"`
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
		DefaultEPPEnabled:           true,
		DefaultEPPImage:             compiler.DefaultEPPImage,
		DefaultGatewayScheme:        compiler.DefaultGatewayScheme,
		DefaultModelHeader:          compiler.DefaultModelHeaderName,
		EnableGangIntegration:       true,
		EnableLWSIntegration:        true,
		EnableGatewayIntegration:    true,
		EnableKEDAIntegration:       true,
		EnableHardwareFaultHealing:  true,
		PropagateLabelPrefixes:      append(stringList(nil), compiler.DefaultPropagateLabelPrefixes...),
		PropagateAnnotationPrefixes: append(stringList(nil), compiler.DefaultPropagateAnnotationPrefixes...),
		PreStopHandlerMode:          "sleep",
		DefaultWorkerCPU:            "8",
		DefaultWorkerMemory:         "32Gi",
		DefaultShmSize:              compiler.DefaultFallbackShmSize,
		UnhealthyNodeTaints:         stringList(inferencemanager.DefaultUnhealthyNodeTaints()),
		AllowedKEDATriggerTypes:     append(stringList(nil), compiler.DefaultAllowedKEDATriggerTypes...),
		AllowCustomPromAddr:         false,
		AllowTenantHostNetwork:      false,
		RequireSecretMountLabel:     false,
	}
}

func bindFlags(fs *flag.FlagSet, cfg *managerConfig, configPath *string) {
	fs.StringVar(configPath, "config", "",
		"Path to a YAML/JSON configuration file (explicit CLI flags override file values).")
	fs.StringVar(&cfg.MetricsAddr, "metrics-bind-address", cfg.MetricsAddr,
		"The address the metrics endpoint binds to.")
	fs.BoolVar(&cfg.SecureMetrics, "metrics-secure", cfg.SecureMetrics,
		"Serve metrics over HTTPS with Kubernetes TokenReview/SubjectAccessReview auth.")
	fs.BoolVar(&cfg.EnablePerDeploymentMetrics, "enable-per-deployment-metrics", cfg.EnablePerDeploymentMetrics,
		"Emit per-deployment Prometheus gauges alongside inference_deployments_by_phase.")
	fs.StringVar(&cfg.ProbeAddr, "health-probe-bind-address", cfg.ProbeAddr,
		"The address the probe endpoint binds to.")
	fs.BoolVar(&cfg.EnableLeaderElection, "leader-elect", cfg.EnableLeaderElection,
		"Enable leader election for controller manager.")
	fs.StringVar(&cfg.LeaderElectionNamespace, "leader-election-namespace", cfg.LeaderElectionNamespace,
		"Optional namespace for leader election Lease resources.")
	fs.BoolVar(&cfg.EnableHTTP2, "enable-http2", cfg.EnableHTTP2,
		"If set, HTTP/2 will be enabled for the metrics and webhook servers.")
	fs.BoolVar(&cfg.EnableWebhooks, "enable-webhooks", cfg.EnableWebhooks,
		"Serve admission validating webhook (requires serving certs).")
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
		"Maximum concurrent reconciles.")
	fs.StringVar(&cfg.PrometheusAddress, "prometheus-address", cfg.PrometheusAddress,
		"Default Prometheus server address injected into KEDA prometheus triggers.")
	fs.BoolVar(&cfg.DefaultEPPEnabled, "default-epp-enabled", cfg.DefaultEPPEnabled,
		"Enable InferencePool and Dedicated EPP by default when spec.epp.enabled is omitted.")
	fs.StringVar(&cfg.DefaultEPPImage, "default-epp-image", cfg.DefaultEPPImage,
		"Default Endpoint Picker container image used when spec.epp.image is omitted.")
	fs.StringVar(&cfg.DefaultGatewayName, "default-gateway-name", cfg.DefaultGatewayName,
		"Default Gateway name for HTTPRoutes when spec.expose.gatewayRef.name is omitted.")
	fs.StringVar(&cfg.DefaultGatewayNamespace, "default-gateway-namespace", cfg.DefaultGatewayNamespace,
		"Default Gateway namespace for HTTPRoutes when spec.expose.gatewayRef is omitted.")
	fs.StringVar(&cfg.DefaultGatewaySectionName, "default-gateway-section-name", cfg.DefaultGatewaySectionName,
		"Default parentRefs[0].sectionName for HTTPRoutes when gatewaySectionName is omitted.")
	fs.StringVar(&cfg.DefaultGatewayBaseDomain, "default-gateway-base-domain", cfg.DefaultGatewayBaseDomain,
		"Base domain for auto-generating single-level HTTPRoute hostnames (<label>--<ns>.<domain>).")
	fs.StringVar(&cfg.DefaultGatewayScheme, "default-gateway-scheme", cfg.DefaultGatewayScheme,
		"Public URL scheme ('https' or 'http') used when formatting status.url and external status.endpoints[].")
	fs.IntVar(&cfg.DefaultGatewayPort, "default-gateway-port", cfg.DefaultGatewayPort,
		"Optional public gateway port used when formatting status.url (0 or default scheme port omits the port suffix).")
	fs.StringVar(&cfg.DefaultModelHeader, "default-model-header", cfg.DefaultModelHeader,
		"Default HTTP header key used to match logical model names in HTTPRoutes (use '-' to disable).")
	fs.Var(&cfg.WatchNamespaces, "watch-namespaces",
		"Optional comma-separated list of namespaces to watch (empty watches all namespaces).")
	fs.BoolVar(&cfg.EnableGangIntegration, "enable-gang-integration", cfg.EnableGangIntegration,
		"Enable Volcano / scheduler-plugins PodGroup gang scheduling integration.")
	fs.BoolVar(&cfg.EnableLWSIntegration, "enable-lws-integration", cfg.EnableLWSIntegration,
		"Enable LeaderWorkerSet multi-node workload integration.")
	fs.BoolVar(&cfg.EnableGatewayIntegration, "enable-gateway-integration", cfg.EnableGatewayIntegration,
		"Enable Gateway API HTTPRoute and GAIE InferencePool integration.")
	fs.BoolVar(&cfg.EnableKEDAIntegration, "enable-keda-integration", cfg.EnableKEDAIntegration,
		"Enable KEDA ScaledObject autoscaling integration.")
	fs.BoolVar(&cfg.EnableHardwareFaultHealing, "enable-hardware-fault-healing", cfg.EnableHardwareFaultHealing,
		"Enable Node health watching for GPU/RDMA hardware fault isolation and eviction.")
	fs.Var(&cfg.PropagateLabelPrefixes, "propagate-label-prefixes",
		"Comma-separated label prefixes propagated from InferenceDeployment metadata to workload Pods.")
	fs.Var(&cfg.PropagateAnnotationPrefixes, "propagate-annotation-prefixes",
		"Comma-separated annotation prefixes propagated from InferenceDeployment metadata to workload Pods.")
	fs.StringVar(&cfg.PreStopHandlerMode, "prestop-handler-mode", cfg.PreStopHandlerMode,
		"PreStop handler rendering mode: sleep (Kubernetes native SleepAction) or exec (/bin/sh sleep for legacy webhooks).")
	fs.BoolVar(&cfg.OmitDefaultResources, "omit-default-resources", cfg.OmitDefaultResources,
		"Omit default CPU/memory fallback when roles leave resources empty (for external Mutating Webhook expansion).")
	fs.StringVar(&cfg.DefaultWorkerCPU, "default-worker-cpu", cfg.DefaultWorkerCPU,
		"Default CPU quantity applied to workload roles when resources.cpu is omitted.")
	fs.StringVar(&cfg.DefaultWorkerMemory, "default-worker-memory", cfg.DefaultWorkerMemory,
		"Default Memory quantity applied to workload roles when resources.memory is omitted.")
	fs.StringVar(&cfg.DefaultShmSize, "default-shm-size", cfg.DefaultShmSize,
		"Fallback /dev/shm sizeLimit used when worker memory is omitted.")
	fs.Var(&cfg.UnhealthyNodeTaints, "unhealthy-node-taints",
		"Comma-separated node taint key[=value] rules treated as fatal hardware faults.")
	fs.Var(&cfg.AllowedEnginePrefixes, "allowed-engine-image-prefixes",
		"Comma-separated allowlist of container image prefixes for role and OCI volume images.")
	fs.Var(&cfg.AllowedEPPPrefixes, "allowed-epp-image-prefixes",
		"Comma-separated allowlist of container image prefixes for spec.epp.image.")
	fs.Var(&cfg.AllowedSidecarPrefixes, "allowed-sidecar-image-prefixes",
		"Comma-separated allowlist of container image prefixes for spec.initContainers and spec.sidecars.")
	fs.Var(&cfg.AllowedKEDATriggerTypes, "allowed-keda-trigger-types",
		"Comma-separated allowlist of KEDA trigger types permitted in roles[].autoscaling.triggers.")
	fs.Var(&cfg.AllowedCSIDrivers, "allowed-csi-drivers",
		"Comma-separated allowlist of inline CSI drivers permitted in spec.volumes[].csi.driver.")
	fs.BoolVar(&cfg.EnforceCSIDriverAllowlist, "enforce-csi-driver-allowlist", cfg.EnforceCSIDriverAllowlist,
		"Reject inline CSI volumes unless their driver is listed in allowedCSIDrivers.")
	fs.BoolVar(&cfg.AllowCustomPromAddr, "allow-custom-prometheus-address", cfg.AllowCustomPromAddr,
		"Allow InferenceDeployments to override KEDA prometheus trigger metadata.serverAddress.")
	fs.BoolVar(&cfg.AllowTenantHostNetwork, "allow-tenant-host-network", cfg.AllowTenantHostNetwork,
		"Allow tenant InferenceDeployments to request roles[].hostNetwork=true.")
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

func validateManagerConfig(cfg managerConfig) error {
	switch cfg.PreStopHandlerMode {
	case "", "sleep", "exec":
	default:
		return fmt.Errorf("invalid --prestop-handler-mode %q: must be sleep or exec", cfg.PreStopHandlerMode)
	}
	if cfg.KubeAPIQPS <= 0 {
		return fmt.Errorf("invalid --kube-api-qps %v: must be > 0", cfg.KubeAPIQPS)
	}
	if cfg.KubeAPIBurst <= 0 {
		return fmt.Errorf("invalid --kube-api-burst %d: must be > 0", cfg.KubeAPIBurst)
	}
	if cfg.MaxConcurrentReconciles < 1 {
		return fmt.Errorf("invalid --max-concurrent-reconciles %d: must be >= 1", cfg.MaxConcurrentReconciles)
	}
	if cfg.EnableWebhooks && (cfg.WebhookPort < 1 || cfg.WebhookPort > 65535) {
		return fmt.Errorf("invalid --webhook-port %d: must be between 1 and 65535", cfg.WebhookPort)
	}
	for _, item := range []struct {
		flag string
		val  string
	}{
		{"--default-worker-cpu", cfg.DefaultWorkerCPU},
		{"--default-worker-memory", cfg.DefaultWorkerMemory},
		{"--default-shm-size", cfg.DefaultShmSize},
	} {
		if s := strings.TrimSpace(item.val); s != "" {
			q, err := resource.ParseQuantity(s)
			if err != nil || q.Sign() <= 0 {
				return fmt.Errorf("invalid %s %q: must be a positive Kubernetes quantity", item.flag, item.val)
			}
		}
	}
	if addr := strings.TrimSpace(cfg.PrometheusAddress); addr != "" {
		u, err := url.Parse(addr)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
			return fmt.Errorf("invalid --prometheus-address %q: must be a valid http or https URL", cfg.PrometheusAddress)
		}
	}
	switch strings.ToLower(strings.TrimSpace(cfg.DefaultGatewayScheme)) {
	case "", "http", "https":
	default:
		return fmt.Errorf("invalid --default-gateway-scheme %q: must be http or https", cfg.DefaultGatewayScheme)
	}
	if cfg.DefaultGatewayPort < 0 || cfg.DefaultGatewayPort > 65535 {
		return fmt.Errorf("invalid --default-gateway-port %d: must be between 0 and 65535", cfg.DefaultGatewayPort)
	}
	if baseDomain := strings.TrimSpace(cfg.DefaultGatewayBaseDomain); baseDomain != "" {
		normalized := strings.TrimSuffix(strings.ToLower(baseDomain), ".")
		if len(normalized) == 0 || len(normalized) > 200 || !validGatewayBaseDomainRe.MatchString(normalized) {
			return fmt.Errorf(
				"invalid --default-gateway-base-domain %q: must be a DNS domain without scheme, port, wildcard, or path",
				cfg.DefaultGatewayBaseDomain,
			)
		}
	}
	return nil
}

var validGatewayBaseDomainRe = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
