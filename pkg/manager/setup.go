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

// Package manager provides embeddable controller-runtime setup helpers so
// downstream Go operators can compose inference controllers with custom SPI
// resolvers without forking this repository.
package manager

import (
	"fmt"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/adapters/activity"
	"github.com/scclabs/inference/internal/controller"
	"github.com/scclabs/inference/pkg/compiler"
	"github.com/scclabs/inference/pkg/spi"
)

// CacheConfig tunes controller-runtime informer cache scoping and memory stripping.
type CacheConfig = controller.CacheConfig

// CacheOptions builds memory-optimized informer cache options for inference managers.
func CacheOptions(cfg CacheConfig) cache.Options {
	return controller.CacheOptions(cfg)
}

// ResolveShardID resolves the active horizontal shard index, supporting -1 for
// automatic StatefulSet POD_NAME ordinal parsing.
func ResolveShardID(configuredShardID int, podName string) int {
	return controller.ResolveShardID(configuredShardID, podName)
}

// DefaultUnhealthyNodeTaints returns a copy of the built-in node taint rules
// treated as fatal hardware faults.
func DefaultUnhealthyNodeTaints() []string {
	out := make([]string, len(controller.DefaultUnhealthyNodeTaints))
	copy(out, controller.DefaultUnhealthyNodeTaints)
	return out
}

// Options configures inference controllers, webhooks, integrations, security policy,
// and pluggable SPI implementations.
type Options struct {
	Now                            func() time.Time
	MaxConcurrentReconciles        int
	DefaultPrometheusAddress       string
	DefaultEPPMode                 v1.EPPMode
	DefaultGatewayName             string
	DefaultGatewayNamespace        string
	DefaultGatewaySectionName      string
	DefaultModelHeader             string
	ShardID                        int
	TotalShards                    int
	EnableShardLabelFilter         bool
	EnableWebhooks                 bool
	EnableGangIntegration          bool
	EnableLWSIntegration           bool
	EnableGatewayIntegration       bool
	EnableKEDAIntegration          bool
	EnableHardwareFaultHealing     bool
	EnablePrometheusActivityProbe  bool
	ActivityProbePromQL            string
	ActivityProbeWindow            time.Duration
	SecurityPolicy                 compiler.SecurityPolicy
	PropagateLabelPrefixes         []string
	PropagateAnnotationPrefixes    []string
	TenantLabelKey                 string
	SpotTolerationKey              string
	DefaultRDMAMode                string
	DefaultStorageInitializerImage string
	UseExecPreStop                 bool
	OmitDefaultResources           bool
	DefaultWorkerCPU               string
	DefaultWorkerMemory            string
	DefaultShmSize                 string
	UnhealthyNodeTaints            []string

	// Optional SPI and engine profile overrides injected by downstream Go operators.
	ModelResolver  spi.ModelSourceResolver
	FlavorResolver spi.FlavorResolver
	ActivityProbe  spi.ActivityProbe
	EngineProfiles *compiler.EngineProfileRegistry
}

// RegisterControllers attaches all inference controllers (and optional admission webhooks)
// to mgr using opts.
func RegisterControllers(mgr ctrl.Manager, opts Options) error {
	switch opts.DefaultEPPMode {
	case "", v1.EPPModeDedicated, v1.EPPModeDisabled:
	default:
		return fmt.Errorf("invalid DefaultEPPMode %q: must be Dedicated or Disabled", opts.DefaultEPPMode)
	}
	switch opts.DefaultRDMAMode {
	case "", v1.RDMAModeIB, v1.RDMAModeMultus, v1.RDMAModeHostNetwork:
	default:
		return fmt.Errorf("invalid DefaultRDMAMode %q: must be IB, Multus, or HostNetwork", opts.DefaultRDMAMode)
	}
	if opts.TotalShards > 1 && (opts.ShardID < 0 || opts.ShardID >= opts.TotalShards) {
		return fmt.Errorf("invalid ShardID %d for TotalShards %d", opts.ShardID, opts.TotalShards)
	}
	recorder := mgr.GetEventRecorder("inference")

	activityProbe := opts.ActivityProbe
	if activityProbe == nil && opts.EnablePrometheusActivityProbe {
		probe := &activity.PrometheusActivityProbe{
			ServerAddress:  opts.DefaultPrometheusAddress,
			QueryTemplate:  opts.ActivityProbePromQL,
			Window:         opts.ActivityProbeWindow,
			EngineProfiles: opts.EngineProfiles,
			Now:            opts.Now,
		}
		if err := mgr.Add(probe); err != nil {
			return fmt.Errorf("register prometheus activity probe: %w", err)
		}
		activityProbe = probe
	}

	if err := (&controller.InferenceDeploymentReconciler{
		Client:                         mgr.GetClient(),
		APIReader:                      mgr.GetAPIReader(),
		Scheme:                         mgr.GetScheme(),
		Recorder:                       recorder,
		Now:                            opts.Now,
		MaxConcurrentReconciles:        opts.MaxConcurrentReconciles,
		DefaultPrometheusAddress:       opts.DefaultPrometheusAddress,
		DefaultEPPMode:                 opts.DefaultEPPMode,
		DefaultGatewayName:             opts.DefaultGatewayName,
		DefaultGatewayNamespace:        opts.DefaultGatewayNamespace,
		DefaultGatewaySectionName:      opts.DefaultGatewaySectionName,
		DefaultModelHeader:             opts.DefaultModelHeader,
		Fingerprints:                   controller.NewFingerprintCache(),
		PodIndex:                       controller.NewPodHealthIndex(),
		ShardID:                        opts.ShardID,
		TotalShards:                    opts.TotalShards,
		DisableGangIntegration:         !opts.EnableGangIntegration,
		DisableLWSIntegration:          !opts.EnableLWSIntegration,
		DisableGatewayIntegration:      !opts.EnableGatewayIntegration,
		DisableKEDAIntegration:         !opts.EnableKEDAIntegration,
		DisableHardwareFaultHealing:    !opts.EnableHardwareFaultHealing,
		ModelResolver:                  opts.ModelResolver,
		FlavorResolver:                 opts.FlavorResolver,
		ActivityProbe:                  activityProbe,
		EngineProfiles:                 opts.EngineProfiles,
		SecurityPolicy:                 opts.SecurityPolicy,
		PropagateLabelPrefixes:         opts.PropagateLabelPrefixes,
		PropagateAnnotationPrefixes:    opts.PropagateAnnotationPrefixes,
		TenantLabelKey:                 opts.TenantLabelKey,
		SpotTolerationKey:              opts.SpotTolerationKey,
		DefaultRDMAMode:                opts.DefaultRDMAMode,
		DefaultStorageInitializerImage: opts.DefaultStorageInitializerImage,
		UseExecPreStop:                 opts.UseExecPreStop,
		OmitDefaultResources:           opts.OmitDefaultResources,
		DefaultWorkerCPU:               opts.DefaultWorkerCPU,
		DefaultWorkerMemory:            opts.DefaultWorkerMemory,
		DefaultShmSize:                 opts.DefaultShmSize,
		UnhealthyNodeTaints:            opts.UnhealthyNodeTaints,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup inferencedeployment controller: %w", err)
	}

	if err := (&controller.InferenceRouteReconciler{
		Client:                    mgr.GetClient(),
		APIReader:                 mgr.GetAPIReader(),
		Scheme:                    mgr.GetScheme(),
		Recorder:                  recorder,
		MaxConcurrentReconciles:   opts.MaxConcurrentReconciles,
		ShardID:                   opts.ShardID,
		TotalShards:               opts.TotalShards,
		EnableShardLabelFilter:    opts.EnableShardLabelFilter,
		DisableGatewayIntegration: !opts.EnableGatewayIntegration,
		DefaultEPPMode:            opts.DefaultEPPMode,
		DefaultGatewayName:        opts.DefaultGatewayName,
		DefaultGatewayNamespace:   opts.DefaultGatewayNamespace,
		DefaultGatewaySectionName: opts.DefaultGatewaySectionName,
		DefaultModelHeader:        opts.DefaultModelHeader,
		Fingerprints:              controller.NewFingerprintCache(),
		RefGrantIndex:             controller.NewReferenceGrantIndex(),
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup inferenceroute controller: %w", err)
	}

	if opts.EnableWebhooks {
		requireShardLabel := opts.EnableShardLabelFilter && opts.TotalShards > 1
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.InferenceDeployment{}).
			WithDefaulter(&controller.InferenceDeploymentDefaulter{
				TotalShards:     opts.TotalShards,
				StampShardLabel: opts.EnableShardLabelFilter,
			}).
			WithValidator(&controller.InferenceDeploymentValidator{
				Reader:                         mgr.GetAPIReader(),
				SecurityPolicy:                 opts.SecurityPolicy,
				EngineProfiles:                 opts.EngineProfiles,
				DefaultStorageInitializerImage: opts.DefaultStorageInitializerImage,
				TotalShards:                    opts.TotalShards,
				RequireShardLabel:              requireShardLabel,
			}).
			Complete(); err != nil {
			return fmt.Errorf("setup inferencedeployment webhook: %w", err)
		}
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.InferenceRoute{}).
			WithDefaulter(&controller.InferenceRouteDefaulter{
				TotalShards:     opts.TotalShards,
				StampShardLabel: opts.EnableShardLabelFilter,
			}).
			WithValidator(&controller.InferenceRouteValidator{
				TotalShards:       opts.TotalShards,
				RequireShardLabel: requireShardLabel,
			}).
			Complete(); err != nil {
			return fmt.Errorf("setup inferenceroute webhook: %w", err)
		}
	}

	return nil
}
