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
// downstream Go operators can compose infersvc controllers with custom SPI
// resolvers without forking this repository.
package manager

import (
	"fmt"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	v1 "github.com/scclabs/infersvc/api/v1alpha2"
	"github.com/scclabs/infersvc/internal/adapters/activity"
	"github.com/scclabs/infersvc/internal/controller"
	"github.com/scclabs/infersvc/pkg/inferpack"
	"github.com/scclabs/infersvc/pkg/spi"
)

// CacheConfig tunes controller-runtime informer cache scoping and memory stripping.
type CacheConfig = controller.CacheConfig

// CacheOptions builds memory-optimized informer cache options for infersvc managers.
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

// Options configures infersvc controllers, webhooks, integrations, security policy,
// and pluggable SPI implementations.
type Options struct {
	Now                            func() time.Time
	MaxConcurrentReconciles        int
	DefaultPrometheusAddress       string
	DefaultEPPMode                 v1.EPPMode
	SharedEPPServiceRef            *v1.ObjectRef
	DefaultGatewayName             string
	DefaultGatewayNamespace        string
	DefaultGatewaySectionName      string
	DefaultModelHeader             string
	ShardID                        int
	TotalShards                    int
	EnableShardLabelFilter         bool
	EnableWebhooks                 bool
	EnableModelHubAdapter          bool
	EnableWorkspaceAdapter         bool
	EnableGangIntegration          bool
	EnableLWSIntegration           bool
	EnableGatewayIntegration       bool
	EnableKEDAIntegration          bool
	EnableHardwareFaultHealing     bool
	EnablePrometheusActivityProbe  bool
	ActivityProbePromQL            string
	ActivityProbeWindow            time.Duration
	SecurityPolicy                 inferpack.SecurityPolicy
	PropagateLabelPrefixes         []string
	PropagateAnnotationPrefixes    []string
	TenantLabelKey                 string
	SpotTolerationKey              string
	DefaultRDMAMode                string
	DefaultStorageInitializerImage string
	UnhealthyNodeTaints            []string

	// Optional SPI and engine profile overrides injected by downstream Go operators.
	ModelResolver  spi.ModelSourceResolver
	FlavorResolver spi.FlavorResolver
	ActivityProbe  spi.ActivityProbe
	EngineProfiles *inferpack.EngineProfileRegistry
}

// RegisterControllers attaches all infersvc controllers (and optional admission webhooks)
// to mgr using opts.
func RegisterControllers(mgr ctrl.Manager, opts Options) error {
	recorder := mgr.GetEventRecorder("infersvc")

	activityProbe := opts.ActivityProbe
	if activityProbe == nil && opts.EnablePrometheusActivityProbe {
		activityProbe = &activity.PrometheusActivityProbe{
			ServerAddress: opts.DefaultPrometheusAddress,
			QueryTemplate: opts.ActivityProbePromQL,
			Window:        opts.ActivityProbeWindow,
			Now:           opts.Now,
		}
	}

	if err := (&controller.InferenceServiceReconciler{
		Client:                         mgr.GetClient(),
		APIReader:                      mgr.GetAPIReader(),
		Scheme:                         mgr.GetScheme(),
		Recorder:                       recorder,
		Now:                            opts.Now,
		MaxConcurrentReconciles:        opts.MaxConcurrentReconciles,
		DefaultPrometheusAddress:       opts.DefaultPrometheusAddress,
		DefaultEPPMode:                 opts.DefaultEPPMode,
		SharedEPPServiceRef:            opts.SharedEPPServiceRef,
		DefaultGatewayName:             opts.DefaultGatewayName,
		DefaultGatewayNamespace:        opts.DefaultGatewayNamespace,
		DefaultGatewaySectionName:      opts.DefaultGatewaySectionName,
		DefaultModelHeader:             opts.DefaultModelHeader,
		Fingerprints:                   controller.NewFingerprintCache(),
		PodIndex:                       controller.NewPodHealthIndex(),
		NodeIndex:                      controller.NewNodeHealthIndex(),
		ShardID:                        opts.ShardID,
		TotalShards:                    opts.TotalShards,
		DisableModelHubAdapter:         !opts.EnableModelHubAdapter,
		DisableWorkspaceAdapter:        !opts.EnableWorkspaceAdapter,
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
		UnhealthyNodeTaints:            opts.UnhealthyNodeTaints,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup inferenceservice controller: %w", err)
	}

	if err := (&controller.ModelRouteReconciler{
		Client:                    mgr.GetClient(),
		APIReader:                 mgr.GetAPIReader(),
		Scheme:                    mgr.GetScheme(),
		Recorder:                  recorder,
		MaxConcurrentReconciles:   opts.MaxConcurrentReconciles,
		ShardID:                   opts.ShardID,
		TotalShards:               opts.TotalShards,
		DisableGatewayIntegration: !opts.EnableGatewayIntegration,
		DefaultEPPMode:            opts.DefaultEPPMode,
		DefaultGatewayName:        opts.DefaultGatewayName,
		DefaultGatewayNamespace:   opts.DefaultGatewayNamespace,
		DefaultGatewaySectionName: opts.DefaultGatewaySectionName,
		DefaultModelHeader:        opts.DefaultModelHeader,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup modelroute controller: %w", err)
	}

	if opts.EnableWebhooks {
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.InferenceService{}).
			WithDefaulter(&controller.InferenceServiceDefaulter{
				TotalShards:     opts.TotalShards,
				StampShardLabel: opts.EnableShardLabelFilter,
			}).
			WithValidator(&controller.InferenceServiceValidator{
				Reader:         mgr.GetAPIReader(),
				SecurityPolicy: opts.SecurityPolicy,
				EngineProfiles: opts.EngineProfiles,
			}).
			Complete(); err != nil {
			return fmt.Errorf("setup inferenceservice webhook: %w", err)
		}
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.ModelRoute{}).
			WithValidator(&controller.ModelRouteValidator{}).
			Complete(); err != nil {
			return fmt.Errorf("setup modelroute webhook: %w", err)
		}
	}

	return nil
}
