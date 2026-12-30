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
// downstream Go hosts can compose the inference controller without forking.
package manager

import (
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/controller"
	"github.com/scclabs/inference/pkg/compiler"
)

// CacheConfig tunes controller-runtime informer cache scoping and memory stripping.
type CacheConfig = controller.CacheConfig

// CacheOptions builds memory-optimized informer cache options for inference managers.
func CacheOptions(cfg CacheConfig) cache.Options {
	return controller.CacheOptions(cfg)
}

// DefaultUnhealthyNodeTaints returns a copy of the built-in node taint rules
// treated as fatal hardware faults.
func DefaultUnhealthyNodeTaints() []string {
	out := make([]string, len(controller.DefaultUnhealthyNodeTaints))
	copy(out, controller.DefaultUnhealthyNodeTaints)
	return out
}

// Options configures the InferenceDeployment controller, validating webhook,
// upstream integrations, and security policy.
type Options struct {
	Now                         func() time.Time
	MaxConcurrentReconciles     int
	DefaultPrometheusAddress    string
	DefaultEPPEnabled           bool
	DefaultEPPImage             string
	EPPServiceAccountName       string
	DefaultGatewayName          string
	DefaultGatewayNamespace     string
	DefaultGatewaySectionName   string
	DefaultModelHeader          string
	EnableWebhooks              bool
	EnableGangIntegration       bool
	EnableLWSIntegration        bool
	EnableGatewayIntegration    bool
	EnableKEDAIntegration       bool
	EnableHardwareFaultHealing  bool
	SecurityPolicy              compiler.SecurityPolicy
	PropagateLabelPrefixes      []string
	PropagateAnnotationPrefixes []string
	UseExecPreStop              bool
	OmitDefaultResources        bool
	DefaultWorkerCPU            string
	DefaultWorkerMemory         string
	DefaultShmSize              string
	UnhealthyNodeTaints         []string
}

// RegisterControllers attaches the InferenceDeployment controller (and optional validating webhook)
// to mgr using opts.
func RegisterControllers(mgr ctrl.Manager, opts Options) error {
	if opts.EPPServiceAccountName != "" {
		if errs := validation.IsDNS1123Subdomain(opts.EPPServiceAccountName); len(errs) > 0 {
			return fmt.Errorf("invalid EPPServiceAccountName %q: %s",
				opts.EPPServiceAccountName, strings.Join(errs, "; "))
		}
	}
	recorder := mgr.GetEventRecorder("inference")

	if err := (&controller.InferenceDeploymentReconciler{
		Client:                      mgr.GetClient(),
		APIReader:                   mgr.GetAPIReader(),
		Scheme:                      mgr.GetScheme(),
		Recorder:                    recorder,
		Now:                         opts.Now,
		MaxConcurrentReconciles:     opts.MaxConcurrentReconciles,
		DefaultPrometheusAddress:    opts.DefaultPrometheusAddress,
		DefaultEPPEnabled:           opts.DefaultEPPEnabled,
		DefaultEPPImage:             opts.DefaultEPPImage,
		EPPServiceAccountName:       opts.EPPServiceAccountName,
		DefaultGatewayName:          opts.DefaultGatewayName,
		DefaultGatewayNamespace:     opts.DefaultGatewayNamespace,
		DefaultGatewaySectionName:   opts.DefaultGatewaySectionName,
		DefaultModelHeader:          opts.DefaultModelHeader,
		Fingerprints:                controller.NewFingerprintCache(),
		DisableGangIntegration:      !opts.EnableGangIntegration,
		DisableLWSIntegration:       !opts.EnableLWSIntegration,
		DisableGatewayIntegration:   !opts.EnableGatewayIntegration,
		DisableKEDAIntegration:      !opts.EnableKEDAIntegration,
		DisableHardwareFaultHealing: !opts.EnableHardwareFaultHealing,
		SecurityPolicy:              opts.SecurityPolicy,
		PropagateLabelPrefixes:      opts.PropagateLabelPrefixes,
		PropagateAnnotationPrefixes: opts.PropagateAnnotationPrefixes,
		UseExecPreStop:              opts.UseExecPreStop,
		OmitDefaultResources:        opts.OmitDefaultResources,
		DefaultWorkerCPU:            opts.DefaultWorkerCPU,
		DefaultWorkerMemory:         opts.DefaultWorkerMemory,
		DefaultShmSize:              opts.DefaultShmSize,
		UnhealthyNodeTaints:         opts.UnhealthyNodeTaints,
	}).SetupWithManager(mgr); err != nil {
		return fmt.Errorf("setup inferencedeployment controller: %w", err)
	}

	if opts.EnableWebhooks {
		if err := ctrl.NewWebhookManagedBy(mgr, &v1.InferenceDeployment{}).
			WithValidator(&controller.InferenceDeploymentValidator{
				Reader:                    mgr.GetAPIReader(),
				SecurityPolicy:            opts.SecurityPolicy,
				DisableGatewayIntegration: !opts.EnableGatewayIntegration,
			}).
			Complete(); err != nil {
			return fmt.Errorf("setup inferencedeployment webhook: %w", err)
		}
	}

	return nil
}
