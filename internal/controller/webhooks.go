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

package controller

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// +kubebuilder:webhook:path=/mutate-infer-scclabs-dev-v1alpha1-inferenceservice,mutating=true,failurePolicy=ignore,sideEffects=None,groups=infer.scclabs.dev,resources=inferenceservices,verbs=create;update,versions=v1alpha1,name=minferenceservice.kb.io,admissionReviewVersions=v1
// +kubebuilder:webhook:path=/validate-infer-scclabs-dev-v1alpha1-inferenceservice,mutating=false,failurePolicy=fail,sideEffects=None,groups=infer.scclabs.dev,resources=inferenceservices,verbs=create;update,versions=v1alpha1,name=vinferenceservice.kb.io,admissionReviewVersions=v1
// +kubebuilder:webhook:path=/validate-infer-scclabs-dev-v1alpha1-modelroute,mutating=false,failurePolicy=fail,sideEffects=None,groups=infer.scclabs.dev,resources=modelroutes,verbs=create;update,versions=v1alpha1,name=vmodelroute.kb.io,admissionReviewVersions=v1
// +kubebuilder:webhook:path=/validate-infer-scclabs-dev-v1alpha1-rolloutchannel,mutating=false,failurePolicy=fail,sideEffects=None,groups=infer.scclabs.dev,resources=rolloutchannels,verbs=create;update,versions=v1alpha1,name=vrolloutchannel.kb.io,admissionReviewVersions=v1

// InferenceServiceDefaulter fills standard enum defaults on InferenceService without
// touching instanceTypeRef (which is expanded strictly in memory during reconcile).
type InferenceServiceDefaulter struct{}

var _ admission.Defaulter[*v1.InferenceService] = &InferenceServiceDefaulter{}

func (d *InferenceServiceDefaulter) Default(_ context.Context, svc *v1.InferenceService) error {
	if svc.Spec.DesiredState == "" {
		svc.Spec.DesiredState = v1.DesiredStateRunning
	}
	if svc.Spec.PoolMode == "" {
		svc.Spec.PoolMode = v1.PoolModeDedicatedTenant
	}
	if svc.Spec.BillingMode == "" {
		svc.Spec.BillingMode = v1.BillingModeOnDemand
	}
	if svc.Spec.Engine.Type == "" {
		svc.Spec.Engine.Type = v1.EngineVLLM
	}
	if svc.Spec.Topology.Mode == "" {
		svc.Spec.Topology.Mode = v1.TopologyAuto
	}
	return nil
}

// InferenceServiceValidator rejects invalid InferenceService specs at admission time
// and enforces optional security allowlists for fetcher/EPP images and Prometheus hosts.
type InferenceServiceValidator struct {
	AllowedFetcherImagePrefixes []string
	AllowedEPPImagePrefixes     []string
	AllowedPrometheusHosts      []string
}

var _ admission.Validator[*v1.InferenceService] = &InferenceServiceValidator{}

func (v *InferenceServiceValidator) ValidateCreate(_ context.Context, svc *v1.InferenceService) (admission.Warnings, error) {
	return v.validate(svc)
}

func (v *InferenceServiceValidator) ValidateUpdate(_ context.Context, _, svc *v1.InferenceService) (admission.Warnings, error) {
	return v.validate(svc)
}

func (v *InferenceServiceValidator) ValidateDelete(_ context.Context, _ *v1.InferenceService) (admission.Warnings, error) {
	return nil, nil
}

func (v *InferenceServiceValidator) validate(svc *v1.InferenceService) (admission.Warnings, error) {
	if err := inferpack.ValidateInferenceService(svc); err != nil {
		return nil, apierrors.NewInvalid(
			schema.GroupKind{Group: v1.GroupVersion.Group, Kind: "InferenceService"},
			svc.Name,
			field.ErrorList{field.Invalid(field.NewPath("spec"), svc.Name, err.Error())},
		)
	}
	if err := v.validateSecurityAllowlists(svc); err != nil {
		return nil, apierrors.NewInvalid(
			schema.GroupKind{Group: v1.GroupVersion.Group, Kind: "InferenceService"},
			svc.Name,
			field.ErrorList{field.Forbidden(field.NewPath("spec"), err.Error())},
		)
	}
	var warnings admission.Warnings
	if inferpack.EffectiveTopology(svc.Spec.Topology) == v1.TopologyMultiNode {
		tp := max(svc.Spec.Topology.TensorParallelSize, 1)
		pp := max(svc.Spec.Topology.PipelineParallelSize, 1)
		groupSize := inferpack.LeaderWorkerGroupSize(svc)
		if (tp*pp)%groupSize != 0 {
			warnings = append(warnings, fmt.Sprintf(
				"MultiNode world size (TP=%d * PP=%d = %d) is not divisible by groupSize (%d)",
				tp, pp, tp*pp, groupSize))
		}
	}
	return warnings, nil
}

func (v *InferenceServiceValidator) validateSecurityAllowlists(svc *v1.InferenceService) error {
	if img := strings.TrimSpace(svc.Spec.ModelRef.FetcherImage); img != "" && len(v.AllowedFetcherImagePrefixes) > 0 {
		if !matchesAnyPrefix(img, v.AllowedFetcherImagePrefixes) {
			return fmt.Errorf("spec.modelRef.fetcherImage %q is not in allowed image prefixes", img)
		}
	}
	if img := strings.TrimSpace(svc.Spec.RoutingAndCache.EPPImage); img != "" && len(v.AllowedEPPImagePrefixes) > 0 {
		if !matchesAnyPrefix(img, v.AllowedEPPImagePrefixes) {
			return fmt.Errorf("spec.routingAndCache.eppImage %q is not in allowed image prefixes", img)
		}
	}
	if len(v.AllowedPrometheusHosts) > 0 {
		for _, as := range []*v1.AutoscalingSpec{
			svc.Spec.Autoscaling,
			func() *v1.AutoscalingSpec {
				if svc.Spec.Topology.PrefillPool != nil {
					return svc.Spec.Topology.PrefillPool.Autoscaling
				}
				return nil
			}(),
			func() *v1.AutoscalingSpec {
				if svc.Spec.Topology.DecodePool != nil {
					return svc.Spec.Topology.DecodePool.Autoscaling
				}
				return nil
			}(),
		} {
			if as == nil || strings.TrimSpace(as.PrometheusAddress) == "" {
				continue
			}
			u, err := url.Parse(strings.TrimSpace(as.PrometheusAddress))
			if err != nil || !matchesAnyExact(strings.ToLower(u.Hostname()), v.AllowedPrometheusHosts) {
				return fmt.Errorf("prometheusAddress %q host is not in allowed Prometheus hosts", as.PrometheusAddress)
			}
		}
	}
	return nil
}

func matchesAnyPrefix(val string, prefixes []string) bool {
	for _, p := range prefixes {
		if p = strings.TrimSpace(p); p != "" && strings.HasPrefix(val, p) {
			return true
		}
	}
	return false
}

func matchesAnyExact(val string, allowed []string) bool {
	for _, a := range allowed {
		if strings.EqualFold(strings.TrimSpace(a), val) {
			return true
		}
	}
	return false
}

// ModelRouteValidator rejects malformed ModelRoute specs at admission time.
type ModelRouteValidator struct{}

var _ admission.Validator[*v1.ModelRoute] = &ModelRouteValidator{}

func (v *ModelRouteValidator) ValidateCreate(_ context.Context, route *v1.ModelRoute) (admission.Warnings, error) {
	return nil, v.validate(route)
}

func (v *ModelRouteValidator) ValidateUpdate(_ context.Context, _, route *v1.ModelRoute) (admission.Warnings, error) {
	return nil, v.validate(route)
}

func (v *ModelRouteValidator) ValidateDelete(_ context.Context, _ *v1.ModelRoute) (admission.Warnings, error) {
	return nil, nil
}

func (v *ModelRouteValidator) validate(route *v1.ModelRoute) error {
	if err := inferpack.ValidateModelRoute(route); err != nil {
		return apierrors.NewInvalid(
			schema.GroupKind{Group: v1.GroupVersion.Group, Kind: "ModelRoute"},
			route.Name,
			field.ErrorList{field.Invalid(field.NewPath("spec"), route.Name, err.Error())},
		)
	}
	return nil
}

// RolloutChannelValidator rejects invalid transport parameters at admission time.
type RolloutChannelValidator struct{}

var _ admission.Validator[*v1.RolloutChannel] = &RolloutChannelValidator{}

func (v *RolloutChannelValidator) ValidateCreate(_ context.Context, ch *v1.RolloutChannel) (admission.Warnings, error) {
	return nil, v.validate(ch)
}

func (v *RolloutChannelValidator) ValidateUpdate(_ context.Context, _, ch *v1.RolloutChannel) (admission.Warnings, error) {
	return nil, v.validate(ch)
}

func (v *RolloutChannelValidator) ValidateDelete(_ context.Context, _ *v1.RolloutChannel) (admission.Warnings, error) {
	return nil, nil
}

const kindRolloutChannel = "RolloutChannel"

func (v *RolloutChannelValidator) validate(ch *v1.RolloutChannel) error {
	if ch.Spec.Transport.DrainTimeoutSeconds < 0 {
		return apierrors.NewInvalid(
			schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindRolloutChannel},
			ch.Name,
			field.ErrorList{field.Invalid(field.NewPath("spec", "transport", "drainTimeoutSeconds"),
				ch.Spec.Transport.DrainTimeoutSeconds, "must be non-negative")},
		)
	}
	if p := ch.Spec.Transport.Protocol; p != "" && p != rolloutProtocolNCCL && p != rolloutProtocolNIXL {
		return apierrors.NewInvalid(
			schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindRolloutChannel},
			ch.Name,
			field.ErrorList{field.NotSupported(field.NewPath("spec", "transport", "protocol"),
				p, []string{rolloutProtocolNCCL, rolloutProtocolNIXL})},
		)
	}
	if lvl := ch.Spec.Transport.SleepLevel; lvl != 0 && lvl != 1 && lvl != 2 {
		return apierrors.NewInvalid(
			schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindRolloutChannel},
			ch.Name,
			field.ErrorList{field.NotSupported(field.NewPath("spec", "transport", "sleepLevel"),
				lvl, []string{"1", "2"})},
		)
	}
	if rdzv := ch.Spec.Transport.Rendezvous; rdzv != nil && rdzv.MasterPort != 0 && (rdzv.MasterPort < 1 || rdzv.MasterPort > 65535) {
		return apierrors.NewInvalid(
			schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindRolloutChannel},
			ch.Name,
			field.ErrorList{field.Invalid(field.NewPath("spec", "transport", "rendezvous", "masterPort"),
				rdzv.MasterPort, "must be in [1, 65535]")},
		)
	}
	return nil
}
