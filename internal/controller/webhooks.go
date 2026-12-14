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
	"strconv"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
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
// When TotalShards > 1 and StampShardLabel is true, it also stamps infer.scclabs.dev/shard
// to support shard-scoped informer filtering at 100k+ scale.
type InferenceServiceDefaulter struct {
	TotalShards     int
	StampShardLabel bool
}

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
	if d.StampShardLabel && d.TotalShards > 1 && svc.Name != "" {
		for s := range d.TotalShards {
			if OwnsShard(svc.Namespace, svc.Name, s, d.TotalShards) {
				if svc.Labels == nil {
					svc.Labels = map[string]string{}
				}
				svc.Labels[v1.LabelShard] = strconv.Itoa(s)
				break
			}
		}
	}
	return nil
}

// InferenceServiceValidator rejects invalid InferenceService specs at admission time
// and enforces the same SecurityPolicy applied in InferenceServiceReconciler.
type InferenceServiceValidator struct {
	Reader                      client.Reader
	SecurityPolicy              inferpack.SecurityPolicy
	AllowedFetcherImagePrefixes []string
	AllowedEPPImagePrefixes     []string
	AllowedPrometheusHosts      []string
}

var _ admission.Validator[*v1.InferenceService] = &InferenceServiceValidator{}

func (v *InferenceServiceValidator) effectivePolicy() inferpack.SecurityPolicy {
	p := v.SecurityPolicy
	if len(p.AllowedFetcherImagePrefixes) == 0 && len(v.AllowedFetcherImagePrefixes) > 0 {
		p.AllowedFetcherImagePrefixes = v.AllowedFetcherImagePrefixes
	}
	if len(p.AllowedEPPImagePrefixes) == 0 && len(v.AllowedEPPImagePrefixes) > 0 {
		p.AllowedEPPImagePrefixes = v.AllowedEPPImagePrefixes
	}
	if len(p.AllowedPrometheusHosts) == 0 && len(v.AllowedPrometheusHosts) > 0 {
		p.AllowedPrometheusHosts = v.AllowedPrometheusHosts
	}
	return p
}

func (v *InferenceServiceValidator) ValidateCreate(ctx context.Context, svc *v1.InferenceService) (admission.Warnings, error) {
	return v.validate(ctx, svc)
}

func (v *InferenceServiceValidator) ValidateUpdate(ctx context.Context, _, svc *v1.InferenceService) (admission.Warnings, error) {
	return v.validate(ctx, svc)
}

func (v *InferenceServiceValidator) ValidateDelete(_ context.Context, _ *v1.InferenceService) (admission.Warnings, error) {
	return nil, nil
}

func (v *InferenceServiceValidator) validate(ctx context.Context, svc *v1.InferenceService) (admission.Warnings, error) {
	policy := v.effectivePolicy()
	if err := inferpack.ValidateInferenceServiceWithPolicy(svc, policy); err != nil {
		return nil, apierrors.NewInvalid(
			schema.GroupKind{Group: v1.GroupVersion.Group, Kind: "InferenceService"},
			svc.Name,
			field.ErrorList{field.Invalid(field.NewPath("spec"), svc.Name, err.Error())},
		)
	}
	if policy.RequireSecretMountLabel && v.Reader != nil {
		if err := validateReferencedSecretLabels(ctx, v.Reader, svc); err != nil {
			return nil, apierrors.NewInvalid(
				schema.GroupKind{Group: v1.GroupVersion.Group, Kind: "InferenceService"},
				svc.Name,
				field.ErrorList{field.Forbidden(field.NewPath("spec"), err.Error())},
			)
		}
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
	if svc.Spec.NetworkPolicy != nil && svc.Spec.NetworkPolicy.Enabled &&
		svc.Spec.Topology.ResourcesPerWorker.RDMAMode == v1.RDMAModeHostNetwork {
		warnings = append(warnings, "HostNetwork RDMA bypasses Kubernetes CNI NetworkPolicy enforcement")
	}
	return warnings, nil
}

// validateReferencedSecretLabels verifies that every Secret mounted by svc carries
// infer.scclabs.dev/allow-mount=true when strict secret mount opt-in is enabled.
func validateReferencedSecretLabels(ctx context.Context, reader client.Reader, svc *v1.InferenceService) error {
	for _, secretName := range inferpack.SecretNamesReferencedByService(svc) {
		var sec corev1.Secret
		err := reader.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: secretName}, &sec)
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("referenced Secret %s/%s not found; Secrets must exist and carry %s=true",
				svc.Namespace, secretName, v1.LabelAllowSecretMount)
		}
		if err != nil {
			return fmt.Errorf("read referenced Secret %s/%s: %w", svc.Namespace, secretName, err)
		}
		if sec.Labels[v1.LabelAllowSecretMount] != labelTrue {
			return fmt.Errorf("referenced Secret %s/%s is missing opt-in label %s=true",
				svc.Namespace, secretName, v1.LabelAllowSecretMount)
		}
	}
	return nil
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
