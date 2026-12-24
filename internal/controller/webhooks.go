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
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

const (
	kindInferenceDeployment = "InferenceDeployment"
	kindInferenceRoute      = "InferenceRoute"
)

// +kubebuilder:webhook:path=/mutate-inference-scclabs-dev-v1alpha1-inferencedeployment,mutating=true,failurePolicy=ignore,sideEffects=None,groups=inference.scclabs.dev,resources=inferencedeployments,verbs=create;update,versions=v1alpha1,name=minferencedeployment.kb.io,admissionReviewVersions=v1
// +kubebuilder:webhook:path=/validate-inference-scclabs-dev-v1alpha1-inferencedeployment,mutating=false,failurePolicy=fail,sideEffects=None,groups=inference.scclabs.dev,resources=inferencedeployments,verbs=create;update,versions=v1alpha1,name=vinferencedeployment.kb.io,admissionReviewVersions=v1
// +kubebuilder:webhook:path=/mutate-inference-scclabs-dev-v1alpha1-inferenceroute,mutating=true,failurePolicy=ignore,sideEffects=None,groups=inference.scclabs.dev,resources=inferenceroutes,verbs=create;update,versions=v1alpha1,name=minferenceroute.kb.io,admissionReviewVersions=v1
// +kubebuilder:webhook:path=/validate-inference-scclabs-dev-v1alpha1-inferenceroute,mutating=false,failurePolicy=fail,sideEffects=None,groups=inference.scclabs.dev,resources=inferenceroutes,verbs=create;update,versions=v1alpha1,name=vinferenceroute.kb.io,admissionReviewVersions=v1

// InferenceDeploymentDefaulter fills standard enum defaults on InferenceDeployment without
// touching flavorRef (which is expanded strictly in memory during reconcile).
// When TotalShards > 1 and StampShardLabel is true, it stamps inference.scclabs.dev/shard
// in O(1) to support shard-scoped informer filtering at 100k+ scale.
type InferenceDeploymentDefaulter struct {
	TotalShards     int
	StampShardLabel bool
}

var _ admission.Defaulter[*v1.InferenceDeployment] = &InferenceDeploymentDefaulter{}

func (d *InferenceDeploymentDefaulter) Default(_ context.Context, svc *v1.InferenceDeployment) error {
	if svc.Spec.Engine.Type == "" {
		svc.Spec.Engine.Type = v1.EngineVLLM
	}
	if svc.Spec.Scheduling.CapacityPolicy == "" {
		svc.Spec.Scheduling.CapacityPolicy = v1.CapacityPolicyGuaranteed
	}
	for i := range svc.Spec.Roles {
		if svc.Spec.Roles[i].Kind == "" {
			svc.Spec.Roles[i].Kind = v1.RoleKindServing
		}
		if svc.Spec.Roles[i].WorkloadMode == "" {
			svc.Spec.Roles[i].WorkloadMode = v1.RoleWorkloadAuto
		}
		if svc.Spec.Roles[i].Replicas == 0 {
			svc.Spec.Roles[i].Replicas = 1
		}
	}
	if d.StampShardLabel && d.TotalShards > 1 && svc.Name != "" {
		if svc.Labels == nil {
			svc.Labels = map[string]string{}
		}
		svc.Labels[v1.LabelShard] = strconv.Itoa(ShardFor(svc.Namespace, svc.Name, d.TotalShards))
	}
	return nil
}

// InferenceRouteDefaulter stamps inference.scclabs.dev/shard in O(1) when
// shard-scoped informer filtering is enabled so InferenceRoutes remain visible
// to their owning manager shard at 100k+ scale.
type InferenceRouteDefaulter struct {
	TotalShards     int
	StampShardLabel bool
}

var _ admission.Defaulter[*v1.InferenceRoute] = &InferenceRouteDefaulter{}

func (d *InferenceRouteDefaulter) Default(_ context.Context, route *v1.InferenceRoute) error {
	if d.StampShardLabel && d.TotalShards > 1 && route.Name != "" {
		if route.Labels == nil {
			route.Labels = map[string]string{}
		}
		route.Labels[v1.LabelShard] = strconv.Itoa(ShardFor(route.Namespace, route.Name, d.TotalShards))
	}
	return nil
}

// InferenceDeploymentValidator rejects invalid InferenceDeployment specs at admission time
// and enforces the same SecurityPolicy applied in InferenceDeploymentReconciler.
type InferenceDeploymentValidator struct {
	Reader                         client.Reader
	SecurityPolicy                 compiler.SecurityPolicy
	EngineProfiles                 *compiler.EngineProfileRegistry
	DefaultStorageInitializerImage string
	TotalShards                    int
	RequireShardLabel              bool
}

var _ admission.Validator[*v1.InferenceDeployment] = &InferenceDeploymentValidator{}

func (v *InferenceDeploymentValidator) ValidateCreate(ctx context.Context, svc *v1.InferenceDeployment) (admission.Warnings, error) {
	return v.validate(ctx, svc)
}

func (v *InferenceDeploymentValidator) ValidateUpdate(ctx context.Context, _, svc *v1.InferenceDeployment) (admission.Warnings, error) {
	return v.validate(ctx, svc)
}

func (v *InferenceDeploymentValidator) ValidateDelete(_ context.Context, _ *v1.InferenceDeployment) (admission.Warnings, error) {
	return nil, nil
}

func (v *InferenceDeploymentValidator) validate(ctx context.Context, svc *v1.InferenceDeployment) (admission.Warnings, error) {
	if v.RequireShardLabel && v.TotalShards > 1 {
		if err := validateShardLabel(svc.Namespace, svc.Name, svc.Labels, v.TotalShards); err != nil {
			return nil, apierrors.NewInvalid(
				schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindInferenceDeployment},
				svc.Name,
				field.ErrorList{field.Invalid(field.NewPath("metadata", "labels", v1.LabelShard), svc.Labels[v1.LabelShard], err.Error())},
			)
		}
	}
	if strings.TrimSpace(svc.Spec.ModelSource.StorageURI) != "" &&
		strings.TrimSpace(svc.Spec.ModelSource.FetcherImage) == "" &&
		strings.TrimSpace(v.DefaultStorageInitializerImage) == "" {
		return nil, apierrors.NewInvalid(
			schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindInferenceDeployment},
			svc.Name,
			field.ErrorList{field.Required(
				field.NewPath("spec", "modelSource", "fetcherImage"),
				"spec.modelSource.storageUri requires spec.modelSource.fetcherImage or manager --default-storage-initializer-image",
			)},
		)
	}
	policy := v.SecurityPolicy
	if err := compiler.ValidateInferenceDeploymentWithOptions(svc, policy, v.EngineProfiles); err != nil {
		return nil, apierrors.NewInvalid(
			schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindInferenceDeployment},
			svc.Name,
			field.ErrorList{field.Invalid(field.NewPath("spec"), svc.Name, err.Error())},
		)
	}
	if policy.RequireSecretMountLabel && v.Reader != nil {
		if err := validateReferencedSecretLabels(ctx, v.Reader, svc); err != nil {
			return nil, apierrors.NewInvalid(
				schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindInferenceDeployment},
				svc.Name,
				field.ErrorList{field.Forbidden(field.NewPath("spec"), err.Error())},
			)
		}
	}

	var warnings admission.Warnings
	for _, rp := range compiler.BuildRolePlans(svc) {
		if rp.EffectiveTopology == v1.TopologyMultiNode && (rp.TP*rp.PP)%rp.PodsPerReplica != 0 {
			warnings = append(warnings, fmt.Sprintf(
				"Role %q MultiNode world size (TP=%d * PP=%d = %d) is not divisible by groupSize (%d)",
				rp.Role, rp.TP, rp.PP, rp.TP*rp.PP, rp.PodsPerReplica))
		}
	}
	if svc.Spec.NetworkPolicy != nil && svc.Spec.NetworkPolicy.Enabled {
		hostNet := svc.Spec.RDMAMode == v1.RDMAModeHostNetwork
		for _, r := range svc.Spec.Roles {
			if r.RDMAMode == v1.RDMAModeHostNetwork {
				hostNet = true
				break
			}
		}
		if hostNet {
			warnings = append(warnings, "HostNetwork RDMA bypasses Kubernetes CNI NetworkPolicy enforcement")
		}
	}
	return warnings, nil
}

// validateReferencedSecretLabels verifies that every Secret mounted or referenced by svc
// carries inference.scclabs.dev/allow-mount=true when strict secret mount opt-in is enabled.
func validateReferencedSecretLabels(ctx context.Context, reader client.Reader, svc *v1.InferenceDeployment) error {
	for _, secretName := range compiler.SecretNamesReferencedByService(svc) {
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

// InferenceRouteValidator rejects malformed InferenceRoute specs at admission time.
type InferenceRouteValidator struct {
	TotalShards       int
	RequireShardLabel bool
}

var _ admission.Validator[*v1.InferenceRoute] = &InferenceRouteValidator{}

func (v *InferenceRouteValidator) ValidateCreate(_ context.Context, route *v1.InferenceRoute) (admission.Warnings, error) {
	return nil, v.validate(route)
}

func (v *InferenceRouteValidator) ValidateUpdate(_ context.Context, _, route *v1.InferenceRoute) (admission.Warnings, error) {
	return nil, v.validate(route)
}

func (v *InferenceRouteValidator) ValidateDelete(_ context.Context, _ *v1.InferenceRoute) (admission.Warnings, error) {
	return nil, nil
}

func (v *InferenceRouteValidator) validate(route *v1.InferenceRoute) error {
	if v.RequireShardLabel && v.TotalShards > 1 {
		if err := validateShardLabel(route.Namespace, route.Name, route.Labels, v.TotalShards); err != nil {
			return apierrors.NewInvalid(
				schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindInferenceRoute},
				route.Name,
				field.ErrorList{field.Invalid(field.NewPath("metadata", "labels", v1.LabelShard), route.Labels[v1.LabelShard], err.Error())},
			)
		}
	}
	if err := compiler.ValidateInferenceRoute(route); err != nil {
		return apierrors.NewInvalid(
			schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindInferenceRoute},
			route.Name,
			field.ErrorList{field.Invalid(field.NewPath("spec"), route.Name, err.Error())},
		)
	}
	return nil
}

func validateShardLabel(namespace, name string, lbls map[string]string, totalShards int) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("explicit metadata.name is required (metadata.generateName is unsupported when shard label filtering is enabled)")
	}
	want := strconv.Itoa(ShardFor(namespace, name, totalShards))
	if got := lbls[v1.LabelShard]; got != want {
		return fmt.Errorf("label %s must equal %q for shard-filtered cluster (got %q)", v1.LabelShard, want, got)
	}
	return nil
}
