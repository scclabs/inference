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

const kindInferenceDeployment = "InferenceDeployment"

// +kubebuilder:webhook:path=/validate-inference-scclabs-dev-v1alpha1-inferencedeployment,mutating=false,failurePolicy=fail,sideEffects=None,groups=inference.scclabs.dev,resources=inferencedeployments,verbs=create;update,versions=v1alpha1,name=vinferencedeployment.kb.io,admissionReviewVersions=v1

// InferenceDeploymentValidator rejects invalid InferenceDeployment specs at admission time
// and enforces the same SecurityPolicy applied in InferenceDeploymentReconciler.
type InferenceDeploymentValidator struct {
	Reader                    client.Reader
	SecurityPolicy            compiler.SecurityPolicy
	DisableGatewayIntegration bool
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
	if err := compiler.ValidateInferenceDeploymentWithOptions(svc, v.SecurityPolicy); err != nil {
		return nil, apierrors.NewInvalid(
			schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindInferenceDeployment},
			svc.Name,
			field.ErrorList{field.Invalid(field.NewPath("spec"), svc.Name, err.Error())},
		)
	}
	var warnings admission.Warnings
	if v.Reader != nil {
		if v.SecurityPolicy.RequireSecretMountLabel {
			if err := validateReferencedSecretLabels(ctx, v.Reader, svc); err != nil {
				return nil, apierrors.NewInvalid(
					schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindInferenceDeployment},
					svc.Name,
					field.ErrorList{field.Forbidden(field.NewPath("spec"), err.Error())},
				)
			}
		}
		if !v.DisableGatewayIntegration {
			warn, err := validateExposeAuthSecret(ctx, v.Reader, svc, v.SecurityPolicy.RequireSecretMountLabel)
			if err != nil {
				return nil, apierrors.NewInvalid(
					schema.GroupKind{Group: v1.GroupVersion.Group, Kind: kindInferenceDeployment},
					svc.Name,
					field.ErrorList{field.Forbidden(field.NewPath("spec", "expose"), err.Error())},
				)
			}
			if warn != "" {
				warnings = append(warnings, warn)
			}
		}
	}
	return warnings, nil
}

// validateExposeAuthSecret enforces defense-in-depth on the same-namespace Secret referenced
// by spec.expose.auth.secretRef (or manual auth.scclabs.dev/secret routeAnnotation):
//   - Existing Secrets MUST be Opaque and carry auth.scclabs.dev/credentials=true (matching
//     gateway-authz's filtered Secret informer and preventing probing of non-Opaque Secrets).
//   - Missing Secrets are rejected when requireExist is true (strict secret policy), or
//     returned with an admission warning when requireExist is false (allowing GitOps apply
//     ordering while gateway-authz fails closed with 401 until the Secret exists).
func validateExposeAuthSecret(
	ctx context.Context,
	reader client.Reader,
	svc *v1.InferenceDeployment,
	requireExist bool,
) (string, error) {
	secretName := compiler.ExposeAuthSecretName(svc)
	if secretName == "" {
		return "", nil
	}
	var sec corev1.Secret
	err := reader.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: secretName}, &sec)
	if apierrors.IsNotFound(err) {
		if requireExist {
			return "", fmt.Errorf(
				"expose auth Secret %s/%s not found; Secrets must exist, be Opaque, and carry %s=true",
				svc.Namespace, secretName, v1.LabelAuthCredentials,
			)
		}
		return fmt.Sprintf(
			"expose auth Secret %s/%s not found yet; gateway ext_authz will reject requests until an Opaque Secret labeled %s=true is created",
			svc.Namespace, secretName, v1.LabelAuthCredentials,
		), nil
	}
	if err != nil {
		return "", fmt.Errorf("read expose auth Secret %s/%s: %w", svc.Namespace, secretName, err)
	}
	if sec.Type != "" && sec.Type != corev1.SecretTypeOpaque {
		return "", fmt.Errorf(
			"expose auth Secret %s/%s has unsupported Secret type %q; only Opaque Secrets are allowed",
			svc.Namespace, secretName, sec.Type,
		)
	}
	if sec.Labels[v1.LabelAuthCredentials] != labelTrue {
		return "", fmt.Errorf(
			"expose auth Secret %s/%s is missing opt-in label %s=true",
			svc.Namespace, secretName, v1.LabelAuthCredentials,
		)
	}
	return "", nil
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
