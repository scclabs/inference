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

// Package ports defines pluggable interfaces decoupling infersvc's core controllers
// from optional external platform CRDs (ModelHub, Workspace InstanceType, etc.).
package ports

import (
	"context"

	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

const (
	// ReasonModelSourceUnavailable indicates modelRef.name cannot be resolved and no pvcName fallback exists.
	ReasonModelSourceUnavailable = "ModelSourceUnavailable"
	// ReasonCrossNamespaceDenied indicates a cross-namespace reference was rejected by policy.
	ReasonCrossNamespaceDenied = "CrossNamespaceDenied"
	// ReasonIncompatibleAdapter indicates a LoRA adapter violates rank or base model digest constraints.
	ReasonIncompatibleAdapter = "IncompatibleAdapter"
)

// ModelMountResult reports resolved weight storage and readiness for an InferenceService.
type ModelMountResult struct {
	Mount   inferpack.ModelMountSpec
	Ready   bool
	Reason  string
	Message string
}

// AuthorizeCrossNamespaceFunc verifies whether srcNS/srcGroup/srcKind may reference
// targetObj (which may be nil if NotFound/NoMatch) of targetGroup/targetKind/targetNS/targetName.
type AuthorizeCrossNamespaceFunc func(
	ctx context.Context,
	reader client.Reader,
	srcNS, srcGroup, srcKind string,
	targetObj client.Object,
	targetGroup, targetKind, targetNS, targetName string,
) (bool, error)

// ModelSourceResolver resolves spec.modelRef into a mountable ModelMountSpec.
type ModelSourceResolver interface {
	ResolveModel(ctx context.Context, svc *v1.InferenceService) (ModelMountResult, error)
}

// AdapterArtifactResolver validates a LoRABinding's adapter artifact against a base InferenceService.
type AdapterArtifactResolver interface {
	ValidateAdapter(ctx context.Context, binding *v1.LoRABinding, baseSvc *v1.InferenceService) (reason string, err error)
}

// FlavorResolver resolves spec.instanceTypeRef into a read-only in-memory InstanceTypeShape
// plus its resourceVersion (for fingerprint invalidation).
type FlavorResolver interface {
	ResolveFlavor(ctx context.Context, name string) (shape inferpack.InstanceTypeShape, resourceVersion string, err error)
}
