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

// Package spi defines the stable, minimal Go extension interfaces decoupling
// inference controllers from external model registries, cluster compute flavors,
// and request activity probes.
package spi

import (
	"context"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

const (
	// ReasonModelSourceUnavailable indicates a model reference cannot be resolved
	// and no local PVC/OCI/URI fallback is configured.
	ReasonModelSourceUnavailable = "ModelSourceUnavailable"
	// ReasonCrossNamespaceDenied indicates a cross-namespace reference was rejected by policy.
	ReasonCrossNamespaceDenied = "CrossNamespaceDenied"
	// ReasonFlavorUnavailable indicates a cluster-scoped flavor reference could not be resolved.
	ReasonFlavorUnavailable = "FlavorUnavailable"
)

// ModelMountResult reports resolved weight storage and readiness for an InferenceDeployment.
type ModelMountResult struct {
	Mount   compiler.ModelMountSpec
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

// ModelSourceResolver resolves spec.modelRef into a mountable ModelMountSpec
// (supporting PVC, OCI ImageVolume, remote storageUri, or external model registries).
type ModelSourceResolver interface {
	ResolveModel(ctx context.Context, svc *v1.InferenceDeployment) (ModelMountResult, error)
}

// FlavorResolver reads a cluster-scoped compute flavor (such as ClusterInferenceFlavor,
// Kueue ResourceFlavor, or an external InstanceType) in read-only fashion, returning its
// expanded shape and resourceVersion for desired-state fingerprint invalidation.
type FlavorResolver interface {
	ResolveFlavor(
		ctx context.Context,
		ref v1.TypedObjectRef,
	) (shape compiler.InstanceTypeShape, resourceVersion string, err error)
}

// ActivityProbe reports the latest observed traffic timestamp for an InferenceDeployment,
// allowing spec.lifecycle.idleStopSeconds to stop genuinely idle services.
type ActivityProbe interface {
	LastActiveTime(ctx context.Context, svc *v1.InferenceDeployment) (*time.Time, error)
}
