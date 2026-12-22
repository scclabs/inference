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
	"fmt"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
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
	// ReasonUnsupportedFlavorKind indicates no FlavorResolver is registered for the requested apiGroup/kind.
	ReasonUnsupportedFlavorKind = "UnsupportedFlavorKind"
	// ReasonUnsupportedModelKind indicates no ModelSourceResolver is registered for the requested apiGroup/kind.
	ReasonUnsupportedModelKind = "UnsupportedModelKind"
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

// ModelSourceResolver resolves spec.modelSource into a mountable ModelMountSpec
// (supporting PVC, OCI ImageVolume, remote storageUri, or external model registries).
type ModelSourceResolver interface {
	ResolveModel(ctx context.Context, dep *v1.InferenceDeployment) (ModelMountResult, error)
}

// FlavorResolver reads a cluster-scoped compute flavor (such as ClusterInferenceFlavor
// or an externally plugged cluster flavor CRD) in read-only fashion, returning its
// expanded FlavorSpec and resourceVersion for desired-state fingerprint invalidation.
type FlavorResolver interface {
	ResolveFlavor(
		ctx context.Context,
		ref v1.TypedObjectRef,
	) (spec compiler.FlavorSpec, resourceVersion string, err error)
}

// FlavorWatchProvider is an optional extension interface a FlavorResolver may implement
// to instruct the controller manager to watch additional cluster-scoped flavor GVKs.
type FlavorWatchProvider interface {
	WatchGVKs() []schema.GroupVersionKind
}

// FlavorLabelProvider is an optional extension interface a FlavorResolver may implement
// to mirror a resolved flavor name onto an additional platform-specific Pod label.
type FlavorLabelProvider interface {
	ExtraFlavorLabelKey(ref v1.TypedObjectRef) string
}

// ActivityProbe reports the latest observed traffic timestamp for an InferenceDeployment,
// allowing spec.lifecycle.idleStopSeconds to stop genuinely idle deployments.
type ActivityProbe interface {
	LastActiveTime(ctx context.Context, dep *v1.InferenceDeployment) (*time.Time, error)
}

const kindClusterInferenceFlavor = "ClusterInferenceFlavor"

// DispatchFlavorResolver routes ResolveFlavor calls by explicit (APIGroup, Kind) so
// multiple external flavor adapters can coexist without silently misrouting unknown types.
type DispatchFlavorResolver struct {
	Default  FlavorResolver
	Handlers map[schema.GroupKind]FlavorResolver
}

func resolveFlavorGroupKind(ref v1.TypedObjectRef) schema.GroupKind {
	gk := schema.GroupKind{
		Group: strings.TrimSpace(ref.APIGroup),
		Kind:  strings.TrimSpace(ref.Kind),
	}
	if gk.Group == "" {
		gk.Group = v1.GroupVersion.Group
	}
	if gk.Kind == "" {
		gk.Kind = kindClusterInferenceFlavor
	}
	return gk
}

// ResolveFlavor implements FlavorResolver.
func (d *DispatchFlavorResolver) ResolveFlavor(
	ctx context.Context,
	ref v1.TypedObjectRef,
) (compiler.FlavorSpec, string, error) {
	gk := resolveFlavorGroupKind(ref)
	if h, ok := d.Handlers[gk]; ok && h != nil {
		return h.ResolveFlavor(ctx, ref)
	}
	if gk.Group == v1.GroupVersion.Group && gk.Kind == kindClusterInferenceFlavor && d.Default != nil {
		return d.Default.ResolveFlavor(ctx, ref)
	}
	return compiler.FlavorSpec{}, "", fmt.Errorf(
		"%s: no flavor resolver registered for %s/%s %q",
		ReasonUnsupportedFlavorKind, gk.Group, gk.Kind, strings.TrimSpace(ref.Name))
}

// WatchGVKs implements FlavorWatchProvider by aggregating watch GVKs from all registered handlers.
func (d *DispatchFlavorResolver) WatchGVKs() []schema.GroupVersionKind {
	var out []schema.GroupVersionKind
	seen := map[schema.GroupVersionKind]struct{}{}
	addFrom := func(r FlavorResolver) {
		wp, ok := r.(FlavorWatchProvider)
		if !ok {
			return
		}
		for _, gvk := range wp.WatchGVKs() {
			if _, exists := seen[gvk]; !exists {
				seen[gvk] = struct{}{}
				out = append(out, gvk)
			}
		}
	}
	addFrom(d.Default)
	for _, h := range d.Handlers {
		addFrom(h)
	}
	return out
}

// ExtraFlavorLabelKey implements FlavorLabelProvider by delegating to the matching handler.
func (d *DispatchFlavorResolver) ExtraFlavorLabelKey(ref v1.TypedObjectRef) string {
	gk := resolveFlavorGroupKind(ref)
	if h, ok := d.Handlers[gk]; ok && h != nil {
		if lp, ok := h.(FlavorLabelProvider); ok {
			return lp.ExtraFlavorLabelKey(ref)
		}
		return ""
	}
	if gk.Group == v1.GroupVersion.Group && gk.Kind == kindClusterInferenceFlavor && d.Default != nil {
		if lp, ok := d.Default.(FlavorLabelProvider); ok {
			return lp.ExtraFlavorLabelKey(ref)
		}
	}
	return ""
}

// DispatchModelResolver routes externalRef resolution by explicit (APIGroup, Kind)
// while delegating native OCI/PVC/StorageURI deployments to Default.
type DispatchModelResolver struct {
	Default  ModelSourceResolver
	Handlers map[schema.GroupKind]ModelSourceResolver
}

// ResolveModel implements ModelSourceResolver.
func (d *DispatchModelResolver) ResolveModel(
	ctx context.Context,
	dep *v1.InferenceDeployment,
) (ModelMountResult, error) {
	if dep != nil && dep.Spec.ModelSource.ExternalRef != nil &&
		strings.TrimSpace(dep.Spec.ModelSource.OCIImage) == "" {
		ext := dep.Spec.ModelSource.ExternalRef
		gk := schema.GroupKind{
			Group: strings.TrimSpace(ext.APIGroup),
			Kind:  strings.TrimSpace(ext.Kind),
		}
		if h, ok := d.Handlers[gk]; ok && h != nil {
			return h.ResolveModel(ctx, dep)
		}
		if dep.Spec.ModelSource.PVC == nil {
			return ModelMountResult{
				Ready:  false,
				Reason: ReasonUnsupportedModelKind,
				Message: fmt.Sprintf(
					"No model resolver registered for externalRef %s/%s %q and spec.modelSource.pvc is empty",
					gk.Group, gk.Kind, strings.TrimSpace(ext.Name)),
			}, nil
		}
	}
	if d.Default != nil {
		return d.Default.ResolveModel(ctx, dep)
	}
	return ModelMountResult{
		Ready:   false,
		Reason:  ReasonModelSourceUnavailable,
		Message: "No ModelSourceResolver configured",
	}, nil
}
