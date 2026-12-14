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

// Package modelhub implements optional ModelHub (modelhub.scclabs.dev/v1alpha1)
// ModelArtifact/ModelCache resolution and LoRA adapter compatibility checks.
package modelhub

import (
	"context"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/adapters/builtin"
	"github.com/scclabs/infersvc/internal/ports"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

const (
	// APIGroup is the optional ModelHub CRD API group.
	APIGroup = "modelhub.scclabs.dev"
	// APIVersion is the optional ModelHub CRD API version.
	APIVersion = "v1alpha1"
	// KindModelArtifact is the ModelHub artifact resource kind.
	KindModelArtifact = "ModelArtifact"
	// KindModelCacheList is the list kind for ModelHub caches.
	KindModelCacheList = "ModelCacheList"

	phaseReady = "Ready"
)

// Resolver implements ports.ModelSourceResolver and ports.AdapterArtifactResolver
// against an optional ModelHub installation.
type Resolver struct {
	Reader    client.Reader
	Authorize ports.AuthorizeCrossNamespaceFunc
}

func defaultNS(ns, fallback string) string {
	if s := strings.TrimSpace(ns); s != "" {
		return s
	}
	return fallback
}

// ResolveModel resolves spec.modelRef via ModelHub ModelArtifact/ModelCache,
// falling back to direct PVC/StorageURI when spec.modelRef.name is empty.
func (r *Resolver) ResolveModel(ctx context.Context, svc *v1.InferenceService) (ports.ModelMountResult, error) {
	if svc.Spec.ModelRef.Name == "" {
		return (builtin.ModelSourceResolver{}).ResolveModel(ctx, svc)
	}
	mount := inferpack.ModelMountSpec{
		PVCName:   svc.Spec.ModelRef.PVCName,
		SubPath:   svc.Spec.ModelRef.SubPath,
		MountPath: svc.Spec.ModelRef.MountPath,
	}
	if mount.MountPath == "" {
		mount.MountPath = inferpack.DefaultModelMountPath
	}

	refNS := defaultNS(svc.Spec.ModelRef.Namespace, svc.Namespace)
	art := &unstructured.Unstructured{}
	art.SetGroupVersionKind(schema.GroupVersionKind{
		Group: APIGroup, Version: APIVersion, Kind: KindModelArtifact,
	})
	err := r.Reader.Get(ctx, types.NamespacedName{Namespace: refNS, Name: svc.Spec.ModelRef.Name}, art)
	switch {
	case meta.IsNoMatchError(err):
		if mount.PVCName != "" {
			return ports.ModelMountResult{
				Mount:   mount,
				Ready:   true,
				Message: "ModelHub CRD absent or artifact external; proceeding with direct configuration",
			}, nil
		}
		if denied, authErr := r.checkCrossNS(ctx, svc.Namespace, "InferenceService", nil, refNS, svc.Spec.ModelRef.Name); authErr != nil {
			return ports.ModelMountResult{Mount: mount, Ready: false, Message: authErr.Error()}, authErr
		} else if denied {
			return ports.ModelMountResult{
				Mount:  mount,
				Ready:  false,
				Reason: ports.ReasonCrossNamespaceDenied,
				Message: fmt.Sprintf("Cross-namespace ModelRef %s/%s is not authorized by target policy",
					refNS, svc.Spec.ModelRef.Name),
			}, nil
		}
		return ports.ModelMountResult{
			Mount:  mount,
			Ready:  false,
			Reason: ports.ReasonModelSourceUnavailable,
			Message: fmt.Sprintf("ModelHub API %s/%s is not installed and spec.modelRef.pvcName is empty; "+
				"ModelArtifact %q cannot be resolved, so no model volume can be mounted",
				APIGroup, APIVersion, svc.Spec.ModelRef.Name),
		}, nil
	case apierrors.IsNotFound(err):
		if denied, authErr := r.checkCrossNS(ctx, svc.Namespace, "InferenceService", nil, refNS, svc.Spec.ModelRef.Name); authErr != nil {
			return ports.ModelMountResult{Mount: mount, Ready: false, Message: authErr.Error()}, authErr
		} else if denied {
			return ports.ModelMountResult{
				Mount:  mount,
				Ready:  false,
				Reason: ports.ReasonCrossNamespaceDenied,
				Message: fmt.Sprintf("Cross-namespace ModelRef %s/%s is not authorized by target policy",
					refNS, svc.Spec.ModelRef.Name),
			}, nil
		}
		if mount.PVCName != "" {
			return ports.ModelMountResult{
				Mount:   mount,
				Ready:   true,
				Message: "ModelHub CRD absent or artifact external; proceeding with direct configuration",
			}, nil
		}
		return ports.ModelMountResult{
			Mount:  mount,
			Ready:  false,
			Reason: ports.ReasonModelSourceUnavailable,
			Message: fmt.Sprintf("ModelArtifact %s/%s does not exist and spec.modelRef.pvcName is empty; "+
				"nothing can be mounted for modelRef.name %q",
				refNS, svc.Spec.ModelRef.Name, svc.Spec.ModelRef.Name),
		}, nil
	case err != nil:
		return ports.ModelMountResult{Mount: mount, Ready: false, Message: err.Error()}, err
	}

	if denied, authErr := r.checkCrossNS(ctx, svc.Namespace, "InferenceService", art, refNS, svc.Spec.ModelRef.Name); authErr != nil {
		return ports.ModelMountResult{Mount: mount, Ready: false, Message: authErr.Error()}, authErr
	} else if denied {
		return ports.ModelMountResult{
			Mount:  mount,
			Ready:  false,
			Reason: ports.ReasonCrossNamespaceDenied,
			Message: fmt.Sprintf("Cross-namespace ModelRef %s/%s is not authorized by target policy",
				refNS, svc.Spec.ModelRef.Name),
		}, nil
	}

	digest, _, _ := unstructured.NestedString(art.Object, "spec", "ociDigest")
	mount.ActiveDigest = digest

	caches := &unstructured.UnstructuredList{}
	caches.SetGroupVersionKind(schema.GroupVersionKind{
		Group: APIGroup, Version: APIVersion, Kind: KindModelCacheList,
	})
	if err := r.Reader.List(ctx, caches, client.InNamespace(refNS)); err == nil {
		for i := range caches.Items {
			c := &caches.Items[i]
			artRef, _, _ := unstructured.NestedString(c.Object, "spec", "artifactRef", "name")
			if artRef != svc.Spec.ModelRef.Name {
				continue
			}
			mount.BoundCache = c.GetName()
			phase, _, _ := unstructured.NestedString(c.Object, "status", "phase")
			claimName, _, _ := unstructured.NestedString(c.Object, "status", "mountSpec", "claimName")
			subPath, _, _ := unstructured.NestedString(c.Object, "status", "mountSpec", "subPath")
			if claimName == "" {
				claimName, _, _ = unstructured.NestedString(c.Object, "spec", "sharedFilesystem", "pvcName")
			}
			if phase == phaseReady && claimName != "" {
				mount.PVCName = claimName
				mount.SubPath = subPath
				return ports.ModelMountResult{
					Mount:   mount,
					Ready:   true,
					Message: "Bound ready ModelCache " + c.GetName(),
				}, nil
			}
			return ports.ModelMountResult{
				Mount:   mount,
				Ready:   false,
				Message: "Waiting for ModelCache " + c.GetName() + " to become Ready",
			}, nil
		}
	}
	return ports.ModelMountResult{Mount: mount, Ready: true, Message: "ModelArtifact resolved"}, nil
}

// LookupAdapterArtifact fetches the ModelArtifact named by binding.Spec.AdapterArtifactRef.
// Returns (nil, nil) when AdapterArtifactRef.Name is empty, ModelHub CRD is absent,
// or the artifact does not exist.
func LookupAdapterArtifact(
	ctx context.Context,
	reader client.Reader,
	binding *v1.LoRABinding,
) (*unstructured.Unstructured, error) {
	if strings.TrimSpace(binding.Spec.AdapterArtifactRef.Name) == "" {
		return nil, nil
	}
	artNS := defaultNS(binding.Spec.AdapterArtifactRef.Namespace, binding.Namespace)
	art := &unstructured.Unstructured{}
	art.SetGroupVersionKind(schema.GroupVersionKind{
		Group: APIGroup, Version: APIVersion, Kind: KindModelArtifact,
	})
	err := reader.Get(ctx, types.NamespacedName{Namespace: artNS, Name: binding.Spec.AdapterArtifactRef.Name}, art)
	if meta.IsNoMatchError(err) || apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return art, nil
}

// ValidateAdapter checks cross-namespace authorization, adapter rank, and base model
// digest compatibility when AdapterArtifactRef is set.
func (r *Resolver) ValidateAdapter(
	ctx context.Context,
	binding *v1.LoRABinding,
	baseSvc *v1.InferenceService,
) (string, error) {
	if err := inferpack.ValidateLoRABinding(binding); err != nil {
		return ports.ReasonIncompatibleAdapter, err
	}
	if strings.TrimSpace(binding.Spec.AdapterArtifactRef.Name) == "" {
		return "", nil
	}
	artNS := defaultNS(binding.Spec.AdapterArtifactRef.Namespace, binding.Namespace)
	art, err := LookupAdapterArtifact(ctx, r.Reader, binding)
	if err != nil {
		return ports.ReasonIncompatibleAdapter, err
	}
	if denied, authErr := r.checkCrossNS(ctx, binding.Namespace, "LoRABinding", art, artNS, binding.Spec.AdapterArtifactRef.Name); authErr != nil {
		return ports.ReasonCrossNamespaceDenied, authErr
	} else if denied {
		return ports.ReasonCrossNamespaceDenied, fmt.Errorf(
			"cross-namespace AdapterArtifactRef %s/%s is not authorized by target policy",
			artNS, binding.Spec.AdapterArtifactRef.Name)
	}
	if art == nil {
		return "", nil
	}
	if err := CheckAdapterRank(art, baseSvc); err != nil {
		return ports.ReasonIncompatibleAdapter, err
	}
	if err := CheckAdapterBaseDigest(art, baseSvc); err != nil {
		return ports.ReasonIncompatibleAdapter, err
	}
	return "", nil
}

// CheckAdapterRank rejects an adapter whose spec.loraSpec.rank exceeds base maxLoRARank.
func CheckAdapterRank(art *unstructured.Unstructured, baseSvc *v1.InferenceService) error {
	if baseSvc == nil || baseSvc.Spec.MultiLoRA == nil {
		return nil
	}
	if maxRank := baseSvc.Spec.MultiLoRA.MaxLoRARank; maxRank > 0 {
		rank, found, _ := unstructured.NestedInt64(art.Object, "spec", "loraSpec", "rank")
		if found && int32(rank) > maxRank {
			return fmt.Errorf("adapter lora rank %d exceeds base maxLoRARank %d", rank, maxRank)
		}
	}
	return nil
}

// CheckAdapterBaseDigest rejects an adapter whose baseModelRef.ociDigest differs
// from baseSvc.Status.ActiveModelDigest.
func CheckAdapterBaseDigest(art *unstructured.Unstructured, baseSvc *v1.InferenceService) error {
	if baseSvc == nil {
		return nil
	}
	adapterDigest, _, _ := unstructured.NestedString(art.Object, "spec", "baseModelRef", "ociDigest")
	running := baseSvc.Status.ActiveModelDigest
	if adapterDigest == "" || running == "" || adapterDigest == running {
		return nil
	}
	return fmt.Errorf("adapter base digest %s does not match base running digest %s", adapterDigest, running)
}

func (r *Resolver) checkCrossNS(
	ctx context.Context,
	srcNS, srcKind string,
	targetObj client.Object,
	targetNS, targetName string,
) (denied bool, err error) {
	if targetNS == srcNS || r.Authorize == nil {
		return false, nil
	}
	allowed, authErr := r.Authorize(ctx, r.Reader, srcNS, v1.GroupVersion.Group,
		srcKind, targetObj, APIGroup, KindModelArtifact, targetNS, targetName)
	if authErr != nil {
		return false, authErr
	}
	return !allowed, nil
}
