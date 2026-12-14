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

// Package builtin provides standalone, zero-external-CRD resolvers for PVC/StorageURI
// models, native LoRA sources, and disabled flavor adapters.
package builtin

import (
	"context"
	"fmt"
	"strings"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/ports"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// ModelSourceResolver resolves direct PVC and remote StorageURI model references
// without requiring any external ModelHub CRDs.
type ModelSourceResolver struct{}

// ResolveModel implements ports.ModelSourceResolver.
func (ModelSourceResolver) ResolveModel(_ context.Context, svc *v1.InferenceService) (ports.ModelMountResult, error) {
	mount := inferpack.ModelMountSpec{
		PVCName:   svc.Spec.ModelRef.PVCName,
		SubPath:   svc.Spec.ModelRef.SubPath,
		MountPath: svc.Spec.ModelRef.MountPath,
	}
	if mount.MountPath == "" {
		mount.MountPath = inferpack.DefaultModelMountPath
	}
	if svc.Spec.ModelRef.Name == "" {
		if svc.Spec.ModelRef.StorageURI != "" && mount.PVCName == "" {
			return ports.ModelMountResult{
				Mount:   mount,
				Ready:   true,
				Message: "Remote storageUri configured via model-fetcher init container",
			}, nil
		}
		return ports.ModelMountResult{
			Mount:   mount,
			Ready:   true,
			Message: "Direct PVC or container model path configured",
		}, nil
	}
	if mount.PVCName != "" {
		return ports.ModelMountResult{
			Mount:   mount,
			Ready:   true,
			Message: "ModelHub adapter disabled; proceeding with direct PVC configuration",
		}, nil
	}
	return ports.ModelMountResult{
		Mount:  mount,
		Ready:  false,
		Reason: ports.ReasonModelSourceUnavailable,
		Message: fmt.Sprintf("ModelHub adapter is disabled and spec.modelRef.pvcName is empty; cannot resolve modelRef.name %q",
			svc.Spec.ModelRef.Name),
	}, nil
}

// AdapterArtifactResolver validates native LoRAAdapterSource bindings without touching ModelHub.
type AdapterArtifactResolver struct{}

// ValidateAdapter implements ports.AdapterArtifactResolver.
func (AdapterArtifactResolver) ValidateAdapter(_ context.Context, binding *v1.LoRABinding, _ *v1.InferenceService) (string, error) {
	if err := inferpack.ValidateLoRABinding(binding); err != nil {
		return ports.ReasonIncompatibleAdapter, err
	}
	return "", nil
}

// DisabledFlavorResolver reports an explicit error whenever spec.instanceTypeRef is
// requested while the Workspace InstanceType adapter is disabled.
type DisabledFlavorResolver struct{}

// ResolveFlavor implements ports.FlavorResolver.
func (DisabledFlavorResolver) ResolveFlavor(_ context.Context, name string) (inferpack.InstanceTypeShape, string, error) {
	ref := strings.TrimSpace(name)
	return inferpack.InstanceTypeShape{}, "", fmt.Errorf(
		"workspace InstanceType adapter is disabled; clear spec.instanceTypeRef for %s or enable --enable-workspace-adapter", ref)
}
