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

// Package builtin provides standalone, zero-external-CRD resolvers for OCI/PVC/StorageURI
// models and ClusterInferenceFlavor resources.
package builtin

import (
	"context"
	"fmt"
	"strings"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
	"github.com/scclabs/inference/pkg/spi"
)

// ModelSourceResolver resolves native OCI ImageVolume, direct PVC, and remote StorageURI
// model sources without requiring any external registry CRDs.
type ModelSourceResolver struct{}

// ResolveModel implements spi.ModelSourceResolver.
func (ModelSourceResolver) ResolveModel(_ context.Context, svc *v1.InferenceDeployment) (spi.ModelMountResult, error) {
	src := &svc.Spec.ModelSource
	mount := compiler.ModelMountSpec{
		SubPath:            src.SubPath,
		MountPath:          src.MountPath,
		OCIImage:           strings.TrimSpace(src.OCIImage),
		OCIImagePullPolicy: src.OCIImagePullPolicy,
	}
	if src.PVC != nil {
		mount.PVCName = src.PVC.ClaimName
		if src.PVC.SubPath != "" {
			mount.SubPath = src.PVC.SubPath
		}
	}
	if mount.MountPath == "" {
		mount.MountPath = compiler.DefaultModelMountPath
	}
	if mount.OCIImage != "" {
		return spi.ModelMountResult{
			Mount:   mount,
			Ready:   true,
			Message: "Native OCI ImageVolume configured",
		}, nil
	}
	extName := ""
	if src.ExternalRef != nil {
		extName = strings.TrimSpace(src.ExternalRef.Name)
	}
	if extName == "" {
		if src.StorageURI != "" && mount.PVCName == "" {
			return spi.ModelMountResult{
				Mount:   mount,
				Ready:   true,
				Message: "Remote storageUri configured via model-fetcher init container",
			}, nil
		}
		return spi.ModelMountResult{
			Mount:   mount,
			Ready:   true,
			Message: "Direct PVC or container model path configured",
		}, nil
	}
	if mount.PVCName != "" {
		return spi.ModelMountResult{
			Mount:   mount,
			Ready:   true,
			Message: "External model adapter disabled; proceeding with direct PVC configuration",
		}, nil
	}
	return spi.ModelMountResult{
		Mount:  mount,
		Ready:  false,
		Reason: spi.ReasonModelSourceUnavailable,
		Message: fmt.Sprintf(
			"External model adapter is disabled and spec.modelSource.pvc is empty; cannot resolve external model %q",
			extName),
	}, nil
}

// DisabledFlavorResolver reports an explicit error whenever an external flavorRef is
// requested while the corresponding external flavor adapter is disabled.
type DisabledFlavorResolver struct{}

// ResolveFlavor implements spi.FlavorResolver.
func (DisabledFlavorResolver) ResolveFlavor(
	_ context.Context,
	ref v1.TypedObjectRef,
) (compiler.InstanceTypeShape, string, error) {
	name := strings.TrimSpace(ref.Name)
	return compiler.InstanceTypeShape{}, "", fmt.Errorf(
		"external flavor adapter is disabled for %s/%s %q; use ClusterInferenceFlavor or enable the adapter",
		ref.APIGroup, ref.Kind, name)
}
