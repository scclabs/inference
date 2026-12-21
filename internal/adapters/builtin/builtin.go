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
// models and disabled flavor adapters.
package builtin

import (
	"context"
	"fmt"
	"strings"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
	"github.com/scclabs/infersvc/pkg/spi"
)

// ModelSourceResolver resolves direct PVC and remote StorageURI model references
// without requiring any external ModelHub CRDs.
type ModelSourceResolver struct{}

// ResolveModel implements spi.ModelSourceResolver.
func (ModelSourceResolver) ResolveModel(_ context.Context, svc *v1.InferenceService) (spi.ModelMountResult, error) {
	mount := inferpack.ModelMountSpec{
		PVCName:            svc.Spec.ModelRef.PVCName,
		SubPath:            svc.Spec.ModelRef.SubPath,
		MountPath:          svc.Spec.ModelRef.MountPath,
		OCIImage:           strings.TrimSpace(svc.Spec.ModelRef.OCIImage),
		OCIImagePullPolicy: svc.Spec.ModelRef.OCIImagePullPolicy,
	}
	if mount.MountPath == "" {
		mount.MountPath = inferpack.DefaultModelMountPath
	}
	if mount.OCIImage != "" {
		return spi.ModelMountResult{
			Mount:   mount,
			Ready:   true,
			Message: "Native OCI ImageVolume configured",
		}, nil
	}
	extName := strings.TrimSpace(svc.Spec.ModelRef.Name)
	if extName == "" && svc.Spec.ModelRef.ExternalRef != nil {
		extName = strings.TrimSpace(svc.Spec.ModelRef.ExternalRef.Name)
	}
	if extName == "" {
		if svc.Spec.ModelRef.StorageURI != "" && mount.PVCName == "" {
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
		Message: fmt.Sprintf("ModelHub adapter is disabled and spec.modelRef.pvcName is empty; cannot resolve external model %q",
			extName),
	}, nil
}

// DisabledFlavorResolver reports an explicit error whenever spec.instanceTypeRef is
// requested while the Workspace InstanceType adapter is disabled.
type DisabledFlavorResolver struct{}

// ResolveFlavor implements spi.FlavorResolver.
func (DisabledFlavorResolver) ResolveFlavor(_ context.Context, ref v1.TypedObjectRef) (inferpack.InstanceTypeShape, string, error) {
	name := strings.TrimSpace(ref.Name)
	return inferpack.InstanceTypeShape{}, "", fmt.Errorf(
		"workspace InstanceType adapter is disabled; clear spec.instanceTypeRef for %s or enable --enable-workspace-adapter", name)
}
