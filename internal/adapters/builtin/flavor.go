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

package builtin

import (
	"context"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/infersvc/api/v1alpha2"
	"github.com/scclabs/infersvc/pkg/inferpack"
	"github.com/scclabs/infersvc/pkg/spi"
)

// FlavorResolver reads built-in cluster-scoped ClusterInferenceFlavor resources in
// read-only fashion, optionally delegating external apiGroup/kind references to Fallback.
type FlavorResolver struct {
	Reader   client.Reader
	Fallback spi.FlavorResolver
}

// IsBuiltinClusterFlavor reports whether ref targets the built-in ClusterInferenceFlavor CRD.
func IsBuiltinClusterFlavor(ref v1.TypedObjectRef) bool {
	group := strings.TrimSpace(ref.APIGroup)
	kind := strings.TrimSpace(ref.Kind)
	groupOK := group == "" || group == v1.GroupVersion.Group
	kindOK := kind == "" || kind == "ClusterInferenceFlavor"
	return groupOK && kindOK
}

// ResolveFlavor implements spi.FlavorResolver.
func (r *FlavorResolver) ResolveFlavor(ctx context.Context, ref v1.TypedObjectRef) (inferpack.InstanceTypeShape, string, error) {
	if !IsBuiltinClusterFlavor(ref) {
		if r.Fallback != nil {
			return r.Fallback.ResolveFlavor(ctx, ref)
		}
		return inferpack.InstanceTypeShape{}, "", fmt.Errorf(
			"no flavor adapter configured for %s/%s %q", ref.APIGroup, ref.Kind, ref.Name)
	}
	if r.Reader == nil {
		return inferpack.InstanceTypeShape{}, "", fmt.Errorf("ClusterInferenceFlavor reader is not configured")
	}
	name := strings.TrimSpace(ref.Name)
	var flavor v1.ClusterInferenceFlavor
	if err := r.Reader.Get(ctx, types.NamespacedName{Name: name}, &flavor); err != nil {
		return inferpack.InstanceTypeShape{}, "", fmt.Errorf("read ClusterInferenceFlavor %s: %w", name, err)
	}
	shape, err := inferpack.ShapeFromClusterInferenceFlavor(&flavor)
	if err != nil {
		return inferpack.InstanceTypeShape{}, "", err
	}
	return shape, flavor.ResourceVersion, nil
}
