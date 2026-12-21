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

// Package workspace implements the optional Workspace (workspace.scclabs.dev/v1alpha1)
// cluster-scoped InstanceType flavor resolver.
package workspace

import (
	"context"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/infersvc/api/v1alpha2"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

const (
	// LabelWorkspaceName identifies the Workspace name on a Namespace or CR.
	LabelWorkspaceName = "workspace.scclabs.dev/name"
	// LabelInstanceType stamps the requested Workspace InstanceType onto Pods.
	LabelInstanceType = "workspace.scclabs.dev/instance-type"
)

// InstanceTypeGVK identifies the cluster-scoped workspace flavor read by
// spec.instanceTypeRef.
var InstanceTypeGVK = schema.GroupVersionKind{
	Group: "workspace.scclabs.dev", Version: "v1alpha1", Kind: "InstanceType",
}

// FlavorResolver reads cluster-scoped workspace.scclabs.dev/v1alpha1 InstanceTypes
// in read-only fashion without mutating user InferenceService specs.
type FlavorResolver struct {
	Reader client.Reader
}

// ResolveFlavor implements spi.FlavorResolver.
func (r *FlavorResolver) ResolveFlavor(ctx context.Context, ref v1.TypedObjectRef) (inferpack.InstanceTypeShape, string, error) {
	name := strings.TrimSpace(ref.Name)
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(InstanceTypeGVK)
	err := r.Reader.Get(ctx, types.NamespacedName{Name: name}, obj)
	if meta.IsNoMatchError(err) {
		return inferpack.InstanceTypeShape{}, "", fmt.Errorf(
			"InstanceType API (%s/%s) is not installed; install the workspace operator or clear spec.instanceTypeRef for %s",
			InstanceTypeGVK.Group, InstanceTypeGVK.Version, name)
	}
	if err != nil {
		return inferpack.InstanceTypeShape{}, "", fmt.Errorf("read InstanceType %s: %w", name, err)
	}
	shape, err := inferpack.ParseInstanceType(obj)
	if err != nil {
		return inferpack.InstanceTypeShape{}, "", err
	}
	return shape, obj.GetResourceVersion(), nil
}
