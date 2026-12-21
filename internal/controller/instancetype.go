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
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/adapters/builtin"
	"github.com/scclabs/infersvc/internal/adapters/workspace"
	"github.com/scclabs/infersvc/pkg/inferpack"
	"github.com/scclabs/infersvc/pkg/spi"
)

func (r *InferenceServiceReconciler) effectiveFlavorResolver() spi.FlavorResolver {
	if r.FlavorResolver != nil {
		return r.FlavorResolver
	}
	var fallback spi.FlavorResolver
	if r.DisableWorkspaceAdapter {
		fallback = builtin.DisabledFlavorResolver{}
	} else {
		fallback = &workspace.FlavorResolver{Reader: r.reader()}
	}
	return &builtin.FlavorResolver{
		Reader:   r.reader(),
		Fallback: fallback,
	}
}

// resolveInstanceType seeds the worker shape and scheduling constraints from
// spec.flavorRef (preferred) or legacy spec.instanceTypeRef. The spec is mutated
// in memory only: the stored object keeps the user's bytes, and status records the
// applied flavor. Returns (flavorRV, usedFlavorRef, err) so desired-state fingerprints
// invalidate on flavor changes and failure conditions report the matching reason.
func (r *InferenceServiceReconciler) resolveInstanceType(ctx context.Context, svc *v1.InferenceService) (string, bool, error) {
	hasFlavor := svc.Spec.FlavorRef != nil && strings.TrimSpace(svc.Spec.FlavorRef.Name) != ""
	legacyRef := strings.TrimSpace(svc.Spec.InstanceTypeRef)
	if hasFlavor && legacyRef != "" {
		return "", true, fmt.Errorf("spec.flavorRef and spec.instanceTypeRef are mutually exclusive")
	}
	if hasFlavor {
		ref := *svc.Spec.FlavorRef
		ref.Name = strings.TrimSpace(ref.Name)
		shape, rv, err := r.effectiveFlavorResolver().ResolveFlavor(ctx, ref)
		if err != nil {
			return "", true, err
		}
		inferpack.ApplyInstanceTypeShape(svc, shape)
		svc.Status.Flavor = ref.Name
		svc.Status.InstanceType = ""
		meta.RemoveStatusCondition(&svc.Status.Conditions, conditionInstanceTypeReady)
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: conditionFlavorReady, Status: metav1.ConditionTrue,
			Reason: "FlavorResolved", Message: "Flavor " + ref.Name + " applied",
			ObservedGeneration: svc.Generation,
		})
		return rv, true, nil
	}
	if legacyRef == "" {
		svc.Status.Flavor = ""
		svc.Status.InstanceType = ""
		meta.RemoveStatusCondition(&svc.Status.Conditions, conditionFlavorReady)
		meta.RemoveStatusCondition(&svc.Status.Conditions, conditionInstanceTypeReady)
		return "", false, nil
	}
	shape, rv, err := r.effectiveFlavorResolver().ResolveFlavor(ctx, v1.TypedObjectRef{
		APIGroup: workspace.InstanceTypeGVK.Group,
		Kind:     workspace.InstanceTypeGVK.Kind,
		Name:     legacyRef,
	})
	if err != nil {
		return "", false, err
	}
	inferpack.ApplyInstanceTypeShape(svc, shape)
	svc.Status.InstanceType = legacyRef
	svc.Status.Flavor = ""
	meta.RemoveStatusCondition(&svc.Status.Conditions, conditionFlavorReady)
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: conditionInstanceTypeReady, Status: metav1.ConditionTrue,
		Reason: "InstanceTypeResolved", Message: "InstanceType " + legacyRef + " applied",
		ObservedGeneration: svc.Generation,
	})
	return rv, false, nil
}

// conditionFlavorReady / conditionInstanceTypeReady report whether the requested flavor resolved.
const (
	conditionFlavorReady       = "FlavorReady"
	conditionInstanceTypeReady = "InstanceTypeReady"
	instanceTypeIndex          = "spec.instanceTypeRef"
)

func indexInferenceServiceInstanceType(obj client.Object) []string {
	svc, ok := obj.(*v1.InferenceService)
	if !ok {
		return nil
	}
	var keys []string
	if ref := strings.TrimSpace(svc.Spec.InstanceTypeRef); ref != "" {
		keys = append(keys, ref)
	}
	if svc.Spec.FlavorRef != nil {
		if ref := strings.TrimSpace(svc.Spec.FlavorRef.Name); ref != "" && !slices.Contains(keys, ref) {
			keys = append(keys, ref)
		}
	}
	return keys
}

// markInstanceTypeFailed records an unresolvable reference so clients see the
// configuration error instead of a workload rendered from zero values.
func (r *InferenceServiceReconciler) markInstanceTypeFailed(svc *v1.InferenceService, usedFlavorRef bool, err error) {
	svc.Status.Phase = v1.ServicePhaseDegraded
	svc.Status.Message = err.Error()
	svc.Status.ObservedGeneration = svc.Generation
	condType := conditionInstanceTypeReady
	reason := "InstanceTypeUnavailable"
	if usedFlavorRef {
		condType = conditionFlavorReady
		reason = "FlavorUnavailable"
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: condType, Status: metav1.ConditionFalse,
		Reason: reason, Message: err.Error(), ObservedGeneration: svc.Generation,
	})
}

// servicesForInstanceType maps a flavor change to the InferenceServices that
// reference it using the field index in O(k), filtered by shard.
func (r *InferenceServiceReconciler) servicesForInstanceType(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &v1.InferenceServiceList{}
	if err := r.List(ctx, list, client.MatchingFields{instanceTypeIndex: obj.GetName()}); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		svc := &list.Items[i]
		if !OwnsShard(svc.Namespace, svc.Name, r.ShardID, r.TotalShards) {
			continue
		}
		if r.Fingerprints != nil {
			r.Fingerprints.Invalidate(svc.UID)
		}
		out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: svc.Namespace, Name: svc.Name,
		}})
	}
	return out
}

// reader prefers the direct API reader when one is injected, matching the
// model-resolution path.
func (r *InferenceServiceReconciler) reader() client.Reader {
	return directReader(r.APIReader, r.Client)
}
