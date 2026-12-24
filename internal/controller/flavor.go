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

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/adapters/builtin"
	"github.com/scclabs/inference/pkg/compiler"
	"github.com/scclabs/inference/pkg/spi"
)

const (
	conditionFlavorReady = "FlavorReady"
	flavorRefIndex       = "spec.flavorRef.name"
)

func (r *InferenceDeploymentReconciler) effectiveFlavorResolver() spi.FlavorResolver {
	if r.FlavorResolver != nil {
		return r.FlavorResolver
	}
	return &builtin.FlavorResolver{
		Reader:   r.Client,
		Fallback: builtin.DisabledFlavorResolver{},
	}
}

type resolvedFlavorsResult struct {
	flavors             map[string]compiler.FlavorSpec
	compositeRV         string
	extraFlavorLabelKey string
}

// resolveFlavors reads spec.flavorRef and optional role-level spec.roles[].flavorRef
// strictly in read-only mode WITHOUT mutating svc.Spec.
func (r *InferenceDeploymentReconciler) resolveFlavors(
	ctx context.Context,
	svc *v1.InferenceDeployment,
) (resolvedFlavorsResult, error) {
	resolver := r.effectiveFlavorResolver()
	labelProvider, hasLabelProvider := resolver.(spi.FlavorLabelProvider)

	var res resolvedFlavorsResult
	var rvParts []string
	resolvedByName := map[string]string{}

	resolveRef := func(tag string, ref *v1.TypedObjectRef) (string, error) {
		if ref == nil || strings.TrimSpace(ref.Name) == "" {
			return "", nil
		}
		cleanRef := *ref
		cleanRef.Name = strings.TrimSpace(cleanRef.Name)
		if rv, cached := resolvedByName[cleanRef.Name]; cached {
			rvParts = append(rvParts, tag+":"+cleanRef.Name+"@"+rv)
			return cleanRef.Name, nil
		}
		if res.flavors == nil {
			res.flavors = make(map[string]compiler.FlavorSpec, 2)
		}
		spec, rv, err := resolver.ResolveFlavor(ctx, cleanRef)
		if err != nil {
			return "", err
		}
		res.flavors[cleanRef.Name] = spec
		resolvedByName[cleanRef.Name] = rv
		rvParts = append(rvParts, tag+":"+cleanRef.Name+"@"+rv)
		if hasLabelProvider && res.extraFlavorLabelKey == "" {
			res.extraFlavorLabelKey = strings.TrimSpace(labelProvider.ExtraFlavorLabelKey(cleanRef))
		}
		return cleanRef.Name, nil
	}

	topName, err := resolveRef("top", svc.Spec.FlavorRef)
	if err != nil {
		return resolvedFlavorsResult{}, err
	}

	hasRoleFlavor := false
	roleFlavors := make([]string, 0, len(svc.Spec.Roles))
	for i := range svc.Spec.Roles {
		role := &svc.Spec.Roles[i]
		name, rErr := resolveRef("role:"+role.Name, role.FlavorRef)
		if rErr != nil {
			return resolvedFlavorsResult{}, rErr
		}
		if name != "" {
			hasRoleFlavor = true
		}
		eff := name
		if eff == "" && role.EffectiveKind() != v1.RoleKindRouter {
			eff = topName
		}
		if eff != "" {
			roleFlavors = append(roleFlavors, role.Name+"="+eff)
		}
	}

	if topName == "" && !hasRoleFlavor {
		svc.Status.Flavor = ""
		meta.RemoveStatusCondition(&svc.Status.Conditions, conditionFlavorReady)
		return resolvedFlavorsResult{}, nil
	}

	if !hasRoleFlavor {
		svc.Status.Flavor = topName
	} else {
		svc.Status.Flavor = strings.Join(roleFlavors, ",")
	}

	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type:               conditionFlavorReady,
		Status:             metav1.ConditionTrue,
		Reason:             "FlavorResolved",
		Message:            fmt.Sprintf("Flavor %s applied", svc.Status.Flavor),
		ObservedGeneration: svc.Generation,
	})
	res.compositeRV = strings.Join(rvParts, ";")
	return res, nil
}

func indexInferenceDeploymentFlavor(obj client.Object) []string {
	svc, ok := obj.(*v1.InferenceDeployment)
	if !ok {
		return nil
	}
	var out []string
	add := func(ref *v1.TypedObjectRef) {
		if ref == nil {
			return
		}
		if n := strings.TrimSpace(ref.Name); n != "" && !slices.Contains(out, n) {
			out = append(out, n)
		}
	}
	add(svc.Spec.FlavorRef)
	for i := range svc.Spec.Roles {
		add(svc.Spec.Roles[i].FlavorRef)
	}
	return out
}

// markFlavorFailed records an unresolvable flavor reference so clients see the
// configuration error instead of a workload rendered from zero values.
func (r *InferenceDeploymentReconciler) markFlavorFailed(svc *v1.InferenceDeployment, err error) {
	svc.Status.Phase = v1.DeploymentPhaseDegraded
	svc.Status.Message = err.Error()
	svc.Status.ObservedGeneration = svc.Generation
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: conditionFlavorReady, Status: metav1.ConditionFalse,
		Reason: spi.ReasonFlavorUnavailable, Message: err.Error(), ObservedGeneration: svc.Generation,
	})
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionFalse,
		Reason: spi.ReasonFlavorUnavailable, Message: err.Error(), ObservedGeneration: svc.Generation,
	})
}

// servicesForFlavor maps a flavor change to the InferenceDeployments that reference it
// using the spec.flavorRef.name field index in O(k), filtered by shard.
func (r *InferenceDeploymentReconciler) servicesForFlavor(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &v1.InferenceDeploymentList{}
	if err := r.List(ctx, list, client.MatchingFields{flavorRefIndex: obj.GetName()}); err != nil {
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

// reader prefers the direct API reader when one is injected for uncached fallback paths.
func (r *InferenceDeploymentReconciler) reader() client.Reader {
	return directReader(r.APIReader, r.Client)
}
