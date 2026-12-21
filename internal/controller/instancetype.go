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
	"github.com/scclabs/inference/internal/adapters/workspace"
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

// resolveFlavor seeds the worker shape and scheduling constraints from spec.flavorRef
// and optional role-level prefillPool.flavorRef / decodePool.flavorRef.
// The spec is mutated in memory only: the stored object keeps the user's bytes, and
// status.flavor records the applied flavor summary. Returns a composite resourceVersion
// string and per-role InstanceTypeShapes for role-specific placement.
func (r *InferenceDeploymentReconciler) resolveFlavor(
	ctx context.Context,
	svc *v1.InferenceDeployment,
) (string, map[string]compiler.InstanceTypeShape, error) {
	resolver := r.effectiveFlavorResolver()
	var rvParts []string
	var statusParts []string
	var roleShapes map[string]compiler.InstanceTypeShape

	topName := ""
	if svc.Spec.FlavorRef != nil && strings.TrimSpace(svc.Spec.FlavorRef.Name) != "" {
		ref := *svc.Spec.FlavorRef
		ref.Name = strings.TrimSpace(ref.Name)
		shape, rv, err := resolver.ResolveFlavor(ctx, ref)
		if err != nil {
			return "", nil, err
		}
		compiler.ApplyInstanceTypeShape(svc, shape)
		topName = ref.Name
		rvParts = append(rvParts, "top:"+ref.Name+"@"+rv)
	}

	resolveRole := func(role string, pool *v1.InferDisaggRoleSpec) (string, error) {
		if pool == nil || pool.FlavorRef == nil || strings.TrimSpace(pool.FlavorRef.Name) == "" {
			return "", nil
		}
		ref := *pool.FlavorRef
		ref.Name = strings.TrimSpace(ref.Name)
		shape, rv, err := resolver.ResolveFlavor(ctx, ref)
		if err != nil {
			return "", err
		}
		compiler.ApplyShapeToWorkerResources(&pool.ResourcesPerWorker, shape)
		if roleShapes == nil {
			roleShapes = map[string]compiler.InstanceTypeShape{}
		}
		roleShapes[role] = shape
		rvParts = append(rvParts, role+":"+ref.Name+"@"+rv)
		return ref.Name, nil
	}

	prefillFlavor, err := resolveRole("prefill", svc.Spec.Topology.PrefillPool)
	if err != nil {
		return "", nil, err
	}
	decodeFlavor, err := resolveRole("decode", svc.Spec.Topology.DecodePool)
	if err != nil {
		return "", nil, err
	}

	if topName == "" && prefillFlavor == "" && decodeFlavor == "" {
		svc.Status.Flavor = ""
		meta.RemoveStatusCondition(&svc.Status.Conditions, conditionFlavorReady)
		return "", nil, nil
	}

	if prefillFlavor == "" && decodeFlavor == "" {
		svc.Status.Flavor = topName
	} else {
		effPrefill := prefillFlavor
		if effPrefill == "" {
			effPrefill = topName
		}
		effDecode := decodeFlavor
		if effDecode == "" {
			effDecode = topName
		}
		if effPrefill != "" {
			statusParts = append(statusParts, "prefill="+effPrefill)
		}
		if effDecode != "" {
			statusParts = append(statusParts, "decode="+effDecode)
		}
		svc.Status.Flavor = strings.Join(statusParts, ",")
	}

	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type:               conditionFlavorReady,
		Status:             metav1.ConditionTrue,
		Reason:             "FlavorResolved",
		Message:            fmt.Sprintf("Flavor %s applied", svc.Status.Flavor),
		ObservedGeneration: svc.Generation,
	})
	return strings.Join(rvParts, ";"), roleShapes, nil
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
	if svc.Spec.Topology.PrefillPool != nil {
		add(svc.Spec.Topology.PrefillPool.FlavorRef)
	}
	if svc.Spec.Topology.DecodePool != nil {
		add(svc.Spec.Topology.DecodePool.FlavorRef)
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
		Reason: "FlavorUnavailable", Message: err.Error(), ObservedGeneration: svc.Generation,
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

// reader prefers the direct API reader when one is injected, matching the
// model-resolution path.
func (r *InferenceDeploymentReconciler) reader() client.Reader {
	return directReader(r.APIReader, r.Client)
}
