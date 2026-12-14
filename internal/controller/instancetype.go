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
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

// resolveInstanceType seeds the worker shape and scheduling constraints from
// spec.instanceTypeRef. The spec is mutated in memory only: the stored object
// keeps the user's bytes, and status records the applied flavor.
func (r *InferenceServiceReconciler) resolveInstanceType(ctx context.Context, svc *v1.InferenceService) error {
	ref := strings.TrimSpace(svc.Spec.InstanceTypeRef)
	if ref == "" {
		svc.Status.InstanceType = ""
		meta.RemoveStatusCondition(&svc.Status.Conditions, conditionInstanceTypeReady)
		return nil
	}
	if r.DisableWorkspaceAdapter {
		return fmt.Errorf("workspace InstanceType adapter is disabled; clear spec.instanceTypeRef for %s or enable --enable-workspace-adapter", ref)
	}
	obj := &unstructured.Unstructured{}
	obj.SetGroupVersionKind(inferpack.InstanceTypeGVK)
	err := r.reader().Get(ctx, types.NamespacedName{Name: ref}, obj)
	if meta.IsNoMatchError(err) {
		return fmt.Errorf("InstanceType API (workspace.scclabs.dev/v1alpha1) is not installed; "+
			"install the workspace operator or clear spec.instanceTypeRef for %s", ref)
	}
	if err != nil {
		return fmt.Errorf("read InstanceType %s: %w", ref, err)
	}
	shape, err := inferpack.ParseInstanceType(obj)
	if err != nil {
		return err
	}
	inferpack.ApplyInstanceTypeShape(svc, shape)
	svc.Status.InstanceType = ref
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: conditionInstanceTypeReady, Status: metav1.ConditionTrue,
		Reason: "InstanceTypeResolved", Message: "InstanceType " + ref + " applied",
		ObservedGeneration: svc.Generation,
	})
	return nil
}

// conditionInstanceTypeReady reports whether spec.instanceTypeRef resolved.
const (
	conditionInstanceTypeReady = "InstanceTypeReady"
	instanceTypeIndex          = "spec.instanceTypeRef"
)

func indexInferenceServiceInstanceType(obj client.Object) []string {
	svc, ok := obj.(*v1.InferenceService)
	if !ok {
		return nil
	}
	ref := strings.TrimSpace(svc.Spec.InstanceTypeRef)
	if ref == "" {
		return nil
	}
	return []string{ref}
}

// markInstanceTypeFailed records an unresolvable reference so clients see the
// configuration error instead of a workload rendered from zero values.
func (r *InferenceServiceReconciler) markInstanceTypeFailed(svc *v1.InferenceService, err error) {
	svc.Status.Phase = v1.ServicePhaseDegraded
	svc.Status.Message = err.Error()
	svc.Status.ObservedGeneration = svc.Generation
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: conditionInstanceTypeReady, Status: metav1.ConditionFalse,
		Reason: "InstanceTypeUnavailable", Message: err.Error(), ObservedGeneration: svc.Generation,
	})
}

// servicesForInstanceType maps a flavor change to the InferenceServices that
// reference it using the spec.instanceTypeRef field index in O(k).
func (r *InferenceServiceReconciler) servicesForInstanceType(ctx context.Context, obj client.Object) []reconcile.Request {
	list := &v1.InferenceServiceList{}
	if err := r.List(ctx, list, client.MatchingFields{instanceTypeIndex: obj.GetName()}); err != nil {
		return nil
	}
	out := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		svc := &list.Items[i]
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
