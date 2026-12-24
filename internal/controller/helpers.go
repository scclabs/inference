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
	"maps"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

const (
	fieldOwner = "inference"
	condReady  = "Ready"
)

func directReader(apiReader client.Reader, c client.Client) client.Reader {
	if apiReader != nil {
		return apiReader
	}
	return c
}

func recordEvent(rec events.EventRecorder, obj runtime.Object, eventType, reason, action, message string) {
	if rec == nil || obj == nil {
		return
	}
	rec.Eventf(obj, nil, eventType, reason, action, "%s", message)
}

func recordRelatedEvent(rec events.EventRecorder, obj, related runtime.Object, eventType, reason, action, message string) {
	if rec == nil || obj == nil {
		return
	}
	rec.Eventf(obj, related, eventType, reason, action, "%s", message)
}

func controllerOptions(maxConcurrent int) ctrlcontroller.Options {
	if maxConcurrent <= 0 {
		return ctrlcontroller.Options{}
	}
	return ctrlcontroller.Options{MaxConcurrentReconciles: maxConcurrent}
}

func serverSideApply(ctx context.Context, c client.Client, obj client.Object) error {
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return err
	}
	u := &unstructured.Unstructured{Object: m}
	if obj.GetObjectKind().GroupVersionKind().Empty() {
		gvk, gvkErr := c.GroupVersionKindFor(obj)
		if gvkErr == nil {
			u.SetGroupVersionKind(gvk)
		}
	}
	unstructured.RemoveNestedField(u.Object, "metadata", "creationTimestamp")
	unstructured.RemoveNestedField(u.Object, "status")
	if err := c.Apply(ctx, client.ApplyConfigurationFromUnstructured(u),
		client.FieldOwner(fieldOwner), client.ForceOwnership); err != nil {
		return fmt.Errorf("apply %s %s: %w", u.GetKind(), u.GetName(), err)
	}
	return nil
}

// applyOwnedTyped applies a typed owned resource via Server-Side Apply.
// When forceReapply is false and the cached object's AnnotationSpecHash matches,
// it skips the APIServer write in steady state. When forceReapply is true (e.g. after
// external child drift was detected), it always executes SSA so external spec edits
// are reliably healed even if AnnotationSpecHash was untouched.
func applyOwnedTyped(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	owner, obj client.Object,
	forceReapply bool,
) error {
	if err := controllerutil.SetControllerReference(owner, obj, scheme); err != nil {
		return err
	}
	if !forceReapply {
		if desiredHash := obj.GetAnnotations()[v1.AnnotationSpecHash]; desiredHash != "" {
			if existing, ok := newEmptyTypedObject(obj); ok {
				if err := c.Get(ctx, client.ObjectKeyFromObject(obj), existing); err == nil {
					if metav1.IsControlledBy(existing, owner) &&
						existing.GetAnnotations()[v1.AnnotationSpecHash] == desiredHash {
						return nil
					}
				}
			}
		}
	}
	return serverSideApply(ctx, c, obj)
}

// applyOwnedLWS applies a typed compiler.LeaderWorkerSet directly using RawPatch SSA
// without constructing intermediate unstructured map[string]any trees.
func applyOwnedLWS(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	owner client.Object,
	lws *compiler.LeaderWorkerSet,
	forceReapply bool,
) (bool, error) {
	if err := controllerutil.SetControllerReference(owner, lws, scheme); err != nil {
		return false, err
	}
	if !forceReapply {
		if desiredHash := lws.GetAnnotations()[v1.AnnotationSpecHash]; desiredHash != "" {
			existing := &unstructured.Unstructured{}
			existing.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
			if err := c.Get(ctx, types.NamespacedName{Namespace: lws.Namespace, Name: lws.Name}, existing); err == nil {
				if metav1.IsControlledBy(existing, owner) &&
					existing.GetAnnotations()[v1.AnnotationSpecHash] == desiredHash {
					return true, nil
				}
			}
		}
	}
	raw, err := lws.MarshalApplyJSON()
	if err != nil {
		return false, fmt.Errorf("marshal LeaderWorkerSet %s: %w", lws.Name, err)
	}
	target := &unstructured.Unstructured{}
	target.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
	target.SetNamespace(lws.Namespace)
	target.SetName(lws.Name)
	if err := c.Patch(ctx, target, client.RawPatch(types.ApplyPatchType, raw),
		client.FieldOwner(fieldOwner), client.ForceOwnership); err != nil {
		if isCRDNotInstalled(err) {
			return false, nil
		}
		return false, fmt.Errorf("apply LeaderWorkerSet %s: %w", lws.Name, err)
	}
	return true, nil
}

func newEmptyTypedObject(obj client.Object) (client.Object, bool) {
	switch obj.(type) {
	case *appsv1.Deployment:
		return &appsv1.Deployment{}, true
	case *corev1.Service:
		return &corev1.Service{}, true
	case *corev1.ServiceAccount:
		return &corev1.ServiceAccount{}, true
	case *policyv1.PodDisruptionBudget:
		return &policyv1.PodDisruptionBudget{}, true
	case *networkingv1.NetworkPolicy:
		return &networkingv1.NetworkPolicy{}, true
	case *rbacv1.Role:
		return &rbacv1.Role{}, true
	case *rbacv1.RoleBinding:
		return &rbacv1.RoleBinding{}, true
	default:
		return nil, false
	}
}

// markDriftOnChildEvent wraps a predicate so any accepted event on an owned child
// resource marks external drift in FingerprintCache, guaranteeing that mutated or
// deleted children bypass AnnotationSpecHash shortcuts and self-heal on next reconcile.
func markDriftOnChildEvent(base predicate.Predicate, fp *FingerprintCache) predicate.Predicate {
	mark := func(obj client.Object) {
		if fp == nil || obj == nil {
			return
		}
		if ref := metav1.GetControllerOf(obj); ref != nil {
			fp.MarkDrift(ref.UID)
		}
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			if !base.Create(e) {
				return false
			}
			mark(e.Object)
			return true
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			if !base.Delete(e) {
				return false
			}
			mark(e.Object)
			return true
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !base.Update(e) {
				return false
			}
			mark(e.ObjectNew)
			return true
		},
		GenericFunc: func(e event.GenericEvent) bool {
			return base.Generic(e)
		},
	}
}

func serverSideApplyOwned(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	owner client.Object,
	u *unstructured.Unstructured,
) (bool, error) {
	err := applyOwned(ctx, c, scheme, owner, u)
	if isCRDNotInstalled(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// applyOwned server-side applies u with owner as its controller and returns the
// raw apply error, so callers decide which failures mean "kind not served".
func applyOwned(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	owner client.Object,
	u *unstructured.Unstructured,
) error {
	if err := controllerutil.SetControllerReference(owner, u, scheme); err != nil {
		return err
	}
	unstructured.RemoveNestedField(u.Object, "metadata", "creationTimestamp")
	unstructured.RemoveNestedField(u.Object, "status")
	if err := c.Apply(ctx, client.ApplyConfigurationFromUnstructured(u),
		client.FieldOwner(fieldOwner), client.ForceOwnership); err != nil {
		return fmt.Errorf("apply %s %s: %w", u.GetKind(), u.GetName(), err)
	}
	return nil
}

func inferencePoolApplyResult(applyErr error) (bool, error) {
	if applyErr == nil {
		return true, nil
	}
	if isCRDNotInstalled(applyErr) {
		return false, nil
	}
	return false, applyErr
}

// isCRDNotInstalled checks strictly for RESTMapper NoMatch / unregistered kind errors
// without swallowing genuine 404 NotFound errors (e.g., deleted namespaces).
func isCRDNotInstalled(err error) bool {
	return meta.IsNoMatchError(err) || runtime.IsNotRegisteredError(err)
}

func isFieldSelectorUnsupported(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return (apierrors.IsBadRequest(err) && strings.Contains(msg, "field label not supported")) ||
		strings.Contains(msg, "no index with name")
}

func ensureFieldIndex(mgr ctrl.Manager, obj client.Object, field string, extract client.IndexerFunc) error {
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), obj, field, extract); err != nil {
		if !strings.Contains(err.Error(), "already exists") {
			return err
		}
	}
	return nil
}

func markOwnerDrift(obj client.Object, fp *FingerprintCache) {
	if fp == nil || obj == nil {
		return
	}
	if ref := metav1.GetControllerOf(obj); ref != nil {
		fp.MarkDrift(ref.UID)
	}
}

func childSpecOrMetaDrifted(oldObj, newObj client.Object) bool {
	return newObj.GetGeneration() != oldObj.GetGeneration() ||
		!maps.Equal(oldObj.GetLabels(), newObj.GetLabels()) ||
		!maps.Equal(oldObj.GetAnnotations(), newObj.GetAnnotations()) ||
		!equality.Semantic.DeepEqual(oldObj.GetOwnerReferences(), newObj.GetOwnerReferences())
}

func specOrMetaChangedPredicate() predicate.Predicate {
	return predicate.Or(
		predicate.GenerationChangedPredicate{},
		predicate.LabelChangedPredicate{},
		predicate.AnnotationChangedPredicate{},
	)
}

func serviceChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if childSpecOrMetaDrifted(e.ObjectOld, e.ObjectNew) {
				return true
			}
			oldSvc, ok1 := e.ObjectOld.(*corev1.Service)
			newSvc, ok2 := e.ObjectNew.(*corev1.Service)
			if !ok1 || !ok2 {
				return true
			}
			return !equality.Semantic.DeepEqual(oldSvc.Spec, newSvc.Spec)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// deploymentChangedPredicate wakes the owning InferenceDeployment on both spec/meta drift
// (marking drift in FingerprintCache so external edits self-heal via SSA) and status
// readiness transitions (WITHOUT marking drift, eliminating unnecessary SSA write storms).
func deploymentChangedPredicate(fp *FingerprintCache) predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			markOwnerDrift(e.Object, fp)
			return true
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			markOwnerDrift(e.Object, fp)
			return true
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if childSpecOrMetaDrifted(e.ObjectOld, e.ObjectNew) {
				markOwnerDrift(e.ObjectNew, fp)
				return true
			}
			oldDep, ok1 := e.ObjectOld.(*appsv1.Deployment)
			newDep, ok2 := e.ObjectNew.(*appsv1.Deployment)
			if !ok1 || !ok2 {
				return false
			}
			return oldDep.Status.ReadyReplicas != newDep.Status.ReadyReplicas ||
				oldDep.Status.UpdatedReplicas != newDep.Status.UpdatedReplicas ||
				oldDep.Status.AvailableReplicas != newDep.Status.AvailableReplicas ||
				oldDep.Status.Replicas != newDep.Status.Replicas ||
				oldDep.Status.ObservedGeneration != newDep.Status.ObservedGeneration
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// lwsChangedPredicate separates LeaderWorkerSet spec/meta drift from readiness status changes.
func lwsChangedPredicate(fp *FingerprintCache) predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			markOwnerDrift(e.Object, fp)
			return true
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			markOwnerDrift(e.Object, fp)
			return true
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if childSpecOrMetaDrifted(e.ObjectOld, e.ObjectNew) {
				markOwnerDrift(e.ObjectNew, fp)
				return true
			}
			oldU, ok1 := e.ObjectOld.(*unstructured.Unstructured)
			newU, ok2 := e.ObjectNew.(*unstructured.Unstructured)
			if !ok1 || !ok2 {
				return false
			}
			oldReady, _, _ := unstructured.NestedInt64(oldU.Object, "status", "readyReplicas")
			newReady, _, _ := unstructured.NestedInt64(newU.Object, "status", "readyReplicas")
			oldUpd, _, _ := unstructured.NestedInt64(oldU.Object, "status", "updatedReplicas")
			newUpd, _, _ := unstructured.NestedInt64(newU.Object, "status", "updatedReplicas")
			return oldReady != newReady || oldUpd != newUpd
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// podGroupChangedPredicate separates PodGroup spec/meta drift from queue phase status changes.
func podGroupChangedPredicate(fp *FingerprintCache) predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			markOwnerDrift(e.Object, fp)
			return true
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			markOwnerDrift(e.Object, fp)
			return true
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if childSpecOrMetaDrifted(e.ObjectOld, e.ObjectNew) {
				markOwnerDrift(e.ObjectNew, fp)
				return true
			}
			oldU, ok1 := e.ObjectOld.(*unstructured.Unstructured)
			newU, ok2 := e.ObjectNew.(*unstructured.Unstructured)
			if !ok1 || !ok2 {
				return false
			}
			oldPhase, _, _ := unstructured.NestedString(oldU.Object, "status", "phase")
			newPhase, _, _ := unstructured.NestedString(newU.Object, "status", "phase")
			return oldPhase != newPhase
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// httpRouteChangedPredicate wakes the owning InferenceRoute on both spec/meta drift
// (marking drift in FingerprintCache so the HTTPRoute is healed via SSA) and on
// Gateway status.parents condition transitions (WITHOUT marking drift, so steady-state
// GatewayAccepted / ResolvedRefs observation incurs zero APIServer SSA writes).
func httpRouteChangedPredicate(fp *FingerprintCache) predicate.Predicate {
	mark := func(obj client.Object) {
		if fp == nil || obj == nil {
			return
		}
		if ref := metav1.GetControllerOf(obj); ref != nil {
			fp.MarkDrift(ref.UID)
		}
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			mark(e.Object)
			return true
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			mark(e.Object)
			return true
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectNew.GetGeneration() != e.ObjectOld.GetGeneration() ||
				!maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) ||
				!maps.Equal(e.ObjectOld.GetAnnotations(), e.ObjectNew.GetAnnotations()) {
				mark(e.ObjectNew)
				return true
			}
			oldU, ok1 := e.ObjectOld.(*unstructured.Unstructured)
			newU, ok2 := e.ObjectNew.(*unstructured.Unstructured)
			if !ok1 || !ok2 {
				return false
			}
			oldParents, _, _ := unstructured.NestedSlice(oldU.Object, "status", "parents")
			newParents, _, _ := unstructured.NestedSlice(newU.Object, "status", "parents")
			return !equality.Semantic.DeepEqual(oldParents, newParents)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}
