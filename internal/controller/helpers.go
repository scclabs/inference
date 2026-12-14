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
	"maps"
	"strings"
	"sync"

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
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

const (
	fieldOwner = "infersvc"
	condReady  = "Ready"
	// modelSourceUnavailableReason is the CacheReady reason for a modelRef.name
	// that resolves to no ModelArtifact while no pvcName fallback is configured
	// (#77). It is distinct from WaitingForCache: retrying will not help until
	// the user fixes the reference or installs ModelHub.
	modelSourceUnavailableReason = "ModelSourceUnavailable"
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
	return c.Apply(ctx, client.ApplyConfigurationFromUnstructured(u),
		client.FieldOwner(fieldOwner), client.ForceOwnership)
}

func applyOwnedTyped(ctx context.Context, c client.Client, scheme *runtime.Scheme, owner, obj client.Object) error {
	if err := controllerutil.SetControllerReference(owner, obj, scheme); err != nil {
		return err
	}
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
	return serverSideApply(ctx, c, obj)
}

func newEmptyTypedObject(obj client.Object) (client.Object, bool) {
	switch obj.(type) {
	case *appsv1.Deployment:
		return &appsv1.Deployment{}, true
	case *corev1.Service:
		return &corev1.Service{}, true
	case *corev1.ConfigMap:
		return &corev1.ConfigMap{}, true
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

// invalidateFingerprintOnDrift wraps a predicate so any accepted event on an owned
// child resource immediately invalidates its controller's FingerprintCache entry,
// guaranteeing external drift or deletion is healed on the next reconcile.
func invalidateFingerprintOnDrift(base predicate.Predicate, fp *FingerprintCache) predicate.Predicate {
	invalidate := func(obj client.Object) {
		if fp == nil || obj == nil {
			return
		}
		if ref := metav1.GetControllerOf(obj); ref != nil {
			fp.Invalidate(ref.UID)
		}
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			if !base.Create(e) {
				return false
			}
			invalidate(e.Object)
			return true
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			if !base.Delete(e) {
				return false
			}
			invalidate(e.Object)
			return true
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !base.Update(e) {
				return false
			}
			invalidate(e.ObjectNew)
			return true
		},
		GenericFunc: func(e event.GenericEvent) bool {
			return base.Generic(e)
		},
	}
}

// applyConfigMapIfChanged skips server-side apply when the cached ConfigMap
// already has matching Data, Labels, and controller OwnerReference.
func applyConfigMapIfChanged(
	ctx context.Context,
	c client.Client,
	scheme *runtime.Scheme,
	owner client.Object,
	cm *corev1.ConfigMap,
) error {
	return applyConfigMapIfChangedWithReader(ctx, c, c, scheme, owner, cm)
}

// applyConfigMapIfChangedWithReader uses reader (which may bypass informer cache)
// to verify current ConfigMap state before deciding to skip server-side apply.
func applyConfigMapIfChangedWithReader(
	ctx context.Context,
	c client.Client,
	reader client.Reader,
	scheme *runtime.Scheme,
	owner client.Object,
	cm *corev1.ConfigMap,
) error {
	var existing corev1.ConfigMap
	err := reader.Get(ctx, client.ObjectKeyFromObject(cm), &existing)
	if err == nil &&
		metav1.IsControlledBy(&existing, owner) &&
		maps.Equal(existing.Data, cm.Data) &&
		maps.Equal(existing.Labels, cm.Labels) {
		return nil
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return applyOwnedTyped(ctx, c, scheme, owner, cm)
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
	return c.Apply(ctx, client.ApplyConfigurationFromUnstructured(u),
		client.FieldOwner(fieldOwner), client.ForceOwnership)
}

// inferencePoolApplyResult maps an InferencePool apply error onto (applied, err).
// Only a missing kind (the GAIE CRD is absent or does not serve the rendered
// version) is reported as applied=false with no error; any other failure is
// returned so InferencePoolReady can carry its real cause.
func inferencePoolApplyResult(applyErr error) (bool, error) {
	if applyErr == nil {
		return true, nil
	}
	if meta.IsNoMatchError(applyErr) {
		return false, nil
	}
	return false, applyErr
}

func isCRDNotInstalled(err error) bool {
	return meta.IsNoMatchError(err) || apierrors.IsNotFound(err)
}

// isFieldSelectorUnsupported reports whether a direct uncached API server client
// or an unindexed fake client rejected a custom cache field index selector.
func isFieldSelectorUnsupported(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return (apierrors.IsBadRequest(err) && strings.Contains(msg, "field label not supported")) ||
		strings.Contains(msg, "no index with name")
}

type indexKey struct {
	cache cache.Cache
	field string
}

var (
	registeredIndexesMu sync.Mutex
	registeredIndexes   = map[indexKey]bool{}
)

// ensureFieldIndex registers a field indexer once per manager cache so multiple
// controllers sharing a manager can both ensure the same lookup index.
func ensureFieldIndex(mgr ctrl.Manager, obj client.Object, field string, extract client.IndexerFunc) error {
	c := mgr.GetCache()
	key := indexKey{cache: c, field: field}
	registeredIndexesMu.Lock()
	defer registeredIndexesMu.Unlock()
	if registeredIndexes[key] {
		return nil
	}
	if err := mgr.GetFieldIndexer().IndexField(context.Background(), obj, field, extract); err != nil {
		if !strings.Contains(err.Error(), "already exists") {
			return err
		}
	}
	registeredIndexes[key] = true
	return nil
}

// specOrMetaChangedPredicate triggers reconciliation on Create, Delete, Spec
// Generation changes, Label changes, or Annotation changes, suppressing status-only
// update storms. Do NOT attach this to ConfigMap or Service watches because Kubernetes
// does not increment metadata.generation when ConfigMap.Data or Service.Spec changes.
func specOrMetaChangedPredicate() predicate.Predicate {
	return predicate.Or(
		predicate.GenerationChangedPredicate{},
		predicate.LabelChangedPredicate{},
		predicate.AnnotationChangedPredicate{},
	)
}

// configMapChangedPredicate wakes reconcilers on external ConfigMap Data, BinaryData,
// Labels, Annotations, or OwnerReferences drift even though metadata.generation stays constant.
func configMapChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectNew.GetGeneration() != e.ObjectOld.GetGeneration() {
				return true
			}
			oldCM, ok1 := e.ObjectOld.(*corev1.ConfigMap)
			newCM, ok2 := e.ObjectNew.(*corev1.ConfigMap)
			if !ok1 || !ok2 {
				return true
			}
			return !maps.Equal(oldCM.Data, newCM.Data) ||
				!equality.Semantic.DeepEqual(oldCM.BinaryData, newCM.BinaryData) ||
				!maps.Equal(oldCM.Labels, newCM.Labels) ||
				!maps.Equal(oldCM.Annotations, newCM.Annotations) ||
				!equality.Semantic.DeepEqual(oldCM.OwnerReferences, newCM.OwnerReferences)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// serviceChangedPredicate wakes InferenceService on external Service Spec, Labels,
// Annotations, or OwnerReferences drift while ignoring status-only loadBalancer updates.
func serviceChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectNew.GetGeneration() != e.ObjectOld.GetGeneration() {
				return true
			}
			oldSvc, ok1 := e.ObjectOld.(*corev1.Service)
			newSvc, ok2 := e.ObjectNew.(*corev1.Service)
			if !ok1 || !ok2 {
				return true
			}
			return !equality.Semantic.DeepEqual(oldSvc.Spec, newSvc.Spec) ||
				!maps.Equal(oldSvc.Labels, newSvc.Labels) ||
				!maps.Equal(oldSvc.Annotations, newSvc.Annotations) ||
				!equality.Semantic.DeepEqual(oldSvc.OwnerReferences, newSvc.OwnerReferences)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// deploymentChangedPredicate wakes InferenceService only when an owned Deployment
// is created, deleted, changes generation, or changes ReadyReplicas.
func deploymentChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectNew.GetGeneration() != e.ObjectOld.GetGeneration() {
				return true
			}
			oldDep, ok1 := e.ObjectOld.(*appsv1.Deployment)
			newDep, ok2 := e.ObjectNew.(*appsv1.Deployment)
			if !ok1 || !ok2 {
				return true
			}
			return oldDep.Status.ReadyReplicas != newDep.Status.ReadyReplicas
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// lwsChangedPredicate wakes InferenceService when an owned LeaderWorkerSet
// changes generation or status.readyReplicas.
func lwsChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectNew.GetGeneration() != e.ObjectOld.GetGeneration() {
				return true
			}
			oldU, ok1 := e.ObjectOld.(*unstructured.Unstructured)
			newU, ok2 := e.ObjectNew.(*unstructured.Unstructured)
			if !ok1 || !ok2 {
				return true
			}
			oldReady, _, _ := unstructured.NestedInt64(oldU.Object, "status", "readyReplicas")
			newReady, _, _ := unstructured.NestedInt64(newU.Object, "status", "readyReplicas")
			return oldReady != newReady
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// loRABindingChangedPredicate wakes InferenceService when a LoRABinding changes
// generation or transitions into/out of Active phase.
func loRABindingChangedPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectNew.GetGeneration() != e.ObjectOld.GetGeneration() {
				return true
			}
			oldB, ok1 := e.ObjectOld.(*v1.LoRABinding)
			newB, ok2 := e.ObjectNew.(*v1.LoRABinding)
			if !ok1 || !ok2 {
				return true
			}
			return (oldB.Status.Phase == v1.LoRAPhaseActive) != (newB.Status.Phase == v1.LoRAPhaseActive)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

// baseServiceForLoRAPredicate wakes LoRABindingReconciler only when the target
// InferenceService changes generation, annotations (cross-namespace policy), or
// LoRA-relevant status fields (ReadyReplicas, ActiveModelDigest).
func baseServiceForLoRAPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectNew.GetGeneration() != e.ObjectOld.GetGeneration() {
				return true
			}
			if !maps.Equal(e.ObjectNew.GetAnnotations(), e.ObjectOld.GetAnnotations()) {
				return true
			}
			oldSvc, ok1 := e.ObjectOld.(*v1.InferenceService)
			newSvc, ok2 := e.ObjectNew.(*v1.InferenceService)
			if !ok1 || !ok2 {
				return true
			}
			return oldSvc.Status.ReadyReplicas != newSvc.Status.ReadyReplicas ||
				oldSvc.Status.ActiveModelDigest != newSvc.Status.ActiveModelDigest
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}
