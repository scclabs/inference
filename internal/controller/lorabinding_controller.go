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
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/adapters/builtin"
	"github.com/scclabs/infersvc/internal/adapters/modelhub"
	"github.com/scclabs/infersvc/internal/ports"
)

const (
	// loRABindingBaseIndex indexes LoRABindings by the base InferenceService
	// they target, as "<namespace>/<name>". The namespace defaults to the
	// binding's own namespace, matching how Reconcile resolves the reference.
	loRABindingBaseIndex = "spec.targetBaseServiceRef"

	// loRABindingConditionalRequeue retries a binding blocked by a temporary
	// base state, such as a missing base or multiLoRA still disabled.
	loRABindingConditionalRequeue = 30 * time.Second
)

type bindingPhaseRecord struct {
	exposedModelName string
	phase            v1.LoRABindingPhase
	generation       int64
}

// LoRABindingReconciler validates adapter compatibility and registers active LoRAs
// for SharedMultiLoRA pools. Shards by targetBaseServiceRef so all bindings targeting
// a base InferenceService co-locate on the same manager shard with zero N+1 APIServer reads.
type LoRABindingReconciler struct {
	client.Client
	APIReader               client.Reader
	Scheme                  *runtime.Scheme
	MaxConcurrentReconciles int
	ShardID                 int
	TotalShards             int
	DisableModelHubAdapter  bool
	AdapterResolver         ports.AdapterArtifactResolver

	// targetCache remembers the last target base per LoRABinding key so deletes
	// resync only that base in O(1) instead of scanning all bases.
	targetCache sync.Map

	// baseLocks serializes validation, <base>-lora-bindings writes, and status
	// updates per target base InferenceService across concurrent worker goroutines.
	baseLocks sync.Map

	// committedState tracks the most recent committed phase/exposedModelName per
	// binding under baseLocks, eliminating N+1 APIReader.Get loops while staying
	// immediately consistent across concurrent sibling reconciles on the same base.
	stateMu        sync.RWMutex
	committedState map[types.NamespacedName]bindingPhaseRecord
}

func (r *LoRABindingReconciler) effectiveAdapterResolver() ports.AdapterArtifactResolver {
	if r.AdapterResolver != nil {
		return r.AdapterResolver
	}
	if r.DisableModelHubAdapter {
		return builtin.AdapterArtifactResolver{}
	}
	return &modelhub.Resolver{
		Reader:    r.reader(),
		Authorize: authorizeCrossNamespace,
	}
}

func (r *LoRABindingReconciler) lockBase(key types.NamespacedName) func() {
	v, _ := r.baseLocks.LoadOrStore(key, &sync.Mutex{})
	mu := v.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

func (r *LoRABindingReconciler) recordCommittedState(b *v1.LoRABinding) {
	if b == nil {
		return
	}
	key := client.ObjectKeyFromObject(b)
	r.stateMu.Lock()
	if r.committedState == nil {
		r.committedState = make(map[types.NamespacedName]bindingPhaseRecord)
	}
	r.committedState[key] = bindingPhaseRecord{
		exposedModelName: b.Spec.ExposedModelName,
		phase:            b.Status.Phase,
		generation:       b.Generation,
	}
	r.stateMu.Unlock()
}

func (r *LoRABindingReconciler) clearCommittedState(key types.NamespacedName) {
	r.stateMu.Lock()
	delete(r.committedState, key)
	r.stateMu.Unlock()
}

func (r *LoRABindingReconciler) lookupCommittedState(key types.NamespacedName) (bindingPhaseRecord, bool) {
	r.stateMu.RLock()
	rec, ok := r.committedState[key]
	r.stateMu.RUnlock()
	return rec, ok
}

func (r *LoRABindingReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var binding v1.LoRABinding
	if err := r.Get(ctx, req.NamespacedName, &binding); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		r.clearCommittedState(req.NamespacedName)
		log.V(1).Info("Resyncing base LoRA ConfigMaps after LoRABinding removal", "name", req.Name)
		return ctrl.Result{}, r.resyncRemovedBinding(ctx, req.NamespacedName)
	}

	targetNS := defaultNamespace(binding.Spec.TargetBaseServiceRef.Namespace, binding.Namespace)
	targetKey := types.NamespacedName{Namespace: targetNS, Name: binding.Spec.TargetBaseServiceRef.Name}
	if !OwnsShard(targetKey.Namespace, targetKey.Name, r.ShardID, r.TotalShards) {
		return ctrl.Result{}, nil
	}

	if prevVal, ok := r.targetCache.Load(req.NamespacedName); ok {
		if prevKey, ok := prevVal.(types.NamespacedName); ok && prevKey != targetKey {
			if err := r.resyncBaseByKey(ctx, prevKey); err != nil {
				return ctrl.Result{}, err
			}
		}
	}
	r.targetCache.Store(req.NamespacedName, targetKey)

	if !binding.DeletionTimestamp.IsZero() {
		r.clearCommittedState(req.NamespacedName)
		return ctrl.Result{}, r.resyncRemovedBinding(ctx, req.NamespacedName)
	}

	unlock := r.lockBase(targetKey)
	defer unlock()

	origStatus := binding.Status.DeepCopy()
	binding.Status.ObservedGeneration = binding.Generation

	var baseSvc v1.InferenceService
	if err := r.Get(ctx, targetKey, &baseSvc); err != nil {
		if !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		if targetNS != binding.Namespace {
			allowed, authErr := checkReferenceGrants(ctx, r.reader(), binding.Namespace, v1.GroupVersion.Group,
				"LoRABinding", v1.GroupVersion.Group, "InferenceService", targetNS, binding.Spec.TargetBaseServiceRef.Name)
			if authErr != nil {
				return ctrl.Result{}, authErr
			}
			if !allowed {
				return ctrl.Result{}, r.failBinding(ctx, &binding, origStatus, nil, crossNamespaceDeniedReason,
					fmt.Sprintf("Cross-namespace TargetBaseServiceRef %s/%s is not authorized by target policy",
						targetNS, binding.Spec.TargetBaseServiceRef.Name))
			}
		}
		msg := fmt.Sprintf("Target InferenceService %s/%s not found", targetNS, binding.Spec.TargetBaseServiceRef.Name)
		if err := r.failBinding(ctx, &binding, origStatus, nil, "TargetNotFound", msg); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: loRABindingConditionalRequeue}, nil
	}

	if targetNS != binding.Namespace {
		allowed, err := authorizeCrossNamespace(ctx, r.reader(), binding.Namespace, v1.GroupVersion.Group,
			"LoRABinding", &baseSvc, v1.GroupVersion.Group, "InferenceService", targetNS, baseSvc.Name)
		if err != nil {
			return ctrl.Result{}, err
		}
		if !allowed {
			msg := fmt.Sprintf("Cross-namespace TargetBaseServiceRef %s/%s is not authorized by target policy",
				targetNS, baseSvc.Name)
			return ctrl.Result{}, r.failBinding(ctx, &binding, origStatus, &baseSvc, crossNamespaceDeniedReason, msg)
		}
	}

	if baseSvc.Spec.PoolMode != v1.PoolModeSharedMultiLoRA || baseSvc.Spec.MultiLoRA == nil || !baseSvc.Spec.MultiLoRA.Enabled {
		if err := r.failBinding(ctx, &binding, origStatus, nil, "MultiLoRADisabled",
			"Target InferenceService does not have SharedMultiLoRA enabled"); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{RequeueAfter: loRABindingConditionalRequeue}, nil
	}

	if reason, err := r.effectiveAdapterResolver().ValidateAdapter(ctx, &binding, &baseSvc); err != nil {
		return ctrl.Result{}, r.failBinding(ctx, &binding, origStatus, &baseSvc, reason, err.Error())
	}

	if dup, err := r.hasDuplicateExposedModelName(ctx, &binding, &baseSvc); err != nil {
		return ctrl.Result{}, err
	} else if dup {
		return ctrl.Result{}, r.failBinding(ctx, &binding, origStatus, &baseSvc, "DuplicateExposedModelName",
			fmt.Sprintf("ExposedModelName %q is already claimed on base %s/%s",
				binding.Spec.ExposedModelName, baseSvc.Namespace, baseSvc.Name))
	}

	if err := r.syncLoRAConfigMap(ctx, &baseSvc, &binding); err != nil {
		return ctrl.Result{}, err
	}

	binding.Status.Phase = v1.LoRAPhaseActive
	binding.Status.Message = ""
	binding.Status.LoadedReplicas = baseSvc.Status.ReadyReplicas
	binding.Status.RegisteredInEPP = true
	meta.SetStatusCondition(&binding.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionTrue, Reason: "Active",
		Message: "LoRA adapter registered with base pool", ObservedGeneration: binding.Generation,
	})
	if !equality.Semantic.DeepEqual(origStatus, &binding.Status) {
		if err := r.Status().Update(ctx, &binding); err != nil {
			return ctrl.Result{}, err
		}
	}
	r.recordCommittedState(&binding)
	log.V(1).Info("Reconciled LoRABinding", "name", binding.Name, "model", binding.Spec.ExposedModelName)
	return ctrl.Result{}, nil
}

func (r *LoRABindingReconciler) failBinding(
	ctx context.Context,
	binding *v1.LoRABinding,
	origStatus *v1.LoRABindingStatus,
	baseSvc *v1.InferenceService,
	reason, msg string,
) error {
	binding.Status.Phase = v1.LoRAPhaseFailed
	binding.Status.Message = msg
	binding.Status.LoadedReplicas = 0
	binding.Status.RegisteredInEPP = false
	meta.SetStatusCondition(&binding.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionFalse, Reason: reason,
		Message: msg, ObservedGeneration: binding.Generation,
	})
	if !equality.Semantic.DeepEqual(origStatus, &binding.Status) {
		if err := r.Status().Update(ctx, binding); err != nil {
			return err
		}
	}
	r.recordCommittedState(binding)
	if origStatus != nil && origStatus.Phase == v1.LoRAPhaseActive &&
		baseSvc != nil && baseSvc.Spec.PoolMode == v1.PoolModeSharedMultiLoRA &&
		baseSvc.Spec.MultiLoRA != nil && baseSvc.Spec.MultiLoRA.Enabled {
		return r.syncLoRAConfigMap(ctx, baseSvc, nil)
	}
	return nil
}

func (r *LoRABindingReconciler) reader() client.Reader {
	return directReader(r.APIReader, r.Client)
}

// listBindingsForBase fetches all LoRABindings indexed under baseSvc from the
// O(k) field index and overlays any in-process committed phase records (updated
// under lockBase) so concurrent reconciles observe freshly committed siblings
// with zero N+1 APIReader.Get calls.
func (r *LoRABindingReconciler) listBindingsForBase(
	ctx context.Context,
	baseSvc *v1.InferenceService,
) ([]v1.LoRABinding, error) {
	list := &v1.LoRABindingList{}
	key := baseSvc.Namespace + "/" + baseSvc.Name
	if err := r.List(ctx, list, client.MatchingFields{loRABindingBaseIndex: key}); err != nil {
		return nil, err
	}
	for i := range list.Items {
		b := &list.Items[i]
		if !b.DeletionTimestamp.IsZero() {
			continue
		}
		if rec, ok := r.lookupCommittedState(client.ObjectKeyFromObject(b)); ok &&
			rec.generation == b.Generation && rec.exposedModelName == b.Spec.ExposedModelName {
			b.Status.Phase = rec.phase
		}
	}
	return list.Items, nil
}

func (r *LoRABindingReconciler) hasDuplicateExposedModelName(
	ctx context.Context,
	binding *v1.LoRABinding,
	baseSvc *v1.InferenceService,
) (bool, error) {
	items, err := r.listBindingsForBase(ctx, baseSvc)
	if err != nil {
		return false, err
	}
	for i := range items {
		other := &items[i]
		if !other.DeletionTimestamp.IsZero() {
			continue
		}
		if other.Namespace == binding.Namespace && other.Name == binding.Name {
			continue
		}
		if other.Spec.ExposedModelName != binding.Spec.ExposedModelName {
			continue
		}
		if other.Status.Phase == v1.LoRAPhaseActive {
			return true, nil
		}
	}
	return false, nil
}

func (r *LoRABindingReconciler) resyncBaseByKey(ctx context.Context, targetKey types.NamespacedName) error {
	if !OwnsShard(targetKey.Namespace, targetKey.Name, r.ShardID, r.TotalShards) {
		return nil
	}
	unlock := r.lockBase(targetKey)
	defer unlock()
	var baseSvc v1.InferenceService
	err := r.Get(ctx, targetKey, &baseSvc)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if baseSvc.Spec.PoolMode == v1.PoolModeSharedMultiLoRA &&
		baseSvc.Spec.MultiLoRA != nil && baseSvc.Spec.MultiLoRA.Enabled {
		return r.syncLoRAConfigMap(ctx, &baseSvc, nil)
	}
	return nil
}

func (r *LoRABindingReconciler) resyncRemovedBinding(ctx context.Context, bindingKey types.NamespacedName) error {
	if val, ok := r.targetCache.LoadAndDelete(bindingKey); ok {
		return r.resyncBaseByKey(ctx, val.(types.NamespacedName))
	}
	return r.resyncAllBases(ctx)
}

// resyncAllBases re-renders adapters.json for every owned SharedMultiLoRA base
// when a removed binding's target was not cached (e.g. after a manager restart).
func (r *LoRABindingReconciler) resyncAllBases(ctx context.Context) error {
	list := &v1.InferenceServiceList{}
	if err := r.List(ctx, list); err != nil {
		return err
	}
	for i := range list.Items {
		base := &list.Items[i]
		if !OwnsShard(base.Namespace, base.Name, r.ShardID, r.TotalShards) {
			continue
		}
		if base.Spec.PoolMode != v1.PoolModeSharedMultiLoRA || base.Spec.MultiLoRA == nil || !base.Spec.MultiLoRA.Enabled {
			continue
		}
		if err := r.resyncLockedBase(ctx, base); err != nil {
			return err
		}
	}
	return nil
}

func (r *LoRABindingReconciler) resyncLockedBase(ctx context.Context, base *v1.InferenceService) error {
	unlock := r.lockBase(types.NamespacedName{Namespace: base.Namespace, Name: base.Name})
	defer unlock()
	return r.syncLoRAConfigMap(ctx, base, nil)
}

// syncLoRAConfigMap projects active, validated LoRABindings targeting baseSvc
// into <base>-lora-bindings ConfigMap using the O(k) field index.
func (r *LoRABindingReconciler) syncLoRAConfigMap(
	ctx context.Context,
	baseSvc *v1.InferenceService,
	activeBinding *v1.LoRABinding,
) error {
	items, err := r.listBindingsForBase(ctx, baseSvc)
	if err != nil {
		return err
	}
	models := make([]string, 0, len(items)+1)
	for i := range items {
		b := &items[i]
		if !b.DeletionTimestamp.IsZero() {
			continue
		}
		isCurrent := activeBinding != nil && b.Namespace == activeBinding.Namespace && b.Name == activeBinding.Name
		if !isCurrent && b.Status.Phase != v1.LoRAPhaseActive {
			continue
		}
		models = append(models, b.Spec.ExposedModelName)
	}
	if activeBinding != nil && activeBinding.DeletionTimestamp.IsZero() &&
		!slices.Contains(models, activeBinding.Spec.ExposedModelName) {
		models = append(models, activeBinding.Spec.ExposedModelName)
	}
	slices.Sort(models)
	models = slices.Compact(models)
	raw, _ := json.Marshal(models)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      baseSvc.Name + "-lora-bindings",
			Namespace: baseSvc.Namespace,
			Labels: map[string]string{
				v1.LabelManagedBy: v1.ManagedBy,
				v1.LabelService:   baseSvc.Name,
			},
		},
		Data: map[string]string{"adapters.json": string(raw)},
	}
	return applyConfigMapIfChanged(ctx, r.Client, r.Scheme, baseSvc, cm)
}

// indexLoRABindingBase is the field-index extractor for loRABindingBaseIndex.
func indexLoRABindingBase(obj client.Object) []string {
	binding, ok := obj.(*v1.LoRABinding)
	if !ok {
		return nil
	}
	ns := defaultNamespace(binding.Spec.TargetBaseServiceRef.Namespace, binding.Namespace)
	return []string{ns + "/" + binding.Spec.TargetBaseServiceRef.Name}
}

func loRABindingShardKey(obj client.Object) (string, string) {
	b, ok := obj.(*v1.LoRABinding)
	if !ok {
		return obj.GetNamespace(), obj.GetName()
	}
	return defaultNamespace(b.Spec.TargetBaseServiceRef.Namespace, b.Namespace), b.Spec.TargetBaseServiceRef.Name
}

// bindingsForBase maps an InferenceService event to the LoRABindings that
// target it, filtered to this manager's shard.
func (r *LoRABindingReconciler) bindingsForBase(ctx context.Context, obj client.Object) []reconcile.Request {
	if !OwnsShard(obj.GetNamespace(), obj.GetName(), r.ShardID, r.TotalShards) {
		return nil
	}
	bindings := &v1.LoRABindingList{}
	key := obj.GetNamespace() + "/" + obj.GetName()
	if err := r.List(ctx, bindings, client.MatchingFields{loRABindingBaseIndex: key}); err != nil {
		logf.FromContext(ctx).Error(err, "Listing LoRABindings for InferenceService",
			"namespace", obj.GetNamespace(), "name", obj.GetName())
		return nil
	}
	requests := make([]reconcile.Request, 0, len(bindings.Items))
	for i := range bindings.Items {
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: bindings.Items[i].Namespace, Name: bindings.Items[i].Name,
		}})
	}
	return requests
}

// failedSiblingsForBinding re-enqueues Failed siblings on the same base when an
// active/spec-changed sibling leaves, allowing DuplicateExposedModelName bindings
// to recover automatically once the blocker is deleted or renamed.
func (r *LoRABindingReconciler) failedSiblingsForBinding(ctx context.Context, obj client.Object) []reconcile.Request {
	b, ok := obj.(*v1.LoRABinding)
	if !ok {
		return nil
	}
	ns := defaultNamespace(b.Spec.TargetBaseServiceRef.Namespace, b.Namespace)
	if !OwnsShard(ns, b.Spec.TargetBaseServiceRef.Name, r.ShardID, r.TotalShards) {
		return nil
	}
	key := ns + "/" + b.Spec.TargetBaseServiceRef.Name
	list := &v1.LoRABindingList{}
	if err := r.List(ctx, list, client.MatchingFields{loRABindingBaseIndex: key}); err != nil {
		return nil
	}
	requests := make([]reconcile.Request, 0, len(list.Items))
	for i := range list.Items {
		sib := &list.Items[i]
		if sib.Namespace == b.Namespace && sib.Name == b.Name {
			continue
		}
		if sib.Status.Phase != v1.LoRAPhaseFailed || !sib.DeletionTimestamp.IsZero() {
			continue
		}
		requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: sib.Namespace, Name: sib.Name,
		}})
	}
	return requests
}

func (r *LoRABindingReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ensureFieldIndex(mgr, &v1.LoRABinding{}, loRABindingBaseIndex, indexLoRABindingBase); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1.LoRABinding{}, builder.WithPredicates(
			specOrMetaChangedPredicate(),
			shardPredicateForKey(r.ShardID, r.TotalShards, loRABindingShardKey),
		)).
		Watches(&v1.LoRABinding{},
			handler.EnqueueRequestsFromMapFunc(r.failedSiblingsForBinding),
			builder.WithPredicates(
				loRABindingChangedPredicate(),
				shardPredicateForKey(r.ShardID, r.TotalShards, loRABindingShardKey),
			)).
		Watches(&v1.InferenceService{},
			handler.EnqueueRequestsFromMapFunc(r.bindingsForBase),
			builder.WithPredicates(
				baseServiceForLoRAPredicate(),
				shardPredicate(r.ShardID, r.TotalShards),
			)).
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("lorabinding").
		Complete(r)
}
