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
	"strings"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const (
	gatewayAPIGroup   = "gateway.networking.k8s.io"
	gatewayAPIV1Beta1 = "v1beta1"
)

var referenceGrantGVKs = []schema.GroupVersionKind{
	{Group: gatewayAPIGroup, Version: gatewayAPIV1Beta1, Kind: "ReferenceGrantList"},
	{Group: gatewayAPIGroup, Version: "v1", Kind: "ReferenceGrantList"},
}

var referenceGrantObjectGVKs = []schema.GroupVersionKind{
	{Group: gatewayAPIGroup, Version: gatewayAPIV1Beta1, Kind: "ReferenceGrant"},
	{Group: gatewayAPIGroup, Version: "v1", Kind: "ReferenceGrant"},
}

type refGrantFrom struct {
	group     string
	kind      string
	namespace string
}

type refGrantTo struct {
	group string
	kind  string
	name  string
}

type parsedRefGrant struct {
	from []refGrantFrom
	to   []refGrantTo
}

// ReferenceGrantIndex maintains an O(1) per-target-namespace memory index of
// Gateway API ReferenceGrants fed by the controller watch, eliminating repeated
// APIServer List calls on cross-namespace InferenceRoute reconciles.
type ReferenceGrantIndex struct {
	mu          sync.RWMutex
	byNamespace map[string]map[string]parsedRefGrant
	initialized atomic.Bool
}

// NewReferenceGrantIndex constructs an empty ReferenceGrantIndex.
func NewReferenceGrantIndex() *ReferenceGrantIndex {
	return &ReferenceGrantIndex{
		byNamespace: make(map[string]map[string]parsedRefGrant),
	}
}

// MarkInitialized marks the index active after informer cache sync completes.
func (idx *ReferenceGrantIndex) MarkInitialized() {
	if idx != nil {
		idx.initialized.Store(true)
	}
}

// IsInitialized reports whether the index is synced with the ReferenceGrant watch.
func (idx *ReferenceGrantIndex) IsInitialized() bool {
	return idx != nil && idx.initialized.Load()
}

// Upsert stores or updates a ReferenceGrant in O(1).
func (idx *ReferenceGrantIndex) Upsert(obj client.Object) {
	if idx == nil || obj == nil {
		return
	}
	u, ok := obj.(*unstructured.Unstructured)
	if !ok {
		return
	}
	parsed := parseReferenceGrant(u)
	idx.mu.Lock()
	nsMap := idx.byNamespace[u.GetNamespace()]
	if nsMap == nil {
		nsMap = make(map[string]parsedRefGrant)
		idx.byNamespace[u.GetNamespace()] = nsMap
	}
	nsMap[u.GetName()] = parsed
	idx.mu.Unlock()
}

// Delete removes a ReferenceGrant in O(1).
func (idx *ReferenceGrantIndex) Delete(obj client.Object) {
	if idx == nil || obj == nil {
		return
	}
	idx.mu.Lock()
	if nsMap := idx.byNamespace[obj.GetNamespace()]; nsMap != nil {
		delete(nsMap, obj.GetName())
		if len(nsMap) == 0 {
			delete(idx.byNamespace, obj.GetNamespace())
		}
	}
	idx.mu.Unlock()
}

// Allows checks in O(1) memory whether any ReferenceGrant in targetNS authorizes the reference.
func (idx *ReferenceGrantIndex) Allows(srcNS, srcGroup, srcKind, targetGroup, targetKind, targetNS, targetName string) bool {
	if idx == nil {
		return false
	}
	idx.mu.RLock()
	defer idx.mu.RUnlock()
	nsMap := idx.byNamespace[targetNS]
	for _, g := range nsMap {
		if parsedGrantMatches(g, srcNS, srcGroup, srcKind, targetGroup, targetKind, targetName) {
			return true
		}
	}
	return false
}

func referenceGrantPredicate(idx *ReferenceGrantIndex) predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			idx.Upsert(e.Object)
			return true
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			idx.Upsert(e.ObjectNew)
			return true
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			idx.Delete(e.Object)
			return true
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func parseReferenceGrant(grant *unstructured.Unstructured) parsedRefGrant {
	var out parsedRefGrant
	if fromList, found, _ := unstructured.NestedSlice(grant.Object, "spec", "from"); found {
		out.from = make([]refGrantFrom, 0, len(fromList))
		for _, raw := range fromList {
			m, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			fg, _ := m["group"].(string)
			fk, _ := m["kind"].(string)
			fn, _ := m["namespace"].(string)
			out.from = append(out.from, refGrantFrom{group: fg, kind: fk, namespace: fn})
		}
	}
	if toList, found, _ := unstructured.NestedSlice(grant.Object, "spec", "to"); found {
		out.to = make([]refGrantTo, 0, len(toList))
		for _, raw := range toList {
			m, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			tg, _ := m["group"].(string)
			tk, _ := m["kind"].(string)
			tn, _ := m["name"].(string)
			out.to = append(out.to, refGrantTo{group: tg, kind: tk, name: tn})
		}
	}
	return out
}

func parsedGrantMatches(
	g parsedRefGrant,
	srcNS, srcGroup, srcKind, targetGroup, targetKind, targetName string,
) bool {
	fromMatch := false
	for _, f := range g.from {
		if f.group == srcGroup && f.kind == srcKind && f.namespace == srcNS {
			fromMatch = true
			break
		}
	}
	if !fromMatch {
		return false
	}
	for _, t := range g.to {
		if t.group == targetGroup && t.kind == targetKind && (t.name == "" || t.name == targetName) {
			return true
		}
	}
	return false
}

// defaultNamespace returns ns if non-empty, otherwise fallback.
func defaultNamespace(ns, fallback string) string {
	if s := strings.TrimSpace(ns); s != "" {
		return s
	}
	return fallback
}

// authorizeCrossNamespace verifies whether a resource of (srcGroup, srcKind) in srcNS
// is authorized to reference a target object of (targetGroup, targetKind) named
// targetName in targetNS. Same-namespace references are always allowed. Cross-namespace
// references fail closed unless the target object carries an explicit opt-in annotation
// (inference.scclabs.dev/allow-cross-namespace: "true" or inference.scclabs.dev/allowed-namespaces)
// or a Gateway API ReferenceGrant in targetNS permits the reference.
func authorizeCrossNamespace(
	ctx context.Context,
	reader client.Reader,
	refIdx *ReferenceGrantIndex,
	srcNS, srcGroup, srcKind string,
	targetObj client.Object,
	targetGroup, targetKind, targetNS, targetName string,
) (bool, error) {
	resolvedNS := defaultNamespace(targetNS, srcNS)
	if resolvedNS == srcNS {
		return true, nil
	}
	if hasCrossNamespaceOptInAnnotation(targetObj, srcNS) {
		return true, nil
	}
	return checkReferenceGrants(ctx, reader, refIdx, srcNS, srcGroup, srcKind, targetGroup, targetKind, resolvedNS, targetName)
}

func hasCrossNamespaceOptInAnnotation(obj client.Object, srcNS string) bool {
	if obj == nil {
		return false
	}
	ann := obj.GetAnnotations()
	if len(ann) == 0 {
		return false
	}
	if strings.EqualFold(strings.TrimSpace(ann[v1.AnnotationAllowCrossNamespace]), "true") {
		return true
	}
	if allowed := strings.TrimSpace(ann[v1.AnnotationAllowedNamespaces]); allowed != "" {
		for item := range strings.SplitSeq(allowed, ",") {
			ns := strings.TrimSpace(item)
			if ns == "*" || ns == srcNS {
				return true
			}
		}
	}
	return false
}

func checkReferenceGrants(
	ctx context.Context,
	reader client.Reader,
	refIdx *ReferenceGrantIndex,
	srcNS, srcGroup, srcKind string,
	targetGroup, targetKind, targetNS, targetName string,
) (bool, error) {
	if refIdx != nil && refIdx.IsInitialized() {
		return refIdx.Allows(srcNS, srcGroup, srcKind, targetGroup, targetKind, targetNS, targetName), nil
	}
	if reader == nil {
		return false, nil
	}
	for _, listGVK := range referenceGrantGVKs {
		grants := &unstructured.UnstructuredList{}
		grants.SetGroupVersionKind(listGVK)
		err := reader.List(ctx, grants, client.InNamespace(targetNS))
		if meta.IsNoMatchError(err) {
			continue
		}
		if err != nil {
			return false, err
		}
		for i := range grants.Items {
			if parsedGrantMatches(parseReferenceGrant(&grants.Items[i]),
				srcNS, srcGroup, srcKind, targetGroup, targetKind, targetName) {
				return true, nil
			}
		}
		return false, nil
	}
	return false, nil
}

// watchFirstInstalledGVK attaches a Watches clause for the first GVK installed
// in mgr's RESTMapper, skipping cleanly when optional CRDs are absent.
func watchFirstInstalledGVK(
	mgr ctrl.Manager,
	bldr *builder.Builder,
	gvks []schema.GroupVersionKind,
	mapFn handler.MapFunc,
	preds ...predicate.Predicate,
) (*builder.Builder, bool) {
	mapper := mgr.GetRESTMapper()
	for _, gvk := range gvks {
		if _, err := mapper.RESTMapping(gvk.GroupKind(), gvk.Version); err == nil {
			u := &unstructured.Unstructured{}
			u.SetGroupVersionKind(gvk)
			if len(preds) > 0 {
				return bldr.Watches(u, handler.EnqueueRequestsFromMapFunc(mapFn), builder.WithPredicates(preds...)), true
			}
			return bldr.Watches(u, handler.EnqueueRequestsFromMapFunc(mapFn)), true
		}
	}
	return bldr, false
}
