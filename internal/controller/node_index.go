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
	"slices"
	"strings"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
)

// NodeHealthIndex caches stripped, memory-compact Node health snapshots updated
// from the Node informer so hardware fault healing and Spot preemption detection
// run in O(1) memory lookups with zero direct APIServer GETs.
type NodeHealthIndex struct {
	mu          sync.RWMutex
	nodes       map[string]*corev1.Node
	initialized bool
}

// NewNodeHealthIndex constructs an empty NodeHealthIndex.
func NewNodeHealthIndex() *NodeHealthIndex {
	return &NodeHealthIndex{nodes: make(map[string]*corev1.Node)}
}

// MarkInitialized marks that a Node informer is actively feeding this index.
func (n *NodeHealthIndex) MarkInitialized() {
	if n == nil {
		return
	}
	n.mu.Lock()
	n.initialized = true
	n.mu.Unlock()
}

// IsInitialized reports whether a Node informer is actively feeding this index.
func (n *NodeHealthIndex) IsInitialized() bool {
	if n == nil {
		return false
	}
	n.mu.RLock()
	ok := n.initialized
	n.mu.RUnlock()
	return ok
}

// Upsert stores a minimal copy of a Node in O(1).
func (n *NodeHealthIndex) Upsert(node *corev1.Node) {
	if n == nil || node == nil || node.Name == "" {
		return
	}
	trimmed := compactNode(node)
	n.mu.Lock()
	n.nodes[node.Name] = trimmed
	n.mu.Unlock()
}

// Delete removes a Node from the index.
func (n *NodeHealthIndex) Delete(name string) {
	if n == nil || name == "" {
		return
	}
	n.mu.Lock()
	delete(n.nodes, name)
	n.mu.Unlock()
}

// Get returns the cached compact Node snapshot in O(1).
func (n *NodeHealthIndex) Get(name string) (*corev1.Node, bool) {
	if n == nil || name == "" {
		return nil, false
	}
	n.mu.RLock()
	node, ok := n.nodes[name]
	n.mu.RUnlock()
	return node, ok
}

// transformCachedNode strips heavy Node fields (Images, Capacity, Allocatable,
// Addresses, ManagedFields, Labels, Annotations) leaving < 500 bytes per Node
// in the controller-runtime informer cache.
func transformCachedNode(obj any) (any, error) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return stripCacheMetadata(obj)
	}
	return compactNode(node), nil
}

func compactNode(node *corev1.Node) *corev1.Node {
	var keptConds []corev1.NodeCondition
	for _, c := range node.Status.Conditions {
		// Retain Ready and any Condition currently True (covers custom unhealthy conditions).
		if c.Type == corev1.NodeReady || c.Status == corev1.ConditionTrue {
			keptConds = append(keptConds, corev1.NodeCondition{
				Type:   c.Type,
				Status: c.Status,
				Reason: c.Reason,
			})
		}
	}
	var keptTaints []corev1.Taint
	if len(node.Spec.Taints) > 0 {
		keptTaints = slices.Clone(node.Spec.Taints)
	}
	out := &corev1.Node{
		Spec: corev1.NodeSpec{
			Unschedulable: node.Spec.Unschedulable,
			Taints:        keptTaints,
		},
		Status: corev1.NodeStatus{
			Conditions: keptConds,
		},
	}
	out.Name = node.Name
	out.UID = node.UID
	out.ResourceVersion = node.ResourceVersion
	return out
}

// nodeHealthPredicate updates NodeHealthIndex on every Node event while only
// waking InferenceDeployment reconciles when Node fault/preemption state changes.
func nodeHealthPredicate(idx *NodeHealthIndex) predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			node, ok := e.Object.(*corev1.Node)
			if !ok {
				return false
			}
			idx.Upsert(node)
			fault, preempt := inspectNodeHealthWithTaints(node, nil, nil)
			return fault != "" || preempt
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			if e.Object != nil {
				idx.Delete(e.Object.GetName())
			}
			return true
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return false
			}
			idx.Upsert(newNode)
			return nodeHealthStateChanged(oldNode, newNode)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func nodeHealthStateChanged(oldNode, newNode *corev1.Node) bool {
	if oldNode.Spec.Unschedulable != newNode.Spec.Unschedulable {
		return true
	}
	if !equality.Semantic.DeepEqual(oldNode.Spec.Taints, newNode.Spec.Taints) {
		return true
	}
	return !nodeConditionsEqual(oldNode.Status.Conditions, newNode.Status.Conditions)
}

func nodeConditionsEqual(a, b []corev1.NodeCondition) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Type != b[i].Type || a[i].Status != b[i].Status || !strings.EqualFold(a[i].Reason, b[i].Reason) {
			return false
		}
	}
	return true
}

// nodeToObjectName is a small helper for tests/debugging.
func nodeObjectName(obj client.Object) string {
	if obj == nil {
		return ""
	}
	return obj.GetName()
}
