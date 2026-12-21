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
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

type podHealthEntry struct {
	nodeName             string
	active               bool
	isolated             bool
	preempting           bool
	unschedulable        bool
	unschedulableMessage string
	failureCategory      string
	failureMessage       string
}

type servicePodBucket struct {
	pods      map[string]podHealthEntry
	hostNodes map[string]int
}

// PodHealthIndex maintains an O(1) in-memory projection of managed workload Pod
// diagnosis, isolation, preemption, and host-node placement, plus a reverse index
// from Node name to hosted InferenceDeployments for instant hardware fault notification.
type PodHealthIndex struct {
	mu          sync.RWMutex
	byService   map[types.NamespacedName]*servicePodBucket
	podToSvc    map[types.NamespacedName]types.NamespacedName
	nodeToSvcs  map[string]map[types.NamespacedName]int
	initialized bool
}

// NewPodHealthIndex constructs an empty PodHealthIndex.
func NewPodHealthIndex() *PodHealthIndex {
	return &PodHealthIndex{
		byService:  make(map[types.NamespacedName]*servicePodBucket),
		podToSvc:   make(map[types.NamespacedName]types.NamespacedName),
		nodeToSvcs: make(map[string]map[types.NamespacedName]int),
	}
}

// MarkInitialized flags that the Pod informer event handler has been attached.
func (p *PodHealthIndex) MarkInitialized() {
	if p == nil {
		return
	}
	p.mu.Lock()
	p.initialized = true
	p.mu.Unlock()
}

// IsInitialized reports whether the index is actively fed by a Pod informer.
func (p *PodHealthIndex) IsInitialized() bool {
	if p == nil {
		return false
	}
	p.mu.RLock()
	ok := p.initialized
	p.mu.RUnlock()
	return ok
}

// Upsert records or updates a single managed Pod in O(1).
func (p *PodHealthIndex) Upsert(pod *corev1.Pod) {
	if p == nil || pod == nil {
		return
	}
	svcName := pod.Labels[v1.LabelDeployment]
	if svcName == "" || !compiler.IsWorkloadRole(pod.Labels[v1.LabelRole]) {
		p.Delete(pod)
		return
	}
	entry := extractPodHealthEntry(pod)
	podKey := types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}
	svcKey := types.NamespacedName{Namespace: pod.Namespace, Name: svcName}

	p.mu.Lock()
	defer p.mu.Unlock()

	if prevSvc, existed := p.podToSvc[podKey]; existed && prevSvc != svcKey {
		p.removePodLocked(prevSvc, pod.Name)
	}
	bucket := p.byService[svcKey]
	if bucket == nil {
		bucket = &servicePodBucket{
			pods:      make(map[string]podHealthEntry),
			hostNodes: make(map[string]int),
		}
		p.byService[svcKey] = bucket
	}
	if prev, ok := bucket.pods[pod.Name]; ok {
		if prev.active && prev.nodeName != "" {
			p.decrementNodeLocked(svcKey, bucket, prev.nodeName)
		}
	}
	bucket.pods[pod.Name] = entry
	p.podToSvc[podKey] = svcKey
	if entry.active && entry.nodeName != "" {
		p.incrementNodeLocked(svcKey, bucket, entry.nodeName)
	}
}

// Delete removes a Pod from the index in O(1).
func (p *PodHealthIndex) Delete(pod *corev1.Pod) {
	if p == nil || pod == nil {
		return
	}
	podKey := types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}

	p.mu.Lock()
	defer p.mu.Unlock()

	svcKey, ok := p.podToSvc[podKey]
	if !ok {
		if svcName := pod.Labels[v1.LabelDeployment]; svcName != "" {
			svcKey = types.NamespacedName{Namespace: pod.Namespace, Name: svcName}
		} else {
			return
		}
	}
	delete(p.podToSvc, podKey)
	p.removePodLocked(svcKey, pod.Name)
}

func (p *PodHealthIndex) removePodLocked(svcKey types.NamespacedName, podName string) {
	bucket := p.byService[svcKey]
	if bucket == nil {
		return
	}
	prev, ok := bucket.pods[podName]
	if !ok {
		return
	}
	if prev.active && prev.nodeName != "" {
		p.decrementNodeLocked(svcKey, bucket, prev.nodeName)
	}
	delete(bucket.pods, podName)
	if len(bucket.pods) == 0 {
		delete(p.byService, svcKey)
	}
}

func (p *PodHealthIndex) incrementNodeLocked(svcKey types.NamespacedName, bucket *servicePodBucket, nodeName string) {
	bucket.hostNodes[nodeName]++
	svcs := p.nodeToSvcs[nodeName]
	if svcs == nil {
		svcs = make(map[types.NamespacedName]int)
		p.nodeToSvcs[nodeName] = svcs
	}
	svcs[svcKey]++
}

func (p *PodHealthIndex) decrementNodeLocked(svcKey types.NamespacedName, bucket *servicePodBucket, nodeName string) {
	if c := bucket.hostNodes[nodeName]; c <= 1 {
		delete(bucket.hostNodes, nodeName)
	} else {
		bucket.hostNodes[nodeName] = c - 1
	}
	if svcs := p.nodeToSvcs[nodeName]; svcs != nil {
		if c := svcs[svcKey]; c <= 1 {
			delete(svcs, svcKey)
			if len(svcs) == 0 {
				delete(p.nodeToSvcs, nodeName)
			}
		} else {
			svcs[svcKey] = c - 1
		}
	}
}

// Summary computes the PodHealthSummary and distinct active host Node names for
// an InferenceDeployment directly from memory without touching the APIServer or
// scanning unrelated Pods in the namespace.
func (p *PodHealthIndex) Summary(namespace, svcName string) (PodHealthSummary, []string) {
	if p == nil {
		return PodHealthSummary{}, nil
	}
	svcKey := types.NamespacedName{Namespace: namespace, Name: svcName}

	p.mu.RLock()
	defer p.mu.RUnlock()

	bucket := p.byService[svcKey]
	if bucket == nil {
		return PodHealthSummary{}, nil
	}
	var summary PodHealthSummary
	// Iterate deterministically over pod names when picking FailureCategory/UnschedulableMessage.
	var failedPodName string
	var unschedPodName string
	for podName, e := range bucket.pods {
		if e.isolated {
			summary.IsolatedPods++
		}
		if e.preempting {
			summary.Preempting = true
		}
		if e.unschedulable && (unschedPodName == "" || podName < unschedPodName) {
			unschedPodName = podName
			summary.Unschedulable = true
			summary.UnschedulableMessage = e.unschedulableMessage
		}
		if e.failureCategory != "" && (failedPodName == "" || podName < failedPodName) {
			failedPodName = podName
			summary.FailureCategory = e.failureCategory
			summary.FailureMessage = e.failureMessage
		}
	}
	nodes := make([]string, 0, len(bucket.hostNodes))
	for n := range bucket.hostNodes {
		nodes = append(nodes, n)
	}
	slices.Sort(nodes)
	return summary, nodes
}

// ServicesOnNode returns all InferenceDeployments currently hosting active Pods on nodeName in O(k).
func (p *PodHealthIndex) ServicesOnNode(nodeName string) []types.NamespacedName {
	if p == nil || nodeName == "" {
		return nil
	}
	p.mu.RLock()
	defer p.mu.RUnlock()

	svcs := p.nodeToSvcs[nodeName]
	if len(svcs) == 0 {
		return nil
	}
	out := make([]types.NamespacedName, 0, len(svcs))
	for k := range svcs {
		out = append(out, k)
	}
	return out
}

func extractPodHealthEntry(pod *corev1.Pod) podHealthEntry {
	unsched, unschedMsg := podUnschedulable(pod)
	entry := podHealthEntry{
		nodeName:             pod.Spec.NodeName,
		active:               isActiveWorkloadPod(pod),
		isolated:             pod.Labels[v1.LabelIsolate] == labelTrue,
		preempting:           podDisruptionTarget(pod),
		unschedulable:        unsched,
		unschedulableMessage: unschedMsg,
	}
	if pod.DeletionTimestamp.IsZero() {
		entry.failureCategory, entry.failureMessage = diagnosePodContainers(pod)
	}
	return entry
}
