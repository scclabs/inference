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
	"sync/atomic"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

const (
	podIndexShardCount = 64
	podIndexShardMask  = podIndexShardCount - 1
)

type podHealthEntry struct {
	nodeName             string
	active               bool
	terminating          bool
	phase                corev1.PodPhase
	ready                bool
	isolated             bool
	preempting           bool
	unschedulable        bool
	unschedulableMessage string
	failureCategory      string
	failureMessage       string
	startingStep         string
}

type servicePodBucket struct {
	pods               map[string]podHealthEntry
	hostNodes          map[string]int
	totalCount         int32
	pendingCount       int32
	runningCount       int32
	readyCount         int32
	failedPhaseCount   int32
	isolatedCount      int32
	preemptingCount    int32
	unschedulableCount int32
	failedCount        int32
	startingCount      int32
}

type podIndexShard struct {
	mu        sync.RWMutex
	byService map[types.NamespacedName]*servicePodBucket
}

// PodHealthIndex maintains a 64-shard O(1) in-memory projection of managed workload Pod
// diagnosis, isolation, preemption, and host-node placement, plus a reverse index
// from Node name to hosted InferenceDeployments for instant hardware fault notification.
type PodHealthIndex struct {
	shards [podIndexShardCount]podIndexShard

	// podMu guards podToSvc (written only by the Pod informer event handler).
	podMu    sync.RWMutex
	podToSvc map[types.NamespacedName]types.NamespacedName

	// nodeMu guards nodeToSvcs reverse index.
	nodeMu     sync.RWMutex
	nodeToSvcs map[string]map[types.NamespacedName]int

	initialized atomic.Bool
}

// NewPodHealthIndex constructs an empty 64-shard PodHealthIndex.
func NewPodHealthIndex() *PodHealthIndex {
	idx := &PodHealthIndex{
		podToSvc:   make(map[types.NamespacedName]types.NamespacedName),
		nodeToSvcs: make(map[string]map[types.NamespacedName]int),
	}
	for i := range idx.shards {
		idx.shards[i].byService = make(map[types.NamespacedName]*servicePodBucket)
	}
	return idx
}

func (p *PodHealthIndex) shardFor(svcKey types.NamespacedName) *podIndexShard {
	h := fnvOffset32
	for i := 0; i < len(svcKey.Namespace); i++ {
		h ^= uint32(svcKey.Namespace[i])
		h *= fnvPrime32
	}
	h ^= uint32('/')
	h *= fnvPrime32
	for i := 0; i < len(svcKey.Name); i++ {
		h ^= uint32(svcKey.Name[i])
		h *= fnvPrime32
	}
	return &p.shards[h&podIndexShardMask]
}

// MarkInitialized flags that the Pod informer cache has synced and populated the index.
func (p *PodHealthIndex) MarkInitialized() {
	if p == nil {
		return
	}
	p.initialized.Store(true)
}

// IsInitialized reports whether the index has completed initial cache sync.
func (p *PodHealthIndex) IsInitialized() bool {
	if p == nil {
		return false
	}
	return p.initialized.Load()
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

	p.podMu.Lock()
	prevSvc, existed := p.podToSvc[podKey]
	p.podToSvc[podKey] = svcKey
	p.podMu.Unlock()

	if existed && prevSvc != svcKey {
		p.removePod(prevSvc, pod.Name)
	}

	s := p.shardFor(svcKey)
	s.mu.Lock()
	bucket := s.byService[svcKey]
	if bucket == nil {
		bucket = &servicePodBucket{
			pods:      make(map[string]podHealthEntry),
			hostNodes: make(map[string]int),
		}
		s.byService[svcKey] = bucket
	}
	var oldNode, newNode string
	if prev, ok := bucket.pods[pod.Name]; ok {
		adjustBucketCounters(bucket, prev, -1)
		if prev.active && prev.nodeName != "" {
			oldNode = prev.nodeName
			decrementBucketNode(bucket, prev.nodeName)
		}
	}
	bucket.pods[pod.Name] = entry
	adjustBucketCounters(bucket, entry, +1)
	if entry.active && entry.nodeName != "" {
		newNode = entry.nodeName
		bucket.hostNodes[entry.nodeName]++
	}
	s.mu.Unlock()

	if oldNode != newNode {
		p.updateNodeReverseIndex(svcKey, oldNode, newNode)
	}
}

// Delete removes a Pod from the index in O(1).
func (p *PodHealthIndex) Delete(pod *corev1.Pod) {
	if p == nil || pod == nil {
		return
	}
	podKey := types.NamespacedName{Namespace: pod.Namespace, Name: pod.Name}

	p.podMu.Lock()
	svcKey, ok := p.podToSvc[podKey]
	delete(p.podToSvc, podKey)
	p.podMu.Unlock()

	if !ok {
		if svcName := pod.Labels[v1.LabelDeployment]; svcName != "" {
			svcKey = types.NamespacedName{Namespace: pod.Namespace, Name: svcName}
		} else {
			return
		}
	}
	p.removePod(svcKey, pod.Name)
}

func (p *PodHealthIndex) removePod(svcKey types.NamespacedName, podName string) {
	s := p.shardFor(svcKey)
	s.mu.Lock()
	bucket := s.byService[svcKey]
	if bucket == nil {
		s.mu.Unlock()
		return
	}
	prev, ok := bucket.pods[podName]
	if !ok {
		s.mu.Unlock()
		return
	}
	adjustBucketCounters(bucket, prev, -1)
	var oldNode string
	if prev.active && prev.nodeName != "" {
		oldNode = prev.nodeName
		decrementBucketNode(bucket, prev.nodeName)
	}
	delete(bucket.pods, podName)
	if len(bucket.pods) == 0 {
		delete(s.byService, svcKey)
	}
	s.mu.Unlock()

	if oldNode != "" {
		p.updateNodeReverseIndex(svcKey, oldNode, "")
	}
}

func adjustBucketCounters(bucket *servicePodBucket, e podHealthEntry, delta int32) {
	if !e.terminating {
		bucket.totalCount += delta
		switch e.phase {
		case corev1.PodPending:
			bucket.pendingCount += delta
		case corev1.PodRunning:
			bucket.runningCount += delta
			if e.ready {
				bucket.readyCount += delta
			}
		case corev1.PodFailed:
			bucket.failedPhaseCount += delta
		}
		if e.startingStep != "" {
			bucket.startingCount += delta
		}
	}
	if e.isolated {
		bucket.isolatedCount += delta
	}
	if e.preempting {
		bucket.preemptingCount += delta
	}
	if e.unschedulable {
		bucket.unschedulableCount += delta
	}
	if e.failureCategory != "" {
		bucket.failedCount += delta
	}
}

func decrementBucketNode(bucket *servicePodBucket, nodeName string) {
	if c := bucket.hostNodes[nodeName]; c <= 1 {
		delete(bucket.hostNodes, nodeName)
	} else {
		bucket.hostNodes[nodeName] = c - 1
	}
}

func (p *PodHealthIndex) updateNodeReverseIndex(svcKey types.NamespacedName, oldNode, newNode string) {
	p.nodeMu.Lock()
	if oldNode != "" {
		if svcs := p.nodeToSvcs[oldNode]; svcs != nil {
			if c := svcs[svcKey]; c <= 1 {
				delete(svcs, svcKey)
				if len(svcs) == 0 {
					delete(p.nodeToSvcs, oldNode)
				}
			} else {
				svcs[svcKey] = c - 1
			}
		}
	}
	if newNode != "" {
		svcs := p.nodeToSvcs[newNode]
		if svcs == nil {
			svcs = make(map[types.NamespacedName]int)
			p.nodeToSvcs[newNode] = svcs
		}
		svcs[svcKey]++
	}
	p.nodeMu.Unlock()
}

// Summary computes the PodHealthSummary and distinct active host Node names for
// an InferenceDeployment directly from the sharded index in O(1) on healthy steady state
// (no pod map iteration when all pods are healthy).
func (p *PodHealthIndex) Summary(namespace, svcName string) (PodHealthSummary, []string) {
	if p == nil {
		return PodHealthSummary{}, nil
	}
	svcKey := types.NamespacedName{Namespace: namespace, Name: svcName}
	s := p.shardFor(svcKey)

	s.mu.RLock()
	defer s.mu.RUnlock()

	bucket := s.byService[svcKey]
	if bucket == nil {
		return PodHealthSummary{}, nil
	}

	summary := PodHealthSummary{
		IsolatedPods:  bucket.isolatedCount,
		Preempting:    bucket.preemptingCount > 0,
		Unschedulable: bucket.unschedulableCount > 0,
	}
	if bucket.totalCount > 0 {
		summary.WorkerSummary = &v1.WorkerSummary{
			Total:   bucket.totalCount,
			Pending: bucket.pendingCount,
			Running: bucket.runningCount,
			Ready:   bucket.readyCount,
			Failed:  bucket.failedPhaseCount,
		}
	}
	// Only iterate pod entries when an unschedulable, failing, or starting pod actually exists.
	if bucket.unschedulableCount > 0 || bucket.failedCount > 0 || bucket.startingCount > 0 {
		var failedPodName string
		var unschedPodName string
		for podName, e := range bucket.pods {
			if e.unschedulable && (unschedPodName == "" || podName < unschedPodName) {
				unschedPodName = podName
				summary.UnschedulableMessage = e.unschedulableMessage
			}
			if e.failureCategory != "" && (failedPodName == "" || podName < failedPodName) {
				failedPodName = podName
				summary.FailureCategory = e.failureCategory
				summary.FailureMessage = e.failureMessage
			}
			if !e.terminating && e.startingStep != "" {
				summary.StartingStep = mergeStartingStep(summary.StartingStep, e.startingStep)
			}
		}
	}

	if len(bucket.hostNodes) == 0 {
		return summary, nil
	}
	nodes := make([]string, 0, len(bucket.hostNodes))
	for n := range bucket.hostNodes {
		nodes = append(nodes, n)
	}
	if len(nodes) > 1 {
		slices.Sort(nodes)
	}
	return summary, nodes
}

// ServicesOnNode returns all InferenceDeployments currently hosting active Pods on nodeName in O(k).
func (p *PodHealthIndex) ServicesOnNode(nodeName string) []types.NamespacedName {
	if p == nil || nodeName == "" {
		return nil
	}
	p.nodeMu.RLock()
	defer p.nodeMu.RUnlock()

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
	terminating := !pod.DeletionTimestamp.IsZero()
	entry := podHealthEntry{
		nodeName:             pod.Spec.NodeName,
		active:               isActiveWorkloadPod(pod),
		terminating:          terminating,
		phase:                pod.Status.Phase,
		ready:                isPodReady(pod),
		isolated:             pod.Labels[v1.LabelIsolate] == labelTrue,
		preempting:           podDisruptionTarget(pod),
		unschedulable:        unsched,
		unschedulableMessage: unschedMsg,
	}
	if !terminating {
		entry.failureCategory, entry.failureMessage = diagnosePodContainers(pod)
		entry.startingStep = derivePodStartingStep(pod)
	}
	return entry
}
