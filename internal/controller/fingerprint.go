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
	"encoding/hex"
	"hash/fnv"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"k8s.io/apimachinery/pkg/types"
)

const (
	defaultFingerprintCacheCapacity = 100_000
	fingerprintShardCount           = 64
	fingerprintShardMask            = fingerprintShardCount - 1
)

// Fingerprint is a compact, allocation-free 128-bit digest of desired-state inputs.
type Fingerprint [16]byte

// Hex returns the lowercase 32-char hexadecimal encoding of f.
func (f Fingerprint) Hex() string {
	return hex.EncodeToString(f[:])
}

// IsZero reports whether f is the zero digest.
func (f Fingerprint) IsZero() bool {
	return f == Fingerprint{}
}

type sieveSlot struct {
	uid     types.UID
	fp      Fingerprint
	visited atomic.Bool
	inUse   bool
}

type fingerprintShard struct {
	mu       sync.RWMutex
	capacity int
	hand     int
	slots    []sieveSlot
	index    map[types.UID]int
	drifted  map[types.UID]struct{}
	freeList []int
}

// FingerprintCache memoizes the last applied desired-state Fingerprint per object UID
// across 64 concurrent shards using the pointer-free SIEVE replacement algorithm.
// Read hits acquire only an RLock and set an atomic visited bit (zero linked-list
// mutation, zero GC pointer scanning, linear multi-core scalability).
// It also tracks external child drift marks so mutated child objects bypass
// AnnotationSpecHash shortcuts and self-heal immediately via Server-Side Apply.
type FingerprintCache struct {
	shards [fingerprintShardCount]fingerprintShard
}

// NewFingerprintCache constructs a bounded 64-shard SIEVE cache (default 100,000 entries).
func NewFingerprintCache() *FingerprintCache {
	return NewFingerprintCacheWithCapacity(defaultFingerprintCacheCapacity)
}

// NewFingerprintCacheWithCapacity constructs a bounded 64-shard SIEVE cache with total capacity.
func NewFingerprintCacheWithCapacity(capacity int) *FingerprintCache {
	if capacity <= 0 {
		capacity = defaultFingerprintCacheCapacity
	}
	perShard := max((capacity+fingerprintShardCount-1)/fingerprintShardCount, 2)
	fc := &FingerprintCache{}
	for i := range fc.shards {
		fc.shards[i].capacity = perShard
		fc.shards[i].index = make(map[types.UID]int)
		fc.shards[i].drifted = make(map[types.UID]struct{})
	}
	return fc
}

func (f *FingerprintCache) shardFor(uid types.UID) *fingerprintShard {
	h := fnvOffset32
	for i := 0; i < len(uid); i++ {
		h ^= uint32(uid[i])
		h *= fnvPrime32
	}
	return &f.shards[h&fingerprintShardMask]
}

// Matches reports whether uid was already applied with fp (RLock + atomic visited bit).
func (f *FingerprintCache) Matches(uid types.UID, fp Fingerprint) bool {
	if f == nil || uid == "" || fp.IsZero() {
		return false
	}
	s := f.shardFor(uid)
	s.mu.RLock()
	idx, ok := s.index[uid]
	if !ok {
		s.mu.RUnlock()
		return false
	}
	if s.slots[idx].fp != fp {
		s.mu.RUnlock()
		return false
	}
	if !s.slots[idx].visited.Load() {
		s.slots[idx].visited.Store(true)
	}
	s.mu.RUnlock()
	return true
}

// Set records fp as successfully applied for uid.
func (f *FingerprintCache) Set(uid types.UID, fp Fingerprint) {
	if f == nil || uid == "" || fp.IsZero() {
		return
	}
	s := f.shardFor(uid)
	s.mu.Lock()
	defer s.mu.Unlock()

	if idx, ok := s.index[uid]; ok {
		s.slots[idx].fp = fp
		s.slots[idx].visited.Store(true)
		return
	}

	var slotIdx int
	switch {
	case len(s.freeList) > 0:
		n := len(s.freeList) - 1
		slotIdx = s.freeList[n]
		s.freeList = s.freeList[:n]
	case len(s.slots) < s.capacity:
		slotIdx = len(s.slots)
		s.slots = append(s.slots, sieveSlot{})
	default:
		// SIEVE eviction sweep: advance hand until finding an unvisited slot.
		for {
			if s.hand >= len(s.slots) {
				s.hand = 0
			}
			cur := &s.slots[s.hand]
			if !cur.inUse {
				slotIdx = s.hand
				s.hand++
				break
			}
			if cur.visited.Load() {
				cur.visited.Store(false)
				s.hand++
				continue
			}
			delete(s.index, cur.uid)
			slotIdx = s.hand
			s.hand++
			break
		}
	}

	s.slots[slotIdx].uid = uid
	s.slots[slotIdx].fp = fp
	s.slots[slotIdx].visited.Store(false)
	s.slots[slotIdx].inUse = true
	s.index[uid] = slotIdx
}

// Invalidate drops the cached fingerprint for uid (on error or deletion).
func (f *FingerprintCache) Invalidate(uid types.UID) {
	if f == nil || uid == "" {
		return
	}
	s := f.shardFor(uid)
	s.mu.Lock()
	if idx, ok := s.index[uid]; ok {
		delete(s.index, uid)
		s.slots[idx].uid = ""
		s.slots[idx].fp = Fingerprint{}
		s.slots[idx].visited.Store(false)
		s.slots[idx].inUse = false
		s.freeList = append(s.freeList, idx)
	}
	s.mu.Unlock()
}

// MarkDrift invalidates uid's cached fingerprint AND records a drift flag so the next
// reconcile bypasses AnnotationSpecHash shortcuts and forcibly heals external child drift.
func (f *FingerprintCache) MarkDrift(uid types.UID) {
	if f == nil || uid == "" {
		return
	}
	s := f.shardFor(uid)
	s.mu.Lock()
	if idx, ok := s.index[uid]; ok {
		delete(s.index, uid)
		s.slots[idx].uid = ""
		s.slots[idx].fp = Fingerprint{}
		s.slots[idx].visited.Store(false)
		s.slots[idx].inUse = false
		s.freeList = append(s.freeList, idx)
	}
	if len(s.drifted) >= s.capacity {
		for k := range s.drifted {
			delete(s.drifted, k)
			if len(s.drifted) < s.capacity {
				break
			}
		}
	}
	s.drifted[uid] = struct{}{}
	s.mu.Unlock()
}

// ConsumeDrift reports and clears whether uid had external child drift marked.
func (f *FingerprintCache) ConsumeDrift(uid types.UID) bool {
	if f == nil || uid == "" {
		return false
	}
	s := f.shardFor(uid)
	s.mu.RLock()
	_, ok := s.drifted[uid]
	s.mu.RUnlock()
	if !ok {
		return false
	}
	s.mu.Lock()
	_, ok = s.drifted[uid]
	delete(s.drifted, uid)
	s.mu.Unlock()
	return ok
}

// ClearAll drops both cached fingerprint and drift marker for uid (used on CR deletion).
func (f *FingerprintCache) ClearAll(uid types.UID) {
	if f == nil || uid == "" {
		return
	}
	s := f.shardFor(uid)
	s.mu.Lock()
	if idx, ok := s.index[uid]; ok {
		delete(s.index, uid)
		s.slots[idx].uid = ""
		s.slots[idx].fp = Fingerprint{}
		s.slots[idx].visited.Store(false)
		s.slots[idx].inUse = false
		s.freeList = append(s.freeList, idx)
	}
	delete(s.drifted, uid)
	s.mu.Unlock()
}

// Len returns the current number of cached UID fingerprints across all shards.
func (f *FingerprintCache) Len() int {
	if f == nil {
		return 0
	}
	total := 0
	for i := range f.shards {
		f.shards[i].mu.RLock()
		total += len(f.shards[i].index)
		f.shards[i].mu.RUnlock()
	}
	return total
}

type deploymentFingerprintInput struct {
	Generation            int64
	PropagatedLabels      map[string]string
	PropagatedAnnotations map[string]string
	ModelPVC              string
	ModelSubPath          string
	ModelMountPath        string
	ModelOCIImage         string
	ModelDigest           string
	Flavor                string
	FlavorRV              string
	ExtraFlavorLabelKey   string
	EPPMode               string
	GangProvider          string
	AutoStopped           bool
	CacheReady            bool
	DefaultPromAddr       string
	DefaultGateway        string
	DefaultModelHeader    string
}

// computeDeploymentFingerprint hashes ONLY inputs that affect rendered child resources
// (specifically excluding high-frequency non-propagated annotations such as
// inference.scclabs.dev/last-active-at so activity heartbeats never bust the cache).
func computeDeploymentFingerprint(in deploymentFingerprintInput) Fingerprint {
	h := fnv.New128a()
	var buf [32]byte
	writeSep := func() { _, _ = h.Write([]byte{'|'}) }
	writeStr := func(s string) {
		_, _ = h.Write([]byte(s))
		writeSep()
	}
	writeInt := func(v int64) {
		_, _ = h.Write(strconv.AppendInt(buf[:0], v, 10))
		writeSep()
	}
	writeBool := func(b bool) {
		if b {
			_, _ = h.Write([]byte{'1'})
		} else {
			_, _ = h.Write([]byte{'0'})
		}
		writeSep()
	}

	writeInt(in.Generation)
	writeStr(in.ModelPVC)
	writeStr(in.ModelSubPath)
	writeStr(in.ModelMountPath)
	writeStr(in.ModelOCIImage)
	writeStr(in.ModelDigest)
	writeStr(in.Flavor)
	writeStr(in.FlavorRV)
	writeStr(in.ExtraFlavorLabelKey)
	writeStr(in.EPPMode)
	writeStr(in.GangProvider)
	writeStr(in.DefaultPromAddr)
	writeStr(in.DefaultGateway)
	writeStr(in.DefaultModelHeader)
	writeBool(in.AutoStopped)
	writeBool(in.CacheReady)

	writeSortedMap := func(m map[string]string) {
		if len(m) == 0 {
			writeSep()
			return
		}
		keys := make([]string, 0, len(m))
		for k := range m {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			_, _ = h.Write([]byte(k))
			_, _ = h.Write([]byte{'='})
			_, _ = h.Write([]byte(m[k]))
			_, _ = h.Write([]byte{';'})
		}
		writeSep()
	}
	writeSortedMap(in.PropagatedLabels)
	writeSortedMap(in.PropagatedAnnotations)

	var out Fingerprint
	h.Sum(out[:0])
	return out
}

type routeFingerprintInput struct {
	Generation          int64
	FailoverActive      bool
	FallbackPort        int32
	FallbackBackendKind string
	DefaultGateway      string
	DefaultModelHeader  string
	BackendPorts        map[string]int32
	BackendKinds        map[string]string
	InactiveMirrors     map[string]bool
}

func computeRouteFingerprint(in routeFingerprintInput) Fingerprint {
	h := fnv.New128a()
	var buf [32]byte
	writeSep := func() { _, _ = h.Write([]byte{'|'}) }
	writeStr := func(s string) {
		_, _ = h.Write([]byte(s))
		writeSep()
	}
	writeInt := func(v int64) {
		_, _ = h.Write(strconv.AppendInt(buf[:0], v, 10))
		writeSep()
	}
	writeInt(in.Generation)
	if in.FailoverActive {
		writeStr("1")
	} else {
		writeStr("0")
	}
	writeInt(int64(in.FallbackPort))
	writeStr(in.FallbackBackendKind)
	writeStr(in.DefaultGateway)
	writeStr(in.DefaultModelHeader)

	if len(in.BackendPorts) > 0 {
		keys := make([]string, 0, len(in.BackendPorts))
		for k := range in.BackendPorts {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			_, _ = h.Write([]byte(k))
			_, _ = h.Write([]byte{'='})
			_, _ = h.Write(strconv.AppendInt(buf[:0], int64(in.BackendPorts[k]), 10))
			_, _ = h.Write([]byte{';'})
		}
	}
	writeSep()

	if len(in.BackendKinds) > 0 {
		keys := make([]string, 0, len(in.BackendKinds))
		for k := range in.BackendKinds {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			_, _ = h.Write([]byte(k))
			_, _ = h.Write([]byte{'='})
			_, _ = h.Write([]byte(in.BackendKinds[k]))
			_, _ = h.Write([]byte{';'})
		}
	}
	writeSep()

	if len(in.InactiveMirrors) > 0 {
		keys := make([]string, 0, len(in.InactiveMirrors))
		for k, inactive := range in.InactiveMirrors {
			if inactive {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		for _, k := range keys {
			_, _ = h.Write([]byte(k))
			_, _ = h.Write([]byte{';'})
		}
	}
	writeSep()

	var out Fingerprint
	h.Sum(out[:0])
	return out
}
