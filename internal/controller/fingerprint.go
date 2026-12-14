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
	"container/list"
	"encoding/hex"
	"hash/fnv"
	"slices"
	"strconv"
	"sync"

	"k8s.io/apimachinery/pkg/types"
)

const defaultFingerprintCacheCapacity = 100_000

type fpEntry struct {
	uid         types.UID
	fingerprint string
}

// FingerprintCache memoizes the last applied desired-state fingerprint per object UID
// in a bounded LRU cache so steady-state reconciles (triggered by status/pod events)
// skip redundant compilation and APIServer writes with O(1) memory overhead.
type FingerprintCache struct {
	mu       sync.Mutex
	capacity int
	entries  map[types.UID]*list.Element
	order    *list.List
}

// NewFingerprintCache constructs a bounded FingerprintCache with default capacity (100,000).
func NewFingerprintCache() *FingerprintCache {
	return NewFingerprintCacheWithCapacity(defaultFingerprintCacheCapacity)
}

// NewFingerprintCacheWithCapacity constructs a bounded FingerprintCache with max capacity.
func NewFingerprintCacheWithCapacity(capacity int) *FingerprintCache {
	if capacity <= 0 {
		capacity = defaultFingerprintCacheCapacity
	}
	return &FingerprintCache{
		capacity: capacity,
		entries:  make(map[types.UID]*list.Element),
		order:    list.New(),
	}
}

// Matches reports whether uid was already applied with fingerprint.
func (f *FingerprintCache) Matches(uid types.UID, fingerprint string) bool {
	if f == nil || uid == "" || fingerprint == "" {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	elem, ok := f.entries[uid]
	if !ok {
		return false
	}
	if elem.Value.(*fpEntry).fingerprint != fingerprint {
		return false
	}
	f.order.MoveToFront(elem)
	return true
}

// Set records fingerprint as successfully applied for uid.
func (f *FingerprintCache) Set(uid types.UID, fingerprint string) {
	if f == nil || uid == "" {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if elem, ok := f.entries[uid]; ok {
		elem.Value.(*fpEntry).fingerprint = fingerprint
		f.order.MoveToFront(elem)
		return
	}
	if f.order.Len() >= f.capacity {
		if oldest := f.order.Back(); oldest != nil {
			f.order.Remove(oldest)
			delete(f.entries, oldest.Value.(*fpEntry).uid)
		}
	}
	elem := f.order.PushFront(&fpEntry{uid: uid, fingerprint: fingerprint})
	f.entries[uid] = elem
}

// Invalidate drops the cached fingerprint for uid (on error, deletion, or owned object drift).
func (f *FingerprintCache) Invalidate(uid types.UID) {
	if f == nil || uid == "" {
		return
	}
	f.mu.Lock()
	if elem, ok := f.entries[uid]; ok {
		f.order.Remove(elem)
		delete(f.entries, uid)
	}
	f.mu.Unlock()
}

// Len returns the current number of cached UID fingerprints.
func (f *FingerprintCache) Len() int {
	if f == nil {
		return 0
	}
	f.mu.Lock()
	n := len(f.entries)
	f.mu.Unlock()
	return n
}

// computeDesiredFingerprint hashes all core inputs that affect rendered child resources
// using zero-allocation FNV-1a 128-bit hashing.
func computeDesiredFingerprint(
	generation int64,
	modelPVC, modelSubPath, modelDigest string,
	instanceType string,
	canaryReady int32,
	cronMin, cronMax int32,
	eppMode string,
) string {
	return computeFullServiceFingerprint(serviceFingerprintInput{
		Generation:     generation,
		ModelPVC:       modelPVC,
		ModelSubPath:   modelSubPath,
		ModelDigest:    modelDigest,
		InstanceType:   instanceType,
		CanaryReady:    canaryReady,
		CronMin:        cronMin,
		CronMax:        cronMax,
		EPPMode:        eppMode,
		IncludeOutputs: true,
	})
}

type serviceFingerprintInput struct {
	Generation      int64
	Labels          map[string]string
	Annotations     map[string]string
	ModelPVC        string
	ModelSubPath    string
	ModelMountPath  string
	ModelDigest     string
	InstanceType    string
	InstanceTypeRV  string
	CanaryReady     int32
	CronMin         int32
	CronMax         int32
	EPPMode         string
	SharedEPP       string
	GangProvider    string
	AutoStopped     bool
	IncludeOutputs  bool
	CacheReady      bool
	DefaultPromAddr string
}

func computeFullServiceFingerprint(in serviceFingerprintInput) string {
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
	writeStr(in.ModelDigest)
	writeStr(in.InstanceType)
	writeStr(in.InstanceTypeRV)
	writeInt(int64(in.CanaryReady))
	writeInt(int64(in.CronMin))
	writeInt(int64(in.CronMax))
	writeStr(in.EPPMode)
	writeStr(in.SharedEPP)
	writeStr(in.GangProvider)
	writeStr(in.DefaultPromAddr)
	writeBool(in.AutoStopped)
	writeBool(in.IncludeOutputs)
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
	writeSortedMap(in.Labels)
	writeSortedMap(in.Annotations)

	var sum [16]byte
	return hex.EncodeToString(h.Sum(sum[:0]))
}
