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

	"k8s.io/apimachinery/pkg/types"
)

const defaultFingerprintCacheCapacity = 16_384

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

// FingerprintCache memoizes the last applied desired-state Fingerprint per object UID
// and tracks external child drift marks so mutated child objects bypass AnnotationSpecHash
// shortcuts and self-heal immediately via Server-Side Apply.
type FingerprintCache struct {
	mu       sync.RWMutex
	capacity int
	entries  map[types.UID]Fingerprint
	drifted  map[types.UID]struct{}
}

// NewFingerprintCache constructs a bounded FingerprintCache.
func NewFingerprintCache() *FingerprintCache {
	return NewFingerprintCacheWithCapacity(defaultFingerprintCacheCapacity)
}

// NewFingerprintCacheWithCapacity constructs a bounded FingerprintCache with the given capacity.
func NewFingerprintCacheWithCapacity(capacity int) *FingerprintCache {
	if capacity <= 0 {
		capacity = defaultFingerprintCacheCapacity
	}
	return &FingerprintCache{
		capacity: capacity,
		entries:  make(map[types.UID]Fingerprint),
		drifted:  make(map[types.UID]struct{}),
	}
}

// Matches reports whether uid was already applied with fp.
func (f *FingerprintCache) Matches(uid types.UID, fp Fingerprint) bool {
	if f == nil || uid == "" || fp.IsZero() {
		return false
	}
	f.mu.RLock()
	got, ok := f.entries[uid]
	f.mu.RUnlock()
	return ok && got == fp
}

// Set records fp as successfully applied for uid.
func (f *FingerprintCache) Set(uid types.UID, fp Fingerprint) {
	if f == nil || uid == "" || fp.IsZero() {
		return
	}
	f.mu.Lock()
	if _, exists := f.entries[uid]; !exists && len(f.entries) >= f.capacity {
		for k := range f.entries {
			delete(f.entries, k)
			if len(f.entries) < f.capacity {
				break
			}
		}
	}
	f.entries[uid] = fp
	f.mu.Unlock()
}

// Invalidate drops the cached fingerprint for uid.
func (f *FingerprintCache) Invalidate(uid types.UID) {
	if f == nil || uid == "" {
		return
	}
	f.mu.Lock()
	delete(f.entries, uid)
	f.mu.Unlock()
}

// MarkDrift invalidates uid's cached fingerprint AND records a drift flag so the next
// reconcile bypasses AnnotationSpecHash shortcuts and forcibly heals external child drift.
func (f *FingerprintCache) MarkDrift(uid types.UID) {
	if f == nil || uid == "" {
		return
	}
	f.mu.Lock()
	delete(f.entries, uid)
	if len(f.drifted) >= f.capacity {
		for k := range f.drifted {
			delete(f.drifted, k)
			if len(f.drifted) < f.capacity {
				break
			}
		}
	}
	f.drifted[uid] = struct{}{}
	f.mu.Unlock()
}

// ConsumeDrift reports and clears whether uid had external child drift marked.
func (f *FingerprintCache) ConsumeDrift(uid types.UID) bool {
	if f == nil || uid == "" {
		return false
	}
	f.mu.RLock()
	_, ok := f.drifted[uid]
	f.mu.RUnlock()
	if !ok {
		return false
	}
	f.mu.Lock()
	_, ok = f.drifted[uid]
	delete(f.drifted, uid)
	f.mu.Unlock()
	return ok
}

// ClearAll drops both cached fingerprint and drift marker for uid (used on CR deletion).
func (f *FingerprintCache) ClearAll(uid types.UID) {
	if f == nil || uid == "" {
		return
	}
	f.mu.Lock()
	delete(f.entries, uid)
	delete(f.drifted, uid)
	f.mu.Unlock()
}

// Len returns the current number of cached UID fingerprints.
func (f *FingerprintCache) Len() int {
	if f == nil {
		return 0
	}
	f.mu.RLock()
	n := len(f.entries)
	f.mu.RUnlock()
	return n
}

type deploymentFingerprintInput struct {
	Generation            int64
	PropagatedLabels      map[string]string
	PropagatedAnnotations map[string]string
	EPPEnabled            bool
	GangProvider          string
	CRDPresenceMask       uint8
	AutoStopped           bool
	DefaultPromAddr       string
	DefaultEPPImage       string
	EPPServiceAccountName string
	DefaultGateway        string
	DefaultModelHeader    string
	UseExecPreStop        bool
	OmitDefaultResources  bool
	DefaultWorkerCPU      string
	DefaultWorkerMemory   string
	DefaultShmSize        string
	RequireNonRoot        bool
}

// computeDeploymentFingerprint hashes ONLY inputs that affect rendered child resources.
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
	writeBool(in.EPPEnabled)
	writeStr(in.GangProvider)
	writeInt(int64(in.CRDPresenceMask))
	writeStr(in.DefaultPromAddr)
	writeStr(in.DefaultEPPImage)
	writeStr(in.EPPServiceAccountName)
	writeStr(in.DefaultGateway)
	writeStr(in.DefaultModelHeader)
	writeBool(in.AutoStopped)
	writeBool(in.UseExecPreStop)
	writeBool(in.OmitDefaultResources)
	writeStr(in.DefaultWorkerCPU)
	writeStr(in.DefaultWorkerMemory)
	writeStr(in.DefaultShmSize)
	writeBool(in.RequireNonRoot)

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
