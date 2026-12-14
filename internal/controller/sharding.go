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
	"hash/fnv"
	"strconv"
	"strings"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// ResolveShardID determines the active shard index. When configuredShardID < 0
// (StatefulSet auto-ordinal mode), it parses the trailing "-<ordinal>" suffix
// from podName (e.g. "infersvc-2" -> 2), falling back to 0.
func ResolveShardID(configuredShardID int, podName string) int {
	if configuredShardID >= 0 {
		return configuredShardID
	}
	idx := strings.LastIndex(podName, "-")
	if idx < 0 || idx == len(podName)-1 {
		return 0
	}
	ord, err := strconv.Atoi(podName[idx+1:])
	if err != nil || ord < 0 {
		return 0
	}
	return ord
}

// OwnsShard returns true if (namespace, name) hashes to shardID under totalShards.
// When totalShards <= 1, every object is owned by the single manager.
func OwnsShard(namespace, name string, shardID, totalShards int) bool {
	if totalShards <= 1 {
		return true
	}
	if shardID < 0 || shardID >= totalShards {
		return false
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(namespace))
	_, _ = h.Write([]byte{'/'})
	_, _ = h.Write([]byte(name))
	return int(h.Sum32()%uint32(totalShards)) == shardID
}

// shardPredicate filters reconciled objects to a deterministic horizontal shard
// using their (namespace, name).
func shardPredicate(shardID, totalShards int) predicate.Predicate {
	return shardPredicateForKey(shardID, totalShards, func(obj client.Object) (string, string) {
		return obj.GetNamespace(), obj.GetName()
	})
}

// shardPredicateForKey filters reconciled objects using a custom sharding key
// (for example, sharding LoRABinding by its target base InferenceService so all
// bindings for a base co-locate on the same manager shard).
func shardPredicateForKey(
	shardID, totalShards int,
	keyFn func(client.Object) (namespace, name string),
) predicate.Predicate {
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		if obj == nil {
			return false
		}
		ns, name := keyFn(obj)
		return OwnsShard(ns, name, shardID, totalShards)
	})
}

// filterRequestsByShard drops reconcile requests that do not belong to (shardID, totalShards).
func filterRequestsByShard(reqs []reconcile.Request, shardID, totalShards int) []reconcile.Request {
	if totalShards <= 1 || len(reqs) == 0 {
		return reqs
	}
	out := make([]reconcile.Request, 0, len(reqs))
	for _, r := range reqs {
		if OwnsShard(r.Namespace, r.Name, shardID, totalShards) {
			out = append(out, r)
		}
	}
	return out
}
