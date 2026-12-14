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
	"strconv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

const (
	lastAppliedConfigAnnotation = "kubectl.kubernetes.io/last-applied-configuration"
	podServiceIndex             = "metadata.labels.service"
)

// CacheConfig tunes controller-runtime informer cache scope and memory stripping.
type CacheConfig struct {
	// EnableNodeCache attaches a heavily stripped Node informer (<500B/node)
	// for instant O(1) hardware fault healing and Spot preemption detection.
	EnableNodeCache bool
	// WatchNamespaces restricts informer caches to these namespaces when non-empty
	// (enabling least-privilege namespace-scoped Role deployments).
	WatchNamespaces []string
	// ShardID / TotalShards / EnableShardLabelFilter optionally scope CRD informers
	// to objects carrying infer.scclabs.dev/shard=<shardID> for 100k+ linear scaling.
	ShardID                int
	TotalShards            int
	EnableShardLabelFilter bool
}

// CacheOptions restricts the manager's informers to operator-managed workload
// objects (Pods, Deployments, Services, ConfigMaps, PDBs, NetworkPolicies, Nodes)
// and strips ManagedFields, last-applied-configuration annotations, and heavy
// unused Pod/Deployment/Node fields to minimize cluster-scale RSS.
func CacheOptions() cache.Options {
	return CacheOptionsWithConfig(CacheConfig{EnableNodeCache: true})
}

// CacheOptionsWithConfig builds CacheOptions parameterized by CacheConfig.
func CacheOptionsWithConfig(cfg CacheConfig) cache.Options {
	managedSelector := managedPodSelector()
	byObject := map[client.Object]cache.ByObject{
		&corev1.Pod{}: {
			Label:     managedSelector,
			Transform: transformCachedPod,
		},
		&appsv1.Deployment{}: {
			Label:     managedSelector,
			Transform: transformCachedDeployment,
		},
		&corev1.Service{}: {
			Label:     managedSelector,
			Transform: stripCacheMetadata,
		},
		&corev1.ConfigMap{}: {
			Label:     managedSelector,
			Transform: stripCacheMetadata,
		},
		&policyv1.PodDisruptionBudget{}: {
			Label:     managedSelector,
			Transform: stripCacheMetadata,
		},
		&networkingv1.NetworkPolicy{}: {
			Label:     managedSelector,
			Transform: stripCacheMetadata,
		},
		&discoveryv1.EndpointSlice{}: {
			Label:     serviceEndpointSliceSelector(),
			Transform: stripCacheMetadata,
		},
	}
	if cfg.EnableNodeCache {
		byObject[&corev1.Node{}] = cache.ByObject{
			Transform: transformCachedNode,
		}
	}
	if cfg.EnableShardLabelFilter && cfg.TotalShards > 1 {
		req, err := labels.NewRequirement(v1.LabelShard, selection.Equals, []string{strconv.Itoa(cfg.ShardID)})
		if err == nil {
			shardSel := labels.NewSelector().Add(*req)
			byObject[&v1.InferenceService{}] = cache.ByObject{Label: shardSel, Transform: stripCacheMetadata}
			byObject[&v1.LoRABinding{}] = cache.ByObject{Label: shardSel, Transform: stripCacheMetadata}
			byObject[&v1.ModelRoute{}] = cache.ByObject{Label: shardSel, Transform: stripCacheMetadata}
			byObject[&v1.RolloutChannel{}] = cache.ByObject{Label: shardSel, Transform: stripCacheMetadata}
		}
	}

	opts := cache.Options{
		DefaultTransform: stripCacheMetadata,
		ByObject:         byObject,
	}
	if len(cfg.WatchNamespaces) > 0 {
		nsMap := make(map[string]cache.Config, len(cfg.WatchNamespaces))
		for _, ns := range cfg.WatchNamespaces {
			nsMap[ns] = cache.Config{}
		}
		opts.DefaultNamespaces = nsMap
	}
	return opts
}

func stripCacheMetadata(obj any) (any, error) {
	if metaObj, ok := obj.(metav1.Object); ok {
		metaObj.SetManagedFields(nil)
		if ann := metaObj.GetAnnotations(); len(ann) > 0 {
			if _, hasLastApplied := ann[lastAppliedConfigAnnotation]; hasLastApplied {
				delete(ann, lastAppliedConfigAnnotation)
				if len(ann) == 0 {
					metaObj.SetAnnotations(nil)
				} else {
					metaObj.SetAnnotations(ann)
				}
			}
		}
	}
	return obj, nil
}

// transformCachedPod discards heavy PodSpec fields (containers, env, volumes) and
// retains only NodeName, Phase, Conditions (for DisruptionTarget), and ContainerStatuses
// needed for failure diagnosis and hardware fault healing.
func transformCachedPod(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return stripCacheMetadata(obj)
	}
	pod.ManagedFields = nil
	pod.Annotations = nil
	pod.OwnerReferences = nil
	pod.Finalizers = nil
	nodeName := pod.Spec.NodeName
	pod.Spec = corev1.PodSpec{NodeName: nodeName}

	var keptConds []corev1.PodCondition
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue {
			keptConds = append(keptConds, corev1.PodCondition{Type: c.Type, Status: c.Status, Reason: c.Reason})
		}
	}
	pod.Status = corev1.PodStatus{
		Phase:                 pod.Status.Phase,
		Conditions:            keptConds,
		InitContainerStatuses: trimContainerStatuses(pod.Status.InitContainerStatuses),
		ContainerStatuses:     trimContainerStatuses(pod.Status.ContainerStatuses),
	}
	return pod, nil
}

func trimContainerStatuses(in []corev1.ContainerStatus) []corev1.ContainerStatus {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.ContainerStatus, 0, len(in))
	for _, cs := range in {
		if cs.State.Waiting == nil && cs.State.Terminated == nil && cs.LastTerminationState.Terminated == nil {
			continue
		}
		out = append(out, corev1.ContainerStatus{
			Name:                 cs.Name,
			Ready:                cs.Ready,
			State:                cs.State,
			LastTerminationState: cs.LastTerminationState,
		})
	}
	return out
}

// transformCachedDeployment discards the heavy PodTemplateSpec from cached
// Deployments, keeping metadata (including AnnotationSpecHash), Replicas, and Status.
func transformCachedDeployment(obj any) (any, error) {
	dep, ok := obj.(*appsv1.Deployment)
	if !ok {
		return stripCacheMetadata(obj)
	}
	_, _ = stripCacheMetadata(dep)
	dep.Spec.Template = corev1.PodTemplateSpec{}
	return dep, nil
}

func managedPodSelector() labels.Selector {
	requirement, err := labels.NewRequirement(v1.LabelManagedBy, selection.Equals, []string{v1.ManagedBy})
	if err != nil {
		panic("build managed Pod selector: " + err.Error())
	}
	return labels.NewSelector().Add(*requirement)
}

func serviceEndpointSliceSelector() labels.Selector {
	requirement, err := labels.NewRequirement(v1.LabelService, selection.Exists, nil)
	if err != nil {
		panic("build EndpointSlice selector: " + err.Error())
	}
	return labels.NewSelector().Add(*requirement)
}

func indexPodService(obj client.Object) []string {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}
	svcName := pod.Labels[v1.LabelService]
	if svcName == "" {
		return nil
	}
	return []string{pod.Namespace + "/" + svcName}
}

// workloadPodPredicate keeps Pod event noise out of the reconcile queue while waking
// the InferenceService when workload Pods change phase, fail/crash, get disrupted,
// or are isolated for hardware faults.
func workloadPodPredicate() predicate.Predicate {
	return workloadPodPredicateWithIndex(nil)
}

// workloadPodPredicateWithIndex keeps PodHealthIndex continuously updated in O(1)
// while filtering reconcile wakeups to meaningful Pod health transitions.
func workloadPodPredicateWithIndex(idx *PodHealthIndex) predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			if pod, ok := e.Object.(*corev1.Pod); ok {
				idx.Upsert(pod)
			}
			return isWorkloadPod(e.Object)
		},
		DeleteFunc: func(e event.DeleteEvent) bool {
			if pod, ok := e.Object.(*corev1.Pod); ok {
				idx.Delete(pod)
			}
			return isWorkloadPod(e.Object)
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			if pod, ok := e.ObjectNew.(*corev1.Pod); ok {
				idx.Upsert(pod)
			}
			return isWorkloadPod(e.ObjectNew) && podHealthChanged(e.ObjectOld, e.ObjectNew)
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func isWorkloadPod(obj client.Object) bool {
	podLabels := obj.GetLabels()
	return podLabels[v1.LabelService] != "" && inferpack.IsWorkloadRole(podLabels[v1.LabelRole])
}

func podHealthChanged(oldObject, newObject client.Object) bool {
	oldPod, ok := oldObject.(*corev1.Pod)
	if !ok {
		return false
	}
	newPod, ok := newObject.(*corev1.Pod)
	if !ok {
		return false
	}
	if oldPod.Status.Phase != newPod.Status.Phase ||
		oldPod.Spec.NodeName != newPod.Spec.NodeName ||
		oldPod.Labels[v1.LabelIsolate] != newPod.Labels[v1.LabelIsolate] ||
		oldPod.Labels[v1.LabelServing] != newPod.Labels[v1.LabelServing] {
		return true
	}
	if !equality.Semantic.DeepEqual(oldPod.Status.ContainerStatuses, newPod.Status.ContainerStatuses) ||
		!equality.Semantic.DeepEqual(oldPod.Status.InitContainerStatuses, newPod.Status.InitContainerStatuses) {
		return true
	}
	return podDisruptionTarget(oldPod) != podDisruptionTarget(newPod)
}

func podDisruptionTarget(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// servicesForPod maps a Pod back to the InferenceService in its namespace that
// carries its name in LabelService, filtered by horizontal shard ownership.
func (r *InferenceServiceReconciler) servicesForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	name := obj.GetLabels()[v1.LabelService]
	if name == "" {
		return nil
	}
	if !OwnsShard(obj.GetNamespace(), name, r.ShardID, r.TotalShards) {
		return nil
	}
	log := logf.FromContext(ctx)
	log.V(1).Info("Queued InferenceService for workload Pod event",
		"namespace", obj.GetNamespace(), "pod", obj.GetName(), "service", name)
	return []reconcile.Request{{
		NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name},
	}}
}
