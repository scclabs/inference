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
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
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

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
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
	// to objects carrying inference.scclabs.dev/shard=<shardID> for 100k+ linear scaling.
	ShardID                int
	TotalShards            int
	EnableShardLabelFilter bool
}

// CacheOptions restricts the manager's informers to operator-managed workload
// objects (Pods, Deployments, Services, PDBs, NetworkPolicies, Nodes)
// and strips ManagedFields, last-applied-configuration annotations, and heavy
// unused Pod/Deployment/Node fields to minimize cluster-scale RSS.
func CacheOptions(cfg CacheConfig) cache.Options {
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
		&policyv1.PodDisruptionBudget{}: {
			Label:     managedSelector,
			Transform: stripCacheMetadata,
		},
		&networkingv1.NetworkPolicy{}: {
			Label:     managedSelector,
			Transform: stripCacheMetadata,
		},
		&corev1.ServiceAccount{}: {
			Label:     managedSelector,
			Transform: stripCacheMetadata,
		},
		&rbacv1.Role{}: {
			Label:     managedSelector,
			Transform: stripCacheMetadata,
		},
		&rbacv1.RoleBinding{}: {
			Label:     managedSelector,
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
			byObject[&v1.InferenceDeployment{}] = cache.ByObject{Label: shardSel, Transform: stripCacheMetadata}
			byObject[&v1.InferenceRoute{}] = cache.ByObject{Label: shardSel, Transform: stripCacheMetadata}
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
// retains only NodeName, Phase, Conditions (for DisruptionTarget/PodScheduled), and
// non-running ContainerStatuses needed for failure diagnosis and hardware fault healing.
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
		if c.Type == corev1.PodReady {
			keptConds = append(keptConds, corev1.PodCondition{Type: c.Type, Status: c.Status})
		}
		if c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue {
			keptConds = append(keptConds, corev1.PodCondition{Type: c.Type, Status: c.Status, Reason: c.Reason})
		}
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable {
			keptConds = append(keptConds, corev1.PodCondition{
				Type: c.Type, Status: c.Status, Reason: c.Reason, Message: c.Message,
			})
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

// transformCachedDeployment discards heavy PodTemplateSpec fields from cached Deployments
// while preserving metadata (including AnnotationSpecHash), Replicas, Status, and only the
// compact primary container Resources + NodeSelector needed to read back effective GPU/CPU/Memory
// mutated by external Mutating Webhooks in O(1) without extra APIServer GETs.
func transformCachedDeployment(obj any) (any, error) {
	dep, ok := obj.(*appsv1.Deployment)
	if !ok {
		return stripCacheMetadata(obj)
	}
	_, _ = stripCacheMetadata(dep)
	var trimmedContainers []corev1.Container
	if len(dep.Spec.Template.Spec.Containers) > 0 {
		primary := &dep.Spec.Template.Spec.Containers[0]
		for i := range dep.Spec.Template.Spec.Containers {
			if dep.Spec.Template.Spec.Containers[i].Name == primaryEngineContainerName {
				primary = &dep.Spec.Template.Spec.Containers[i]
				break
			}
		}
		var res corev1.ResourceRequirements
		if len(primary.Resources.Limits) > 0 {
			res.Limits = primary.Resources.Limits
		} else if len(primary.Resources.Requests) > 0 {
			res.Requests = primary.Resources.Requests
		}
		trimmedContainers = []corev1.Container{{
			Name:      primary.Name,
			Resources: res,
		}}
	}
	keptNS := dep.Spec.Template.Spec.NodeSelector
	dep.Spec.Template = corev1.PodTemplateSpec{
		Spec: corev1.PodSpec{
			NodeSelector: keptNS,
			Containers:   trimmedContainers,
		},
	}
	return dep, nil
}

// transformCachedNode strips heavy Node fields (Images, Capacity, Allocatable,
// Addresses, ManagedFields, Labels, Annotations) leaving < 500 bytes per Node
// directly inside the controller-runtime informer cache (eliminating any duplicate
// in-memory Node copy).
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

// nodeHealthPredicate wakes InferenceDeployment reconciles only when a Node's
// hardware-fault or preemption state changes (using order-independent condition
// comparison and configured custom unhealthyNodeTaints on startup Create events).
func nodeHealthPredicate(unhealthyTaints []string) predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			node, ok := e.Object.(*corev1.Node)
			if !ok {
				return false
			}
			fault, preempt := inspectNodeHealthWithTaints(node, nil, unhealthyTaints)
			return fault != "" || preempt
		},
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldNode, ok1 := e.ObjectOld.(*corev1.Node)
			newNode, ok2 := e.ObjectNew.(*corev1.Node)
			if !ok1 || !ok2 {
				return false
			}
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

// nodeConditionsEqual compares NodeConditions independent of slice ordering.
func nodeConditionsEqual(a, b []corev1.NodeCondition) bool {
	if len(a) != len(b) {
		return false
	}
	if len(a) == 0 {
		return true
	}
	for i := range a {
		matched := false
		for j := range b {
			if a[i].Type == b[j].Type {
				if a[i].Status != b[j].Status || !strings.EqualFold(a[i].Reason, b[j].Reason) {
					return false
				}
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

func managedPodSelector() labels.Selector {
	requirement, err := labels.NewRequirement(v1.LabelManagedBy, selection.Equals, []string{v1.ManagedBy})
	if err != nil {
		panic("build managed Pod selector: " + err.Error())
	}
	return labels.NewSelector().Add(*requirement)
}

func indexPodService(obj client.Object) []string {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}
	svcName := pod.Labels[v1.LabelDeployment]
	if svcName == "" {
		return nil
	}
	return []string{pod.Namespace + "/" + svcName}
}

// workloadPodPredicate keeps PodHealthIndex continuously updated in O(1) (when non-nil)
// while filtering reconcile wakeups to meaningful Pod health transitions.
func workloadPodPredicate(idx *PodHealthIndex) predicate.Predicate {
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
	return podLabels[v1.LabelDeployment] != "" && compiler.IsWorkloadRole(podLabels[v1.LabelRole])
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
		isPodReady(oldPod) != isPodReady(newPod) ||
		oldPod.DeletionTimestamp.IsZero() != newPod.DeletionTimestamp.IsZero() ||
		oldPod.Labels[v1.LabelIsolate] != newPod.Labels[v1.LabelIsolate] ||
		oldPod.Labels[v1.LabelServing] != newPod.Labels[v1.LabelServing] {
		return true
	}
	if !equality.Semantic.DeepEqual(oldPod.Status.ContainerStatuses, newPod.Status.ContainerStatuses) ||
		!equality.Semantic.DeepEqual(oldPod.Status.InitContainerStatuses, newPod.Status.InitContainerStatuses) {
		return true
	}
	if podDisruptionTarget(oldPod) != podDisruptionTarget(newPod) {
		return true
	}
	oldUnsched, oldMsg := podUnschedulable(oldPod)
	newUnsched, newMsg := podUnschedulable(newPod)
	return oldUnsched != newUnsched || oldMsg != newMsg
}

func podDisruptionTarget(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.DisruptionTarget && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func podUnschedulable(pod *corev1.Pod) (bool, string) {
	if pod == nil || !pod.DeletionTimestamp.IsZero() {
		return false, ""
	}
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable {
			return true, c.Message
		}
	}
	return false, ""
}

// servicesForPod maps a Pod back to the InferenceDeployment in its namespace that
// carries its name in LabelDeployment, filtered by horizontal shard ownership.
func (r *InferenceDeploymentReconciler) servicesForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	name := obj.GetLabels()[v1.LabelDeployment]
	if name == "" {
		return nil
	}
	if !OwnsShard(obj.GetNamespace(), name, r.ShardID, r.TotalShards) {
		return nil
	}
	log := logf.FromContext(ctx)
	log.V(1).Info("Queued InferenceDeployment for workload Pod event",
		"namespace", obj.GetNamespace(), "pod", obj.GetName(), "inferencedeployment", name)
	return []reconcile.Request{{
		NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name},
	}}
}
