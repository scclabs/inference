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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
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

const lastAppliedConfigAnnotation = "kubectl.kubernetes.io/last-applied-configuration"

// CacheOptions restricts the manager's informers to operator-managed workload
// objects (Pods, Deployments, Services, ConfigMaps) and strips ManagedFields,
// last-applied-configuration annotations, and heavy unused Pod/Deployment fields
// to minimize cluster-scale RSS.
func CacheOptions() cache.Options {
	managedSelector := managedPodSelector()
	return cache.Options{
		DefaultTransform: stripCacheMetadata,
		ByObject: map[client.Object]cache.ByObject{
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
		},
	}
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
// Deployments, keeping only metadata, Replicas, and Status.ReadyReplicas.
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

// workloadPodPredicate keeps Pod event noise out of the reconcile queue while waking
// the InferenceService when workload Pods change phase, fail/crash, get disrupted,
// or are isolated for hardware faults.
func workloadPodPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return isWorkloadPod(e.Object) },
		DeleteFunc: func(e event.DeleteEvent) bool { return isWorkloadPod(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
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
// carries its name in LabelService.
func (r *InferenceServiceReconciler) servicesForPod(ctx context.Context, obj client.Object) []reconcile.Request {
	name := obj.GetLabels()[v1.LabelService]
	if name == "" {
		return nil
	}
	log := logf.FromContext(ctx)
	log.V(1).Info("Queued InferenceService for workload Pod event",
		"namespace", obj.GetNamespace(), "pod", obj.GetName(), "service", name)
	return []reconcile.Request{{
		NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: name},
	}}
}
