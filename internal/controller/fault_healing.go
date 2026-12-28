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
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/metrics"
	"github.com/scclabs/inference/pkg/compiler"
)

const (
	lwsNameLabel       = "leaderworkerset.x-k8s.io/name"
	lwsGroupIndexLabel = "leaderworkerset.x-k8s.io/group-index"
)

var defaultUnhealthyNodeConditions = []string{
	"GPUProblem",
	"RDMAUnhealthy",
	"NVLinkUnhealthy",
	"NetworkUnavailable",
	"NodeHealthUnhealthy",
	"DCGMHealthError",
}

// DefaultUnhealthyNodeTaints lists node taint key[=value] pairs recognized as fatal hardware faults.
var DefaultUnhealthyNodeTaints = []string{
	"nvidia.com/gpu=unhealthy",
	"node.kubernetes.io/out-of-service",
}

func inspectNodeHealthWithTaints(
	node *corev1.Node,
	customUnhealthyConds []string,
	customUnhealthyTaints []string,
) string {
	if node == nil {
		return ""
	}
	unhealthySet := defaultUnhealthyNodeConditions
	if len(customUnhealthyConds) > 0 {
		unhealthySet = customUnhealthyConds
	}
	taintRules := DefaultUnhealthyNodeTaints
	if len(customUnhealthyTaints) > 0 {
		taintRules = customUnhealthyTaints
	}

	for _, cond := range node.Status.Conditions {
		if cond.Type == corev1.NodeReady && (cond.Status == corev1.ConditionFalse || cond.Status == corev1.ConditionUnknown) {
			return fmt.Sprintf("NodeReady=%s (%s)", cond.Status, cond.Reason)
		}
		if cond.Status == corev1.ConditionTrue && slices.Contains(unhealthySet, string(cond.Type)) {
			return fmt.Sprintf("NodeCondition %s=True (%s)", cond.Type, cond.Reason)
		}
	}

	for _, taint := range node.Spec.Taints {
		keyLower := strings.ToLower(taint.Key)
		valLower := strings.ToLower(taint.Value)
		if matchesUnhealthyTaint(keyLower, valLower, taintRules) {
			return fmt.Sprintf("NodeTaint %s=%s", taint.Key, taint.Value)
		}
	}
	return ""
}

func matchesUnhealthyTaint(keyLower, valLower string, rules []string) bool {
	for _, rule := range rules {
		r := strings.ToLower(strings.TrimSpace(rule))
		if r == "" {
			continue
		}
		if k, v, hasVal := strings.Cut(r, "="); hasVal {
			if keyLower == k && valLower == v {
				return true
			}
		} else if keyLower == r {
			return true
		}
	}
	return false
}

func (r *InferenceDeploymentReconciler) reconcileHardwareFaultHealing(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	pods []corev1.Pod,
) (isolatedCount int32, faultSummary string, err error) {
	if r.DisableHardwareFaultHealing {
		return 0, "", nil
	}
	healCfg := hardwareHealingConfig(svc)
	if healCfg == nil {
		return 0, "", nil
	}

	autoIsolate, autoEvict, customConds := resolveHealingOptions(healCfg)
	nodeCache := make(map[string]*corev1.Node)
	isolatedPods := make(map[string]struct{})

	for i := range pods {
		pod := &pods[i]
		if !isActiveWorkloadPod(pod) {
			continue
		}
		node, ok, getErr := r.lookupNodeCached(ctx, pod.Spec.NodeName, nodeCache)
		if getErr != nil {
			return int32(len(isolatedPods)), faultSummary, getErr
		}
		if !ok || node == nil {
			continue
		}

		faultReason := inspectNodeHealthWithTaints(node, customConds, r.UnhealthyNodeTaints)
		if faultReason == "" {
			continue
		}
		if faultSummary == "" {
			faultSummary = fmt.Sprintf("Node %s fault (%s) impacted Pod %s", node.Name, faultReason, pod.Name)
		}
		isolated, actErr := r.healFaultyPod(ctx, svc, pod, node.Name, faultReason, autoIsolate, autoEvict)
		if actErr != nil {
			return int32(len(isolatedPods)), faultSummary, actErr
		}
		if isolated {
			isolatedPods[pod.Name] = struct{}{}
		}

		// When a faulty node impacts an LWS Pod (especially a headless Worker), synchronously
		// isolate the co-grouped LWS Leader Pod so InferencePool/Service stops routing traffic
		// to the degraded multi-node replica group immediately.
		if autoIsolate {
			if grpErr := r.isolateLWSGroupSiblings(ctx, svc, pod, pods, node.Name, faultReason, isolatedPods); grpErr != nil {
				return int32(len(isolatedPods)), faultSummary, grpErr
			}
		}
	}
	return int32(len(isolatedPods)), faultSummary, nil
}

func (r *InferenceDeploymentReconciler) isolateLWSGroupSiblings(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	faultyPod *corev1.Pod,
	pods []corev1.Pod,
	faultyNodeName, faultReason string,
	isolatedPods map[string]struct{},
) error {
	lwsName := faultyPod.Labels[lwsNameLabel]
	groupIdx := faultyPod.Labels[lwsGroupIndexLabel]
	if lwsName == "" || groupIdx == "" {
		return nil
	}
	for i := range pods {
		sib := &pods[i]
		if sib.UID == faultyPod.UID || !sib.DeletionTimestamp.IsZero() {
			continue
		}
		if sib.Labels[lwsNameLabel] != lwsName || sib.Labels[lwsGroupIndexLabel] != groupIdx {
			continue
		}
		if sib.Labels[v1.LabelServing] != v1.LabelServingValue {
			if sib.Labels[v1.LabelIsolate] == labelTrue {
				isolatedPods[sib.Name] = struct{}{}
			}
			continue
		}
		changed, err := r.isolateSinglePodLabels(ctx, svc, sib,
			fmt.Sprintf("co-grouped LWS Pod %s on faulty node %s (%s)", faultyPod.Name, faultyNodeName, faultReason))
		if err != nil {
			return err
		}
		if changed || sib.Labels[v1.LabelIsolate] == labelTrue {
			isolatedPods[sib.Name] = struct{}{}
		}
	}
	return nil
}

func hardwareHealingConfig(svc *v1.InferenceDeployment) *v1.HardwareFaultHealingSpec {
	if svc.Spec.Availability == nil {
		return nil
	}
	return svc.Spec.Availability.HardwareFaultHealing
}

func resolveHealingOptions(cfg *v1.HardwareFaultHealingSpec) (autoIsolate, autoEvict bool, customConds []string) {
	autoIsolate = true
	if cfg == nil {
		return autoIsolate, false, nil
	}
	if cfg.AutoIsolate != nil {
		autoIsolate = *cfg.AutoIsolate
	}
	return autoIsolate, cfg.AutoEvict, cfg.UnhealthyNodeConditions
}

func isActiveWorkloadPod(pod *corev1.Pod) bool {
	if !pod.DeletionTimestamp.IsZero() || !compiler.IsWorkloadRole(pod.Labels[v1.LabelRole]) || pod.Spec.NodeName == "" {
		return false
	}
	return pod.Status.Phase == corev1.PodRunning || pod.Status.Phase == corev1.PodPending
}

func (r *InferenceDeploymentReconciler) lookupNodeCached(
	ctx context.Context,
	nodeName string,
	local map[string]*corev1.Node,
) (*corev1.Node, bool, error) {
	if node, cached := local[nodeName]; cached {
		return node, node != nil, nil
	}
	var n corev1.Node
	err := r.Get(ctx, types.NamespacedName{Name: nodeName}, &n)
	if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
		local[nodeName] = nil
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	local[nodeName] = &n
	return &n, true, nil
}

func (r *InferenceDeploymentReconciler) isolateSinglePodLabels(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	pod *corev1.Pod,
	reasonDetail string,
) (bool, error) {
	if pod.Labels[v1.LabelIsolate] == labelTrue && pod.Labels[v1.LabelServing] != v1.LabelServingValue {
		return false, nil
	}
	patched := pod.DeepCopy()
	if patched.Labels == nil {
		patched.Labels = map[string]string{}
	}
	patched.Labels[v1.LabelIsolate] = labelTrue
	delete(patched.Labels, v1.LabelServing)
	if err := r.Patch(ctx, patched, client.MergeFrom(pod)); err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("isolate Pod %s: %w", pod.Name, err)
	}
	pod.Labels = patched.Labels
	logf.FromContext(ctx).Info("Isolated workload Pod from serving traffic",
		"inferencedeployment", svc.Name, "pod", pod.Name, "reason", reasonDetail)
	return true, nil
}

func (r *InferenceDeploymentReconciler) healFaultyPod(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	pod *corev1.Pod,
	nodeName, faultReason string,
	autoIsolate, autoEvict bool,
) (bool, error) {
	log := logf.FromContext(ctx)
	metricReason := metrics.NormalizeHardwareFaultReason(faultReason)
	if autoIsolate {
		changed, err := r.isolateSinglePodLabels(ctx, svc, pod, fmt.Sprintf("node %s: %s", nodeName, faultReason))
		if err != nil {
			return false, err
		}
		if changed {
			recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "PodIsolatedForHardwareFault", "HardwareFaultHealing",
				fmt.Sprintf("Isolated Pod %s on unhealthy node %s: %s", pod.Name, nodeName, faultReason))
			recordRelatedEvent(r.Recorder, svc,
				&corev1.Node{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Node"}, ObjectMeta: metav1.ObjectMeta{Name: nodeName}},
				corev1.EventTypeWarning, v1.EventReasonSuspectedNodeFault, "HardwareFaultHealing",
				fmt.Sprintf("node=%s deployment=%s/%s pod=%s reason=%s", nodeName, svc.Namespace, svc.Name, pod.Name, faultReason))
			metrics.HardwareFaultIsolations.WithLabelValues(svc.Namespace, "isolate", metricReason).Inc()
		}
	}
	isolated := pod.Labels[v1.LabelIsolate] == labelTrue
	if autoEvict && pod.DeletionTimestamp.IsZero() {
		err := r.Delete(ctx, pod)
		if apierrors.IsNotFound(err) {
			return isolated, nil
		}
		if err != nil {
			return isolated, fmt.Errorf("evict faulty Pod %s: %w", pod.Name, err)
		}
		log.Info("Evicted workload Pod on unhealthy node",
			"inferencedeployment", svc.Name, "pod", pod.Name, "node", nodeName, "reason", faultReason)
		recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "PodEvictedForHardwareFault", "HardwareFaultHealing",
			fmt.Sprintf("Evicted Pod %s on unhealthy node %s: %s", pod.Name, nodeName, faultReason))
		metrics.HardwareFaultIsolations.WithLabelValues(svc.Namespace, "evict", metricReason).Inc()
	}
	return isolated, nil
}
