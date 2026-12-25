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
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/metrics"
	"github.com/scclabs/inference/pkg/compiler"
	"github.com/scclabs/inference/pkg/spi"
)

type workloadReadiness struct {
	readyReplicas         int32
	desiredPods           int32
	resolvedTotalGPUs     int32
	hasAutoscaledRole     bool
	hasPositiveEngineRole bool
	allRolesReady         bool
	rollingOut            bool
	routerEnabled         bool
	routerReady           bool
	queuePending          bool
	queueMessage          string
	roles                 []v1.RoleStatus
}

func (r *InferenceDeploymentReconciler) observeWorkloadReadiness(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plans []compiler.RolePlan,
) (workloadReadiness, error) {
	out := workloadReadiness{
		allRolesReady: len(plans) > 0,
		routerReady:   true,
		roles:         make([]v1.RoleStatus, 0, len(plans)),
	}
	for _, rp := range plans {
		if !rp.IsEngineWorker {
			r.observeRouterRoleReadiness(ctx, svc, rp, &out)
			continue
		}
		if rp.Autoscaling != nil {
			out.hasAutoscaledRole = true
		}
		if rp.WorkloadKind == compiler.WorkloadKindLeaderWorkerSet {
			if err := r.observeLWSRoleReadiness(ctx, svc.Namespace, rp, &out); err != nil {
				return out, err
			}
			continue
		}
		r.observeDeploymentRoleReadiness(ctx, svc.Namespace, rp, &out)
	}
	if !out.hasPositiveEngineRole {
		out.allRolesReady = false
	}
	if !out.routerEnabled {
		meta.RemoveStatusCondition(&svc.Status.Conditions, condPDRouterReady)
	} else {
		condStatus := metav1.ConditionTrue
		condReason := "RouterReady"
		condMsg := "All router roles are ready"
		if !out.routerReady {
			condStatus = metav1.ConditionFalse
			condReason = "RouterStarting"
			condMsg = "Waiting for router role replicas to become ready"
		}
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condPDRouterReady, Status: condStatus, Reason: condReason,
			Message: condMsg, ObservedGeneration: svc.Generation,
		})
	}
	if !r.DisableGangIntegration && compiler.IsGangSchedulingEnabled(svc) && out.readyReplicas == 0 {
		out.queuePending, out.queueMessage = r.observePodGroupQueuePending(ctx, svc)
	}
	return out, nil
}

func (r *InferenceDeploymentReconciler) readOwnedDeployment(ctx context.Context, ns, name string) (*appsv1.Deployment, bool) {
	var cur appsv1.Deployment
	if err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &cur); err == nil {
		return &cur, true
	}
	return nil, false
}

func (r *InferenceDeploymentReconciler) observeRouterRoleReadiness(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	rp compiler.RolePlan,
	out *workloadReadiness,
) {
	out.routerEnabled = true
	desiredRouter := rp.DesiredReplicas
	var routerReady, routerUpdated int32
	var observedRes corev1.ResourceList
	if cur, ok := r.readOwnedDeployment(ctx, svc.Namespace, rp.WorkloadName); ok {
		routerReady = cur.Status.ReadyReplicas
		routerUpdated = cur.Status.UpdatedReplicas
		observedRes = extractDeploymentContainerResources(cur)
	}
	if len(observedRes) == 0 && len(rp.Resources) > 0 {
		observedRes = rp.Resources.DeepCopy()
	}
	out.roles = append(out.roles, v1.RoleStatus{
		Name:            rp.Role,
		Kind:            rp.Kind,
		WorkloadKind:    rp.WorkloadKind,
		WorkloadName:    rp.WorkloadName,
		Resources:       observedRes,
		DesiredReplicas: desiredRouter,
		ReadyReplicas:   routerReady,
		UpdatedReplicas: routerUpdated,
	})
	if desiredRouter > 0 && routerReady < desiredRouter {
		out.routerReady = false
		out.allRolesReady = false
	}
}

func (r *InferenceDeploymentReconciler) observeLWSRoleReadiness(
	ctx context.Context,
	namespace string,
	rp compiler.RolePlan,
	out *workloadReadiness,
) error {
	desiredGroups := rp.DesiredReplicas
	var readyGroups, updatedGroups int32
	var observedRes corev1.ResourceList
	var observedGPUType string

	if !r.DisableLWSIntegration {
		cur := &unstructured.Unstructured{}
		cur.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
		err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: rp.WorkloadName}, cur)
		if err != nil && !isCRDNotInstalled(err) && !apierrors.IsNotFound(err) {
			return err
		}
		if err == nil {
			if rp.Autoscaling != nil {
				if liveRep, found, _ := unstructured.NestedInt64(cur.Object, "spec", "replicas"); found && liveRep >= 0 {
					desiredGroups = int32(liveRep)
				}
			}
			rg, _, nErr := unstructured.NestedInt64(cur.Object, "status", "readyReplicas")
			if nErr != nil {
				return nErr
			}
			ug, _, _ := unstructured.NestedInt64(cur.Object, "status", "updatedReplicas")
			readyGroups, updatedGroups = int32(rg), int32(ug)
			observedRes, observedGPUType = extractLWSResourcesAndGPUType(cur)
		}
	}
	if len(observedRes) == 0 && len(rp.Resources) > 0 {
		observedRes = rp.Resources.DeepCopy()
	}
	if observedGPUType == "" {
		observedGPUType = extractGPUTypeFromNodeSelector(rp.NodeSelector)
	}
	_, gpusPerPod := compiler.PrimaryAccelerator(observedRes)

	if desiredGroups > 0 {
		out.hasPositiveEngineRole = true
	}
	out.desiredPods += desiredGroups * rp.PodsPerReplica
	out.readyReplicas += readyGroups * rp.PodsPerReplica
	out.resolvedTotalGPUs += gpusPerPod * desiredGroups * rp.PodsPerReplica
	if desiredGroups > 0 && readyGroups < desiredGroups {
		out.allRolesReady = false
	}
	if desiredGroups > 0 && readyGroups > 0 && updatedGroups > 0 && updatedGroups < desiredGroups {
		out.rollingOut = true
	}
	out.roles = append(out.roles, v1.RoleStatus{
		Name:            rp.Role,
		Kind:            rp.Kind,
		WorkloadKind:    rp.WorkloadKind,
		WorkloadName:    rp.WorkloadName,
		Flavor:          rp.FlavorName,
		GPUType:         observedGPUType,
		GPUs:            gpusPerPod,
		Resources:       observedRes,
		DesiredReplicas: desiredGroups,
		ReadyReplicas:   readyGroups,
		UpdatedReplicas: updatedGroups,
	})
	return nil
}

func (r *InferenceDeploymentReconciler) observeDeploymentRoleReadiness(
	ctx context.Context,
	namespace string,
	rp compiler.RolePlan,
	out *workloadReadiness,
) {
	desired := rp.DesiredReplicas
	var depReady, depUpdated int32
	var observedRes corev1.ResourceList
	var observedGPUType string

	if cur, ok := r.readOwnedDeployment(ctx, namespace, rp.WorkloadName); ok {
		if rp.Autoscaling != nil && cur.Spec.Replicas != nil && *cur.Spec.Replicas >= 0 {
			desired = *cur.Spec.Replicas
		}
		depReady = cur.Status.ReadyReplicas
		depUpdated = cur.Status.UpdatedReplicas
		out.readyReplicas += depReady
		if isDeploymentRollingOut(cur) {
			out.rollingOut = true
		}
		observedRes = extractDeploymentContainerResources(cur)
		observedGPUType = extractGPUTypeFromNodeSelector(cur.Spec.Template.Spec.NodeSelector)
	}
	if len(observedRes) == 0 && len(rp.Resources) > 0 {
		observedRes = rp.Resources.DeepCopy()
	}
	if observedGPUType == "" {
		observedGPUType = extractGPUTypeFromNodeSelector(rp.NodeSelector)
	}
	_, gpusPerPod := compiler.PrimaryAccelerator(observedRes)

	if desired > 0 {
		out.hasPositiveEngineRole = true
	}
	out.desiredPods += desired
	out.resolvedTotalGPUs += gpusPerPod * desired
	if desired > 0 && depReady < desired {
		out.allRolesReady = false
	}
	out.roles = append(out.roles, v1.RoleStatus{
		Name:            rp.Role,
		Kind:            rp.Kind,
		WorkloadKind:    rp.WorkloadKind,
		WorkloadName:    rp.WorkloadName,
		Flavor:          rp.FlavorName,
		GPUType:         observedGPUType,
		GPUs:            gpusPerPod,
		Resources:       observedRes,
		DesiredReplicas: desired,
		ReadyReplicas:   depReady,
		UpdatedReplicas: depUpdated,
	})
}

const primaryEngineContainerName = "engine"

func extractDeploymentContainerResources(dep *appsv1.Deployment) corev1.ResourceList {
	if dep == nil || len(dep.Spec.Template.Spec.Containers) == 0 {
		return nil
	}
	c := &dep.Spec.Template.Spec.Containers[0]
	for i := range dep.Spec.Template.Spec.Containers {
		if dep.Spec.Template.Spec.Containers[i].Name == primaryEngineContainerName {
			c = &dep.Spec.Template.Spec.Containers[i]
			break
		}
	}
	if len(c.Resources.Limits) > 0 {
		return c.Resources.Limits.DeepCopy()
	}
	if len(c.Resources.Requests) > 0 {
		return c.Resources.Requests.DeepCopy()
	}
	return nil
}

func extractLWSResourcesAndGPUType(lws *unstructured.Unstructured) (corev1.ResourceList, string) {
	if lws == nil {
		return nil, ""
	}
	nsMap, _, _ := unstructured.NestedStringMap(
		lws.Object, "spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "nodeSelector",
	)
	gpuType := extractGPUTypeFromNodeSelector(nsMap)

	containers, _, _ := unstructured.NestedSlice(
		lws.Object, "spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "containers",
	)
	var chosen map[string]any
	for _, raw := range containers {
		cm, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if chosen == nil {
			chosen = cm
		}
		if name, _ := cm["name"].(string); name == primaryEngineContainerName {
			chosen = cm
			break
		}
	}
	if chosen == nil {
		return nil, gpuType
	}
	resMap, _, _ := unstructured.NestedMap(chosen, "resources", "limits")
	if len(resMap) == 0 {
		resMap, _, _ = unstructured.NestedMap(chosen, "resources", "requests")
	}
	if len(resMap) == 0 {
		return nil, gpuType
	}
	out := make(corev1.ResourceList, len(resMap))
	for k, v := range resMap {
		if s, ok := v.(string); ok {
			if q, err := resource.ParseQuantity(s); err == nil {
				out[corev1.ResourceName(k)] = q
			}
		} else if n, ok := v.(int64); ok {
			out[corev1.ResourceName(k)] = *resource.NewQuantity(n, resource.DecimalSI)
		}
	}
	return out, gpuType
}

var defaultGPUProductLabelKeys = []string{
	"nvidia.com/gpu.product",
	"amd.com/gpu.product",
	"gpu.product",
}

func extractGPUTypeFromNodeSelector(sel map[string]string) string {
	if len(sel) == 0 {
		return ""
	}
	for _, k := range defaultGPUProductLabelKeys {
		if v := strings.TrimSpace(sel[k]); v != "" {
			return v
		}
	}
	for k, v := range sel {
		lower := strings.ToLower(k)
		if (strings.HasSuffix(lower, "/gpu-model") || strings.HasSuffix(lower, "/gpu.product")) && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func (r *InferenceDeploymentReconciler) observePodGroupQueuePending(
	ctx context.Context,
	svc *v1.InferenceDeployment,
) (bool, string) {
	provider := compiler.EffectiveGangProvider(svc, r.detectGangProvider())
	gvk := compiler.VolcanoPodGroupGVK
	if provider == compiler.GangProviderSchedulerPlugins {
		gvk = compiler.SchedulerPluginsPodGroupGVK
	}
	pg := &unstructured.Unstructured{}
	pg.SetGroupVersionKind(gvk)
	if err := r.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: compiler.PodGroupName(svc.Name)}, pg); err != nil {
		return false, ""
	}
	phase, _, _ := unstructured.NestedString(pg.Object, "status", "phase")
	switch phase {
	case "Pending", "Inqueue":
		return true, fmt.Sprintf("PodGroup %s is queued (%s)", pg.GetName(), phase)
	}
	return false, ""
}

func isDeploymentRollingOut(dep *appsv1.Deployment) bool {
	if dep == nil || dep.Spec.Replicas == nil || *dep.Spec.Replicas <= 0 {
		return false
	}
	if dep.Status.ReadyReplicas == 0 {
		return false
	}
	desired := *dep.Spec.Replicas
	if dep.Generation > 0 && dep.Status.ObservedGeneration > 0 && dep.Status.ObservedGeneration < dep.Generation {
		return true
	}
	if dep.Status.UpdatedReplicas > 0 && dep.Status.UpdatedReplicas < desired {
		return true
	}
	return dep.Status.UpdatedReplicas > 0 && dep.Status.Replicas > dep.Status.UpdatedReplicas
}

func (r *InferenceDeploymentReconciler) recordRuntimeConditions(
	svc *v1.InferenceDeployment,
	podHealth PodHealthSummary,
	hwFaultSummary string,
	origStatus *v1.InferenceDeploymentStatus,
) {
	if podHealth.FailureCategory != "" {
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condWorkloadDiagnosis, Status: metav1.ConditionFalse,
			Reason: podHealth.FailureCategory, Message: podHealth.FailureMessage,
			ObservedGeneration: svc.Generation,
		})
		if origStatus.FailureDiagnosis != podHealth.FailureMessage {
			recordEvent(r.Recorder, svc, corev1.EventTypeWarning, podHealth.FailureCategory, "DiagnosePods", podHealth.FailureMessage)
			metrics.PodDiagnosisEvents.WithLabelValues(svc.Namespace, podHealth.FailureCategory).Inc()
		}
	} else {
		meta.RemoveStatusCondition(&svc.Status.Conditions, condWorkloadDiagnosis)
	}

	if hwFaultSummary != "" || podHealth.IsolatedPods > 0 {
		msg := hwFaultSummary
		if msg == "" {
			msg = fmt.Sprintf("%d serving Pod(s) isolated due to hardware faults", podHealth.IsolatedPods)
		}
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condHardwareHealth, Status: metav1.ConditionFalse,
			Reason: "HardwareFaultDetected", Message: msg,
			ObservedGeneration: svc.Generation,
		})
	} else {
		meta.RemoveStatusCondition(&svc.Status.Conditions, condHardwareHealth)
	}
}

func (r *InferenceDeploymentReconciler) updateExposeStatus(
	svc *v1.InferenceDeployment,
	effectiveStopped bool,
	res applyPlanResult,
) {
	if svc.Spec.Expose == nil || !svc.Spec.Expose.Enabled ||
		effectiveStopped || svc.Spec.Suspend || r.DisableGatewayIntegration {
		svc.Status.HTTPRouteName = ""
		meta.RemoveStatusCondition(&svc.Status.Conditions, condExposeReady)
		return
	}
	if res.exposeGatewayMissing {
		msg := "Gateway reference is required for spec.expose: set spec.expose.gatewayRef.name or --default-gateway-name"
		svc.Status.HTTPRouteName = ""
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condExposeReady, Status: metav1.ConditionFalse,
			Reason: condReasonGatewayRefRequired, Message: msg,
			ObservedGeneration: svc.Generation,
		})
		recordEvent(r.Recorder, svc, corev1.EventTypeWarning, condReasonGatewayRefRequired, "Expose", msg)
		return
	}
	svc.Status.HTTPRouteName = res.exposeRouteName
	if !res.exposeRouteApplied {
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condExposeReady, Status: metav1.ConditionFalse,
			Reason: "GatewayAPIAbsent", Message: "Gateway API HTTPRoute CRD absent",
			ObservedGeneration: svc.Generation,
		})
		return
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: condExposeReady, Status: metav1.ConditionTrue,
		Reason: "HTTPRouteSynced", Message: "Single-service HTTPRoute synchronized",
		ObservedGeneration: svc.Generation,
	})
}

func isPermanentCacheFailure(reason string) bool {
	return reason == spi.ReasonModelSourceUnavailable ||
		reason == spi.ReasonCrossNamespaceDenied ||
		reason == spi.ReasonUnsupportedModelKind
}

func lwsCRDAbsentMessage(svc *v1.InferenceDeployment) string {
	c := meta.FindStatusCondition(svc.Status.Conditions, condLeaderWorkerSetReady)
	if c != nil && c.Status == metav1.ConditionFalse && c.Reason == v1.ReasonLeaderWorkerSetCRDAbsent {
		return c.Message
	}
	return ""
}

func defaultString(s, fallback string) string {
	if s != "" {
		return s
	}
	return fallback
}

func (r *InferenceDeploymentReconciler) updateServiceStatus(
	svc *v1.InferenceDeployment,
	origPhase v1.DeploymentPhase,
	eppMode v1.EPPMode,
	appliedPlan bool,
	poolApplied bool,
	poolErr error,
	cacheReady bool,
	cacheReason string,
	cacheMsg string,
	w workloadReadiness,
	desiredPods int32,
	podHealth PodHealthSummary,
	autoStopped bool,
	autoStopReason, autoStopMsg string,
	now time.Time,
) {
	routerBlocking := w.routerEnabled && !w.routerReady
	readyCondStatus := metav1.ConditionFalse
	var readyCondReason string
	svc.Status.StartingStep = ""
	switch {
	case autoStopped:
		svc.Status.Phase = v1.DeploymentPhaseStopped
		svc.Status.Message = autoStopMsg
		svc.Status.ReadySince = nil
		svc.Status.LastActiveTime = nil
		readyCondReason = v1.ReasonStopped
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condLifecycleAutoStopped, Status: metav1.ConditionTrue,
			Reason: autoStopReason, Message: autoStopMsg,
			ObservedGeneration: svc.Generation,
		})
	case svc.Spec.Suspend:
		svc.Status.Phase = v1.DeploymentPhaseStopped
		svc.Status.Message = "Suspended by user"
		svc.Status.ReadySince = nil
		svc.Status.LastActiveTime = nil
		readyCondReason = v1.ReasonStopped
	case !cacheReady && isPermanentCacheFailure(cacheReason):
		svc.Status.Phase = v1.DeploymentPhaseDegraded
		svc.Status.Message = cacheMsg
		readyCondReason = cacheReason
	case !cacheReady:
		svc.Status.Phase = v1.DeploymentPhaseWarmingCache
		svc.Status.Message = cacheMsg
		readyCondReason = v1.ReasonWarmingCache
	case podHealth.Preempting:
		svc.Status.Phase = v1.DeploymentPhasePreempting
		svc.Status.Message = "Workload Pod or host node preemption detected; shifting traffic or replacing replicas"
		readyCondReason = v1.ReasonPreempting
		if origPhase != v1.DeploymentPhasePreempting {
			recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "SpotPreemptionDetected", "Preemption", svc.Status.Message)
		}
	case desiredPods == 0 && w.readyReplicas == 0 && (w.hasAutoscaledRole || hasAnyRoleAutoscaling(svc)):
		svc.Status.Phase = v1.DeploymentPhaseScaledToZero
		svc.Status.Message = "Scaled to zero; awaiting incoming requests"
		svc.Status.ReadySince = nil
		readyCondReason = v1.ReasonScaledToZero
	case lwsCRDAbsentMessage(svc) != "":
		svc.Status.Phase = v1.DeploymentPhaseDegraded
		svc.Status.Message = lwsCRDAbsentMessage(svc)
		readyCondReason = v1.ReasonLeaderWorkerSetCRDAbsent
	case (w.readyReplicas == 0 || routerBlocking) && podHealth.FailureCategory != "":
		svc.Status.Phase = v1.DeploymentPhaseDegraded
		svc.Status.Message = podHealth.FailureMessage
		readyCondReason = podHealth.FailureCategory
	case w.readyReplicas == 0 && w.queuePending:
		svc.Status.Phase = v1.DeploymentPhaseQueued
		svc.Status.Message = w.queueMessage
		readyCondReason = v1.ReasonQueuePending
	case w.readyReplicas == 0 && podHealth.Unschedulable:
		svc.Status.Phase = v1.DeploymentPhaseQueued
		svc.Status.Message = defaultString(podHealth.UnschedulableMessage, "Waiting for cluster capacity to schedule workload Pods")
		readyCondReason = v1.ReasonUnschedulable
	case routerBlocking:
		svc.Status.Phase = v1.DeploymentPhaseStarting
		svc.Status.StartingStep = defaultString(podHealth.StartingStep, v1.StepStartingContainers)
		svc.Status.Message = "Waiting for disaggregated P/D router replicas to become ready"
		readyCondReason = v1.ReasonStarting
	case w.rollingOut:
		svc.Status.Phase = v1.DeploymentPhaseUpdating
		svc.Status.Message = "Rolling out updated workload revision"
		readyCondReason = v1.ReasonUpdating
	case w.allRolesReady && w.readyReplicas >= desiredPods && desiredPods > 0:
		svc.Status.Phase = v1.DeploymentPhaseReady
		svc.Status.Message = ""
		readyCondStatus = metav1.ConditionTrue
		readyCondReason = v1.ReasonDeploymentReady
		if svc.Status.ReadySince == nil {
			t := metav1.NewTime(now)
			svc.Status.ReadySince = &t
		}
	default:
		svc.Status.Phase = v1.DeploymentPhaseStarting
		svc.Status.StartingStep = defaultString(podHealth.StartingStep, v1.StepAllocatingResources)
		svc.Status.Message = "Waiting for serving replicas"
		readyCondReason = v1.ReasonStarting
	}
	readyCondMsg := svc.Status.Message
	if readyCondStatus == metav1.ConditionTrue {
		readyCondMsg = "All serving roles are ready"
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type:               condReady,
		Status:             readyCondStatus,
		Reason:             readyCondReason,
		Message:            readyCondMsg,
		ObservedGeneration: svc.Generation,
	})

	syncCacheAndPoolConditions(
		svc, eppMode, appliedPlan, poolApplied, poolErr, cacheReady, cacheReason, cacheMsg,
	)
}

func syncCacheAndPoolConditions(
	svc *v1.InferenceDeployment,
	eppMode v1.EPPMode,
	appliedPlan bool,
	poolApplied bool,
	poolErr error,
	cacheReady bool,
	cacheReason string,
	cacheMsg string,
) {
	cacheCondStatus := metav1.ConditionTrue
	if cacheReason == "" {
		cacheReason = "ModelReady"
	}
	if !cacheReady {
		cacheCondStatus = metav1.ConditionFalse
		if cacheReason == "ModelReady" {
			cacheReason = "WaitingForCache"
		}
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: "CacheReady", Status: cacheCondStatus, Reason: cacheReason,
		Message: cacheMsg, ObservedGeneration: svc.Generation,
	})

	if eppMode == v1.EPPModeDisabled {
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type:               "InferencePoolReady",
			Status:             metav1.ConditionTrue,
			Reason:             v1.ReasonEPPDisabled,
			Message:            "EPP disabled; serving directly via ClusterIP Service",
			ObservedGeneration: svc.Generation,
		})
		return
	}

	if appliedPlan {
		setInferencePoolCondition(&svc.Status.Conditions, svc.Generation, poolApplied, poolErr)
	}
}

func setInferencePoolCondition(conds *[]metav1.Condition, generation int64, applied bool, applyErr error) {
	cond := metav1.Condition{
		Type: "InferencePoolReady", Status: metav1.ConditionTrue,
		Reason: "InferencePoolSynced", Message: "llm-d InferencePool and EPP synchronized",
		ObservedGeneration: generation,
	}
	switch {
	case applyErr != nil:
		cond.Status = metav1.ConditionFalse
		cond.Reason = "InferencePoolApplyFailed"
		cond.Message = fmt.Sprintf("InferencePool apply failed: %v", applyErr)
	case !applied:
		cond.Status = metav1.ConditionFalse
		cond.Reason = "InferencePoolCRDAbsent"
		cond.Message = "InferencePool CRD absent; serving Service ready directly"
	}
	meta.SetStatusCondition(conds, cond)
}

func equalServiceStatus(a, b *v1.InferenceDeploymentStatus) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Phase != b.Phase ||
		a.StartingStep != b.StartingStep ||
		a.Message != b.Message ||
		a.FailureDiagnosis != b.FailureDiagnosis ||
		a.ObservedGeneration != b.ObservedGeneration ||
		a.ActiveModelDigest != b.ActiveModelDigest ||
		a.Flavor != b.Flavor ||
		a.BoundModelCache != b.BoundModelCache ||
		a.InferencePoolName != b.InferencePoolName ||
		a.EPPServiceEndpoint != b.EPPServiceEndpoint ||
		a.HTTPRouteName != b.HTTPRouteName ||
		a.ReadyReplicas != b.ReadyReplicas ||
		a.DesiredReplicas != b.DesiredReplicas ||
		a.ResolvedTotalGPUs != b.ResolvedTotalGPUs ||
		a.IsolatedPods != b.IsolatedPods ||
		a.CurrentRevision != b.CurrentRevision ||
		!equality.Semantic.DeepEqual(a.WorkerSummary, b.WorkerSummary) ||
		!slices.Equal(a.Endpoints, b.Endpoints) ||
		!equality.Semantic.DeepEqual(a.Roles, b.Roles) {
		return false
	}
	if !equalMetaTimePtr(a.ReadySince, b.ReadySince) || !equalMetaTimePtr(a.LastActiveTime, b.LastActiveTime) {
		return false
	}
	return slices.EqualFunc(a.Conditions, b.Conditions, equalCondition)
}

func equalRouteStatus(a, b *v1.InferenceRouteStatus) bool {
	if a == b {
		return true
	}
	if a == nil || b == nil {
		return false
	}
	if a.Phase != b.Phase ||
		a.Message != b.Message ||
		a.HTTPRouteName != b.HTTPRouteName ||
		a.ActiveFailover != b.ActiveFailover ||
		a.ObservedGeneration != b.ObservedGeneration {
		return false
	}
	return slices.EqualFunc(a.Conditions, b.Conditions, equalCondition)
}

func equalMetaTimePtr(a, b *metav1.Time) bool {
	if (a == nil) != (b == nil) {
		return false
	}
	return a == nil || a.Equal(b)
}

func equalCondition(a, b metav1.Condition) bool {
	return a.Type == b.Type &&
		a.Status == b.Status &&
		a.ObservedGeneration == b.ObservedGeneration &&
		a.Reason == b.Reason &&
		a.Message == b.Message &&
		a.LastTransitionTime.Equal(&b.LastTransitionTime)
}

func hasAnyRoleAutoscaling(svc *v1.InferenceDeployment) bool {
	for i := range svc.Spec.Roles {
		if svc.Spec.Roles[i].Autoscaling != nil {
			return true
		}
	}
	return false
}

func patchDeploymentStatus(
	ctx context.Context,
	c client.Client,
	orig *v1.InferenceDeployment,
	cur *v1.InferenceDeployment,
) error {
	if equalServiceStatus(&orig.Status, &cur.Status) {
		return nil
	}
	return client.IgnoreNotFound(c.Status().Patch(ctx, cur, client.MergeFrom(orig)))
}

func patchRouteStatus(
	ctx context.Context,
	c client.Client,
	orig *v1.InferenceRoute,
	cur *v1.InferenceRoute,
) error {
	if equalRouteStatus(&orig.Status, &cur.Status) {
		return nil
	}
	return client.IgnoreNotFound(c.Status().Patch(ctx, cur, client.MergeFrom(orig)))
}
