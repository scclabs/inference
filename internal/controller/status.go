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
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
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
	hasAutoscaledRole     bool
	hasPositiveEngineRole bool
	allRolesReady         bool
	rollingOut            bool
	pdRouterEnabled       bool
	pdRouterReady         bool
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
		roles:         make([]v1.RoleStatus, 0, len(plans)),
	}
	for _, rp := range plans {
		if !rp.IsEngineWorker {
			r.observePDRouterReadiness(ctx, svc, rp, &out)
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
	if !out.pdRouterEnabled {
		meta.RemoveStatusCondition(&svc.Status.Conditions, condPDRouterReady)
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

func (r *InferenceDeploymentReconciler) observePDRouterReadiness(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	rp compiler.RolePlan,
	out *workloadReadiness,
) {
	out.pdRouterEnabled = true
	desiredRouter := rp.DesiredReplicas
	var routerReady, routerUpdated int32
	if cur, ok := r.readOwnedDeployment(ctx, svc.Namespace, rp.WorkloadName); ok {
		routerReady = cur.Status.ReadyReplicas
		routerUpdated = cur.Status.UpdatedReplicas
	}
	out.roles = append(out.roles, v1.RoleStatus{
		Name:            rp.Role,
		WorkloadKind:    rp.WorkloadKind,
		DesiredReplicas: desiredRouter,
		ReadyReplicas:   routerReady,
		UpdatedReplicas: routerUpdated,
	})
	condStatus := metav1.ConditionFalse
	condReason := "RouterStarting"
	condMsg := fmt.Sprintf("P/D router ready replicas %d/%d", routerReady, desiredRouter)
	if desiredRouter > 0 && routerReady >= desiredRouter {
		out.pdRouterReady = true
		condStatus = metav1.ConditionTrue
		condReason = "RouterReady"
	} else if desiredRouter > 0 {
		out.allRolesReady = false
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: condPDRouterReady, Status: condStatus, Reason: condReason,
		Message: condMsg, ObservedGeneration: svc.Generation,
	})
}

func (r *InferenceDeploymentReconciler) observeLWSRoleReadiness(
	ctx context.Context,
	namespace string,
	rp compiler.RolePlan,
	out *workloadReadiness,
) error {
	desiredGroups := rp.DesiredReplicas
	var readyGroups, updatedGroups int32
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
		}
	}
	if desiredGroups > 0 {
		out.hasPositiveEngineRole = true
	}
	out.desiredPods += desiredGroups * rp.PodsPerReplica
	out.readyReplicas += readyGroups * rp.PodsPerReplica
	if desiredGroups > 0 && readyGroups < desiredGroups {
		out.allRolesReady = false
	}
	if desiredGroups > 0 && readyGroups > 0 && updatedGroups > 0 && updatedGroups < desiredGroups {
		out.rollingOut = true
	}
	out.roles = append(out.roles, v1.RoleStatus{
		Name:            rp.Role,
		WorkloadKind:    rp.WorkloadKind,
		Flavor:          rp.FlavorName,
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
	}
	if desired > 0 {
		out.hasPositiveEngineRole = true
	}
	out.desiredPods += desired
	if desired > 0 && depReady < desired {
		out.allRolesReady = false
	}
	out.roles = append(out.roles, v1.RoleStatus{
		Name:            rp.Role,
		WorkloadKind:    rp.WorkloadKind,
		Flavor:          rp.FlavorName,
		DesiredReplicas: desired,
		ReadyReplicas:   depReady,
		UpdatedReplicas: depUpdated,
	})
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
	// Detect replicas=1 or final surge rollouts where UpdatedReplicas == desired while
	// both old and new ReplicaSets coexist (Replicas > UpdatedReplicas).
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
		effectiveStopped || svc.Spec.DesiredState == v1.DesiredStateStopped || r.DisableGatewayIntegration {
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
	routerBlocking := w.pdRouterEnabled && !w.pdRouterReady
	readyCondStatus := metav1.ConditionFalse
	var readyCondReason string
	switch {
	case autoStopped:
		svc.Status.Phase = v1.DeploymentPhaseStopped
		svc.Status.Message = autoStopMsg
		// Clear ReadySince and LastActiveTime on auto-stop so waking the deployment later
		// does not immediately re-trigger TTL/idle auto-stop before new Pods become ready.
		svc.Status.ReadySince = nil
		svc.Status.LastActiveTime = nil
		readyCondReason = v1.ReasonStopped
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condLifecycleAutoStopped, Status: metav1.ConditionTrue,
			Reason: autoStopReason, Message: autoStopMsg,
			ObservedGeneration: svc.Generation,
		})
	case svc.Spec.DesiredState == v1.DesiredStateStopped:
		svc.Status.Phase = v1.DeploymentPhaseStopped
		svc.Status.Message = "Stopped by user"
		svc.Status.ReadySince = nil
		svc.Status.LastActiveTime = nil
		readyCondReason = v1.ReasonStopped
	case !cacheReady && (cacheReason == spi.ReasonModelSourceUnavailable ||
		cacheReason == spi.ReasonCrossNamespaceDenied ||
		cacheReason == spi.ReasonUnsupportedModelKind):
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
	case desiredPods == 0 && w.readyReplicas == 0 && (w.hasAutoscaledRole || svc.Spec.Autoscaling != nil):
		svc.Status.Phase = v1.DeploymentPhaseScaledToZero
		svc.Status.Message = "Scaled to zero; awaiting incoming requests"
		// Clear ReadySince when scaled to zero so waking up does not immediately trigger TTL auto-stop.
		svc.Status.ReadySince = nil
		readyCondReason = v1.ReasonScaledToZero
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
		msg := podHealth.UnschedulableMessage
		if msg == "" {
			msg = "Waiting for cluster capacity to schedule workload Pods"
		}
		svc.Status.Message = msg
		readyCondReason = v1.ReasonUnschedulable
	case routerBlocking:
		svc.Status.Phase = v1.DeploymentPhaseStarting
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
		a.IsolatedPods != b.IsolatedPods ||
		a.CurrentRevision != b.CurrentRevision ||
		!slices.Equal(a.Roles, b.Roles) {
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
