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
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
	"github.com/scclabs/infersvc/internal/metrics"
	"github.com/scclabs/infersvc/pkg/inferpack"
)

const (
	condLifecycleAutoStopped = "LifecycleAutoStopped"
	condGangSchedulingReady  = "GangSchedulingReady"
	condAutoscalingReady     = "AutoscalingReady"
	condWorkloadDiagnosis    = "WorkloadDiagnosis"
	condHardwareHealth       = "HardwareHealth"
	condPDRouterReady        = "PDRouterReady"
	kindScaledObject         = "ScaledObject"
	groupKEDA                = "keda.sh"
	versionV1Alpha1          = "v1alpha1"
)

// InferenceServiceReconciler compiles InferenceService objects into workloads,
// gang PodGroups, llm-d objects, KEDA autoscalers, and runtime fault/diagnosis status.
type InferenceServiceReconciler struct {
	client.Client
	APIReader                client.Reader
	Scheme                   *runtime.Scheme
	Recorder                 events.EventRecorder
	Now                      func() time.Time
	MaxConcurrentReconciles  int
	DefaultPrometheusAddress string
	DefaultEPPMode           v1.EPPMode
	SharedEPPServiceRef      *v1.ObjectRef
	Fingerprints             *FingerprintCache
	ShardID                  int
	TotalShards              int
	DisableModelHubAdapter   bool
	DisableWorkspaceAdapter  bool
	PropagateLabelPrefixes   []string
	DetectedGangProvider     string
}

// +kubebuilder:rbac:groups=infer.scclabs.dev,resources=inferenceservices;rolloutchannels;lorabindings;modelroutes,verbs=get;list;watch
// +kubebuilder:rbac:groups=infer.scclabs.dev,resources=inferenceservices/status;lorabindings/status;rolloutchannels/status;modelroutes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services;configmaps,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles;rolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=inference.networking.x-k8s.io,resources=inferenceobjectives,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=inference.networking.x-k8s.io,resources=inferencemodelrewrites,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;patch;delete
// +kubebuilder:rbac:groups="",resources=nodes;namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups=discovery.k8s.io,resources=endpointslices,verbs=get;list;watch
// +kubebuilder:rbac:groups=scheduling.volcano.sh,resources=podgroups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=scheduling.x-k8s.io,resources=podgroups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=leaderworkerset.x-k8s.io,resources=leaderworkersets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=inference.networking.k8s.io,resources=inferencepools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=keda.sh,resources=scaledobjects,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=http.keda.sh,resources=httpscaledobjects,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=httproutes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=gateways;referencegrants,verbs=get;list;watch
// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=modelartifacts;modelcaches,verbs=get;list;watch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=instancetypes,verbs=get;list;watch

func (r *InferenceServiceReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)

	var svc v1.InferenceService
	if err := r.Get(ctx, req.NamespacedName, &svc); err != nil {
		if apierrors.IsNotFound(err) {
			metrics.DeleteServiceMetrics(req.Namespace, req.Name)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !svc.DeletionTimestamp.IsZero() {
		metrics.DeleteServiceMetrics(svc.Namespace, svc.Name)
		r.Fingerprints.Invalidate(svc.UID)
		return ctrl.Result{}, nil
	}

	origStatus := svc.Status.DeepCopy()
	now := r.now()

	if err := r.resolveInstanceType(ctx, &svc); err != nil {
		r.markInstanceTypeFailed(&svc, err)
		recordEvent(r.Recorder, &svc, corev1.EventTypeWarning, "InstanceTypeUnavailable", "ResolveInstanceType", err.Error())
		metrics.ReconcileErrors.WithLabelValues("inferenceservice", "InstanceTypeUnavailable").Inc()
		metrics.ObserveServiceStatus(&svc)
		if !equalServiceStatus(origStatus, &svc.Status) {
			return ctrl.Result{}, r.Status().Update(ctx, &svc)
		}
		return ctrl.Result{}, nil
	}

	if err := inferpack.ValidateInferenceService(&svc); err != nil {
		svc.Status.Phase = v1.ServicePhaseDegraded
		svc.Status.Message = err.Error()
		svc.Status.ObservedGeneration = svc.Generation
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: "InvalidSpec",
			Message: err.Error(), ObservedGeneration: svc.Generation,
		})
		recordEvent(r.Recorder, &svc, corev1.EventTypeWarning, "InvalidSpec", "ValidateSpec", err.Error())
		metrics.ReconcileErrors.WithLabelValues("inferenceservice", "InvalidSpec").Inc()
		metrics.ObserveServiceStatus(&svc)
		if !equalServiceStatus(origStatus, &svc.Status) {
			return ctrl.Result{}, r.Status().Update(ctx, &svc)
		}
		return ctrl.Result{}, nil
	}

	// Evaluate TTL / idle auto-stop without mutating the user's stored spec.
	autoStopped, autoStopReason, autoStopMsg, lifecycleRequeue := r.evaluateAutoStop(&svc, now)
	if autoStopped {
		svc.Spec.DesiredState = v1.DesiredStateStopped
	}

	resolved, err := r.resolveModelMount(ctx, &svc)
	if err != nil {
		return ctrl.Result{}, err
	}
	mount, cacheReady, cacheReason, cacheMsg := resolved.Mount, resolved.Ready, resolved.Reason, resolved.Message

	svc.Status.ObservedGeneration = svc.Generation
	svc.Status.ActiveModelDigest = mount.ActiveDigest
	svc.Status.BoundModelCache = mount.BoundCache
	eppMode := inferpack.EffectiveEPPMode(&svc, r.DefaultEPPMode)
	if eppMode == v1.EPPModeDisabled {
		svc.Status.InferencePoolName = ""
	} else {
		svc.Status.InferencePoolName = inferpack.InferencePoolName(svc.Name)
	}
	svc.Status.EPPServiceEndpoint = inferpack.EPPServiceEndpointWithMode(&svc, r.DefaultEPPMode, r.SharedEPPServiceRef)
	svc.Status.CurrentRevision = inferpack.RevisionHash(&svc)

	desiredPods := inferpack.ComputeDesiredPods(&svc)
	svc.Status.DesiredReplicas = desiredPods

	topo := inferpack.EffectiveTopology(svc.Spec.Topology)
	gangApplied, gangProvider, err := r.reconcileGangScheduling(ctx, &svc)
	if err != nil {
		return ctrl.Result{}, err
	}

	renderOpts := inferpack.RenderOptions{
		PropagateLabelPrefixes: r.PropagateLabelPrefixes,
	}
	if gangApplied {
		renderOpts.GangProvider = gangProvider
	}

	hasWorkloads := false
	if !cacheReady {
		hasWorkloads, err = r.hasServingWorkloads(ctx, &svc, topo, mount, renderOpts)
		if err != nil {
			return ctrl.Result{}, err
		}
	}
	var readyReplicas int32
	if cacheReady || hasWorkloads {
		readyReplicas, err = r.reconcileWorkloads(ctx, &svc, topo, mount, renderOpts)
		if err != nil {
			return ctrl.Result{}, err
		}
	}

	poolApplied, poolErr, err := r.reconcileEPPAndAutoscaling(ctx, &svc, topo, now)
	if err != nil {
		return ctrl.Result{}, err
	}

	if err := r.reconcileAvailabilityAndNetwork(ctx, &svc); err != nil {
		return ctrl.Result{}, err
	}

	activeLoRAs, err := r.countActiveLoRAs(ctx, &svc)
	if err != nil {
		return ctrl.Result{}, err
	}
	svc.Status.ActiveLoRABindings = activeLoRAs
	svc.Status.ReadyReplicas = readyReplicas

	podHealth, hwFaultSummary, err := r.reconcilePodHealthAndFaults(ctx, &svc)
	if err != nil {
		return ctrl.Result{}, err
	}
	svc.Status.IsolatedPods = podHealth.IsolatedPods
	svc.Status.FailureDiagnosis = podHealth.FailureMessage
	r.recordRuntimeConditions(&svc, podHealth, hwFaultSummary, origStatus)

	r.updateServiceStatus(
		&svc, poolApplied, poolErr, cacheReady, cacheReason, cacheMsg,
		readyReplicas, desiredPods, podHealth, autoStopped, autoStopReason, autoStopMsg, now,
	)

	if !autoStopped && svc.Spec.DesiredState != v1.DesiredStateStopped {
		if evalAfter := inferpack.EvaluateLifecycle(&svc, now); evalAfter.RequeueAfter > 0 {
			lifecycleRequeue = evalAfter.RequeueAfter
		}
	}

	r.emitPhaseChangeObservability(&svc, origStatus.Phase, topo, now)

	if !equalServiceStatus(origStatus, &svc.Status) {
		if err := r.Status().Update(ctx, &svc); err != nil {
			return ctrl.Result{}, err
		}
		log.V(1).Info("Updated InferenceService status", "inferenceservice", svc.Name, "phase", svc.Status.Phase)
	}
	if poolErr != nil {
		metrics.ReconcileErrors.WithLabelValues("inferenceservice", "InferencePoolApplyFailed").Inc()
		return ctrl.Result{}, fmt.Errorf("apply InferencePool %s: %w", inferpack.InferencePoolName(svc.Name), poolErr)
	}
	return r.nextRequeueResult(&svc, now, lifecycleRequeue), nil
}

func (r *InferenceServiceReconciler) reconcilePodHealthAndFaults(
	ctx context.Context,
	svc *v1.InferenceService,
) (PodHealthSummary, string, error) {
	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		return PodHealthSummary{}, "", nil
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods,
		client.InNamespace(svc.Namespace),
		client.MatchingLabels{v1.LabelService: svc.Name},
	); err != nil {
		return PodHealthSummary{}, "", fmt.Errorf("list workload Pods for InferenceService %s: %w", svc.Name, err)
	}
	podHealth := DiagnoseServicePods(pods.Items)
	isolatedCount, nodePreempt, faultSummary, err := r.reconcileHardwareFaultHealing(ctx, svc, pods.Items)
	if err != nil {
		return PodHealthSummary{}, "", err
	}
	if isolatedCount > podHealth.IsolatedPods {
		podHealth.IsolatedPods = isolatedCount
	}
	if nodePreempt {
		podHealth.Preempting = true
	}
	return podHealth, faultSummary, nil
}

func (r *InferenceServiceReconciler) emitPhaseChangeObservability(
	svc *v1.InferenceService,
	prevPhase v1.ServicePhase,
	topo v1.TopologyMode,
	now time.Time,
) {
	if prevPhase != svc.Status.Phase {
		eventType := corev1.EventTypeNormal
		if svc.Status.Phase == v1.ServicePhaseDegraded || svc.Status.Phase == v1.ServicePhasePreempting {
			eventType = corev1.EventTypeWarning
		}
		recordEvent(r.Recorder, svc, eventType, "PhaseChanged", "Reconcile",
			fmt.Sprintf("InferenceService phase transitioned from %s to %s", prevPhase, svc.Status.Phase))
		if svc.Status.Phase == v1.ServicePhaseReady && !svc.CreationTimestamp.IsZero() {
			engine := string(svc.Spec.Engine.Type)
			if engine == "" {
				engine = string(v1.EngineVLLM)
			}
			metrics.ColdStartDuration.WithLabelValues(svc.Namespace, engine, string(topo)).
				Observe(now.Sub(svc.CreationTimestamp.Time).Seconds())
		}
	}
	metrics.ObserveServiceStatus(svc)
}

func (r *InferenceServiceReconciler) nextRequeueResult(
	svc *v1.InferenceService,
	now time.Time,
	lifecycleRequeue time.Duration,
) ctrl.Result {
	var requeueAfter time.Duration
	if d, ok := nextServiceCronRequeue(svc, now); ok && d > 0 {
		requeueAfter = d
	}
	if lifecycleRequeue > 0 && (requeueAfter == 0 || lifecycleRequeue < requeueAfter) {
		requeueAfter = lifecycleRequeue
	}
	if requeueAfter > 0 {
		return ctrl.Result{RequeueAfter: requeueAfter}
	}
	return ctrl.Result{}
}

func (r *InferenceServiceReconciler) evaluateAutoStop(
	svc *v1.InferenceService,
	now time.Time,
) (stopped bool, reason, message string, requeue time.Duration) {
	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		meta.RemoveStatusCondition(&svc.Status.Conditions, condLifecycleAutoStopped)
		return false, "", "", 0
	}
	if existing := meta.FindStatusCondition(svc.Status.Conditions, condLifecycleAutoStopped); existing != nil &&
		existing.Status == metav1.ConditionTrue &&
		existing.ObservedGeneration == svc.Generation {
		return true, existing.Reason, existing.Message, 0
	}
	// Spec changed since previous auto-stop; clear stale lifecycle stop condition.
	meta.RemoveStatusCondition(&svc.Status.Conditions, condLifecycleAutoStopped)
	eval := inferpack.EvaluateLifecycle(svc, now)
	if eval.ShouldStop {
		recordEvent(r.Recorder, svc, corev1.EventTypeNormal, eval.Reason, "Lifecycle", eval.Message)
		return true, eval.Reason, eval.Message, 0
	}
	return false, "", "", eval.RequeueAfter
}

func (r *InferenceServiceReconciler) reconcileGangScheduling(
	ctx context.Context,
	svc *v1.InferenceService,
) (bool, string, error) {
	if !inferpack.IsGangSchedulingEnabled(svc) {
		for _, gvk := range []schema.GroupVersionKind{inferpack.VolcanoPodGroupGVK, inferpack.SchedulerPluginsPodGroupGVK} {
			if err := r.deleteOwnedUnstructured(ctx, svc, gvk, inferpack.PodGroupName(svc.Name)); err != nil {
				return false, "", err
			}
		}
		meta.RemoveStatusCondition(&svc.Status.Conditions, condGangSchedulingReady)
		return false, "", nil
	}

	provider := inferpack.EffectiveGangProvider(svc, r.DetectedGangProvider)
	pg := inferpack.RenderPodGroup(svc, provider)
	if pg == nil {
		return false, "", nil
	}
	applied, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, pg)
	if err != nil {
		return false, provider, err
	}
	if !applied {
		msg := fmt.Sprintf("Gang PodGroup CRD for provider %q is not installed; falling back to default scheduler", provider)
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condGangSchedulingReady, Status: metav1.ConditionFalse,
			Reason: "GangCRDAbsent", Message: msg, ObservedGeneration: svc.Generation,
		})
		recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "GangCRDAbsent", "GangScheduling", msg)
		return false, "", nil
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: condGangSchedulingReady, Status: metav1.ConditionTrue,
		Reason: "PodGroupSynced",
		Message: fmt.Sprintf("PodGroup %s synced with provider %s (minMember=%d)",
			pg.GetName(), provider, inferpack.EffectiveGangMinMember(svc)),
		ObservedGeneration: svc.Generation,
	})
	return true, provider, nil
}

func (r *InferenceServiceReconciler) reconcileWorkloads(
	ctx context.Context,
	svc *v1.InferenceService,
	topo v1.TopologyMode,
	mount inferpack.ModelMountSpec,
	opts inferpack.RenderOptions,
) (int32, error) {
	if topo == v1.TopologyMultiNode {
		lws, err := inferpack.RenderLeaderWorkerSetWithOptions(svc, mount, opts)
		if err != nil {
			return 0, err
		}
		applied, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, lws)
		if err != nil {
			return 0, err
		}
		if !applied {
			return 0, nil
		}
		groups, err := r.leaderWorkerSetReadyGroups(ctx, lws)
		if err != nil {
			return 0, err
		}
		return groups * inferpack.LeaderWorkerGroupSize(svc), nil
	}

	var readyReplicas int32
	var canaryReady int32
	canaryName := svc.Name + "-canary"
	pdRouterName := inferpack.PDRouterName(svc.Name)
	pdRouterApplied := false

	for _, dep := range inferpack.RenderDeploymentsWithOptions(svc, mount, opts) {
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, dep); err != nil {
			return 0, err
		}
		var cur appsv1.Deployment
		if err := r.Get(ctx, types.NamespacedName{Namespace: dep.Namespace, Name: dep.Name}, &cur); err == nil {
			if dep.Name == pdRouterName {
				pdRouterApplied = true
				desiredRouter := int32(1)
				if dep.Spec.Replicas != nil {
					desiredRouter = *dep.Spec.Replicas
				}
				condStatus := metav1.ConditionFalse
				condReason := "RouterStarting"
				condMsg := fmt.Sprintf("P/D router ready replicas %d/%d", cur.Status.ReadyReplicas, desiredRouter)
				if cur.Status.ReadyReplicas >= desiredRouter && desiredRouter > 0 {
					condStatus = metav1.ConditionTrue
					condReason = "RouterReady"
				}
				meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
					Type: condPDRouterReady, Status: condStatus, Reason: condReason,
					Message: condMsg, ObservedGeneration: svc.Generation,
				})
				continue
			}
			readyReplicas += cur.Status.ReadyReplicas
			if dep.Name == canaryName {
				canaryReady = cur.Status.ReadyReplicas
			}
		}
	}

	if !pdRouterApplied {
		var oldRouter appsv1.Deployment
		if err := r.Get(ctx, types.NamespacedName{Name: pdRouterName, Namespace: svc.Namespace}, &oldRouter); err == nil {
			if metav1.IsControlledBy(&oldRouter, svc) {
				if delErr := client.IgnoreNotFound(r.Delete(ctx, &oldRouter)); delErr != nil {
					return 0, delErr
				}
			}
		} else if !apierrors.IsNotFound(err) {
			return 0, err
		}
		meta.RemoveStatusCondition(&svc.Status.Conditions, condPDRouterReady)
	}

	if !inferpack.IsCanaryActive(svc) {
		var canary appsv1.Deployment
		if err := r.Get(ctx, types.NamespacedName{Name: canaryName, Namespace: svc.Namespace}, &canary); err == nil {
			if metav1.IsControlledBy(&canary, svc) {
				if delErr := client.IgnoreNotFound(r.Delete(ctx, &canary)); delErr != nil {
					return 0, delErr
				}
			}
		} else if !apierrors.IsNotFound(err) {
			return 0, err
		}
		var canarySvc corev1.Service
		if err := r.Get(ctx, types.NamespacedName{Name: inferpack.CanaryServiceName(svc.Name), Namespace: svc.Namespace}, &canarySvc); err == nil {
			if metav1.IsControlledBy(&canarySvc, svc) {
				if delErr := client.IgnoreNotFound(r.Delete(ctx, &canarySvc)); delErr != nil {
					return 0, delErr
				}
			}
		} else if !apierrors.IsNotFound(err) {
			return 0, err
		}
		svc.Status.CanaryRevision = ""
		svc.Status.CanaryReadyReplicas = 0
	} else {
		if canarySvc := inferpack.RenderCanaryService(svc); canarySvc != nil {
			if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, canarySvc); err != nil {
				return 0, err
			}
		}
		svc.Status.CanaryRevision = inferpack.RevisionHash(svc) + "-canary"
		svc.Status.CanaryReadyReplicas = canaryReady
	}
	return readyReplicas, nil
}

func (r *InferenceServiceReconciler) reconcileEPPAndAutoscaling(
	ctx context.Context,
	svc *v1.InferenceService,
	topo v1.TopologyMode,
	now time.Time,
) (poolApplied bool, poolErr error, err error) {
	servingSvc := inferpack.RenderServingService(svc)
	if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, servingSvc); err != nil {
		return false, nil, err
	}
	if err := r.reconcileDisaggregatedPoolServices(ctx, svc); err != nil {
		return false, nil, err
	}
	if err := r.reconcileEPPResources(ctx, svc); err != nil {
		return false, nil, err
	}

	if pool := inferpack.RenderInferencePoolWithMode(svc, r.DefaultEPPMode, r.SharedEPPServiceRef); pool != nil {
		poolApplied, poolErr = inferencePoolApplyResult(
			applyOwned(ctx, r.Client, r.Scheme, svc, pool))
	} else {
		poolApplied = true
	}

	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		if cleanErr := r.cleanupAutoscalingAndObjectiveOnStop(ctx, svc); cleanErr != nil {
			return poolApplied, poolErr, cleanErr
		}
		meta.RemoveStatusCondition(&svc.Status.Conditions, condAutoscalingReady)
		return poolApplied, poolErr, nil
	}

	if obj := inferpack.RenderInferenceObjective(svc); obj != nil {
		if _, objErr := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, obj); objErr != nil {
			return poolApplied, poolErr, objErr
		}
	}
	if err := r.reconcileKEDAAutoscaling(ctx, svc, topo, now); err != nil {
		return poolApplied, poolErr, err
	}
	return poolApplied, poolErr, nil
}

func (r *InferenceServiceReconciler) reconcileDisaggregatedPoolServices(
	ctx context.Context,
	svc *v1.InferenceService,
) error {
	desiredPDServices := map[string]struct{}{}
	for _, pdSvc := range inferpack.RenderDisaggregatedPoolServices(svc) {
		desiredPDServices[pdSvc.Name] = struct{}{}
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, pdSvc); err != nil {
			return err
		}
	}
	for _, name := range []string{inferpack.PrefillServiceName(svc.Name), inferpack.DecodeServiceName(svc.Name)} {
		if _, keep := desiredPDServices[name]; keep {
			continue
		}
		var existing corev1.Service
		if getErr := r.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: name}, &existing); getErr == nil {
			if metav1.IsControlledBy(&existing, svc) {
				if delErr := client.IgnoreNotFound(r.Delete(ctx, &existing)); delErr != nil {
					return delErr
				}
			}
		} else if !apierrors.IsNotFound(getErr) {
			return getErr
		}
	}
	return nil
}

func (r *InferenceServiceReconciler) reconcileEPPResources(
	ctx context.Context,
	svc *v1.InferenceService,
) error {
	switch inferpack.EffectiveEPPMode(svc, r.DefaultEPPMode) {
	case v1.EPPModeDedicated:
		for _, obj := range []client.Object{
			inferpack.RenderEPPServiceAccount(svc),
			inferpack.RenderEPPRole(svc),
			inferpack.RenderEPPRoleBinding(svc),
			inferpack.RenderEPPDeployment(svc),
			inferpack.RenderEPPService(svc),
		} {
			if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, obj); err != nil {
				return err
			}
		}
	case v1.EPPModeShared:
		if extSvc := inferpack.RenderSharedEPPExternalNameService(svc, r.DefaultEPPMode, r.SharedEPPServiceRef); extSvc != nil {
			return applyOwnedTyped(ctx, r.Client, r.Scheme, svc, extSvc)
		}
	}
	return nil
}

func (r *InferenceServiceReconciler) reconcileKEDAAutoscaling(
	ctx context.Context,
	svc *v1.InferenceService,
	topo v1.TopologyMode,
	now time.Time,
) error {
	promAddr := r.DefaultPrometheusAddress
	kedaRequested := false
	kedaAbsent := false

	if topo == v1.TopologyDisaggregated {
		for _, so := range inferpack.RenderDisaggregatedScaledObjects(svc, promAddr, now) {
			kedaRequested = true
			applied, kedaErr := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, so)
			if kedaErr != nil {
				return kedaErr
			}
			if !applied {
				kedaAbsent = true
			}
		}
	}
	if so := inferpack.RenderScaledObjectWithOptions(svc, svc.Name, svc.Name+"-keda", svc.Spec.Autoscaling, promAddr, now); so != nil {
		kedaRequested = true
		applied, kedaErr := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, so)
		if kedaErr != nil {
			return kedaErr
		}
		if !applied {
			kedaAbsent = true
		}
	}
	if httpSO := inferpack.RenderHTTPScaledObject(svc, svc.Name, now); httpSO != nil {
		if _, httpErr := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, httpSO); httpErr != nil {
			return httpErr
		}
	}

	if !kedaRequested {
		meta.RemoveStatusCondition(&svc.Status.Conditions, condAutoscalingReady)
		return nil
	}
	if kedaAbsent {
		msg := "KEDA ScaledObject CRD (keda.sh/v1alpha1) is not installed; GPU/KV-cache autoscaling disabled (no CPU HPA fallback)"
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condAutoscalingReady, Status: metav1.ConditionFalse,
			Reason: "KEDACRDAbsent", Message: msg, ObservedGeneration: svc.Generation,
		})
		recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "KEDACRDAbsent", "Autoscaling", msg)
		return nil
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: condAutoscalingReady, Status: metav1.ConditionTrue,
		Reason: "ScaledObjectSynced", Message: "KEDA ScaledObject synchronized",
		ObservedGeneration: svc.Generation,
	})
	return nil
}

func (r *InferenceServiceReconciler) leaderWorkerSetReadyGroups(
	ctx context.Context,
	lws *unstructured.Unstructured,
) (int32, error) {
	cur := &unstructured.Unstructured{}
	cur.SetGroupVersionKind(lws.GroupVersionKind())
	if err := r.reader().Get(ctx, client.ObjectKeyFromObject(lws), cur); err != nil {
		if isCRDNotInstalled(err) {
			return 0, nil
		}
		return 0, err
	}
	groups, _, err := unstructured.NestedInt64(cur.Object, "status", "readyReplicas")
	if err != nil {
		return 0, err
	}
	return int32(groups), nil
}

func (r *InferenceServiceReconciler) hasServingWorkloads(
	ctx context.Context,
	svc *v1.InferenceService,
	topo v1.TopologyMode,
	mount inferpack.ModelMountSpec,
	opts inferpack.RenderOptions,
) (bool, error) {
	if topo == v1.TopologyMultiNode {
		lws, err := inferpack.RenderLeaderWorkerSetWithOptions(svc, mount, opts)
		if err != nil {
			return false, err
		}
		cur := &unstructured.Unstructured{}
		cur.SetGroupVersionKind(lws.GroupVersionKind())
		err = r.Get(ctx, client.ObjectKeyFromObject(lws), cur)
		if err == nil {
			return true, nil
		}
		if meta.IsNoMatchError(err) || apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	for _, dep := range inferpack.RenderDeploymentsWithOptions(svc, mount, opts) {
		var cur appsv1.Deployment
		err := r.Get(ctx, types.NamespacedName{Namespace: dep.Namespace, Name: dep.Name}, &cur)
		if err == nil {
			return true, nil
		}
		if !apierrors.IsNotFound(err) {
			return false, err
		}
	}
	return false, nil
}

func (r *InferenceServiceReconciler) recordRuntimeConditions(
	svc *v1.InferenceService,
	podHealth PodHealthSummary,
	hwFaultSummary string,
	origStatus *v1.InferenceServiceStatus,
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

func (r *InferenceServiceReconciler) updateServiceStatus(
	svc *v1.InferenceService,
	poolApplied bool,
	poolErr error,
	cacheReady bool,
	cacheReason string,
	cacheMsg string,
	readyReplicas, desiredPods int32,
	podHealth PodHealthSummary,
	autoStopped bool,
	autoStopReason, autoStopMsg string,
	now time.Time,
) {
	switch {
	case autoStopped:
		svc.Status.Phase = v1.ServicePhaseStopped
		svc.Status.Message = autoStopMsg
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condLifecycleAutoStopped, Status: metav1.ConditionTrue,
			Reason: autoStopReason, Message: autoStopMsg,
			ObservedGeneration: svc.Generation,
		})
	case svc.Spec.DesiredState == v1.DesiredStateStopped:
		svc.Status.Phase = v1.ServicePhaseStopped
		svc.Status.Message = "Stopped by user"
		svc.Status.ReadySince = nil
	case !cacheReady && (cacheReason == modelSourceUnavailableReason || cacheReason == crossNamespaceDeniedReason):
		svc.Status.Phase = v1.ServicePhaseDegraded
		svc.Status.Message = cacheMsg
	case !cacheReady:
		svc.Status.Phase = v1.ServicePhaseWarmingCache
		svc.Status.Message = cacheMsg
	case podHealth.Preempting:
		svc.Status.Phase = v1.ServicePhasePreempting
		svc.Status.Message = "Workload Pod or host node preemption detected; shifting traffic or replacing replicas"
		recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "SpotPreemptionDetected", "Preemption", svc.Status.Message)
	case desiredPods == 0 && readyReplicas == 0 && svc.Spec.Autoscaling != nil:
		svc.Status.Phase = v1.ServicePhaseScaledToZero
		svc.Status.Message = "Scaled to zero; awaiting incoming requests"
	case readyReplicas == 0 && podHealth.FailureCategory != "":
		svc.Status.Phase = v1.ServicePhaseDegraded
		svc.Status.Message = podHealth.FailureMessage
	case readyReplicas >= desiredPods && desiredPods > 0:
		svc.Status.Phase = v1.ServicePhaseReady
		svc.Status.Message = ""
		if svc.Status.ReadySince == nil {
			t := metav1.NewTime(now)
			svc.Status.ReadySince = &t
		}
		if svc.Status.LastActiveTime == nil || now.Sub(svc.Status.LastActiveTime.Time) >= 5*time.Minute {
			t := metav1.NewTime(now)
			svc.Status.LastActiveTime = &t
		}
	default:
		svc.Status.Phase = v1.ServicePhaseStarting
		svc.Status.Message = "Waiting for serving replicas"
	}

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

	setInferencePoolCondition(&svc.Status.Conditions, svc.Generation, poolApplied, poolErr)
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
		cond.Reason = "InferencePoolCRDAbsent"
		cond.Message = "InferencePool CRD absent; EPP Service ready directly"
	}
	meta.SetStatusCondition(conds, cond)
}

func (r *InferenceServiceReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

type modelMountResult struct {
	Mount   inferpack.ModelMountSpec
	Ready   bool
	Reason  string
	Message string
}

func (r *InferenceServiceReconciler) resolveModelMount(
	ctx context.Context,
	svc *v1.InferenceService,
) (modelMountResult, error) {
	mount := inferpack.ModelMountSpec{
		PVCName:   svc.Spec.ModelRef.PVCName,
		SubPath:   svc.Spec.ModelRef.SubPath,
		MountPath: svc.Spec.ModelRef.MountPath,
	}
	if mount.MountPath == "" {
		mount.MountPath = inferpack.DefaultModelMountPath
	}
	if svc.Spec.ModelRef.Name == "" {
		if svc.Spec.ModelRef.StorageURI != "" && mount.PVCName == "" {
			return modelMountResult{Mount: mount, Ready: true,
				Message: "Remote storageUri configured via model-fetcher init container"}, nil
		}
		return modelMountResult{Mount: mount, Ready: true,
			Message: "Direct PVC or container model path configured"}, nil
	}

	if r.DisableModelHubAdapter {
		if mount.PVCName != "" {
			return modelMountResult{Mount: mount, Ready: true,
				Message: "ModelHub adapter disabled; proceeding with direct PVC configuration"}, nil
		}
		return modelMountResult{Mount: mount, Ready: false, Reason: modelSourceUnavailableReason,
			Message: fmt.Sprintf("ModelHub adapter is disabled and spec.modelRef.pvcName is empty; cannot resolve modelRef.name %q",
				svc.Spec.ModelRef.Name)}, nil
	}

	refNS := defaultNamespace(svc.Spec.ModelRef.Namespace, svc.Namespace)
	reader := r.reader()

	art := &unstructured.Unstructured{}
	art.SetGroupVersionKind(schema.GroupVersionKind{
		Group: modelDockAPIGroup, Version: modelDockAPIVersion, Kind: "ModelArtifact",
	})
	err := reader.Get(ctx, types.NamespacedName{Namespace: refNS, Name: svc.Spec.ModelRef.Name}, art)
	switch {
	case meta.IsNoMatchError(err):
		if mount.PVCName != "" {
			return modelMountResult{Mount: mount, Ready: true,
				Message: "ModelHub CRD absent or artifact external; proceeding with direct configuration"}, nil
		}
		if refNS != svc.Namespace {
			allowed, authErr := checkReferenceGrants(ctx, reader, svc.Namespace, v1.GroupVersion.Group,
				"InferenceService", modelDockAPIGroup, "ModelArtifact", refNS, svc.Spec.ModelRef.Name)
			if authErr != nil {
				return modelMountResult{Mount: mount, Ready: false, Message: authErr.Error()}, authErr
			}
			if !allowed {
				return modelMountResult{Mount: mount, Ready: false, Reason: crossNamespaceDeniedReason,
					Message: fmt.Sprintf("Cross-namespace ModelRef %s/%s is not authorized by target policy",
						refNS, svc.Spec.ModelRef.Name)}, nil
			}
		}
		return modelMountResult{Mount: mount, Ready: false, Reason: modelSourceUnavailableReason,
			Message: fmt.Sprintf("ModelHub API %s/%s is not installed and spec.modelRef.pvcName is empty; "+
				"ModelArtifact %q cannot be resolved, so no model volume can be mounted",
				modelDockAPIGroup, modelDockAPIVersion, svc.Spec.ModelRef.Name)}, nil
	case apierrors.IsNotFound(err):
		if refNS != svc.Namespace {
			allowed, authErr := checkReferenceGrants(ctx, reader, svc.Namespace, v1.GroupVersion.Group,
				"InferenceService", modelDockAPIGroup, "ModelArtifact", refNS, svc.Spec.ModelRef.Name)
			if authErr != nil {
				return modelMountResult{Mount: mount, Ready: false, Message: authErr.Error()}, authErr
			}
			if !allowed {
				return modelMountResult{Mount: mount, Ready: false, Reason: crossNamespaceDeniedReason,
					Message: fmt.Sprintf("Cross-namespace ModelRef %s/%s is not authorized by target policy",
						refNS, svc.Spec.ModelRef.Name)}, nil
			}
		}
		if mount.PVCName != "" {
			return modelMountResult{Mount: mount, Ready: true,
				Message: "ModelHub CRD absent or artifact external; proceeding with direct configuration"}, nil
		}
		return modelMountResult{Mount: mount, Ready: false, Reason: modelSourceUnavailableReason,
			Message: fmt.Sprintf("ModelArtifact %s/%s does not exist and spec.modelRef.pvcName is empty; "+
				"nothing can be mounted for modelRef.name %q",
				refNS, svc.Spec.ModelRef.Name, svc.Spec.ModelRef.Name)}, nil
	case err != nil:
		return modelMountResult{Mount: mount, Ready: false, Message: err.Error()}, err
	}

	if refNS != svc.Namespace {
		allowed, authErr := authorizeCrossNamespace(ctx, reader, svc.Namespace, v1.GroupVersion.Group,
			"InferenceService", art, modelDockAPIGroup, "ModelArtifact", refNS, svc.Spec.ModelRef.Name)
		if authErr != nil {
			return modelMountResult{Mount: mount, Ready: false, Message: authErr.Error()}, authErr
		}
		if !allowed {
			return modelMountResult{Mount: mount, Ready: false, Reason: crossNamespaceDeniedReason,
				Message: fmt.Sprintf("Cross-namespace ModelRef %s/%s is not authorized by target policy",
					refNS, svc.Spec.ModelRef.Name)}, nil
		}
	}

	digest, _, _ := unstructured.NestedString(art.Object, "spec", "ociDigest")
	mount.ActiveDigest = digest

	caches := &unstructured.UnstructuredList{}
	caches.SetGroupVersionKind(schema.GroupVersionKind{
		Group: modelDockAPIGroup, Version: modelDockAPIVersion, Kind: "ModelCacheList",
	})
	if err := reader.List(ctx, caches, client.InNamespace(refNS)); err == nil {
		for i := range caches.Items {
			c := &caches.Items[i]
			artRef, _, _ := unstructured.NestedString(c.Object, "spec", "artifactRef", "name")
			if artRef != svc.Spec.ModelRef.Name {
				continue
			}
			mount.BoundCache = c.GetName()
			phase, _, _ := unstructured.NestedString(c.Object, "status", "phase")
			claimName, _, _ := unstructured.NestedString(c.Object, "status", "mountSpec", "claimName")
			subPath, _, _ := unstructured.NestedString(c.Object, "status", "mountSpec", "subPath")
			if claimName == "" {
				claimName, _, _ = unstructured.NestedString(c.Object, "spec", "sharedFilesystem", "pvcName")
			}
			if phase == condReady && claimName != "" {
				mount.PVCName = claimName
				mount.SubPath = subPath
				return modelMountResult{Mount: mount, Ready: true,
					Message: "Bound ready ModelCache " + c.GetName()}, nil
			}
			return modelMountResult{Mount: mount, Ready: false,
				Message: "Waiting for ModelCache " + c.GetName() + " to become Ready"}, nil
		}
	}
	return modelMountResult{Mount: mount, Ready: true, Message: "ModelArtifact resolved"}, nil
}

func (r *InferenceServiceReconciler) countActiveLoRAs(ctx context.Context, svc *v1.InferenceService) (int32, error) {
	list := &v1.LoRABindingList{}
	key := svc.Namespace + "/" + svc.Name
	indexed := true
	if err := r.List(ctx, list, client.MatchingFields{loRABindingBaseIndex: key}); err != nil {
		if !isFieldSelectorUnsupported(err) {
			return 0, err
		}
		indexed = false
		if err := r.List(ctx, list); err != nil {
			return 0, err
		}
	}
	var count int32
	for i := range list.Items {
		b := &list.Items[i]
		if !indexed {
			targetNS := defaultNamespace(b.Spec.TargetBaseServiceRef.Namespace, b.Namespace)
			if targetNS != svc.Namespace || b.Spec.TargetBaseServiceRef.Name != svc.Name {
				continue
			}
		}
		if b.Status.Phase == v1.LoRAPhaseActive {
			count++
		}
	}
	return count, nil
}

func (r *InferenceServiceReconciler) serviceForLoRABinding(_ context.Context, obj client.Object) []reconcile.Request {
	b, ok := obj.(*v1.LoRABinding)
	if !ok {
		return nil
	}
	targetNS := defaultNamespace(b.Spec.TargetBaseServiceRef.Namespace, b.Namespace)
	if b.Spec.TargetBaseServiceRef.Name == "" {
		return nil
	}
	return []reconcile.Request{{
		NamespacedName: types.NamespacedName{Namespace: targetNS, Name: b.Spec.TargetBaseServiceRef.Name},
	}}
}

func equalServiceStatus(a, b *v1.InferenceServiceStatus) bool {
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
		a.InstanceType != b.InstanceType ||
		a.BoundModelCache != b.BoundModelCache ||
		a.InferencePoolName != b.InferencePoolName ||
		a.EPPServiceEndpoint != b.EPPServiceEndpoint ||
		a.ReadyReplicas != b.ReadyReplicas ||
		a.CanaryReadyReplicas != b.CanaryReadyReplicas ||
		a.DesiredReplicas != b.DesiredReplicas ||
		a.IsolatedPods != b.IsolatedPods ||
		a.ActiveLoRABindings != b.ActiveLoRABindings ||
		a.CurrentRevision != b.CurrentRevision ||
		a.CanaryRevision != b.CanaryRevision {
		return false
	}
	if !equalMetaTimePtr(a.ReadySince, b.ReadySince) || !equalMetaTimePtr(a.LastActiveTime, b.LastActiveTime) {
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

func (r *InferenceServiceReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ensureFieldIndex(mgr, &v1.InferenceService{}, instanceTypeIndex, indexInferenceServiceInstanceType); err != nil {
		return err
	}
	if err := ensureFieldIndex(mgr, &v1.LoRABinding{}, loRABindingBaseIndex, indexLoRABindingBase); err != nil {
		return err
	}

	// Detect installed gang scheduling provider (Volcano preferred over scheduler-plugins).
	if r.DetectedGangProvider == "" {
		if _, err := mgr.GetRESTMapper().RESTMapping(inferpack.VolcanoPodGroupGVK.GroupKind(), inferpack.VolcanoPodGroupGVK.Version); err == nil {
			r.DetectedGangProvider = inferpack.GangProviderVolcano
		} else if _, err := mgr.GetRESTMapper().RESTMapping(inferpack.SchedulerPluginsPodGroupGVK.GroupKind(), inferpack.SchedulerPluginsPodGroupGVK.Version); err == nil {
			r.DetectedGangProvider = inferpack.GangProviderSchedulerPlugins
		}
	}

	bldr := ctrl.NewControllerManagedBy(mgr).
		For(&v1.InferenceService{}, builder.WithPredicates(
			specOrMetaChangedPredicate(),
			shardPredicate(r.ShardID, r.TotalShards),
		)).
		Owns(&appsv1.Deployment{}, builder.WithPredicates(deploymentChangedPredicate())).
		Owns(&corev1.Service{}, builder.WithPredicates(serviceChangedPredicate())).
		Watches(&v1.LoRABinding{},
			handler.EnqueueRequestsFromMapFunc(r.serviceForLoRABinding),
			builder.WithPredicates(loRABindingChangedPredicate())).
		Watches(&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.servicesForPod),
			builder.WithPredicates(workloadPodPredicate()))

	if !r.DisableWorkspaceAdapter {
		if _, err := mgr.GetRESTMapper().RESTMapping(inferpack.InstanceTypeGVK.GroupKind()); err == nil {
			flavor := &unstructured.Unstructured{}
			flavor.SetGroupVersionKind(inferpack.InstanceTypeGVK)
			bldr = bldr.Watches(flavor, handler.EnqueueRequestsFromMapFunc(r.servicesForInstanceType))
		}
	}
	lwsGVK := schema.GroupVersionKind{Group: "leaderworkerset.x-k8s.io", Version: "v1", Kind: "LeaderWorkerSet"}
	if _, err := mgr.GetRESTMapper().RESTMapping(lwsGVK.GroupKind(), lwsGVK.Version); err == nil {
		lws := &unstructured.Unstructured{}
		lws.SetGroupVersionKind(lwsGVK)
		bldr = bldr.Owns(lws, builder.WithPredicates(lwsChangedPredicate()))
	}
	return bldr.
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("inferenceservice").
		Complete(r)
}

func (r *InferenceServiceReconciler) reconcileAvailabilityAndNetwork(
	ctx context.Context,
	svc *v1.InferenceService,
) error {
	desiredPDBs := inferpack.RenderPodDisruptionBudgets(svc)
	desiredPDBNames := make(map[string]struct{}, len(desiredPDBs))
	for _, pdb := range desiredPDBs {
		desiredPDBNames[pdb.Name] = struct{}{}
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, pdb); err != nil {
			return err
		}
	}
	for _, role := range []string{"serving", "prefill", "decode"} {
		name := inferpack.PDBName(svc.Name, role)
		if _, keep := desiredPDBNames[name]; keep {
			continue
		}
		var existing policyv1.PodDisruptionBudget
		if err := r.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: name}, &existing); err == nil {
			if metav1.IsControlledBy(&existing, svc) {
				if delErr := client.IgnoreNotFound(r.Delete(ctx, &existing)); delErr != nil {
					return delErr
				}
			}
		} else if !apierrors.IsNotFound(err) {
			return err
		}
	}

	if netpol := inferpack.RenderNetworkPolicy(svc); netpol != nil {
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, netpol); err != nil {
			return err
		}
	} else {
		var existing networkingv1.NetworkPolicy
		if err := r.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: inferpack.NetworkPolicyName(svc.Name)}, &existing); err == nil {
			if metav1.IsControlledBy(&existing, svc) {
				if delErr := client.IgnoreNotFound(r.Delete(ctx, &existing)); delErr != nil {
					return delErr
				}
			}
		} else if !apierrors.IsNotFound(err) {
			return err
		}
	}
	return nil
}

func (r *InferenceServiceReconciler) cleanupAutoscalingAndObjectiveOnStop(ctx context.Context, svc *v1.InferenceService) error {
	for _, item := range []struct {
		gvk  schema.GroupVersionKind
		name string
	}{
		{schema.GroupVersionKind{Group: groupKEDA, Version: versionV1Alpha1, Kind: kindScaledObject}, svc.Name + "-keda"},
		{schema.GroupVersionKind{Group: groupKEDA, Version: versionV1Alpha1, Kind: kindScaledObject}, svc.Name + "-prefill-keda"},
		{schema.GroupVersionKind{Group: groupKEDA, Version: versionV1Alpha1, Kind: kindScaledObject}, svc.Name + "-decode-keda"},
		{schema.GroupVersionKind{Group: "http.keda.sh", Version: versionV1Alpha1, Kind: "HTTPScaledObject"}, inferpack.HTTPScaledObjectName(svc.Name)},
		{schema.GroupVersionKind{Group: "inference.networking.x-k8s.io", Version: "v1alpha2", Kind: "InferenceObjective"}, inferpack.InferenceObjectiveName(svc.Name)},
	} {
		if err := r.deleteOwnedUnstructured(ctx, svc, item.gvk, item.name); err != nil {
			return err
		}
	}
	return nil
}

func (r *InferenceServiceReconciler) deleteOwnedUnstructured(
	ctx context.Context,
	svc *v1.InferenceService,
	gvk schema.GroupVersionKind,
	name string,
) error {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	err := r.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: name}, u)
	if isCRDNotInstalled(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(u, svc) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, u))
}

func nextServiceCronRequeue(svc *v1.InferenceService, now time.Time) (time.Duration, bool) {
	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		return 0, false
	}
	var best time.Duration
	found := false
	for _, as := range []*v1.AutoscalingSpec{
		svc.Spec.Autoscaling,
		func() *v1.AutoscalingSpec {
			if svc.Spec.Topology.PrefillPool != nil {
				return svc.Spec.Topology.PrefillPool.Autoscaling
			}
			return nil
		}(),
		func() *v1.AutoscalingSpec {
			if svc.Spec.Topology.DecodePool != nil {
				return svc.Spec.Topology.DecodePool.Autoscaling
			}
			return nil
		}(),
	} {
		if d, ok := inferpack.NextCronTransition(as, now); ok && (!found || d < best) {
			best = d
			found = true
		}
	}
	if !found {
		return 0, false
	}
	return best, true
}
