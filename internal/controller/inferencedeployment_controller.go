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

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/adapters/activity"
	"github.com/scclabs/inference/internal/adapters/builtin"
	"github.com/scclabs/inference/internal/adapters/modelhub"
	"github.com/scclabs/inference/internal/adapters/workspace"
	"github.com/scclabs/inference/internal/metrics"
	"github.com/scclabs/inference/pkg/compiler"
	"github.com/scclabs/inference/pkg/spi"
)

const (
	condLifecycleAutoStopped     = "LifecycleAutoStopped"
	condGangSchedulingReady      = "GangSchedulingReady"
	condAutoscalingReady         = "AutoscalingReady"
	condWorkloadDiagnosis        = "WorkloadDiagnosis"
	condHardwareHealth           = "HardwareHealth"
	condPDRouterReady            = "PDRouterReady"
	condExposeReady              = "ExposeReady"
	condReasonGatewayRefRequired = "GatewayRefRequired"
)

// InferenceDeploymentReconciler compiles InferenceDeployment objects into workloads,
// gang PodGroups, llm-d objects, KEDA autoscalers, and runtime fault/diagnosis status.
type InferenceDeploymentReconciler struct {
	client.Client
	APIReader                      client.Reader
	Scheme                         *runtime.Scheme
	Recorder                       events.EventRecorder
	Now                            func() time.Time
	MaxConcurrentReconciles        int
	DefaultPrometheusAddress       string
	DefaultEPPMode                 v1.EPPMode
	SharedEPPServiceRef            *v1.ObjectRef
	DefaultGatewayName             string
	DefaultGatewayNamespace        string
	DefaultGatewaySectionName      string
	DefaultModelHeader             string
	Fingerprints                   *FingerprintCache
	PodIndex                       *PodHealthIndex
	NodeIndex                      *NodeHealthIndex
	ShardID                        int
	TotalShards                    int
	DisableModelHubAdapter         bool
	DisableWorkspaceAdapter        bool
	DisableGangIntegration         bool
	DisableLWSIntegration          bool
	DisableGatewayIntegration      bool
	DisableKEDAIntegration         bool
	DisableHardwareFaultHealing    bool
	ModelResolver                  spi.ModelSourceResolver
	FlavorResolver                 spi.FlavorResolver
	ActivityProbe                  spi.ActivityProbe
	EngineProfiles                 *compiler.EngineProfileRegistry
	SecurityPolicy                 compiler.SecurityPolicy
	PropagateLabelPrefixes         []string
	PropagateAnnotationPrefixes    []string
	TenantLabelKey                 string
	SpotTolerationKey              string
	DefaultRDMAMode                string
	DefaultStorageInitializerImage string
	UnhealthyNodeTaints            []string
	DetectedGangProvider           string
}

type workloadReadiness struct {
	readyReplicas   int32
	rollingOut      bool
	pdRouterEnabled bool
	pdRouterReady   bool
	queuePending    bool
	queueMessage    string
	roles           []v1.RoleStatus
}

const (
	condReasonSharedEPPBlocked = "SharedEPPBlockedByPolicy"
)

var inferencePoolGVK = schema.GroupVersionKind{
	Group:   compiler.InferencePoolGroup,
	Version: "v1",
	Kind:    "InferencePool",
}

type applyPlanResult struct {
	poolApplied          bool
	poolErr              error
	sharedEPPBlocked     bool
	sharedEPPBlockedMsg  string
	exposeGatewayMissing bool
	exposeRouteApplied   bool
	exposeRouteName      string
}

// +kubebuilder:rbac:groups=inference.scclabs.dev,resources=inferencedeployments;inferenceroutes;clusterinferenceflavors,verbs=get;list;watch
// +kubebuilder:rbac:groups=inference.scclabs.dev,resources=inferencedeployments/status;inferenceroutes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles;rolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=inference.networking.x-k8s.io,resources=inferenceobjectives,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=inference.networking.x-k8s.io,resources=inferencemodelrewrites,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;patch;delete
// +kubebuilder:rbac:groups="",resources=nodes;namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups=scheduling.volcano.sh,resources=podgroups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=scheduling.x-k8s.io,resources=podgroups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=leaderworkerset.x-k8s.io,resources=leaderworkersets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=inference.networking.k8s.io,resources=inferencepools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=keda.sh,resources=scaledobjects,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=http.keda.sh,resources=httpscaledobjects,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=httproutes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=gateways;referencegrants,verbs=get;list;watch
// +kubebuilder:rbac:groups=modelhub.scclabs.dev,resources=clustermodels;models;clustermodelpools;modelartifacts;modelcaches,verbs=get;list;watch
// +kubebuilder:rbac:groups=workspace.scclabs.dev,resources=instancetypes,verbs=get;list;watch

func (r *InferenceDeploymentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if !OwnsShard(req.Namespace, req.Name, r.ShardID, r.TotalShards) {
		return ctrl.Result{}, nil
	}
	log := logf.FromContext(ctx)

	var svc v1.InferenceDeployment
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

	flavorRV, roleShapes, err := r.resolveFlavor(ctx, &svc)
	if err != nil {
		r.markFlavorFailed(&svc, err)
		recordEvent(r.Recorder, &svc, corev1.EventTypeWarning, "FlavorUnavailable", "ResolveFlavor", err.Error())
		metrics.ReconcileErrors.WithLabelValues("inferencedeployment", "FlavorUnavailable").Inc()
		metrics.ObserveServiceStatus(&svc)
		if !equalServiceStatus(origStatus, &svc.Status) {
			return ctrl.Result{}, r.Status().Update(ctx, &svc)
		}
		return ctrl.Result{}, nil
	}

	if err := r.validateServicePolicy(ctx, &svc); err != nil {
		r.markValidationFailed(&svc, err)
		if !equalServiceStatus(origStatus, &svc.Status) {
			return ctrl.Result{}, r.Status().Update(ctx, &svc)
		}
		return ctrl.Result{}, nil
	}

	// Refresh observed activity before evaluating idleStopSeconds so external
	// heartbeats or Prometheus traffic probes accurately extend the idle window.
	r.refreshLastActiveTime(ctx, &svc)

	// Evaluate TTL / idle auto-stop without mutating the user's stored spec.
	autoStopped, autoStopReason, autoStopMsg, lifecycleRequeue := r.evaluateAutoStop(&svc, now)
	if autoStopped {
		svc.Spec.DesiredState = v1.DesiredStateStopped
	}

	resolved, err := r.effectiveModelResolver().ResolveModel(ctx, &svc)
	if err != nil {
		return ctrl.Result{}, err
	}
	mount, cacheReady, cacheReason, cacheMsg := resolved.Mount, resolved.Ready, resolved.Reason, resolved.Message

	eppMode := compiler.EffectiveEPPMode(&svc, r.DefaultEPPMode)
	topo := compiler.EffectiveTopology(svc.Spec.Topology)
	desiredPods := compiler.ComputeDesiredPods(&svc)

	// PLAT-011: When the model source is not yet ready (e.g., ModelHub version Preparing
	// or ModelSourceUnavailable) and no serving workload exists yet, persist WarmingCache
	// or Degraded status and requeue before reconciling EPP, Services, or InferencePools.
	if handled, res, earlyErr := r.reconcilePendingModelSource(
		ctx, &svc, origStatus, topo, mount, desiredPods,
		cacheReady, cacheReason, cacheMsg,
		autoStopped, autoStopReason, autoStopMsg, now, lifecycleRequeue,
	); handled || earlyErr != nil {
		return res, earlyErr
	}

	r.populateBaseStatus(&svc, mount, eppMode, desiredPods)

	fp := r.buildServiceFingerprint(&svc, flavorRV, mount, cacheReady, autoStopped, eppMode)
	fingerprintHit := r.Fingerprints != nil && r.Fingerprints.Matches(svc.UID, fp)

	var applyRes applyPlanResult
	if !fingerprintHit {
		applyRes, err = r.reconcileCompiledPlan(ctx, &svc, topo, mount, roleShapes, cacheReady, now)
		if err != nil {
			r.Fingerprints.Invalidate(svc.UID)
			return ctrl.Result{}, err
		}
		if applyRes.poolErr == nil {
			r.Fingerprints.Set(svc.UID, fp)
		}
		if applyRes.sharedEPPBlocked {
			svc.Status.InferencePoolName = ""
			svc.Status.EPPServiceEndpoint = ""
		}
		r.updateExposeStatus(&svc, applyRes)
	} else {
		r.preserveFingerprintHitStatus(&svc, origStatus)
	}

	readiness, err := r.observeWorkloadReadiness(ctx, &svc)
	if err != nil {
		return ctrl.Result{}, err
	}

	svc.Status.ReadyReplicas = readiness.readyReplicas
	svc.Status.Roles = readiness.roles

	podHealth, hwFaultSummary, err := r.reconcilePodHealthAndFaults(ctx, &svc)
	if err != nil {
		return ctrl.Result{}, err
	}
	svc.Status.IsolatedPods = podHealth.IsolatedPods
	svc.Status.FailureDiagnosis = podHealth.FailureMessage
	r.recordRuntimeConditions(&svc, podHealth, hwFaultSummary, origStatus)

	r.updateServiceStatus(
		&svc, !fingerprintHit, applyRes.poolApplied, applyRes.poolErr,
		applyRes.sharedEPPBlocked, applyRes.sharedEPPBlockedMsg,
		cacheReady, cacheReason, cacheMsg,
		readiness, desiredPods, podHealth, autoStopped, autoStopReason, autoStopMsg, now,
	)

	if !autoStopped && svc.Spec.DesiredState != v1.DesiredStateStopped {
		if evalAfter := compiler.EvaluateLifecycle(&svc, now); evalAfter.RequeueAfter > 0 {
			lifecycleRequeue = evalAfter.RequeueAfter
		}
	}

	r.emitPhaseChangeObservability(&svc, origStatus.Phase, topo, now)

	if !equalServiceStatus(origStatus, &svc.Status) {
		if err := r.Status().Update(ctx, &svc); err != nil {
			return ctrl.Result{}, err
		}
		log.V(1).Info("Updated InferenceDeployment status", "inferencedeployment", svc.Name, "phase", svc.Status.Phase)
	}
	if applyRes.poolErr != nil {
		metrics.ReconcileErrors.WithLabelValues("inferencedeployment", "InferencePoolApplyFailed").Inc()
		return ctrl.Result{}, fmt.Errorf("apply InferencePool %s: %w", compiler.InferencePoolName(svc.Name), applyRes.poolErr)
	}
	return r.nextRequeueResult(&svc, now, lifecycleRequeue), nil
}

func (r *InferenceDeploymentReconciler) reconcilePendingModelSource(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	origStatus *v1.InferenceDeploymentStatus,
	topo v1.TopologyMode,
	mount compiler.ModelMountSpec,
	desiredPods int32,
	cacheReady bool,
	cacheReason, cacheMsg string,
	autoStopped bool,
	autoStopReason, autoStopMsg string,
	now time.Time,
	lifecycleRequeue time.Duration,
) (bool, ctrl.Result, error) {
	if cacheReady || autoStopped || svc.Spec.DesiredState == v1.DesiredStateStopped {
		return false, ctrl.Result{}, nil
	}
	hasExisting, err := r.hasServingWorkloads(ctx, svc)
	if err != nil {
		return false, ctrl.Result{}, err
	}
	if hasExisting {
		return false, ctrl.Result{}, nil
	}
	if r.Fingerprints != nil {
		r.Fingerprints.Invalidate(svc.UID)
	}
	r.populateBaseStatus(svc, mount, v1.EPPModeDisabled, desiredPods)
	svc.Status.ReadyReplicas = 0
	svc.Status.Roles = nil
	r.updateServiceStatus(
		svc, false, false, nil, false, "",
		cacheReady, cacheReason, cacheMsg,
		workloadReadiness{}, desiredPods, PodHealthSummary{},
		autoStopped, autoStopReason, autoStopMsg, now,
	)
	r.emitPhaseChangeObservability(svc, origStatus.Phase, topo, now)
	if !equalServiceStatus(origStatus, &svc.Status) {
		if err := r.Status().Update(ctx, svc); err != nil {
			return true, ctrl.Result{}, err
		}
		logf.FromContext(ctx).V(1).Info("Updated InferenceDeployment status", "inferencedeployment", svc.Name, "phase", svc.Status.Phase)
	}
	return true, r.nextRequeueResult(svc, now, lifecycleRequeue), nil
}

func (r *InferenceDeploymentReconciler) effectiveActivityProbe() spi.ActivityProbe {
	if r.ActivityProbe != nil {
		return r.ActivityProbe
	}
	return activity.AnnotationHeartbeatProbe{}
}

func (r *InferenceDeploymentReconciler) refreshLastActiveTime(ctx context.Context, svc *v1.InferenceDeployment) {
	if svc.Spec.DesiredState == v1.DesiredStateStopped ||
		svc.Spec.Lifecycle == nil ||
		svc.Spec.Lifecycle.IdleStopSeconds == nil ||
		*svc.Spec.Lifecycle.IdleStopSeconds <= 0 {
		return
	}
	ts, err := r.effectiveActivityProbe().LastActiveTime(ctx, svc)
	if err != nil {
		logf.FromContext(ctx).V(1).Info("Activity probe lookup failed; keeping previous lastActiveTime",
			"inferencedeployment", svc.Name, "error", err.Error())
		return
	}
	if ts == nil || ts.IsZero() {
		return
	}
	if svc.Status.LastActiveTime == nil || ts.After(svc.Status.LastActiveTime.Time) {
		t := metav1.NewTime(*ts)
		svc.Status.LastActiveTime = &t
	}
}

func (r *InferenceDeploymentReconciler) effectiveModelResolver() spi.ModelSourceResolver {
	if r.ModelResolver != nil {
		return r.ModelResolver
	}
	if r.DisableModelHubAdapter {
		return builtin.ModelSourceResolver{}
	}
	return &modelhub.Resolver{
		Reader:    r.reader(),
		Authorize: authorizeCrossNamespace,
	}
}

func (r *InferenceDeploymentReconciler) validateServicePolicy(ctx context.Context, svc *v1.InferenceDeployment) error {
	if err := compiler.ValidateInferenceDeploymentWithOptions(svc, r.SecurityPolicy, r.EngineProfiles); err != nil {
		return err
	}
	if r.SecurityPolicy.RequireSecretMountLabel {
		return validateReferencedSecretLabels(ctx, r.reader(), svc)
	}
	return nil
}

func (r *InferenceDeploymentReconciler) markValidationFailed(svc *v1.InferenceDeployment, err error) {
	svc.Status.Phase = v1.DeploymentPhaseDegraded
	svc.Status.Message = err.Error()
	svc.Status.ObservedGeneration = svc.Generation
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionFalse, Reason: v1.ReasonInvalidSpec,
		Message: err.Error(), ObservedGeneration: svc.Generation,
	})
	recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "InvalidSpec", "ValidateSpec", err.Error())
	metrics.ReconcileErrors.WithLabelValues("inferencedeployment", "InvalidSpec").Inc()
	metrics.ObserveServiceStatus(svc)
}

func (r *InferenceDeploymentReconciler) populateBaseStatus(
	svc *v1.InferenceDeployment,
	mount compiler.ModelMountSpec,
	eppMode v1.EPPMode,
	desiredPods int32,
) {
	svc.Status.ObservedGeneration = svc.Generation
	svc.Status.ActiveModelDigest = mount.ActiveDigest
	svc.Status.BoundModelCache = mount.BoundCache
	if eppMode == v1.EPPModeDisabled {
		svc.Status.InferencePoolName = ""
		svc.Status.EPPServiceEndpoint = ""
	} else {
		svc.Status.InferencePoolName = compiler.InferencePoolName(svc.Name)
		svc.Status.EPPServiceEndpoint = compiler.EPPServiceEndpoint(svc, r.DefaultEPPMode, r.SharedEPPServiceRef)
	}
	svc.Status.CurrentRevision = compiler.RevisionHash(svc)
	svc.Status.DesiredReplicas = desiredPods
}

func (r *InferenceDeploymentReconciler) buildServiceFingerprint(
	svc *v1.InferenceDeployment,
	flavorRV string,
	mount compiler.ModelMountSpec,
	cacheReady, autoStopped bool,
	eppMode v1.EPPMode,
) string {
	sharedEPP := ""
	if r.SharedEPPServiceRef != nil {
		sharedEPP = r.SharedEPPServiceRef.Namespace + "/" + r.SharedEPPServiceRef.Name
	}
	return computeServiceFingerprint(serviceFingerprintInput{
		Generation:      svc.Generation,
		Labels:          svc.Labels,
		Annotations:     svc.Annotations,
		ModelPVC:        mount.PVCName,
		ModelSubPath:    mount.SubPath,
		ModelMountPath:  mount.MountPath,
		ModelOCIImage:   mount.OCIImage,
		ModelDigest:     mount.ActiveDigest,
		Flavor:          svc.Status.Flavor,
		FlavorRV:        flavorRV,
		EPPMode:         string(eppMode),
		SharedEPP:       sharedEPP,
		GangProvider:    r.DetectedGangProvider,
		AutoStopped:     autoStopped,
		CacheReady:      cacheReady,
		DefaultPromAddr: r.DefaultPrometheusAddress,
	})
}

func (r *InferenceDeploymentReconciler) buildRenderOptions(
	gangProvider string,
	roleShapes map[string]compiler.InstanceTypeShape,
) compiler.RenderOptions {
	extraFlavorLabel := ""
	if !r.DisableWorkspaceAdapter {
		extraFlavorLabel = workspace.LabelInstanceType
	}
	return compiler.RenderOptions{
		GangProvider:                   gangProvider,
		PropagateLabelPrefixes:         r.PropagateLabelPrefixes,
		PropagateAnnotationPrefixes:    r.PropagateAnnotationPrefixes,
		TenantLabelKey:                 r.TenantLabelKey,
		SpotTolerationKey:              r.SpotTolerationKey,
		DefaultRDMAMode:                r.DefaultRDMAMode,
		DefaultStorageInitializerImage: r.DefaultStorageInitializerImage,
		ExtraFlavorLabelKey:            extraFlavorLabel,
		EngineProfiles:                 r.EngineProfiles,
		RoleFlavorShapes:               roleShapes,
	}
}

func (r *InferenceDeploymentReconciler) reconcileCompiledPlan(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	_ v1.TopologyMode,
	mount compiler.ModelMountSpec,
	roleShapes map[string]compiler.InstanceTypeShape,
	cacheReady bool,
	now time.Time,
) (applyPlanResult, error) {
	gangApplied, gangProvider, err := r.reconcileGangScheduling(ctx, svc)
	if err != nil {
		return applyPlanResult{}, err
	}
	renderOpts := r.buildRenderOptions("", roleShapes)
	if gangApplied {
		renderOpts.GangProvider = gangProvider
	}

	includeWorkloads := cacheReady
	if !includeWorkloads {
		includeWorkloads, err = r.hasServingWorkloads(ctx, svc)
		if err != nil {
			return applyPlanResult{}, err
		}
	}

	plan, err := compiler.Compile(svc, compiler.CompileInput{
		ModelMount:                mount,
		RenderOptions:             renderOpts,
		DefaultEPPMode:            r.DefaultEPPMode,
		SharedEPPServiceRef:       r.SharedEPPServiceRef,
		DefaultGatewayName:        r.DefaultGatewayName,
		DefaultGatewayNamespace:   r.DefaultGatewayNamespace,
		DefaultGatewaySectionName: r.DefaultGatewaySectionName,
		DefaultModelHeader:        r.DefaultModelHeader,
		DefaultPrometheusAddress:  r.DefaultPrometheusAddress,
		Now:                       now,
		IncludeWorkloads:          includeWorkloads,
		EnableGang:                false, // Already applied before workload template wiring above.
		EnableLWS:                 !r.DisableLWSIntegration,
		EnableGateway:             !r.DisableGatewayIntegration,
		EnableKEDA:                !r.DisableKEDAIntegration,
	})
	if err != nil {
		return applyPlanResult{}, err
	}

	sharedEPPBlocked, sharedEPPBlockedMsg, err := r.applyPlanWorkloadsAndServices(ctx, svc, plan)
	if err != nil {
		return applyPlanResult{}, err
	}

	res := applyPlanResult{
		sharedEPPBlocked:     sharedEPPBlocked,
		sharedEPPBlockedMsg:  sharedEPPBlockedMsg,
		exposeGatewayMissing: plan.ExposeGatewayMissing,
	}
	if sharedEPPBlocked {
		// PLAT-009: When the cross-namespace Shared EPP ExternalName bridge Service is
		// forbidden by admission policy (e.g., Workspace policy), fall back gracefully to
		// EPPMode=Disabled for this service by skipping InferencePool/InferenceObjective.
		if delErr := r.deleteOwnedUnstructured(ctx, svc, inferencePoolGVK, compiler.InferencePoolName(svc.Name)); delErr != nil {
			return res, delErr
		}
	} else {
		if plan.InferencePool != nil {
			res.poolApplied, res.poolErr = inferencePoolApplyResult(
				applyOwned(ctx, r.Client, r.Scheme, svc, plan.InferencePool))
		} else {
			res.poolApplied = true
		}

		if plan.InferenceObjective != nil {
			if _, objErr := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, plan.InferenceObjective); objErr != nil {
				return res, objErr
			}
		}
	}

	if err := r.applyPlanExposure(ctx, svc, plan, sharedEPPBlocked, &res); err != nil {
		return res, err
	}

	if err := r.applyPlanAutoscaling(ctx, svc, plan); err != nil {
		return res, err
	}
	if err := r.applyPlanAvailabilityAndNetwork(ctx, svc, plan); err != nil {
		return res, err
	}
	if err := r.prunePlanOrphans(ctx, svc, plan); err != nil {
		return res, err
	}
	return res, nil
}

func (r *InferenceDeploymentReconciler) applyPlanExposure(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
	sharedEPPBlocked bool,
	res *applyPlanResult,
) error {
	hr := plan.HTTPRoute
	if hr == nil {
		return nil
	}
	if sharedEPPBlocked {
		// Re-render targeting the ClusterIP Service since Shared EPP fell back to Disabled.
		hr = compiler.RenderServiceHTTPRoute(svc, compiler.ServiceExposeOptions{
			DefaultEPPMode:            v1.EPPModeDisabled,
			BackendKind:               v1.RouteBackendService,
			DefaultGatewayName:        r.DefaultGatewayName,
			DefaultGatewayNamespace:   r.DefaultGatewayNamespace,
			DefaultGatewaySectionName: r.DefaultGatewaySectionName,
			DefaultModelHeader:        r.DefaultModelHeader,
		})
	}
	if hr != nil {
		applied, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, hr)
		if err != nil {
			return err
		}
		res.exposeRouteApplied = applied
		res.exposeRouteName = hr.GetName()
	}
	if !sharedEPPBlocked && plan.InferenceModelRewrite != nil {
		if _, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, plan.InferenceModelRewrite); err != nil {
			return err
		}
	} else if sharedEPPBlocked {
		if err := r.deleteOwnedUnstructured(
			ctx, svc, compiler.InferenceModelRewriteGVK, compiler.ServiceModelRewriteName(svc.Name),
		); err != nil {
			return err
		}
	}
	return nil
}

func (r *InferenceDeploymentReconciler) preserveFingerprintHitStatus(
	svc *v1.InferenceDeployment,
	origStatus *v1.InferenceDeploymentStatus,
) {
	if isSharedEPPBlockedCondition(origStatus.Conditions, svc.Generation) {
		svc.Status.InferencePoolName = ""
		svc.Status.EPPServiceEndpoint = ""
	}
	if svc.Spec.Expose == nil || !svc.Spec.Expose.Enabled ||
		svc.Spec.DesiredState == v1.DesiredStateStopped || r.DisableGatewayIntegration {
		svc.Status.HTTPRouteName = ""
		meta.RemoveStatusCondition(&svc.Status.Conditions, condExposeReady)
	}
}

func (r *InferenceDeploymentReconciler) updateExposeStatus(svc *v1.InferenceDeployment, res applyPlanResult) {
	if svc.Spec.Expose == nil || !svc.Spec.Expose.Enabled ||
		svc.Spec.DesiredState == v1.DesiredStateStopped || r.DisableGatewayIntegration {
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

func (r *InferenceDeploymentReconciler) applyPlanWorkloadsAndServices(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
) (sharedEPPBlocked bool, sharedEPPBlockedMsg string, err error) {
	for _, lws := range plan.LeaderWorkerSets {
		if _, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, lws); err != nil {
			return false, "", err
		}
	}
	for _, dep := range plan.Deployments {
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, dep); err != nil {
			return false, "", err
		}
	}
	for _, s := range plan.Services {
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, s); err != nil {
			if s.Spec.Type == corev1.ServiceTypeExternalName && apierrors.IsForbidden(err) {
				sharedEPPBlocked = true
				sharedEPPBlockedMsg = err.Error()
				recordEvent(r.Recorder, svc, corev1.EventTypeWarning, condReasonSharedEPPBlocked, "ApplySharedEPPService",
					fmt.Sprintf("Shared EPP ExternalName Service %s/%s forbidden by policy; falling back to EPPMode=Disabled: %v",
						svc.Namespace, s.Name, err))
				continue
			}
			return false, "", err
		}
	}
	for _, obj := range plan.EPPObjects {
		if clientObj, ok := obj.(client.Object); ok {
			if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, clientObj); err != nil {
				return false, "", err
			}
		}
	}
	return sharedEPPBlocked, sharedEPPBlockedMsg, nil
}

func (r *InferenceDeploymentReconciler) applyPlanAutoscaling(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
) error {
	if svc.Spec.DesiredState == v1.DesiredStateStopped || r.DisableKEDAIntegration {
		meta.RemoveStatusCondition(&svc.Status.Conditions, condAutoscalingReady)
		return nil
	}
	if len(plan.ScaledObjects) == 0 && plan.HTTPScaledObject == nil {
		meta.RemoveStatusCondition(&svc.Status.Conditions, condAutoscalingReady)
		return nil
	}
	kedaAbsent := false
	for _, so := range plan.ScaledObjects {
		applied, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, so)
		if err != nil {
			return err
		}
		if !applied {
			kedaAbsent = true
		}
	}
	if plan.HTTPScaledObject != nil {
		if _, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, plan.HTTPScaledObject); err != nil {
			return err
		}
	}
	if len(plan.ScaledObjects) == 0 {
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

func (r *InferenceDeploymentReconciler) applyPlanAvailabilityAndNetwork(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
) error {
	for _, pdb := range plan.PDBs {
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, pdb); err != nil {
			return err
		}
	}
	if plan.NetworkPolicy != nil {
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, plan.NetworkPolicy); err != nil {
			return err
		}
	}
	return nil
}

func (r *InferenceDeploymentReconciler) prunePlanOrphans(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
) error {
	for _, name := range plan.PruneDeployments {
		if err := r.deleteOwnedTyped(ctx, svc, &appsv1.Deployment{}, name); err != nil {
			return err
		}
	}
	for _, name := range plan.PruneServices {
		if err := r.deleteOwnedTyped(ctx, svc, &corev1.Service{}, name); err != nil {
			return err
		}
	}
	for _, name := range plan.PrunePDBs {
		if err := r.deleteOwnedTyped(ctx, svc, &policyv1.PodDisruptionBudget{}, name); err != nil {
			return err
		}
	}
	if plan.PruneNetworkPolicy != "" {
		if err := r.deleteOwnedTyped(ctx, svc, &networkingv1.NetworkPolicy{}, plan.PruneNetworkPolicy); err != nil {
			return err
		}
	}
	for _, target := range plan.PruneUnstructured {
		if err := r.deleteOwnedUnstructured(ctx, svc, target.GVK, target.Name); err != nil {
			return err
		}
	}
	return nil
}

func (r *InferenceDeploymentReconciler) deleteOwnedTyped(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	obj client.Object,
	name string,
) error {
	err := r.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: name}, obj)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(obj, svc) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, obj))
}

func (r *InferenceDeploymentReconciler) observeWorkloadReadiness(
	ctx context.Context,
	svc *v1.InferenceDeployment,
) (workloadReadiness, error) {
	var out workloadReadiness
	readDep := func(name string) (*appsv1.Deployment, bool) {
		var cur appsv1.Deployment
		if err := r.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: name}, &cur); err == nil {
			return &cur, true
		}
		return nil, false
	}
	readLWSGroups := func(name string) (int32, error) {
		if r.DisableLWSIntegration {
			return 0, nil
		}
		lws := &unstructured.Unstructured{}
		lws.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
		lws.SetNamespace(svc.Namespace)
		lws.SetName(name)
		groups, err := r.leaderWorkerSetReadyGroups(ctx, lws)
		if apierrors.IsNotFound(err) {
			return 0, nil
		}
		return groups, err
	}

	for _, rp := range compiler.BuildRolePlans(svc) {
		if !rp.IsEngineWorker {
			out.pdRouterEnabled = true
			desiredRouter := rp.DesiredReplicas
			var routerReady, routerUpdated int32
			if cur, ok := readDep(rp.WorkloadName); ok {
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
			}
			meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
				Type: condPDRouterReady, Status: condStatus, Reason: condReason,
				Message: condMsg, ObservedGeneration: svc.Generation,
			})
			continue
		}
		if rp.WorkloadKind == compiler.WorkloadKindLeaderWorkerSet {
			groups, err := readLWSGroups(rp.WorkloadName)
			if err != nil {
				return out, err
			}
			out.readyReplicas += groups * rp.PodsPerReplica
			out.roles = append(out.roles, v1.RoleStatus{
				Name:            rp.Role,
				WorkloadKind:    rp.WorkloadKind,
				Flavor:          rp.FlavorName,
				DesiredReplicas: rp.DesiredReplicas,
				ReadyReplicas:   groups,
			})
			continue
		}
		var depReady, depUpdated int32
		if cur, ok := readDep(rp.WorkloadName); ok {
			depReady = cur.Status.ReadyReplicas
			depUpdated = cur.Status.UpdatedReplicas
			out.readyReplicas += depReady
			if isDeploymentRollingOut(cur) {
				out.rollingOut = true
			}
		}
		out.roles = append(out.roles, v1.RoleStatus{
			Name:            rp.Role,
			WorkloadKind:    rp.WorkloadKind,
			Flavor:          rp.FlavorName,
			DesiredReplicas: rp.DesiredReplicas,
			ReadyReplicas:   depReady,
			UpdatedReplicas: depUpdated,
		})
	}
	if !out.pdRouterEnabled {
		meta.RemoveStatusCondition(&svc.Status.Conditions, condPDRouterReady)
	}
	if !r.DisableGangIntegration && compiler.IsGangSchedulingEnabled(svc) && out.readyReplicas == 0 {
		out.queuePending, out.queueMessage = r.observePodGroupQueuePending(ctx, svc)
	}
	return out, nil
}

func (r *InferenceDeploymentReconciler) observePodGroupQueuePending(
	ctx context.Context,
	svc *v1.InferenceDeployment,
) (bool, string) {
	provider := compiler.EffectiveGangProvider(svc, r.DetectedGangProvider)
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
	desired := *dep.Spec.Replicas
	return dep.Status.ReadyReplicas > 0 && dep.Status.UpdatedReplicas > 0 && dep.Status.UpdatedReplicas < desired
}

func (r *InferenceDeploymentReconciler) reconcilePodHealthAndFaults(
	ctx context.Context,
	svc *v1.InferenceDeployment,
) (PodHealthSummary, string, error) {
	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		return PodHealthSummary{}, "", nil
	}

	// O(1) memory fast path when PodHealthIndex is fed by the Pod informer.
	if r.PodIndex != nil && r.PodIndex.IsInitialized() {
		podHealth, hostNodes := r.PodIndex.Summary(svc.Namespace, svc.Name)
		needsHealing, nodePreempt, err := r.inspectHostNodesFast(ctx, svc, hostNodes)
		if err != nil {
			return PodHealthSummary{}, "", err
		}
		if nodePreempt {
			podHealth.Preempting = true
		}
		if !needsHealing {
			return podHealth, "", nil
		}
		pods, err := r.listServicePods(ctx, svc)
		if err != nil {
			return PodHealthSummary{}, "", err
		}
		isolatedCount, hwPreempt, faultSummary, err := r.reconcileHardwareFaultHealing(ctx, svc, pods)
		if err != nil {
			return PodHealthSummary{}, "", err
		}
		if isolatedCount > podHealth.IsolatedPods {
			podHealth.IsolatedPods = isolatedCount
		}
		if hwPreempt {
			podHealth.Preempting = true
		}
		return podHealth, faultSummary, nil
	}

	pods, err := r.listServicePods(ctx, svc)
	if err != nil {
		return PodHealthSummary{}, "", err
	}
	podHealth := DiagnoseServicePods(pods)
	isolatedCount, nodePreempt, faultSummary, err := r.reconcileHardwareFaultHealing(ctx, svc, pods)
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

func (r *InferenceDeploymentReconciler) listServicePods(ctx context.Context, svc *v1.InferenceDeployment) ([]corev1.Pod, error) {
	var pods corev1.PodList
	key := svc.Namespace + "/" + svc.Name
	if err := r.List(ctx, &pods, client.MatchingFields{podServiceIndex: key}); err != nil {
		if !isFieldSelectorUnsupported(err) {
			return nil, fmt.Errorf("list indexed workload Pods for InferenceDeployment %s: %w", svc.Name, err)
		}
		if err := r.List(ctx, &pods,
			client.InNamespace(svc.Namespace),
			client.MatchingLabels{v1.LabelDeployment: svc.Name},
		); err != nil {
			return nil, fmt.Errorf("list workload Pods for InferenceDeployment %s: %w", svc.Name, err)
		}
	}
	return pods.Items, nil
}

func (r *InferenceDeploymentReconciler) emitPhaseChangeObservability(
	svc *v1.InferenceDeployment,
	prevPhase v1.DeploymentPhase,
	topo v1.TopologyMode,
	now time.Time,
) {
	if prevPhase != svc.Status.Phase {
		eventType := corev1.EventTypeNormal
		if svc.Status.Phase == v1.DeploymentPhaseDegraded || svc.Status.Phase == v1.DeploymentPhasePreempting {
			eventType = corev1.EventTypeWarning
		}
		recordEvent(r.Recorder, svc, eventType, "PhaseChanged", "Reconcile",
			fmt.Sprintf("InferenceDeployment phase transitioned from %s to %s", prevPhase, svc.Status.Phase))
		if svc.Status.Phase == v1.DeploymentPhaseReady && !svc.CreationTimestamp.IsZero() {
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

const warmingCacheRequeue = 15 * time.Second

func (r *InferenceDeploymentReconciler) nextRequeueResult(
	svc *v1.InferenceDeployment,
	_ time.Time,
	lifecycleRequeue time.Duration,
) ctrl.Result {
	var requeueAfter time.Duration
	if svc.Status.Phase == v1.DeploymentPhaseWarmingCache {
		requeueAfter = warmingCacheRequeue
	}
	if lifecycleRequeue > 0 && (requeueAfter == 0 || lifecycleRequeue < requeueAfter) {
		requeueAfter = lifecycleRequeue
	}
	if requeueAfter > 0 {
		return ctrl.Result{RequeueAfter: requeueAfter}
	}
	return ctrl.Result{}
}

func (r *InferenceDeploymentReconciler) evaluateAutoStop(
	svc *v1.InferenceDeployment,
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
	meta.RemoveStatusCondition(&svc.Status.Conditions, condLifecycleAutoStopped)
	eval := compiler.EvaluateLifecycle(svc, now)
	if eval.ShouldStop {
		recordEvent(r.Recorder, svc, corev1.EventTypeNormal, eval.Reason, "Lifecycle", eval.Message)
		return true, eval.Reason, eval.Message, 0
	}
	return false, "", "", eval.RequeueAfter
}

func (r *InferenceDeploymentReconciler) reconcileGangScheduling(
	ctx context.Context,
	svc *v1.InferenceDeployment,
) (bool, string, error) {
	if r.DisableGangIntegration || !compiler.IsGangSchedulingEnabled(svc) {
		if !r.DisableGangIntegration {
			for _, gvk := range []schema.GroupVersionKind{compiler.VolcanoPodGroupGVK, compiler.SchedulerPluginsPodGroupGVK} {
				if err := r.deleteOwnedUnstructured(ctx, svc, gvk, compiler.PodGroupName(svc.Name)); err != nil {
					return false, "", err
				}
			}
		}
		meta.RemoveStatusCondition(&svc.Status.Conditions, condGangSchedulingReady)
		return false, "", nil
	}

	provider := compiler.EffectiveGangProvider(svc, r.DetectedGangProvider)
	pg := compiler.RenderPodGroup(svc, provider)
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
			pg.GetName(), provider, compiler.EffectiveGangMinMember(svc)),
		ObservedGeneration: svc.Generation,
	})
	return true, provider, nil
}

func (r *InferenceDeploymentReconciler) leaderWorkerSetReadyGroups(
	ctx context.Context,
	lws *unstructured.Unstructured,
) (int32, error) {
	cur := &unstructured.Unstructured{}
	cur.SetGroupVersionKind(lws.GroupVersionKind())
	if err := r.Get(ctx, client.ObjectKeyFromObject(lws), cur); err != nil {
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

func (r *InferenceDeploymentReconciler) hasServingWorkloads(
	ctx context.Context,
	svc *v1.InferenceDeployment,
) (bool, error) {
	for _, rp := range compiler.BuildRolePlans(svc) {
		if rp.WorkloadKind == compiler.WorkloadKindLeaderWorkerSet {
			if r.DisableLWSIntegration {
				continue
			}
			cur := &unstructured.Unstructured{}
			cur.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
			err := r.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: rp.WorkloadName}, cur)
			if err == nil {
				return true, nil
			}
			if !meta.IsNoMatchError(err) && !apierrors.IsNotFound(err) {
				return false, err
			}
			continue
		}
		var cur appsv1.Deployment
		err := r.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: rp.WorkloadName}, &cur)
		if err == nil {
			return true, nil
		}
		if !apierrors.IsNotFound(err) {
			return false, err
		}
	}
	return false, nil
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

func (r *InferenceDeploymentReconciler) updateServiceStatus(
	svc *v1.InferenceDeployment,
	appliedPlan bool,
	poolApplied bool,
	poolErr error,
	sharedEPPBlocked bool,
	sharedEPPBlockedMsg string,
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
		readyCondReason = v1.ReasonStopped
	case !cacheReady && (cacheReason == modelSourceUnavailableReason || cacheReason == crossNamespaceDeniedReason):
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
		recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "SpotPreemptionDetected", "Preemption", svc.Status.Message)
	case desiredPods == 0 && w.readyReplicas == 0 && svc.Spec.Autoscaling != nil:
		svc.Status.Phase = v1.DeploymentPhaseScaledToZero
		svc.Status.Message = "Scaled to zero; awaiting incoming requests"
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
	case w.readyReplicas >= desiredPods && desiredPods > 0:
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
		svc,
		appliedPlan,
		poolApplied,
		poolErr,
		sharedEPPBlocked,
		sharedEPPBlockedMsg,
		cacheReady,
		cacheReason,
		cacheMsg,
	)
}

func syncCacheAndPoolConditions(
	svc *v1.InferenceDeployment,
	appliedPlan bool,
	poolApplied bool,
	poolErr error,
	sharedEPPBlocked bool,
	sharedEPPBlockedMsg string,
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

	if appliedPlan {
		if sharedEPPBlocked {
			setSharedEPPBlockedCondition(&svc.Status.Conditions, svc.Generation, sharedEPPBlockedMsg)
		} else {
			setInferencePoolCondition(&svc.Status.Conditions, svc.Generation, poolApplied, poolErr)
		}
	}
}

func isSharedEPPBlockedCondition(conds []metav1.Condition, generation int64) bool {
	c := meta.FindStatusCondition(conds, "InferencePoolReady")
	return c != nil && c.Reason == condReasonSharedEPPBlocked && c.ObservedGeneration == generation
}

func setSharedEPPBlockedCondition(conds *[]metav1.Condition, generation int64, reasonMsg string) {
	meta.SetStatusCondition(conds, metav1.Condition{
		Type:               "InferencePoolReady",
		Status:             metav1.ConditionFalse,
		Reason:             condReasonSharedEPPBlocked,
		Message:            fmt.Sprintf("Shared EPP ExternalName Service blocked by policy; serving directly via ClusterIP Service (%s)", reasonMsg),
		ObservedGeneration: generation,
	})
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

func (r *InferenceDeploymentReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *InferenceDeploymentReconciler) servicesForNode(_ context.Context, obj client.Object) []reconcile.Request {
	name := nodeObjectName(obj)
	if name == "" || r.PodIndex == nil {
		return nil
	}
	svcs := r.PodIndex.ServicesOnNode(name)
	if len(svcs) == 0 {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(svcs))
	for _, key := range svcs {
		if !OwnsShard(key.Namespace, key.Name, r.ShardID, r.TotalShards) {
			continue
		}
		reqs = append(reqs, reconcile.Request{NamespacedName: key})
	}
	return reqs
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

func (r *InferenceDeploymentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ensureFieldIndex(mgr, &v1.InferenceDeployment{}, flavorRefIndex, indexInferenceDeploymentFlavor); err != nil {
		return err
	}
	if err := ensureFieldIndex(mgr, &corev1.Pod{}, podServiceIndex, indexPodService); err != nil {
		return err
	}

	if !r.DisableGangIntegration && r.DetectedGangProvider == "" {
		if _, err := mgr.GetRESTMapper().RESTMapping(compiler.VolcanoPodGroupGVK.GroupKind(), compiler.VolcanoPodGroupGVK.Version); err == nil {
			r.DetectedGangProvider = compiler.GangProviderVolcano
		} else if _, err := mgr.GetRESTMapper().RESTMapping(compiler.SchedulerPluginsPodGroupGVK.GroupKind(), compiler.SchedulerPluginsPodGroupGVK.Version); err == nil {
			r.DetectedGangProvider = compiler.GangProviderSchedulerPlugins
		}
	}

	if r.PodIndex == nil {
		r.PodIndex = NewPodHealthIndex()
	}
	r.PodIndex.MarkInitialized()

	bldr := ctrl.NewControllerManagedBy(mgr).
		For(&v1.InferenceDeployment{}, builder.WithPredicates(
			specOrMetaChangedPredicate(),
			shardPredicate(r.ShardID, r.TotalShards),
		)).
		Owns(&appsv1.Deployment{}, builder.WithPredicates(
			invalidateFingerprintOnDrift(deploymentChangedPredicate(), r.Fingerprints),
		)).
		Owns(&corev1.Service{}, builder.WithPredicates(
			invalidateFingerprintOnDrift(serviceChangedPredicate(), r.Fingerprints),
		)).
		Owns(&policyv1.PodDisruptionBudget{}, builder.WithPredicates(
			invalidateFingerprintOnDrift(specOrMetaChangedPredicate(), r.Fingerprints),
		)).
		Owns(&networkingv1.NetworkPolicy{}, builder.WithPredicates(
			invalidateFingerprintOnDrift(specOrMetaChangedPredicate(), r.Fingerprints),
		)).
		Watches(&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.servicesForPod),
			builder.WithPredicates(workloadPodPredicate(r.PodIndex)))

	if !r.DisableHardwareFaultHealing {
		if r.NodeIndex == nil {
			r.NodeIndex = NewNodeHealthIndex()
		}
		r.NodeIndex.MarkInitialized()
		bldr = bldr.Watches(&corev1.Node{},
			handler.EnqueueRequestsFromMapFunc(r.servicesForNode),
			builder.WithPredicates(nodeHealthPredicate(r.NodeIndex)))
	}

	if _, err := mgr.GetRESTMapper().RESTMapping(v1.GroupVersion.WithKind("ClusterInferenceFlavor").GroupKind()); err == nil {
		bldr = bldr.Watches(&v1.ClusterInferenceFlavor{}, handler.EnqueueRequestsFromMapFunc(r.servicesForFlavor))
	}

	if !r.DisableWorkspaceAdapter {
		if _, err := mgr.GetRESTMapper().RESTMapping(workspace.InstanceTypeGVK.GroupKind()); err == nil {
			flavor := &unstructured.Unstructured{}
			flavor.SetGroupVersionKind(workspace.InstanceTypeGVK)
			bldr = bldr.Watches(flavor, handler.EnqueueRequestsFromMapFunc(r.servicesForFlavor))
		}
	}
	if !r.DisableLWSIntegration {
		lwsGVK := compiler.LeaderWorkerSetGVK
		if _, err := mgr.GetRESTMapper().RESTMapping(lwsGVK.GroupKind(), lwsGVK.Version); err == nil {
			lws := &unstructured.Unstructured{}
			lws.SetGroupVersionKind(lwsGVK)
			bldr = bldr.Owns(lws, builder.WithPredicates(
				invalidateFingerprintOnDrift(lwsChangedPredicate(), r.Fingerprints),
			))
		}
	}
	if !r.DisableGangIntegration {
		for _, pgGVK := range []schema.GroupVersionKind{compiler.VolcanoPodGroupGVK, compiler.SchedulerPluginsPodGroupGVK} {
			if _, err := mgr.GetRESTMapper().RESTMapping(pgGVK.GroupKind(), pgGVK.Version); err == nil {
				pg := &unstructured.Unstructured{}
				pg.SetGroupVersionKind(pgGVK)
				bldr = bldr.Owns(pg)
			}
		}
	}
	return bldr.
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("inferencedeployment").
		Complete(r)
}

func (r *InferenceDeploymentReconciler) deleteOwnedUnstructured(
	ctx context.Context,
	svc *v1.InferenceDeployment,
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
