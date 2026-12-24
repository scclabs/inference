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
	"strings"
	"sync"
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
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/adapters/activity"
	"github.com/scclabs/inference/internal/adapters/builtin"
	"github.com/scclabs/inference/internal/metrics"
	"github.com/scclabs/inference/pkg/compiler"
	"github.com/scclabs/inference/pkg/spi"
)

const (
	condLifecycleAutoStopped     = "LifecycleAutoStopped"
	condGangSchedulingReady      = "GangSchedulingReady"
	condLeaderWorkerSetReady     = "LeaderWorkerSetReady"
	condAutoscalingReady         = "AutoscalingReady"
	condWorkloadDiagnosis        = "WorkloadDiagnosis"
	condHardwareHealth           = "HardwareHealth"
	condPDRouterReady            = "PDRouterReady"
	condExposeReady              = "ExposeReady"
	condReasonGatewayRefRequired = "GatewayRefRequired"
	warmingCacheRequeue          = 15 * time.Second
	secretValidationTTL          = 30 * time.Second
	secretValidationMaxEntries   = 10_000
)

type secretValidationEntry struct {
	generation int64
	expiresAt  time.Time
}

// InferenceDeploymentReconciler compiles InferenceDeployment objects into workloads,
// gang PodGroups, llm-d objects, KEDA autoscalers, and runtime fault/diagnosis status.
// It depends strictly on pkg/spi and zero-dependency built-in resolvers.
type InferenceDeploymentReconciler struct {
	client.Client
	APIReader                      client.Reader
	Scheme                         *runtime.Scheme
	Recorder                       events.EventRecorder
	RESTMapper                     meta.RESTMapper
	Now                            func() time.Time
	MaxConcurrentReconciles        int
	DefaultPrometheusAddress       string
	DefaultEPPMode                 v1.EPPMode
	DefaultGatewayName             string
	DefaultGatewayNamespace        string
	DefaultGatewaySectionName      string
	DefaultModelHeader             string
	Fingerprints                   *FingerprintCache
	PodIndex                       *PodHealthIndex
	ShardID                        int
	TotalShards                    int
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
	UseExecPreStop                 bool
	OmitDefaultResources           bool
	DefaultWorkerCPU               string
	DefaultWorkerMemory            string
	DefaultShmSize                 string
	UnhealthyNodeTaints            []string
	DetectedGangProvider           string

	gangMu          sync.RWMutex
	secretMu        sync.Mutex
	secretValidated map[types.UID]secretValidationEntry // bounded short-TTL cache for steady-state secret label checks
}

// +kubebuilder:rbac:groups=inference.scclabs.dev,resources=inferencedeployments;inferenceroutes;clusterinferenceflavors,verbs=get;list;watch
// +kubebuilder:rbac:groups=inference.scclabs.dev,resources=inferencedeployments/status;inferenceroutes/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=rbac.authorization.k8s.io,resources=roles;rolebindings,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=inference.networking.x-k8s.io,resources=inferenceobjectives,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=inference.networking.x-k8s.io,resources=inferencemodelrewrites,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;patch;delete
// +kubebuilder:rbac:groups="",resources=nodes,verbs=get;list;watch
// +kubebuilder:rbac:groups=scheduling.volcano.sh,resources=podgroups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=scheduling.x-k8s.io,resources=podgroups,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=leaderworkerset.x-k8s.io,resources=leaderworkersets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=inference.networking.k8s.io,resources=inferencepools,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=keda.sh,resources=scaledobjects,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=http.keda.sh,resources=httpscaledobjects,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=httproutes,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=gateways;referencegrants,verbs=get;list;watch

func (r *InferenceDeploymentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if !OwnsShard(req.Namespace, req.Name, r.ShardID, r.TotalShards) {
		return ctrl.Result{}, nil
	}
	log := logf.FromContext(ctx)

	var svc v1.InferenceDeployment
	if err := r.Get(ctx, req.NamespacedName, &svc); err != nil {
		if apierrors.IsNotFound(err) {
			metrics.DeleteDeploymentMetrics(req.Namespace, req.Name)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !svc.DeletionTimestamp.IsZero() {
		metrics.DeleteDeploymentMetrics(svc.Namespace, svc.Name)
		r.Fingerprints.ClearAll(svc.UID)
		r.deleteSecretValidation(svc.UID)
		return ctrl.Result{}, nil
	}

	origObj := svc.DeepCopy()
	origStatus := &origObj.Status
	now := r.now()

	// SEC-01: Always validate raw tenant spec BEFORE expanding any cluster-scoped flavor,
	// so attaching a flavorRef can never bypass DenyTenantHostNetwork or other policies.
	if err := r.validateServicePolicy(ctx, &svc, now); err != nil {
		if isTransientAPIError(err) {
			return ctrl.Result{}, err
		}
		r.markValidationFailed(&svc, err)
		return ctrl.Result{}, patchDeploymentStatus(ctx, r.Client, origObj, &svc)
	}

	flavorRes, err := r.resolveFlavors(ctx, &svc)
	if err != nil {
		if isTransientAPIError(err) {
			return ctrl.Result{}, err
		}
		r.markFlavorFailed(&svc, err)
		recordEvent(r.Recorder, &svc, corev1.EventTypeWarning, spi.ReasonFlavorUnavailable, "ResolveFlavor", err.Error())
		metrics.ReconcileErrors.WithLabelValues("inferencedeployment", spi.ReasonFlavorUnavailable).Inc()
		metrics.ObserveDeploymentStatus(&svc)
		return ctrl.Result{}, patchDeploymentStatus(ctx, r.Client, origObj, &svc)
	}

	// Refresh observed activity before evaluating idleStopSeconds (O(1) lock-free lookup).
	// Skip adopting stale pre-stop activity timestamps while waking from Stopped phase.
	r.refreshLastActiveTime(ctx, &svc, origStatus.Phase)

	// Evaluate TTL / idle auto-stop without mutating svc.Spec.
	autoStopped, autoStopReason, autoStopMsg, lifecycleRequeue := r.evaluateAutoStop(&svc, now)
	effectiveStopped := autoStopped || svc.Spec.Suspend

	resolved, err := r.effectiveModelResolver().ResolveModel(ctx, &svc)
	if err != nil {
		return ctrl.Result{}, err
	}
	mount, cacheReady, cacheReason, cacheMsg := resolved.Mount, resolved.Ready, resolved.Reason, resolved.Message

	// Build RolePlans and RevisionHash once and reuse across compilation, status, and readiness.
	rolePlans := compiler.BuildRolePlansWithFlavors(&svc, flavorRes.flavors, effectiveStopped)
	rev := compiler.RevisionHash(&svc)
	eppMode := compiler.EffectiveEPPMode(&svc, r.DefaultEPPMode)
	if r.DisableGatewayIntegration {
		eppMode = v1.EPPModeDisabled
	}
	topo := compiler.EffectiveTopologyFromPlans(&svc, rolePlans)
	desiredPods := compiler.ComputeDesiredPodsFromPlans(rolePlans)

	if handled, res, earlyErr := r.reconcilePendingModelSource(
		ctx, origObj, &svc, rolePlans, rev, topo, mount, desiredPods,
		cacheReady, cacheReason, cacheMsg,
		autoStopped, autoStopReason, autoStopMsg, now, lifecycleRequeue,
	); handled || earlyErr != nil {
		return res, earlyErr
	}

	r.populateBaseStatus(&svc, mount, rev, eppMode, desiredPods)

	applyRes, fingerprintHit, err := r.syncCompiledPlan(
		ctx, &svc, rolePlans, rev, flavorRes, mount, cacheReady, autoStopped, effectiveStopped, eppMode,
	)
	if err != nil {
		return ctrl.Result{}, err
	}

	readiness, err := r.observeWorkloadReadiness(ctx, &svc, rolePlans)
	if err != nil {
		return ctrl.Result{}, err
	}
	if readiness.hasAutoscaledRole {
		desiredPods = readiness.desiredPods
		svc.Status.DesiredReplicas = desiredPods
	}
	svc.Status.ReadyReplicas = readiness.readyReplicas
	svc.Status.ResolvedTotalGPUs = readiness.resolvedTotalGPUs
	svc.Status.Roles = readiness.roles

	podHealth, hwFaultSummary, err := r.reconcilePodHealthAndFaults(ctx, &svc, effectiveStopped)
	if err != nil {
		return ctrl.Result{}, err
	}
	svc.Status.IsolatedPods = podHealth.IsolatedPods
	svc.Status.FailureDiagnosis = podHealth.FailureMessage
	svc.Status.WorkerSummary = podHealth.WorkerSummary
	r.recordRuntimeConditions(&svc, podHealth, hwFaultSummary, origStatus)

	r.updateServiceStatus(
		&svc, origStatus.Phase, eppMode, !fingerprintHit, applyRes.poolApplied, applyRes.poolErr,
		cacheReady, cacheReason, cacheMsg,
		readiness, desiredPods, podHealth, autoStopped, autoStopReason, autoStopMsg, now,
	)

	lifecycleRequeue = r.computeLifecycleRequeue(&svc, effectiveStopped, lifecycleRequeue, now)

	r.emitPhaseChangeObservability(&svc, origStatus, topo, now)

	if err := patchDeploymentStatus(ctx, r.Client, origObj, &svc); err != nil {
		return ctrl.Result{}, err
	}
	if !equalServiceStatus(origStatus, &svc.Status) {
		log.V(1).Info("Updated InferenceDeployment status", "inferencedeployment", svc.Name, "phase", svc.Status.Phase)
	}
	if applyRes.poolErr != nil {
		metrics.ReconcileErrors.WithLabelValues("inferencedeployment", "InferencePoolApplyFailed").Inc()
		return ctrl.Result{}, fmt.Errorf("apply InferencePool %s: %w", compiler.InferencePoolName(svc.Name), applyRes.poolErr)
	}
	return r.nextRequeueResult(&svc, lifecycleRequeue), nil
}

func (r *InferenceDeploymentReconciler) syncCompiledPlan(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	rolePlans []compiler.RolePlan,
	rev string,
	flavorRes resolvedFlavorsResult,
	mount compiler.ModelMountSpec,
	cacheReady, autoStopped, effectiveStopped bool,
	eppMode v1.EPPMode,
) (applyPlanResult, bool, error) {
	gangProvider := r.detectGangProvider()
	fp := r.buildDeploymentFingerprint(svc, flavorRes, mount, cacheReady, autoStopped, eppMode, gangProvider)
	drifted := r.Fingerprints.ConsumeDrift(svc.UID)
	fingerprintHit := !drifted && r.Fingerprints != nil && r.Fingerprints.Matches(svc.UID, fp)

	if fingerprintHit {
		r.preserveFingerprintHitStatus(svc, effectiveStopped)
		return applyPlanResult{}, true, nil
	}

	applyRes, err := r.compileAndApplyPlan(
		ctx, svc, rolePlans, rev, fp.Hex(), flavorRes, mount, gangProvider,
		cacheReady, effectiveStopped, drifted,
	)
	if err != nil {
		if drifted {
			r.Fingerprints.MarkDrift(svc.UID)
		} else {
			r.Fingerprints.Invalidate(svc.UID)
		}
		return applyPlanResult{}, false, err
	}
	if !applyRes.poolApplied {
		svc.Status.InferencePoolName = ""
	}
	svc.Status.Endpoints = applyRes.endpoints
	if applyRes.poolErr == nil {
		r.Fingerprints.Set(svc.UID, fp)
	}
	r.updateExposeStatus(svc, effectiveStopped, applyRes)
	return applyRes, false, nil
}

func (r *InferenceDeploymentReconciler) computeLifecycleRequeue(
	svc *v1.InferenceDeployment,
	effectiveStopped bool,
	current time.Duration,
	now time.Time,
) time.Duration {
	if effectiveStopped {
		return current
	}
	if evalAfter := compiler.EvaluateLifecycle(svc, now); evalAfter.RequeueAfter > 0 {
		current = evalAfter.RequeueAfter
	}
	// Cap periodic requeue when an external ActivityProbe is configured alongside
	// idleStopSeconds so status.lastActiveTime is refreshed before snapshot retention expires.
	if r.ActivityProbe != nil && svc.Spec.Lifecycle != nil &&
		svc.Spec.Lifecycle.IdleStopSeconds != nil && *svc.Spec.Lifecycle.IdleStopSeconds > 0 {
		const maxProbeRefresh = 30 * time.Minute
		if current == 0 || current > maxProbeRefresh {
			current = maxProbeRefresh
		}
	}
	return current
}

func (r *InferenceDeploymentReconciler) reconcilePendingModelSource(
	ctx context.Context,
	origObj, svc *v1.InferenceDeployment,
	rolePlans []compiler.RolePlan,
	rev string,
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
	if cacheReady || autoStopped || svc.Spec.Suspend {
		return false, ctrl.Result{}, nil
	}
	hasExisting, err := r.hasServingWorkloads(ctx, svc, rolePlans)
	if err != nil {
		return false, ctrl.Result{}, err
	}
	if hasExisting {
		return false, ctrl.Result{}, nil
	}
	if r.Fingerprints != nil {
		r.Fingerprints.Invalidate(svc.UID)
	}
	r.populateBaseStatus(svc, mount, rev, v1.EPPModeDisabled, desiredPods)
	svc.Status.ReadyReplicas = 0
	svc.Status.Roles = nil
	r.updateServiceStatus(
		svc, origObj.Status.Phase, v1.EPPModeDisabled, false, false, nil,
		cacheReady, cacheReason, cacheMsg,
		workloadReadiness{}, desiredPods, PodHealthSummary{},
		autoStopped, autoStopReason, autoStopMsg, now,
	)
	r.emitPhaseChangeObservability(svc, &origObj.Status, topo, now)
	if err := patchDeploymentStatus(ctx, r.Client, origObj, svc); err != nil {
		return true, ctrl.Result{}, err
	}
	return true, r.nextRequeueResult(svc, lifecycleRequeue), nil
}

func (r *InferenceDeploymentReconciler) compileAndApplyPlan(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	rolePlans []compiler.RolePlan,
	rev, planFP string,
	flavorRes resolvedFlavorsResult,
	mount compiler.ModelMountSpec,
	gangProvider string,
	cacheReady, effectiveStopped, forceReapply bool,
) (applyPlanResult, error) {
	includeWorkloads := cacheReady
	if !includeWorkloads {
		var err error
		includeWorkloads, err = r.hasServingWorkloads(ctx, svc, rolePlans)
		if err != nil {
			return applyPlanResult{}, err
		}
	}

	// RACE-03: When KEDA CRD is active, omit spec.replicas from the main SSA field manager
	// on autoscaled workloads so "inference" never takes SSA ownership of spec.replicas
	// and never resets KEDA-scaled replica counts or drops spec.replicas back to 1.
	autoscaledWorkloads := r.detectAutoscaledWorkloads(svc, rolePlans)

	effectiveGangProvider := ""
	if !r.DisableGangIntegration && !effectiveStopped && compiler.IsGangSchedulingEnabled(svc) {
		effectiveGangProvider = r.resolveActiveGangProvider(svc, gangProvider)
	}

	renderOpts := compiler.RenderOptions{
		GangProvider:                   effectiveGangProvider,
		PropagateLabelPrefixes:         r.PropagateLabelPrefixes,
		PropagateAnnotationPrefixes:    r.PropagateAnnotationPrefixes,
		TenantLabelKey:                 r.TenantLabelKey,
		SpotTolerationKey:              r.SpotTolerationKey,
		DefaultRDMAMode:                r.DefaultRDMAMode,
		DefaultStorageInitializerImage: r.DefaultStorageInitializerImage,
		ExtraFlavorLabelKey:            flavorRes.extraFlavorLabelKey,
		EngineProfiles:                 r.EngineProfiles,
		UseExecPreStop:                 r.UseExecPreStop,
		OmitDefaultResources:           r.OmitDefaultResources,
		DefaultWorkerCPU:               r.DefaultWorkerCPU,
		DefaultWorkerMemory:            r.DefaultWorkerMemory,
		DefaultShmSize:                 r.DefaultShmSize,
	}

	plan, err := compiler.Compile(svc, compiler.CompileInput{
		Flavors:                     flavorRes.flavors,
		ModelMount:                  mount,
		RenderOptions:               renderOpts,
		DefaultEPPMode:              r.DefaultEPPMode,
		DefaultGatewayName:          r.DefaultGatewayName,
		DefaultGatewayNamespace:     r.DefaultGatewayNamespace,
		DefaultGatewaySectionName:   r.DefaultGatewaySectionName,
		DefaultModelHeader:          r.DefaultModelHeader,
		DefaultPrometheusAddress:    r.DefaultPrometheusAddress,
		PlanFingerprint:             planFP,
		EffectiveStopped:            effectiveStopped,
		IncludeWorkloads:            includeWorkloads,
		EnableGang:                  !r.DisableGangIntegration,
		EnableLWS:                   !r.DisableLWSIntegration,
		EnableGateway:               !r.DisableGatewayIntegration,
		EnableKEDA:                  !r.DisableKEDAIntegration,
		ExistingAutoscaledWorkloads: autoscaledWorkloads,
		PrecomputedRolePlans:        rolePlans,
		PrecomputedRevision:         rev,
	})
	if err != nil {
		return applyPlanResult{}, err
	}

	return r.applyCompiledPlan(ctx, svc, plan, forceReapply, effectiveStopped)
}

func (r *InferenceDeploymentReconciler) hasKEDAGVKInstalled(gvk schema.GroupVersionKind) bool {
	if r.DisableKEDAIntegration {
		return false
	}
	if r.RESTMapper != nil {
		_, err := r.RESTMapper.RESTMapping(gvk.GroupKind(), gvk.Version)
		return err == nil
	}
	if r.Scheme != nil {
		return r.Scheme.Recognizes(gvk)
	}
	return false
}

func (r *InferenceDeploymentReconciler) detectAutoscaledWorkloads(
	svc *v1.InferenceDeployment,
	plans []compiler.RolePlan,
) map[string]bool {
	if r.DisableKEDAIntegration {
		return nil
	}
	scaledInstalled := r.hasKEDAGVKInstalled(compiler.ScaledObjectGVK)
	httpScaledInstalled := r.hasKEDAGVKInstalled(compiler.HTTPScaledObjectGVK)
	if !scaledInstalled && !httpScaledInstalled {
		return nil
	}
	var out map[string]bool
	for _, rp := range plans {
		if !rp.IsEngineWorker || rp.Autoscaling == nil {
			continue
		}
		as := rp.Autoscaling
		managedByHTTP := rp.IsPrimarySingle && compiler.IsScaleToZeroEnabled(svc) && httpScaledInstalled
		hasKEDATriggers := as.ScaleUpQueueDepthThreshold > 0 ||
			as.ScaleUpKVCacheThresholdPercent > 0 ||
			len(as.CronSchedules) > 0
		managedByScaled := hasKEDATriggers && scaledInstalled
		if !managedByHTTP && !managedByScaled {
			continue
		}
		if out == nil {
			out = map[string]bool{}
		}
		out[rp.WorkloadName] = true
	}
	return out
}

func (r *InferenceDeploymentReconciler) detectGangProvider() string {
	r.gangMu.RLock()
	p := r.DetectedGangProvider
	r.gangMu.RUnlock()
	if p != "" || r.RESTMapper == nil || r.DisableGangIntegration {
		return p
	}
	// Dynamic CRD discovery: if Volcano or scheduler-plugins CRD was installed after startup,
	// detect it lazily without requiring a manager restart.
	detected := ""
	if _, err := r.RESTMapper.RESTMapping(compiler.VolcanoPodGroupGVK.GroupKind(), compiler.VolcanoPodGroupGVK.Version); err == nil {
		detected = compiler.GangProviderVolcano
	} else if _, err := r.RESTMapper.RESTMapping(
		compiler.SchedulerPluginsPodGroupGVK.GroupKind(), compiler.SchedulerPluginsPodGroupGVK.Version,
	); err == nil {
		detected = compiler.GangProviderSchedulerPlugins
	}
	if detected != "" {
		r.gangMu.Lock()
		r.DetectedGangProvider = detected
		r.gangMu.Unlock()
	}
	return detected
}

func (r *InferenceDeploymentReconciler) resolveActiveGangProvider(svc *v1.InferenceDeployment, detected string) string {
	provider := compiler.EffectiveGangProvider(svc, detected)
	if r.RESTMapper == nil {
		// Unit tests using fake client without RESTMapper rely on apply-time probing.
		return provider
	}
	gvk := compiler.VolcanoPodGroupGVK
	if provider == compiler.GangProviderSchedulerPlugins {
		gvk = compiler.SchedulerPluginsPodGroupGVK
	}
	if _, err := r.RESTMapper.RESTMapping(gvk.GroupKind(), gvk.Version); err != nil {
		return ""
	}
	return provider
}

func (r *InferenceDeploymentReconciler) effectiveActivityProbe() spi.ActivityProbe {
	if r.ActivityProbe != nil {
		return r.ActivityProbe
	}
	return activity.AnnotationHeartbeatProbe{}
}

func (r *InferenceDeploymentReconciler) refreshLastActiveTime(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	origPhase v1.DeploymentPhase,
) {
	if svc.Spec.Suspend ||
		origPhase == v1.DeploymentPhaseStopped ||
		svc.Spec.Lifecycle == nil ||
		svc.Spec.Lifecycle.IdleStopSeconds == nil ||
		*svc.Spec.Lifecycle.IdleStopSeconds <= 0 {
		return
	}
	ts, err := r.effectiveActivityProbe().LastActiveTime(ctx, svc)
	if err != nil {
		logf.FromContext(ctx).V(1).Info("InferenceDeployment activity probe lookup failed; keeping previous lastActiveTime",
			"inferencedeployment", svc.Name, "error", err.Error())
		return
	}
	if ts == nil || ts.IsZero() {
		return
	}
	if svc.Status.ReadySince != nil && ts.Before(svc.Status.ReadySince.Time) {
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
	return builtin.ModelSourceResolver{}
}

func (r *InferenceDeploymentReconciler) isSecretValidationFresh(uid types.UID, gen int64, now time.Time) bool {
	if uid == "" {
		return false
	}
	r.secretMu.Lock()
	defer r.secretMu.Unlock()
	if r.secretValidated == nil {
		return false
	}
	entry, ok := r.secretValidated[uid]
	return ok && entry.generation == gen && now.Before(entry.expiresAt)
}

func (r *InferenceDeploymentReconciler) recordSecretValidation(uid types.UID, gen int64, now time.Time) {
	if uid == "" {
		return
	}
	r.secretMu.Lock()
	defer r.secretMu.Unlock()
	if r.secretValidated == nil {
		r.secretValidated = make(map[types.UID]secretValidationEntry)
	}
	if len(r.secretValidated) >= secretValidationMaxEntries {
		for k, v := range r.secretValidated {
			if !now.Before(v.expiresAt) || len(r.secretValidated) >= secretValidationMaxEntries {
				delete(r.secretValidated, k)
			}
			if len(r.secretValidated) < secretValidationMaxEntries {
				break
			}
		}
	}
	r.secretValidated[uid] = secretValidationEntry{
		generation: gen,
		expiresAt:  now.Add(secretValidationTTL),
	}
}

func (r *InferenceDeploymentReconciler) deleteSecretValidation(uid types.UID) {
	if uid == "" {
		return
	}
	r.secretMu.Lock()
	delete(r.secretValidated, uid)
	r.secretMu.Unlock()
}

func isTransientAPIError(err error) bool {
	return apierrors.IsTooManyRequests(err) ||
		apierrors.IsServerTimeout(err) ||
		apierrors.IsTimeout(err) ||
		apierrors.IsServiceUnavailable(err) ||
		apierrors.IsInternalError(err)
}

func (r *InferenceDeploymentReconciler) validateServicePolicy(ctx context.Context, svc *v1.InferenceDeployment, now time.Time) error {
	if err := compiler.ValidateInferenceDeploymentWithOptions(svc, r.SecurityPolicy, r.EngineProfiles); err != nil {
		return err
	}
	if r.SecurityPolicy.RequireSecretMountLabel {
		// Memoize Secret label validation with a bounded short TTL so steady-state Pod/status
		// reconciles avoid hitting APIReader repeatedly while revocations take effect promptly.
		if r.isSecretValidationFresh(svc.UID, svc.Generation, now) {
			return nil
		}
		if err := validateReferencedSecretLabels(ctx, r.reader(), svc); err != nil {
			r.deleteSecretValidation(svc.UID)
			return err
		}
		r.recordSecretValidation(svc.UID, svc.Generation, now)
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
	metrics.ObserveDeploymentStatus(svc)
}

func (r *InferenceDeploymentReconciler) populateBaseStatus(
	svc *v1.InferenceDeployment,
	mount compiler.ModelMountSpec,
	rev string,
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
		svc.Status.EPPServiceEndpoint = compiler.EPPServiceEndpoint(svc, r.DefaultEPPMode)
	}
	svc.Status.CurrentRevision = rev
	svc.Status.DesiredReplicas = desiredPods
}

func (r *InferenceDeploymentReconciler) buildDeploymentFingerprint(
	svc *v1.InferenceDeployment,
	flavorRes resolvedFlavorsResult,
	mount compiler.ModelMountSpec,
	cacheReady, autoStopped bool,
	eppMode v1.EPPMode,
	gangProvider string,
) Fingerprint {
	propLabels := filterPrefixedMap(svc.Labels, r.PropagateLabelPrefixes, compiler.DefaultPropagateLabelPrefixes)
	if r.TenantLabelKey != "" {
		if v, ok := svc.Labels[r.TenantLabelKey]; ok {
			if propLabels == nil {
				propLabels = map[string]string{}
			}
			propLabels[r.TenantLabelKey] = v
		}
	}
	// Hash ONLY propagated annotations — strictly excluding inference.scclabs.dev/last-active-at
	// so external gateway activity heartbeats never invalidate the fingerprint or cause APIServer write storms.
	propAnnotations := compiler.PropagatedAnnotations(svc, r.PropagateAnnotationPrefixes)

	return computeDeploymentFingerprint(deploymentFingerprintInput{
		Generation:            svc.Generation,
		PropagatedLabels:      propLabels,
		PropagatedAnnotations: propAnnotations,
		ModelPVC:              mount.PVCName,
		ModelSubPath:          mount.SubPath,
		ModelMountPath:        mount.MountPath,
		ModelOCIImage:         mount.OCIImage,
		ModelDigest:           mount.ActiveDigest,
		Flavor:                svc.Status.Flavor,
		FlavorRV:              flavorRes.compositeRV,
		ExtraFlavorLabelKey:   flavorRes.extraFlavorLabelKey,
		EPPMode:               string(eppMode),
		GangProvider:          gangProvider,
		AutoStopped:           autoStopped,
		CacheReady:            cacheReady,
		DefaultPromAddr:       r.DefaultPrometheusAddress,
		DefaultGateway:        r.DefaultGatewayNamespace + "/" + r.DefaultGatewayName + "#" + r.DefaultGatewaySectionName,
		DefaultModelHeader:    r.DefaultModelHeader,
	})
}

func filterPrefixedMap(in map[string]string, prefixes, defaults []string) map[string]string {
	if len(in) == 0 {
		return nil
	}
	if len(prefixes) == 0 {
		prefixes = defaults
	}
	var out map[string]string
	for k, v := range in {
		for _, p := range prefixes {
			if p != "" && strings.HasPrefix(k, p) {
				if out == nil {
					out = map[string]string{}
				}
				out[k] = v
				break
			}
		}
	}
	return out
}

func (r *InferenceDeploymentReconciler) preserveFingerprintHitStatus(
	svc *v1.InferenceDeployment,
	effectiveStopped bool,
) {
	if svc.Spec.Expose == nil || !svc.Spec.Expose.Enabled ||
		effectiveStopped || svc.Spec.Suspend || r.DisableGatewayIntegration {
		svc.Status.HTTPRouteName = ""
		meta.RemoveStatusCondition(&svc.Status.Conditions, condExposeReady)
	}
	if effectiveStopped || svc.Spec.Suspend {
		svc.Status.Endpoints = nil
	}
}

func (r *InferenceDeploymentReconciler) reconcilePodHealthAndFaults(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	effectiveStopped bool,
) (PodHealthSummary, string, error) {
	if effectiveStopped || svc.Spec.Suspend {
		return PodHealthSummary{}, "", nil
	}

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
	origStatus *v1.InferenceDeploymentStatus,
	topo v1.TopologyMode,
	now time.Time,
) {
	prevPhase := origStatus.Phase
	if prevPhase != svc.Status.Phase {
		eventType := corev1.EventTypeNormal
		if svc.Status.Phase == v1.DeploymentPhaseDegraded || svc.Status.Phase == v1.DeploymentPhasePreempting {
			eventType = corev1.EventTypeWarning
		}
		recordEvent(r.Recorder, svc, eventType, "PhaseChanged", "Reconcile",
			fmt.Sprintf("InferenceDeployment phase transitioned from %s to %s", prevPhase, svc.Status.Phase))
		initialReady := svc.Status.Phase == v1.DeploymentPhaseReady &&
			origStatus.ReadySince == nil &&
			prevPhase != v1.DeploymentPhaseStopped &&
			prevPhase != v1.DeploymentPhaseScaledToZero &&
			prevPhase != v1.DeploymentPhaseUpdating &&
			prevPhase != v1.DeploymentPhaseDegraded
		if initialReady && !svc.CreationTimestamp.IsZero() {
			metrics.ColdStartDuration.WithLabelValues(
				svc.Namespace, metrics.NormalizeEngineLabel(svc.Spec.Engine.Type), string(topo),
			).Observe(now.Sub(svc.CreationTimestamp.Time).Seconds())
		}
	}
	metrics.ObserveDeploymentStatus(svc)
}

func (r *InferenceDeploymentReconciler) nextRequeueResult(
	svc *v1.InferenceDeployment,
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
	if svc.Spec.Suspend {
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

func (r *InferenceDeploymentReconciler) hasServingWorkloads(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plans []compiler.RolePlan,
) (bool, error) {
	for _, rp := range plans {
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
			if !isCRDNotInstalled(err) && !apierrors.IsNotFound(err) {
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

func (r *InferenceDeploymentReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *InferenceDeploymentReconciler) servicesForNode(_ context.Context, obj client.Object) []reconcile.Request {
	if obj == nil || r.PodIndex == nil {
		return nil
	}
	name := obj.GetName()
	if name == "" {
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

func (r *InferenceDeploymentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ensureFieldIndex(mgr, &v1.InferenceDeployment{}, flavorRefIndex, indexInferenceDeploymentFlavor); err != nil {
		return err
	}
	if err := ensureFieldIndex(mgr, &corev1.Pod{}, podServiceIndex, indexPodService); err != nil {
		return err
	}

	if r.RESTMapper == nil {
		r.RESTMapper = mgr.GetRESTMapper()
	}
	_ = r.detectGangProvider()

	if r.Fingerprints == nil {
		r.Fingerprints = NewFingerprintCache()
	}
	if r.PodIndex == nil {
		r.PodIndex = NewPodHealthIndex()
	}
	// RACE-04: Synchronously seed PodHealthIndex from the synced informer cache BEFORE
	// calling MarkInitialized so startup/failover reconciles never read an empty index
	// while initial Add event callbacks are still draining asynchronously.
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		if !mgr.GetCache().WaitForCacheSync(ctx) {
			return nil
		}
		var pods corev1.PodList
		if err := mgr.GetCache().List(ctx, &pods); err == nil {
			for i := range pods.Items {
				r.PodIndex.Upsert(&pods.Items[i])
			}
			r.PodIndex.MarkInitialized()
		}
		return nil
	})); err != nil {
		return err
	}

	cleanupOnDelete := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		UpdateFunc:  func(event.UpdateEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return true },
		DeleteFunc: func(e event.DeleteEvent) bool {
			if e.Object != nil {
				r.Fingerprints.ClearAll(e.Object.GetUID())
				r.deleteSecretValidation(e.Object.GetUID())
				metrics.DeleteDeploymentMetrics(e.Object.GetNamespace(), e.Object.GetName())
			}
			return true
		},
	}

	bldr := ctrl.NewControllerManagedBy(mgr).
		For(&v1.InferenceDeployment{}, builder.WithPredicates(
			specOrMetaChangedPredicate(),
			shardPredicate(r.ShardID, r.TotalShards),
			cleanupOnDelete,
		)).
		Owns(&appsv1.Deployment{}, builder.WithPredicates(
			deploymentChangedPredicate(r.Fingerprints),
		)).
		Owns(&corev1.Service{}, builder.WithPredicates(
			markDriftOnChildEvent(serviceChangedPredicate(), r.Fingerprints),
		)).
		Owns(&policyv1.PodDisruptionBudget{}, builder.WithPredicates(
			markDriftOnChildEvent(specOrMetaChangedPredicate(), r.Fingerprints),
		)).
		Owns(&networkingv1.NetworkPolicy{}, builder.WithPredicates(
			markDriftOnChildEvent(specOrMetaChangedPredicate(), r.Fingerprints),
		)).
		Watches(&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.servicesForPod),
			builder.WithPredicates(workloadPodPredicate(r.PodIndex)))

	if !r.DisableHardwareFaultHealing {
		bldr = bldr.Watches(&corev1.Node{},
			handler.EnqueueRequestsFromMapFunc(r.servicesForNode),
			builder.WithPredicates(nodeHealthPredicate(r.UnhealthyNodeTaints)))
	}

	if _, err := r.RESTMapper.RESTMapping(v1.GroupVersion.WithKind("ClusterInferenceFlavor").GroupKind()); err == nil {
		bldr = bldr.Watches(&v1.ClusterInferenceFlavor{},
			handler.EnqueueRequestsFromMapFunc(r.servicesForFlavor),
			builder.WithPredicates(specOrMetaChangedPredicate()))
	}

	// Allow externally plugged FlavorResolvers to register cluster flavor watches via SPI.
	if wp, ok := r.FlavorResolver.(spi.FlavorWatchProvider); ok {
		for _, gvk := range wp.WatchGVKs() {
			if _, err := r.RESTMapper.RESTMapping(gvk.GroupKind(), gvk.Version); err == nil {
				u := &unstructured.Unstructured{}
				u.SetGroupVersionKind(gvk)
				bldr = bldr.Watches(u,
					handler.EnqueueRequestsFromMapFunc(r.servicesForFlavor),
					builder.WithPredicates(specOrMetaChangedPredicate()))
			}
		}
	}

	bldr = r.attachOptionalOwnedWatches(bldr)
	return bldr.
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("inferencedeployment").
		Complete(r)
}

func (r *InferenceDeploymentReconciler) attachOptionalOwnedWatches(bldr *builder.Builder) *builder.Builder {
	watchOwnedGVK := func(gvk schema.GroupVersionKind, pred ...builder.OwnsOption) {
		if _, err := r.RESTMapper.RESTMapping(gvk.GroupKind(), gvk.Version); err == nil {
			u := &unstructured.Unstructured{}
			u.SetGroupVersionKind(gvk)
			bldr = bldr.Owns(u, pred...)
		}
	}
	if !r.DisableLWSIntegration {
		watchOwnedGVK(compiler.LeaderWorkerSetGVK, builder.WithPredicates(
			lwsChangedPredicate(r.Fingerprints),
		))
	}
	if !r.DisableGangIntegration {
		watchOwnedGVK(compiler.VolcanoPodGroupGVK, builder.WithPredicates(
			podGroupChangedPredicate(r.Fingerprints),
		))
		watchOwnedGVK(compiler.SchedulerPluginsPodGroupGVK, builder.WithPredicates(
			podGroupChangedPredicate(r.Fingerprints),
		))
	}
	if !r.DisableGatewayIntegration {
		watchOwnedGVK(compiler.InferencePoolGVK, builder.WithPredicates(
			markDriftOnChildEvent(specOrMetaChangedPredicate(), r.Fingerprints),
		))
		watchOwnedGVK(compiler.InferenceObjectiveGVK, builder.WithPredicates(
			markDriftOnChildEvent(specOrMetaChangedPredicate(), r.Fingerprints),
		))
		watchOwnedGVK(compiler.InferenceModelRewriteGVK, builder.WithPredicates(
			markDriftOnChildEvent(specOrMetaChangedPredicate(), r.Fingerprints),
		))
		watchOwnedGVK(compiler.HTTPRouteGVK, builder.WithPredicates(
			markDriftOnChildEvent(specOrMetaChangedPredicate(), r.Fingerprints),
		))
	}
	if !r.DisableKEDAIntegration {
		watchOwnedGVK(compiler.ScaledObjectGVK, builder.WithPredicates(
			markDriftOnChildEvent(specOrMetaChangedPredicate(), r.Fingerprints),
		))
		watchOwnedGVK(compiler.HTTPScaledObjectGVK, builder.WithPredicates(
			markDriftOnChildEvent(specOrMetaChangedPredicate(), r.Fingerprints),
		))
	}
	return bldr
}
