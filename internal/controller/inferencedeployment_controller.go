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
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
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
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/metrics"
	"github.com/scclabs/inference/pkg/compiler"
)

const (
	condLifecycleAutoStopped     = "LifecycleAutoStopped"
	condGangSchedulingReady      = "GangSchedulingReady"
	condLeaderWorkerSetReady     = "LeaderWorkerSetReady"
	condAutoscalingReady         = "AutoscalingReady"
	condWorkloadDiagnosis        = "WorkloadDiagnosis"
	condHardwareHealth           = "HardwareHealth"
	condExposeReady              = "ExposeReady"
	condInferencePoolReady       = "InferencePoolReady"
	condReasonGatewayRefRequired = "GatewayRefRequired"
	statusConflictRequeueDelay   = 50 * time.Millisecond
	secretValidationTTL          = 30 * time.Second
	secretValidationMaxEntries   = 10_000
)

type secretValidationEntry struct {
	generation int64
	expiresAt  time.Time
}

type secretPolicyError struct {
	err error
}

func (e *secretPolicyError) Error() string { return e.err.Error() }
func (e *secretPolicyError) Unwrap() error { return e.err }

// InferenceDeploymentReconciler compiles InferenceDeployment objects into Deployments,
// LeaderWorkerSets, gang PodGroups, GAIE InferencePools/EPP, HTTPRoutes, KEDA ScaledObjects,
// and runtime hardware-fault / diagnosis status.
type InferenceDeploymentReconciler struct {
	client.Client
	APIReader                   client.Reader
	Scheme                      *runtime.Scheme
	Recorder                    events.EventRecorder
	RESTMapper                  meta.RESTMapper
	Now                         func() time.Time
	MaxConcurrentReconciles     int
	DefaultPrometheusAddress    string
	DefaultEPPEnabled           bool
	DefaultEPPImage             string
	EPPServiceAccountName       string
	DefaultGatewayName          string
	DefaultGatewayNamespace     string
	DefaultGatewaySectionName   string
	DefaultModelHeader          string
	Fingerprints                *FingerprintCache
	DisableGangIntegration      bool
	DisableLWSIntegration       bool
	DisableGatewayIntegration   bool
	DisableKEDAIntegration      bool
	DisableHardwareFaultHealing bool
	SecurityPolicy              compiler.SecurityPolicy
	PropagateLabelPrefixes      []string
	PropagateAnnotationPrefixes []string
	UseExecPreStop              bool
	OmitDefaultResources        bool
	DefaultWorkerCPU            string
	DefaultWorkerMemory         string
	DefaultShmSize              string
	UnhealthyNodeTaints         []string
	DetectedGangProvider        string

	gangMu          sync.RWMutex
	fingerprintMu   sync.Mutex
	secretMu        sync.Mutex
	secretValidated map[types.UID]secretValidationEntry
}

// +kubebuilder:rbac:groups=inference.scclabs.dev,resources=inferencedeployments,verbs=get;list;watch
// +kubebuilder:rbac:groups=inference.scclabs.dev,resources=inferencedeployments/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=apps,resources=deployments,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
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
// +kubebuilder:rbac:groups=gateway.networking.k8s.io,resources=httproutes,verbs=get;list;watch;create;update;patch;delete

func (r *InferenceDeploymentReconciler) reader() client.Reader {
	return directReader(r.APIReader, r.Client)
}

func (r *InferenceDeploymentReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	r.ensureFingerprintCache()

	var svc v1.InferenceDeployment
	if err := r.Get(ctx, req.NamespacedName, &svc); err != nil {
		if apierrors.IsNotFound(err) {
			metrics.DeleteDeploymentMetrics(req.Namespace, req.Name)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !svc.DeletionTimestamp.IsZero() {
		r.cleanupDeletedDeployment(&svc)
		return ctrl.Result{}, nil
	}

	origObj := svc.DeepCopy()
	origStatus := &origObj.Status
	now := r.now()

	if err := r.validateServicePolicy(ctx, &svc, now); err != nil {
		return r.handleValidationError(ctx, origObj, &svc, origStatus, err)
	}

	autoStopped, autoStopReason, autoStopMsg, lifecycleRequeue := r.evaluateAutoStop(&svc, now)
	effectiveStopped := autoStopped || svc.Spec.Suspend

	rolePlans := compiler.BuildRolePlansWithState(&svc, effectiveStopped)
	rev := compiler.RevisionHash(&svc)
	eppEnabled := !r.DisableGatewayIntegration && compiler.EffectiveEPPEnabled(&svc, r.DefaultEPPEnabled)
	desiredPods := compiler.ComputeDesiredPodsFromPlans(rolePlans)

	r.populateBaseStatus(&svc, rev, eppEnabled, desiredPods)

	applyRes, fp, fingerprintHit, consumedDrift, err := r.syncCompiledPlan(
		ctx, &svc, origStatus, rolePlans, rev, autoStopped, effectiveStopped, eppEnabled,
	)
	if err != nil {
		if !isTransientAPIError(err) && !apierrors.IsConflict(err) {
			r.markApplyFailed(&svc, origStatus, err)
			_ = r.persistFailedStatus(ctx, origObj, &svc)
		}
		return ctrl.Result{}, err
	}
	rollbackFingerprint := func() {
		if fingerprintHit || r.Fingerprints == nil {
			return
		}
		if consumedDrift {
			r.Fingerprints.MarkDrift(svc.UID)
		} else {
			r.Fingerprints.Invalidate(svc.UID)
		}
	}

	readiness, err := r.observeWorkloadReadiness(ctx, &svc, rolePlans, effectiveStopped)
	if err != nil {
		rollbackFingerprint()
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
		rollbackFingerprint()
		return ctrl.Result{}, err
	}
	svc.Status.IsolatedPods = podHealth.IsolatedPods
	svc.Status.FailureDiagnosis = podHealth.FailureMessage
	svc.Status.WorkerSummary = podHealth.WorkerSummary
	r.recordRuntimeConditions(&svc, podHealth, hwFaultSummary, origStatus)

	r.updateServiceStatus(
		&svc, origStatus, eppEnabled, !fingerprintHit, applyRes,
		readiness, desiredPods, podHealth, hwFaultSummary, autoStopped, autoStopReason, autoStopMsg, now,
	)

	if !effectiveStopped {
		if evalAfter := compiler.EvaluateLifecycle(&svc, now); evalAfter.RequeueAfter > 0 {
			lifecycleRequeue = evalAfter.RequeueAfter
		}
	}

	notFound, err := patchDeploymentStatus(ctx, r.Client, origObj, &svc)
	if notFound {
		r.cleanupDeletedDeployment(&svc)
		return ctrl.Result{}, nil
	}
	if err != nil {
		rollbackFingerprint()
		if apierrors.IsConflict(err) {
			log.V(1).Info("Requeueing InferenceDeployment after status conflict", "inferencedeployment", svc.Name)
			return ctrl.Result{RequeueAfter: statusConflictRequeueDelay}, nil
		}
		return ctrl.Result{}, err
	}
	r.emitPhaseChangeObservability(&svc, origStatus, now)
	if !fingerprintHit && applyRes.poolErr == nil && r.Fingerprints != nil {
		r.Fingerprints.Set(svc.UID, fp)
	}
	if !equalServiceStatus(origStatus, &svc.Status) {
		log.V(1).Info("Updated InferenceDeployment status", "inferencedeployment", svc.Name, "phase", svc.Status.Phase)
	}
	if applyRes.poolErr != nil {
		metrics.ReconcileErrors.WithLabelValues("inferencedeployment", "InferencePoolApplyFailed").Inc()
		return ctrl.Result{}, fmt.Errorf("apply InferencePool %s: %w", compiler.InferencePoolName(svc.Name), applyRes.poolErr)
	}
	if lifecycleRequeue > 0 {
		return ctrl.Result{RequeueAfter: lifecycleRequeue}, nil
	}
	return ctrl.Result{}, nil
}

func (r *InferenceDeploymentReconciler) syncCompiledPlan(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	origStatus *v1.InferenceDeploymentStatus,
	rolePlans []compiler.RolePlan,
	rev string,
	autoStopped, effectiveStopped, eppEnabled bool,
) (applyPlanResult, Fingerprint, bool, bool, error) {
	r.ensureFingerprintCache()
	detectedGang := r.detectGangProvider()
	effectiveGangProvider := ""
	if !r.DisableGangIntegration && !effectiveStopped && compiler.IsGangSchedulingEnabled(svc) {
		effectiveGangProvider = r.resolveActiveGangProvider(svc, detectedGang)
	}
	fp := r.buildDeploymentFingerprint(svc, autoStopped, eppEnabled, effectiveGangProvider)
	drifted := r.Fingerprints.ConsumeDrift(svc.UID)
	fingerprintHit := !drifted && r.Fingerprints != nil && r.Fingerprints.Matches(svc.UID, fp)

	if fingerprintHit {
		r.preserveFingerprintHitStatus(svc, origStatus, effectiveStopped)
		return applyPlanResult{}, fp, true, false, nil
	}

	applyRes, err := r.compileAndApplyPlan(
		ctx, svc, rolePlans, rev, fp.Hex(), effectiveGangProvider, effectiveStopped, drifted,
	)
	if err != nil {
		if drifted {
			r.Fingerprints.MarkDrift(svc.UID)
		} else {
			r.Fingerprints.Invalidate(svc.UID)
		}
		return applyPlanResult{}, fp, false, drifted, err
	}
	if !applyRes.poolApplied {
		svc.Status.InferencePoolName = ""
		if applyRes.poolErr == nil {
			svc.Status.EPPServiceEndpoint = ""
		}
	}
	if applyRes.eppForbiddenErr != nil {
		svc.Status.EPPServiceEndpoint = ""
	}
	svc.Status.Endpoints = applyRes.endpoints
	r.updateExposeStatus(svc, effectiveStopped, applyRes)
	return applyRes, fp, false, drifted, nil
}

// ensureFingerprintCache keeps the reconciler safe for direct or embedded use
// where SetupWithManager has not initialized optional runtime state yet.
func (r *InferenceDeploymentReconciler) ensureFingerprintCache() {
	r.fingerprintMu.Lock()
	defer r.fingerprintMu.Unlock()
	if r.Fingerprints == nil {
		r.Fingerprints = NewFingerprintCache()
	}
}

func (r *InferenceDeploymentReconciler) compileAndApplyPlan(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	rolePlans []compiler.RolePlan,
	rev, planFP, effectiveGangProvider string,
	effectiveStopped, forceReapply bool,
) (applyPlanResult, error) {
	autoscaledWorkloads := r.detectAutoscaledWorkloads(rolePlans)

	renderOpts := compiler.RenderOptions{
		GangProvider:                effectiveGangProvider,
		PropagateLabelPrefixes:      r.PropagateLabelPrefixes,
		PropagateAnnotationPrefixes: r.PropagateAnnotationPrefixes,
		UseExecPreStop:              r.UseExecPreStop,
		OmitDefaultResources:        r.OmitDefaultResources,
		DefaultWorkerCPU:            r.DefaultWorkerCPU,
		DefaultWorkerMemory:         r.DefaultWorkerMemory,
		DefaultShmSize:              r.DefaultShmSize,
		DefaultEPPImage:             r.DefaultEPPImage,
		EPPServiceAccountName:       r.EPPServiceAccountName,
		RequireNonRoot:              r.SecurityPolicy.RequireNonRoot,
	}

	compileIn := compiler.CompileInput{
		RenderOptions:               renderOpts,
		DefaultEPPEnabled:           r.DefaultEPPEnabled,
		DefaultGatewayName:          r.DefaultGatewayName,
		DefaultGatewayNamespace:     r.DefaultGatewayNamespace,
		DefaultGatewaySectionName:   r.DefaultGatewaySectionName,
		DefaultModelHeader:          r.DefaultModelHeader,
		DefaultPrometheusAddress:    r.DefaultPrometheusAddress,
		PlanFingerprint:             planFP,
		EffectiveStopped:            effectiveStopped,
		IncludeWorkloads:            true,
		EnableGang:                  !r.DisableGangIntegration,
		EnableLWS:                   !r.DisableLWSIntegration,
		EnableGateway:               !r.DisableGatewayIntegration,
		EnableKEDA:                  !r.DisableKEDAIntegration,
		ExistingAutoscaledWorkloads: autoscaledWorkloads,
		PrecomputedRolePlans:        rolePlans,
		PrecomputedRevision:         rev,
	}

	plan, err := compiler.Compile(svc, compileIn)
	if err != nil {
		return applyPlanResult{}, err
	}

	return r.applyCompiledPlan(ctx, svc, plan, compileIn, forceReapply, effectiveStopped)
}

func (r *InferenceDeploymentReconciler) hasGVKInstalled(gvk schema.GroupVersionKind) bool {
	if r.RESTMapper != nil {
		_, err := r.RESTMapper.RESTMapping(gvk.GroupKind(), gvk.Version)
		return err == nil
	}
	if r.Scheme != nil {
		return r.Scheme.Recognizes(gvk)
	}
	return false
}

func (r *InferenceDeploymentReconciler) hasKEDAGVKInstalled(gvk schema.GroupVersionKind) bool {
	if r.DisableKEDAIntegration {
		return false
	}
	return r.hasGVKInstalled(gvk)
}

func (r *InferenceDeploymentReconciler) installedOptionalCRDMask() uint8 {
	var mask uint8
	if !r.DisableLWSIntegration && r.hasGVKInstalled(compiler.LeaderWorkerSetGVK) {
		mask |= 1 << 0
	}
	if !r.DisableGangIntegration {
		if r.hasGVKInstalled(compiler.VolcanoPodGroupGVK) {
			mask |= 1 << 1
		}
		if r.hasGVKInstalled(compiler.SchedulerPluginsPodGroupGVK) {
			mask |= 1 << 2
		}
	}
	if !r.DisableGatewayIntegration {
		if r.hasGVKInstalled(compiler.InferencePoolGVK) {
			mask |= 1 << 3
		}
		if r.hasGVKInstalled(compiler.HTTPRouteGVK) {
			mask |= 1 << 4
		}
		if r.hasGVKInstalled(compiler.InferenceObjectiveGVK) {
			mask |= 1 << 6
		}
		if r.hasGVKInstalled(compiler.InferenceModelRewriteGVK) {
			mask |= 1 << 7
		}
	}
	if !r.DisableKEDAIntegration && r.hasGVKInstalled(compiler.ScaledObjectGVK) {
		mask |= 1 << 5
	}
	return mask
}

func (r *InferenceDeploymentReconciler) detectAutoscaledWorkloads(plans []compiler.RolePlan) map[string]bool {
	if r.DisableKEDAIntegration || !r.hasKEDAGVKInstalled(compiler.ScaledObjectGVK) {
		return nil
	}
	var out map[string]bool
	for _, rp := range plans {
		if rp.Autoscaling == nil || len(rp.Autoscaling.Triggers) == 0 {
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
	if _, exists := r.secretValidated[uid]; !exists && len(r.secretValidated) >= secretValidationMaxEntries {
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
	if err := compiler.ValidateInferenceDeploymentWithOptions(svc, r.SecurityPolicy); err != nil {
		return err
	}
	checkExposeAuth := !r.DisableGatewayIntegration && compiler.ExposeAuthSecretName(svc) != ""
	needSecretCheck := r.SecurityPolicy.RequireSecretMountLabel || checkExposeAuth
	if needSecretCheck {
		if r.isSecretValidationFresh(svc.UID, svc.Generation, now) {
			return nil
		}
		if r.SecurityPolicy.RequireSecretMountLabel {
			if err := validateReferencedSecretLabels(ctx, r.reader(), svc); err != nil {
				r.deleteSecretValidation(svc.UID)
				return &secretPolicyError{err: err}
			}
		}
		if checkExposeAuth {
			if _, err := validateExposeAuthSecret(ctx, r.reader(), svc, r.SecurityPolicy.RequireSecretMountLabel); err != nil {
				r.deleteSecretValidation(svc.UID)
				return &secretPolicyError{err: err}
			}
		}
		r.recordSecretValidation(svc.UID, svc.Generation, now)
	}
	return nil
}

func (r *InferenceDeploymentReconciler) handleValidationError(
	ctx context.Context,
	origObj, svc *v1.InferenceDeployment,
	origStatus *v1.InferenceDeploymentStatus,
	err error,
) (ctrl.Result, error) {
	if isTransientAPIError(err) {
		return ctrl.Result{}, err
	}
	r.markValidationFailed(svc, origStatus, err)
	if patchErr := r.persistFailedStatus(ctx, origObj, svc); patchErr != nil {
		if apierrors.IsConflict(patchErr) {
			return ctrl.Result{RequeueAfter: statusConflictRequeueDelay}, nil
		}
		return ctrl.Result{}, patchErr
	}
	if _, ok := errors.AsType[*secretPolicyError](err); ok {
		return ctrl.Result{RequeueAfter: secretValidationTTL}, nil
	}
	return ctrl.Result{}, nil
}

func (r *InferenceDeploymentReconciler) persistFailedStatus(
	ctx context.Context,
	origObj, svc *v1.InferenceDeployment,
) error {
	notFound, patchErr := patchDeploymentStatus(ctx, r.Client, origObj, svc)
	if notFound {
		r.cleanupDeletedDeployment(svc)
		return nil
	}
	if patchErr != nil {
		return patchErr
	}
	metrics.ObserveDeploymentStatus(svc)
	return nil
}

func (r *InferenceDeploymentReconciler) cleanupDeletedDeployment(svc *v1.InferenceDeployment) {
	if svc == nil {
		return
	}
	metrics.DeleteDeploymentMetrics(svc.Namespace, svc.Name)
	r.Fingerprints.ClearAll(svc.UID)
	r.deleteSecretValidation(svc.UID)
}

func (r *InferenceDeploymentReconciler) markValidationFailed(
	svc *v1.InferenceDeployment,
	origStatus *v1.InferenceDeploymentStatus,
	err error,
) {
	msg := err.Error()
	svc.Status.Phase = v1.DeploymentPhaseDegraded
	svc.Status.StartingStep = ""
	svc.Status.Message = msg
	svc.Status.ObservedGeneration = svc.Generation
	var prevReady *metav1.Condition
	if origStatus != nil {
		prevReady = meta.FindStatusCondition(origStatus.Conditions, condReady)
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionFalse, Reason: v1.ReasonInvalidSpec,
		Message: msg, ObservedGeneration: svc.Generation,
	})
	if prevReady == nil || prevReady.Reason != v1.ReasonInvalidSpec || prevReady.Message != msg || prevReady.ObservedGeneration != svc.Generation {
		recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "InvalidSpec", "ValidateSpec", msg)
		metrics.ReconcileErrors.WithLabelValues("inferencedeployment", "InvalidSpec").Inc()
	}
}

func (r *InferenceDeploymentReconciler) markApplyFailed(
	svc *v1.InferenceDeployment,
	origStatus *v1.InferenceDeploymentStatus,
	err error,
) {
	msg := err.Error()
	svc.Status.Phase = v1.DeploymentPhaseDegraded
	svc.Status.StartingStep = ""
	svc.Status.Message = msg
	svc.Status.ObservedGeneration = svc.Generation
	if origStatus != nil {
		svc.Status.InferencePoolName = origStatus.InferencePoolName
		svc.Status.EPPServiceEndpoint = origStatus.EPPServiceEndpoint
	} else {
		svc.Status.InferencePoolName = ""
		svc.Status.EPPServiceEndpoint = ""
	}
	if strings.Contains(msg, "HTTPRoute") {
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condExposeReady, Status: metav1.ConditionFalse, Reason: "HTTPRouteApplyFailed",
			Message: msg, ObservedGeneration: svc.Generation,
		})
	}
	if strings.Contains(msg, "PodGroup") {
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condGangSchedulingReady, Status: metav1.ConditionFalse, Reason: "PodGroupApplyFailed",
			Message: msg, ObservedGeneration: svc.Generation,
		})
	}
	var prevReady *metav1.Condition
	if origStatus != nil {
		prevReady = meta.FindStatusCondition(origStatus.Conditions, condReady)
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionFalse, Reason: "ReconcileFailed",
		Message: msg, ObservedGeneration: svc.Generation,
	})
	if prevReady == nil || prevReady.Reason != "ReconcileFailed" || prevReady.Message != msg || prevReady.ObservedGeneration != svc.Generation {
		recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "ReconcileFailed", "ApplyPlan", msg)
	}
	metrics.ReconcileErrors.WithLabelValues("inferencedeployment", "ReconcileFailed").Inc()
}

func (r *InferenceDeploymentReconciler) populateBaseStatus(
	svc *v1.InferenceDeployment,
	rev string,
	eppEnabled bool,
	desiredPods int32,
) {
	svc.Status.ObservedGeneration = svc.Generation
	if !eppEnabled {
		svc.Status.InferencePoolName = ""
		svc.Status.EPPServiceEndpoint = ""
	} else {
		svc.Status.InferencePoolName = compiler.InferencePoolName(svc.Name)
		svc.Status.EPPServiceEndpoint = compiler.EPPServiceEndpoint(svc, r.DefaultEPPEnabled)
	}
	svc.Status.CurrentRevision = rev
	svc.Status.DesiredReplicas = desiredPods
}

func (r *InferenceDeploymentReconciler) buildDeploymentFingerprint(
	svc *v1.InferenceDeployment,
	autoStopped, eppEnabled bool,
	gangProvider string,
) Fingerprint {
	propLabels := filterPrefixedMap(svc.Labels, r.PropagateLabelPrefixes, compiler.DefaultPropagateLabelPrefixes)
	propAnnotations := compiler.PropagatedAnnotations(svc, r.PropagateAnnotationPrefixes)

	return computeDeploymentFingerprint(deploymentFingerprintInput{
		Generation:            svc.Generation,
		PropagatedLabels:      propLabels,
		PropagatedAnnotations: propAnnotations,
		EPPEnabled:            eppEnabled,
		GangProvider:          gangProvider,
		CRDPresenceMask:       r.installedOptionalCRDMask(),
		AutoStopped:           autoStopped,
		DefaultPromAddr:       r.DefaultPrometheusAddress,
		DefaultEPPImage:       r.DefaultEPPImage,
		EPPServiceAccountName: strings.TrimSpace(r.EPPServiceAccountName),
		DefaultGateway:        r.DefaultGatewayNamespace + "/" + r.DefaultGatewayName + "#" + r.DefaultGatewaySectionName,
		DefaultModelHeader:    r.DefaultModelHeader,
		UseExecPreStop:        r.UseExecPreStop,
		OmitDefaultResources:  r.OmitDefaultResources,
		DefaultWorkerCPU:      r.DefaultWorkerCPU,
		DefaultWorkerMemory:   r.DefaultWorkerMemory,
		DefaultShmSize:        r.DefaultShmSize,
		RequireNonRoot:        r.SecurityPolicy.RequireNonRoot,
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
	origStatus *v1.InferenceDeploymentStatus,
	effectiveStopped bool,
) {
	if origStatus != nil {
		if c := meta.FindStatusCondition(origStatus.Conditions, condInferencePoolReady); c != nil {
			switch c.Reason {
			case "InferencePoolCRDAbsent", v1.ReasonEPPRBACForbidden:
				svc.Status.InferencePoolName = ""
				svc.Status.EPPServiceEndpoint = ""
			}
		}
	}
	if svc.Spec.Expose == nil || effectiveStopped || svc.Spec.Suspend || r.DisableGatewayIntegration {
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
	pods, err := r.listServicePods(ctx, svc)
	if err != nil {
		return PodHealthSummary{}, "", err
	}
	isolatedCount, faultSummary, err := r.reconcileHardwareFaultHealing(ctx, svc, pods)
	if err != nil {
		return PodHealthSummary{}, "", err
	}
	podHealth := DiagnoseServicePods(pods)
	if isolatedCount > podHealth.IsolatedPods {
		podHealth.IsolatedPods = isolatedCount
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
	now time.Time,
) {
	prevPhase := origStatus.Phase
	if prevPhase != svc.Status.Phase {
		eventType := corev1.EventTypeNormal
		if svc.Status.Phase == v1.DeploymentPhaseDegraded {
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
			elapsed := max(now.Sub(svc.CreationTimestamp.Time).Seconds(), 0)
			metrics.ColdStartDuration.WithLabelValues(svc.Namespace).Observe(elapsed)
		}
	}
	metrics.ObserveDeploymentStatus(svc)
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

func (r *InferenceDeploymentReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *InferenceDeploymentReconciler) servicesForNode(ctx context.Context, obj client.Object) []reconcile.Request {
	if obj == nil {
		return nil
	}
	nodeName := obj.GetName()
	if nodeName == "" {
		return nil
	}
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.MatchingFields{podNodeIndex: nodeName}); err != nil {
		if !isFieldSelectorUnsupported(err) {
			return nil
		}
		if err := r.List(ctx, &pods); err != nil {
			return nil
		}
	}
	seen := make(map[types.NamespacedName]struct{})
	var reqs []reconcile.Request
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Spec.NodeName != nodeName || !isWorkloadPod(pod) {
			continue
		}
		key := types.NamespacedName{Namespace: pod.Namespace, Name: pod.Labels[v1.LabelDeployment]}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		reqs = append(reqs, reconcile.Request{NamespacedName: key})
	}
	return reqs
}

func (r *InferenceDeploymentReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ensureFieldIndex(mgr, &corev1.Pod{}, podServiceIndex, indexPodService); err != nil {
		return err
	}
	if err := ensureFieldIndex(mgr, &corev1.Pod{}, podNodeIndex, indexPodNode); err != nil {
		return err
	}

	if r.RESTMapper == nil {
		r.RESTMapper = mgr.GetRESTMapper()
	}
	_ = r.detectGangProvider()

	if r.Fingerprints == nil {
		r.Fingerprints = NewFingerprintCache()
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
		Watches(&corev1.Pod{},
			handler.EnqueueRequestsFromMapFunc(r.servicesForPod),
			builder.WithPredicates(workloadPodPredicate()))

	if !r.DisableHardwareFaultHealing {
		bldr = bldr.Watches(&corev1.Node{},
			handler.EnqueueRequestsFromMapFunc(r.servicesForNode),
			builder.WithPredicates(nodeHealthPredicate(r.UnhealthyNodeTaints)))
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
	}
	return bldr
}
