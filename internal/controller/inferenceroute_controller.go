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
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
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
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/metrics"
	"github.com/scclabs/inference/pkg/compiler"
	"github.com/scclabs/inference/pkg/spi"
)

const (
	inferenceRouteDeploymentIndex = "spec.referencedServices"
	inferenceRouteTargetNSIndex   = "spec.targetNamespaces"
	condFailoverActive            = "FailoverActive"
	condExposureConflict          = "ExposureConflict"
	condBackendsReady             = "BackendsReady"
	condGatewayAccepted           = "GatewayAccepted"
	condReasonDuplicateExposure   = "DuplicateSingleServiceExposure"
	gatewayCondAccepted           = "Accepted"
	gatewayCondResolvedRefs       = "ResolvedRefs"
)

var errCrossNamespaceDenied = errors.New("cross-namespace reference denied")

// InferenceRouteReconciler compiles InferenceRoute resources into Gateway API HTTPRoutes
// with automatic failover to FallbackDeploymentRef on primary Spot preemption or outage,
// O(1) ReferenceGrant lookup, FingerprintCache write avoidance, and dynamic ServingPort resolution.
type InferenceRouteReconciler struct {
	client.Client
	APIReader                 client.Reader
	Scheme                    *runtime.Scheme
	Recorder                  events.EventRecorder
	MaxConcurrentReconciles   int
	ShardID                   int
	TotalShards               int
	EnableShardLabelFilter    bool
	DisableGatewayIntegration bool
	DefaultEPPMode            v1.EPPMode
	DefaultGatewayName        string
	DefaultGatewayNamespace   string
	DefaultGatewaySectionName string
	DefaultModelHeader        string
	Fingerprints              *FingerprintCache
	RefGrantIndex             *ReferenceGrantIndex
}

func (r *InferenceRouteReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if !OwnsShard(req.Namespace, req.Name, r.ShardID, r.TotalShards) {
		return ctrl.Result{}, nil
	}

	var route v1.InferenceRoute
	if err := r.Get(ctx, req.NamespacedName, &route); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !route.DeletionTimestamp.IsZero() {
		r.Fingerprints.ClearAll(route.UID)
		return ctrl.Result{}, nil
	}

	origObj := route.DeepCopy()
	origStatus := &origObj.Status
	route.Status.ObservedGeneration = route.Generation
	route.Status.HTTPRouteName = compiler.HTTPRouteName(route.Name)

	if err := compiler.ValidateInferenceRoute(&route); err != nil {
		r.Fingerprints.Invalidate(route.UID)
		if delErr := r.deleteOwnedHTTPRoute(ctx, &route); delErr != nil {
			return ctrl.Result{}, delErr
		}
		if delErr := r.deleteOwnedModelRewrite(ctx, &route); delErr != nil {
			return ctrl.Result{}, delErr
		}
		route.Status.Phase = v1.InferenceRouteDegraded
		route.Status.HTTPRouteName = ""
		route.Status.Message = err.Error()
		route.Status.ActiveFailover = false
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: v1.ReasonInvalidSpec,
			Message: err.Error(), ObservedGeneration: route.Generation,
		})
		recordEvent(r.Recorder, &route, corev1.EventTypeWarning, v1.ReasonInvalidSpec, "ValidateSpec", err.Error())
		metrics.ReconcileErrors.WithLabelValues("inferenceroute", v1.ReasonInvalidSpec).Inc()
		return ctrl.Result{}, patchRouteStatus(ctx, r.Client, origObj, &route)
	}

	eval, err := r.evaluateBackendsAndFailover(ctx, &route)
	if err != nil {
		return ctrl.Result{}, err
	}

	if err := r.validateCrossNamespaceBackends(ctx, &route, eval); err != nil {
		// Transient APIServer/transport failures must retry with backoff rather than
		// deleting live production HTTPRoutes as policy denials.
		if !errors.Is(err, errCrossNamespaceDenied) {
			return ctrl.Result{}, err
		}
		r.Fingerprints.Invalidate(route.UID)
		if delErr := r.deleteOwnedHTTPRoute(ctx, &route); delErr != nil {
			return ctrl.Result{}, delErr
		}
		if delErr := r.deleteOwnedModelRewrite(ctx, &route); delErr != nil {
			return ctrl.Result{}, delErr
		}
		route.Status.Phase = v1.InferenceRouteDegraded
		route.Status.HTTPRouteName = ""
		route.Status.Message = err.Error()
		route.Status.ActiveFailover = false
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: spi.ReasonCrossNamespaceDenied,
			Message: err.Error(), ObservedGeneration: route.Generation,
		})
		recordEvent(r.Recorder, &route, corev1.EventTypeWarning, spi.ReasonCrossNamespaceDenied, "Authorize", err.Error())
		metrics.ReconcileErrors.WithLabelValues("inferenceroute", spi.ReasonCrossNamespaceDenied).Inc()
		return ctrl.Result{}, patchRouteStatus(ctx, r.Client, origObj, &route)
	}

	r.syncFailoverAndConflictConditions(&route, origStatus, eval)

	applied := false
	if !r.DisableGatewayIntegration {
		fp := r.buildRouteFingerprint(&route, eval)
		drifted := r.Fingerprints.ConsumeDrift(route.UID)
		fpHit := !drifted && r.Fingerprints != nil && r.Fingerprints.Matches(route.UID, fp)

		if !fpHit {
			httpRoute := compiler.RenderHTTPRoute(&route, compiler.HTTPRouteOptions{
				FailoverActive:            eval.failoverActive,
				BackendPorts:              eval.backendPorts,
				BackendKinds:              eval.backendKinds,
				InactiveMirrors:           eval.inactiveMirrors,
				FallbackPort:              eval.fallbackPort,
				FallbackBackendKind:       eval.fallbackBackendKind,
				DefaultGatewayName:        r.DefaultGatewayName,
				DefaultGatewayNamespace:   r.DefaultGatewayNamespace,
				DefaultGatewaySectionName: r.DefaultGatewaySectionName,
				DefaultModelHeader:        r.DefaultModelHeader,
			})
			if httpRoute == nil {
				r.Fingerprints.Invalidate(route.UID)
				if delErr := r.deleteOwnedHTTPRoute(ctx, &route); delErr != nil {
					return ctrl.Result{}, delErr
				}
				if delErr := r.deleteOwnedModelRewrite(ctx, &route); delErr != nil {
					return ctrl.Result{}, delErr
				}
				msg := "Gateway reference is required: set spec.gatewayRef.name or configure --default-gateway-name"
				route.Status.Phase = v1.InferenceRouteDegraded
				route.Status.HTTPRouteName = ""
				route.Status.Message = msg
				meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
					Type: condReady, Status: metav1.ConditionFalse, Reason: condReasonGatewayRefRequired,
					Message: msg, ObservedGeneration: route.Generation,
				})
				recordEvent(r.Recorder, &route, corev1.EventTypeWarning, condReasonGatewayRefRequired, "RenderHTTPRoute", msg)
				metrics.ReconcileErrors.WithLabelValues("inferenceroute", condReasonGatewayRefRequired).Inc()
				return ctrl.Result{}, patchRouteStatus(ctx, r.Client, origObj, &route)
			}
			applied, err = serverSideApplyOwned(ctx, r.Client, r.Scheme, &route, httpRoute)
			if err != nil {
				if drifted {
					r.Fingerprints.MarkDrift(route.UID)
				} else {
					r.Fingerprints.Invalidate(route.UID)
				}
				return ctrl.Result{}, err
			}
			if err := r.reconcileModelRewrite(ctx, &route, eval); err != nil {
				if drifted {
					r.Fingerprints.MarkDrift(route.UID)
				} else {
					r.Fingerprints.Invalidate(route.UID)
				}
				return ctrl.Result{}, err
			}
			if applied {
				r.Fingerprints.Set(route.UID, fp)
			}
		} else {
			applied = true
		}

		if applied {
			r.observeHTTPRouteStatus(ctx, &route)
		}
	}

	r.finalizeRouteStatus(&route, eval, applied)
	return ctrl.Result{}, patchRouteStatus(ctx, r.Client, origObj, &route)
}

func (r *InferenceRouteReconciler) syncFailoverAndConflictConditions(
	route *v1.InferenceRoute,
	origStatus *v1.InferenceRouteStatus,
	eval routeBackendEvaluation,
) {
	route.Status.ActiveFailover = eval.failoverActive
	if eval.failoverActive {
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condFailoverActive, Status: metav1.ConditionTrue,
			Reason: "FallbackActivated", Message: eval.failoverReason,
			ObservedGeneration: route.Generation,
		})
		if !origStatus.ActiveFailover {
			recordEvent(r.Recorder, route, corev1.EventTypeWarning, "FailoverActivated", "AutoFailover", eval.failoverReason)
		}
	} else {
		meta.RemoveStatusCondition(&route.Status.Conditions, condFailoverActive)
		if origStatus.ActiveFailover {
			recordEvent(r.Recorder, route, corev1.EventTypeNormal, "FailoverRecovered", "AutoFailover",
				"Primary backends recovered; restored configured HTTPRoute weights")
		}
	}

	if len(eval.duplicateExposures) > 0 {
		msg := fmt.Sprintf(
			"Overlapping single-service spec.expose detected on backend(s): %s; disable spec.expose on those deployments",
			strings.Join(eval.duplicateExposures, "; "),
		)
		prevCond := meta.FindStatusCondition(origStatus.Conditions, condExposureConflict)
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condExposureConflict, Status: metav1.ConditionTrue,
			Reason: condReasonDuplicateExposure, Message: msg,
			ObservedGeneration: route.Generation,
		})
		if prevCond == nil || prevCond.Message != msg {
			recordEvent(r.Recorder, route, corev1.EventTypeWarning,
				condReasonDuplicateExposure, "DetectExposureConflict", msg)
		}
	} else {
		meta.RemoveStatusCondition(&route.Status.Conditions, condExposureConflict)
	}

	if len(eval.missingBackends) > 0 {
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condBackendsReady, Status: metav1.ConditionFalse,
			Reason:             v1.ReasonBackendsMissing,
			Message:            fmt.Sprintf("Referenced InferenceDeployment(s) not found: %s", strings.Join(eval.missingBackends, ", ")),
			ObservedGeneration: route.Generation,
		})
	} else {
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condBackendsReady, Status: metav1.ConditionTrue,
			Reason: "BackendsResolved", Message: "All referenced InferenceDeployments resolved",
			ObservedGeneration: route.Generation,
		})
	}
}

func (r *InferenceRouteReconciler) finalizeRouteStatus(
	route *v1.InferenceRoute,
	eval routeBackendEvaluation,
	applied bool,
) {
	if eval.observedPrimary == 0 && !eval.failoverActive && len(eval.missingBackends) > 0 {
		route.Status.Phase = v1.InferenceRouteDegraded
		route.Status.Message = fmt.Sprintf("No available primary backends: %s not found",
			strings.Join(eval.missingBackends, ", "))
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse,
			Reason: v1.ReasonNoAvailableBackends, Message: route.Status.Message,
			ObservedGeneration: route.Generation,
		})
		return
	}

	route.Status.Phase = v1.InferenceRouteReady
	route.Status.Message = ""
	if eval.failoverActive {
		route.Status.Message = eval.failoverReason
	}
	reason := "HTTPRouteSynced"
	msg := "Gateway HTTPRoute synchronized"
	if r.DisableGatewayIntegration {
		reason = "GatewayIntegrationDisabled"
		msg = "Gateway API integration disabled; route metadata validated"
	} else if !applied {
		reason = "GatewayAPIAbsent"
		msg = "Gateway API HTTPRoute CRD absent; route metadata validated"
	}
	meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
		Type: condReady, Status: metav1.ConditionTrue, Reason: reason,
		Message: msg, ObservedGeneration: route.Generation,
	})
}

// observeHTTPRouteStatus propagates Gateway API HTTPRoute parent status conditions
// (Accepted / ResolvedRefs) into InferenceRoute.status.conditions when reported.
func (r *InferenceRouteReconciler) observeHTTPRouteStatus(ctx context.Context, route *v1.InferenceRoute) {
	hr := &unstructured.Unstructured{}
	hr.SetGroupVersionKind(compiler.HTTPRouteGVK)
	if err := r.Get(ctx, types.NamespacedName{
		Namespace: route.Namespace, Name: compiler.HTTPRouteName(route.Name),
	}, hr); err != nil {
		return
	}
	parents, found, _ := unstructured.NestedSlice(hr.Object, "status", "parents")
	if !found || len(parents) == 0 {
		meta.RemoveStatusCondition(&route.Status.Conditions, condGatewayAccepted)
		return
	}
	sawAcceptedTrue := false
	for _, rawParent := range parents {
		pm, ok := rawParent.(map[string]any)
		if !ok {
			continue
		}
		conds, ok := pm["conditions"].([]any)
		if !ok {
			continue
		}
		for _, rawC := range conds {
			cm, ok := rawC.(map[string]any)
			if !ok {
				continue
			}
			ctype, _ := cm["type"].(string)
			cstatus, _ := cm["status"].(string)
			creason, _ := cm["reason"].(string)
			cmsg, _ := cm["message"].(string)
			if ctype == gatewayCondAccepted || ctype == gatewayCondResolvedRefs {
				if cstatus == "False" {
					meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
						Type: condGatewayAccepted, Status: metav1.ConditionFalse,
						Reason: creason, Message: fmt.Sprintf("Gateway %s=False: %s", ctype, cmsg),
						ObservedGeneration: route.Generation,
					})
					return
				}
				if cstatus == "Unknown" {
					meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
						Type: condGatewayAccepted, Status: metav1.ConditionUnknown,
						Reason: creason, Message: fmt.Sprintf("Gateway %s=Unknown: %s", ctype, cmsg),
						ObservedGeneration: route.Generation,
					})
					return
				}
				if ctype == gatewayCondAccepted && cstatus == "True" {
					sawAcceptedTrue = true
				}
			}
		}
	}
	if sawAcceptedTrue {
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condGatewayAccepted, Status: metav1.ConditionTrue,
			Reason: gatewayCondAccepted, Message: "Gateway accepted HTTPRoute and resolved backend references",
			ObservedGeneration: route.Generation,
		})
	} else {
		meta.RemoveStatusCondition(&route.Status.Conditions, condGatewayAccepted)
	}
}

type routeBackendEvaluation struct {
	failoverActive      bool
	failoverReason      string
	observedPrimary     int
	missingBackends     []string
	backendPorts        map[string]int32
	backendKinds        map[string]v1.RouteBackendKind
	backendObjects      map[string]*v1.InferenceDeployment
	inactiveMirrors     map[string]bool
	fallbackPort        int32
	fallbackBackendKind v1.RouteBackendKind
	duplicateExposures  []string
}

func (r *InferenceRouteReconciler) getBackendDeployment(
	ctx context.Context,
	ns, name string,
) (*v1.InferenceDeployment, bool, error) {
	var svc v1.InferenceDeployment
	err := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &svc)
	if err == nil {
		return &svc, true, nil
	}
	// When shard label filtering is enabled, a backend owned by another shard is absent
	// from this shard's filtered cache; fall back cleanly to direct APIReader.
	if apierrors.IsNotFound(err) && r.EnableShardLabelFilter && r.TotalShards > 1 &&
		!OwnsShard(ns, name, r.ShardID, r.TotalShards) && r.APIReader != nil {
		err = r.APIReader.Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &svc)
		if err == nil {
			return &svc, true, nil
		}
	}
	if apierrors.IsNotFound(err) {
		return nil, false, nil
	}
	return nil, false, err
}

func (r *InferenceRouteReconciler) effectiveBackendKind(svc *v1.InferenceDeployment, explicit v1.RouteBackendKind) v1.RouteBackendKind {
	if explicit != "" {
		return explicit
	}
	if svc == nil {
		if r.DefaultEPPMode == v1.EPPModeDisabled {
			return v1.RouteBackendService
		}
		return v1.RouteBackendInferencePool
	}
	if compiler.EffectiveEPPMode(svc, r.DefaultEPPMode) == v1.EPPModeDisabled {
		return v1.RouteBackendService
	}
	if svc.Status.ObservedGeneration > 0 && (svc.Status.InferencePoolName == "" || svc.Status.EPPServiceEndpoint == "") {
		return v1.RouteBackendService
	}
	return v1.RouteBackendInferencePool
}

func (r *InferenceRouteReconciler) evaluateBackendsAndFailover(
	ctx context.Context,
	route *v1.InferenceRoute,
) (routeBackendEvaluation, error) {
	out := routeBackendEvaluation{
		backendPorts:    make(map[string]int32, len(route.Spec.Backends)+len(route.Spec.Mirrors)+1),
		backendKinds:    make(map[string]v1.RouteBackendKind, len(route.Spec.Backends)+len(route.Spec.Mirrors)+1),
		backendObjects:  make(map[string]*v1.InferenceDeployment, len(route.Spec.Backends)+len(route.Spec.Mirrors)+1),
		inactiveMirrors: make(map[string]bool, len(route.Spec.Mirrors)),
	}
	for _, m := range route.Spec.Mirrors {
		mNS := defaultNamespace(m.DeploymentRef.Namespace, route.Namespace)
		mKey := mNS + "/" + m.DeploymentRef.Name
		mSvc, found, getErr := r.getBackendDeployment(ctx, mNS, m.DeploymentRef.Name)
		if getErr != nil {
			return routeBackendEvaluation{}, getErr
		}
		mKind := m.BackendKind
		if mKind == "" {
			mKind = v1.RouteBackendService
		}
		out.backendKinds[mKey] = mKind
		if !found {
			continue
		}
		out.backendObjects[mKey] = mSvc
		out.backendPorts[mKey] = compiler.EffectiveServingPort(mSvc)
		if mSvc.Spec.DesiredState == v1.DesiredStateStopped || mSvc.Status.Phase == v1.DeploymentPhaseStopped {
			out.inactiveMirrors[mKey] = true
		}
	}

	var healthyPrimary int
	var unhealthyReasons []string
	for _, b := range route.Spec.Backends {
		ns := defaultNamespace(b.DeploymentRef.Namespace, route.Namespace)
		key := ns + "/" + b.DeploymentRef.Name
		svc, found, getErr := r.getBackendDeployment(ctx, ns, b.DeploymentRef.Name)
		if getErr != nil {
			return routeBackendEvaluation{}, getErr
		}
		if !found {
			out.backendKinds[key] = r.effectiveBackendKind(nil, b.BackendKind)
			if b.Weight > 0 {
				out.missingBackends = append(out.missingBackends, key)
			}
			continue
		}
		out.backendObjects[key] = svc
		out.backendPorts[key] = compiler.EffectiveServingPort(svc)
		out.backendKinds[key] = r.effectiveBackendKind(svc, b.BackendKind)
		if conflict := r.detectDuplicateExposure(route, svc); conflict != "" {
			out.duplicateExposures = append(out.duplicateExposures, conflict)
		}
		if b.Weight == 0 {
			continue
		}
		out.observedPrimary++
		if isServiceHealthyForTraffic(svc) {
			healthyPrimary++
		} else {
			unhealthyReasons = append(unhealthyReasons, fmt.Sprintf("%s/%s=%s", ns, svc.Name, svc.Status.Phase))
		}
	}

	if route.Spec.FallbackDeploymentRef == nil || route.Spec.FallbackDeploymentRef.Name == "" {
		return out, nil
	}

	fbNS := defaultNamespace(route.Spec.FallbackDeploymentRef.Namespace, route.Namespace)
	fbKey := fbNS + "/" + route.Spec.FallbackDeploymentRef.Name
	fbSvc, found, getErr := r.getBackendDeployment(ctx, fbNS, route.Spec.FallbackDeploymentRef.Name)
	if getErr != nil {
		return routeBackendEvaluation{}, getErr
	}
	if !found {
		out.fallbackBackendKind = r.effectiveBackendKind(nil, route.Spec.FallbackBackendKind)
		return out, nil
	}
	out.backendObjects[fbKey] = fbSvc
	out.fallbackPort = compiler.EffectiveServingPort(fbSvc)
	out.backendPorts[fbKey] = out.fallbackPort
	out.fallbackBackendKind = r.effectiveBackendKind(fbSvc, route.Spec.FallbackBackendKind)

	if route.Spec.AutoFailover != nil && !*route.Spec.AutoFailover {
		return out, nil
	}
	if (out.observedPrimary == 0 && len(out.missingBackends) == 0) || healthyPrimary > 0 {
		return out, nil
	}
	if !isServiceHealthyForTraffic(fbSvc) {
		return out, nil
	}
	out.failoverActive = true
	if len(unhealthyReasons) > 0 {
		out.failoverReason = fmt.Sprintf("Shifted traffic to fallback %s/%s (primary backends unavailable: %v)",
			fbNS, fbSvc.Name, unhealthyReasons)
	} else {
		out.failoverReason = fmt.Sprintf("Shifted traffic to fallback %s/%s (primary backends missing: %v)",
			fbNS, fbSvc.Name, out.missingBackends)
	}
	return out, nil
}

func isServiceHealthyForTraffic(svc *v1.InferenceDeployment) bool {
	switch svc.Status.Phase {
	case v1.DeploymentPhasePreempting, v1.DeploymentPhaseDegraded, v1.DeploymentPhaseStopped, v1.DeploymentPhaseQueued:
		return false
	case v1.DeploymentPhaseReady, v1.DeploymentPhaseScaledToZero:
		return true
	}
	return svc.Status.ReadyReplicas > 0
}

// validateCrossNamespaceBackends enforces fail-closed cross-namespace authorization
// matched strictly to each backend's effective BackendKind (preventing SEC-08 type confusion
// between Service and InferencePool ReferenceGrants).
func (r *InferenceRouteReconciler) validateCrossNamespaceBackends(
	ctx context.Context,
	route *v1.InferenceRoute,
	eval routeBackendEvaluation,
) error {
	checkRef := func(ref v1.ObjectRef, effectiveKind v1.RouteBackendKind, role string) error {
		refNS := defaultNamespace(ref.Namespace, route.Namespace)
		if refNS == route.Namespace {
			return nil
		}
		var targetObj client.Object
		if obj := eval.backendObjects[refNS+"/"+ref.Name]; obj != nil {
			targetObj = obj
		}
		allowed, authErr := authorizeCrossNamespace(
			ctx, r.Client, r.RefGrantIndex,
			route.Namespace, v1.GroupVersion.Group, "InferenceRoute",
			targetObj, v1.GroupVersion.Group, "InferenceDeployment", refNS, ref.Name,
		)
		if authErr != nil {
			return authErr
		}
		if !allowed {
			if effectiveKind == v1.RouteBackendService {
				allowed, authErr = checkReferenceGrants(
					ctx, r.Client, r.RefGrantIndex,
					route.Namespace, gatewayAPIGroup, "HTTPRoute",
					"", "Service", refNS, ref.Name,
				)
			} else {
				allowed, authErr = checkReferenceGrants(
					ctx, r.Client, r.RefGrantIndex,
					route.Namespace, gatewayAPIGroup, "HTTPRoute",
					compiler.InferencePoolGroup, "InferencePool", refNS, compiler.InferencePoolName(ref.Name),
				)
			}
			if authErr != nil {
				return authErr
			}
		}
		if !allowed {
			return fmt.Errorf("%w: cross-namespace %s %s/%s (%s) is not authorized by target policy",
				errCrossNamespaceDenied, role, refNS, ref.Name, effectiveKind)
		}
		return nil
	}

	for _, b := range route.Spec.Backends {
		ns := defaultNamespace(b.DeploymentRef.Namespace, route.Namespace)
		kind := b.BackendKind
		if kind == "" {
			kind = eval.backendKinds[ns+"/"+b.DeploymentRef.Name]
		}
		if err := checkRef(b.DeploymentRef, kind, "backend"); err != nil {
			return err
		}
	}
	for _, m := range route.Spec.Mirrors {
		kind := m.BackendKind
		if kind == "" {
			kind = v1.RouteBackendService
		}
		if err := checkRef(m.DeploymentRef, kind, "mirror"); err != nil {
			return err
		}
	}
	if fb := route.Spec.FallbackDeploymentRef; fb != nil && fb.Name != "" {
		fbKind := route.Spec.FallbackBackendKind
		if fbKind == "" {
			fbKind = eval.fallbackBackendKind
		}
		if err := checkRef(*fb, fbKind, "fallbackDeploymentRef"); err != nil {
			return err
		}
	}
	return nil
}

func (r *InferenceRouteReconciler) buildRouteFingerprint(
	route *v1.InferenceRoute,
	eval routeBackendEvaluation,
) Fingerprint {
	kinds := make(map[string]string, len(eval.backendKinds))
	for k, v := range eval.backendKinds {
		kinds[k] = string(v)
	}
	return computeRouteFingerprint(routeFingerprintInput{
		Generation:          route.Generation,
		FailoverActive:      eval.failoverActive,
		FallbackPort:        eval.fallbackPort,
		FallbackBackendKind: string(eval.fallbackBackendKind),
		DefaultGateway:      r.DefaultGatewayNamespace + "/" + r.DefaultGatewayName + "#" + r.DefaultGatewaySectionName,
		DefaultModelHeader:  r.DefaultModelHeader,
		BackendPorts:        eval.backendPorts,
		BackendKinds:        kinds,
		InactiveMirrors:     eval.inactiveMirrors,
	})
}

func (r *InferenceRouteReconciler) detectDuplicateExposure(route *v1.InferenceRoute, svc *v1.InferenceDeployment) string {
	if svc == nil || svc.Spec.Expose == nil || !svc.Spec.Expose.Enabled ||
		svc.Spec.DesiredState == v1.DesiredStateStopped {
		return ""
	}
	routeGW, ok1 := compiler.ResolveGatewayParentRef(
		route.Namespace, route.Spec.GatewayRef, route.Spec.GatewaySectionName,
		r.DefaultGatewayName, r.DefaultGatewayNamespace, r.DefaultGatewaySectionName,
	)
	svcGW, ok2 := compiler.ResolveGatewayParentRef(
		svc.Namespace, svc.Spec.Expose.GatewayRef, svc.Spec.Expose.GatewaySectionName,
		r.DefaultGatewayName, r.DefaultGatewayNamespace, r.DefaultGatewaySectionName,
	)
	if !ok1 || !ok2 {
		return ""
	}
	if routeGW["name"] != svcGW["name"] || routeGW["namespace"] != svcGW["namespace"] {
		return ""
	}
	routeModels := compiler.EffectiveInferenceRouteModelNames(route)
	svcModels := compiler.EffectiveServiceExposeModelNames(svc)
	var overlap []string
	for _, m := range routeModels {
		if slices.Contains(svcModels, m) {
			overlap = append(overlap, m)
		}
	}
	if len(overlap) == 0 {
		return ""
	}
	return fmt.Sprintf("%s/%s (models=%s)", svc.Namespace, svc.Name, strings.Join(overlap, ","))
}

func (r *InferenceRouteReconciler) reconcileModelRewrite(
	ctx context.Context,
	route *v1.InferenceRoute,
	eval routeBackendEvaluation,
) error {
	if route.Spec.Match == nil || !route.Spec.Match.EmitInferenceModelRewrite {
		return r.deleteOwnedModelRewrite(ctx, route)
	}
	var poolName string
	if eval.failoverActive && route.Spec.FallbackDeploymentRef != nil &&
		route.Spec.FallbackDeploymentRef.Name != "" &&
		defaultNamespace(route.Spec.FallbackDeploymentRef.Namespace, route.Namespace) == route.Namespace &&
		eval.fallbackBackendKind != v1.RouteBackendService {
		poolName = compiler.InferencePoolName(route.Spec.FallbackDeploymentRef.Name)
	}
	if poolName == "" {
		for _, b := range route.Spec.Backends {
			if b.Weight == 0 {
				continue
			}
			ns := defaultNamespace(b.DeploymentRef.Namespace, route.Namespace)
			if ns != route.Namespace {
				continue
			}
			kind := b.BackendKind
			if kind == "" {
				kind = eval.backendKinds[ns+"/"+b.DeploymentRef.Name]
			}
			if kind == v1.RouteBackendInferencePool || kind == "" {
				poolName = compiler.InferencePoolName(b.DeploymentRef.Name)
				break
			}
		}
	}
	if poolName == "" {
		return r.deleteOwnedModelRewrite(ctx, route)
	}
	rw := compiler.RenderInferenceModelRewrite(
		route.Namespace,
		compiler.InferenceRouteRewriteName(route.Name),
		poolName,
		compiler.EffectiveInferenceRouteModelNames(route),
		map[string]any{
			v1.LabelManagedBy:                       v1.ManagedBy,
			"inference.scclabs.dev/inference-route": route.Name,
		},
	)
	if rw == nil {
		return r.deleteOwnedModelRewrite(ctx, route)
	}
	_, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, route, rw)
	return err
}

func (r *InferenceRouteReconciler) deleteOwnedModelRewrite(ctx context.Context, route *v1.InferenceRoute) error {
	if r.DisableGatewayIntegration {
		return nil
	}
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(compiler.InferenceModelRewriteGVK)
	err := r.Get(ctx, types.NamespacedName{
		Namespace: route.Namespace, Name: compiler.InferenceRouteRewriteName(route.Name),
	}, existing)
	if isCRDNotInstalled(err) || apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(existing, route) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, existing))
}

func (r *InferenceRouteReconciler) deleteOwnedHTTPRoute(ctx context.Context, route *v1.InferenceRoute) error {
	if r.DisableGatewayIntegration {
		return nil
	}
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(schema.GroupVersionKind{
		Group: gatewayAPIGroup, Version: "v1", Kind: "HTTPRoute",
	})
	err := r.Get(ctx, types.NamespacedName{
		Namespace: route.Namespace, Name: compiler.HTTPRouteName(route.Name),
	}, existing)
	if isCRDNotInstalled(err) || apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if !metav1.IsControlledBy(existing, route) {
		return nil
	}
	return client.IgnoreNotFound(r.Delete(ctx, existing))
}

func indexInferenceRouteServices(obj client.Object) []string {
	route, ok := obj.(*v1.InferenceRoute)
	if !ok {
		return nil
	}
	seen := make(map[string]struct{}, len(route.Spec.Backends)+1)
	keys := make([]string, 0, len(route.Spec.Backends)+1)
	addRef := func(ref v1.ObjectRef) {
		if ref.Name == "" {
			return
		}
		key := defaultNamespace(ref.Namespace, route.Namespace) + "/" + ref.Name
		if _, exists := seen[key]; !exists {
			seen[key] = struct{}{}
			keys = append(keys, key)
		}
	}
	for _, b := range route.Spec.Backends {
		addRef(b.DeploymentRef)
	}
	for _, m := range route.Spec.Mirrors {
		addRef(m.DeploymentRef)
	}
	if fb := route.Spec.FallbackDeploymentRef; fb != nil {
		addRef(*fb)
	}
	return keys
}

func indexInferenceRouteTargetNamespaces(obj client.Object) []string {
	route, ok := obj.(*v1.InferenceRoute)
	if !ok {
		return nil
	}
	seen := make(map[string]struct{}, len(route.Spec.Backends)+1)
	namespaces := make([]string, 0, len(route.Spec.Backends)+1)
	addNS := func(ref v1.ObjectRef) {
		if ref.Name == "" {
			return
		}
		ns := defaultNamespace(ref.Namespace, route.Namespace)
		if ns == route.Namespace {
			return
		}
		if _, exists := seen[ns]; !exists {
			seen[ns] = struct{}{}
			namespaces = append(namespaces, ns)
		}
	}
	for _, b := range route.Spec.Backends {
		addNS(b.DeploymentRef)
	}
	for _, m := range route.Spec.Mirrors {
		addNS(m.DeploymentRef)
	}
	if fb := route.Spec.FallbackDeploymentRef; fb != nil {
		addNS(*fb)
	}
	return namespaces
}

func (r *InferenceRouteReconciler) routesForIndex(ctx context.Context, field, value string) []reconcile.Request {
	routes := &v1.InferenceRouteList{}
	if err := r.List(ctx, routes, client.MatchingFields{field: value}); err != nil {
		return nil
	}
	reqs := make([]reconcile.Request, 0, len(routes.Items))
	for i := range routes.Items {
		reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{
			Namespace: routes.Items[i].Namespace, Name: routes.Items[i].Name,
		}})
	}
	return filterRequestsByShard(reqs, r.ShardID, r.TotalShards)
}

func (r *InferenceRouteReconciler) routesForService(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.routesForIndex(ctx, inferenceRouteDeploymentIndex, obj.GetNamespace()+"/"+obj.GetName())
}

func (r *InferenceRouteReconciler) routesForReferenceGrant(ctx context.Context, obj client.Object) []reconcile.Request {
	return r.routesForIndex(ctx, inferenceRouteTargetNSIndex, obj.GetNamespace())
}

// serviceHealthForRoutePredicate wakes referencing InferenceRoutes ONLY on backend
// generation changes, cross-namespace authorization annotation changes, or traffic-relevant
// status changes — explicitly ignoring high-frequency inference.scclabs.dev/last-active-at heartbeats.
func serviceHealthForRoutePredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectNew.GetGeneration() != e.ObjectOld.GetGeneration() {
				return true
			}
			oldAnn := e.ObjectOld.GetAnnotations()
			newAnn := e.ObjectNew.GetAnnotations()
			if oldAnn[v1.AnnotationAllowCrossNamespace] != newAnn[v1.AnnotationAllowCrossNamespace] ||
				oldAnn[v1.AnnotationAllowedNamespaces] != newAnn[v1.AnnotationAllowedNamespaces] {
				return true
			}
			oldSvc, ok1 := e.ObjectOld.(*v1.InferenceDeployment)
			newSvc, ok2 := e.ObjectNew.(*v1.InferenceDeployment)
			if !ok1 || !ok2 {
				return true
			}
			return oldSvc.Status.Phase != newSvc.Status.Phase ||
				oldSvc.Status.ReadyReplicas != newSvc.Status.ReadyReplicas ||
				oldSvc.Status.InferencePoolName != newSvc.Status.InferencePoolName ||
				oldSvc.Status.EPPServiceEndpoint != newSvc.Status.EPPServiceEndpoint
		},
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
}

func (r *InferenceRouteReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if err := ensureFieldIndex(mgr, &v1.InferenceRoute{}, inferenceRouteDeploymentIndex, indexInferenceRouteServices); err != nil {
		return err
	}
	if err := ensureFieldIndex(mgr, &v1.InferenceRoute{}, inferenceRouteTargetNSIndex, indexInferenceRouteTargetNamespaces); err != nil {
		return err
	}
	if r.Fingerprints == nil {
		r.Fingerprints = NewFingerprintCache()
	}
	if r.RefGrantIndex == nil {
		r.RefGrantIndex = NewReferenceGrantIndex()
	}

	cleanupOnDelete := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return true },
		UpdateFunc:  func(event.UpdateEvent) bool { return true },
		GenericFunc: func(event.GenericEvent) bool { return true },
		DeleteFunc: func(e event.DeleteEvent) bool {
			if e.Object != nil {
				r.Fingerprints.ClearAll(e.Object.GetUID())
			}
			return true
		},
	}

	bldr := ctrl.NewControllerManagedBy(mgr).
		For(&v1.InferenceRoute{}, builder.WithPredicates(
			specOrMetaChangedPredicate(),
			shardPredicate(r.ShardID, r.TotalShards),
			cleanupOnDelete,
		)).
		Watches(&v1.InferenceDeployment{},
			handler.EnqueueRequestsFromMapFunc(r.routesForService),
			builder.WithPredicates(serviceHealthForRoutePredicate()))

	if !r.DisableGatewayIntegration {
		var rgWatched bool
		bldr, rgWatched = watchFirstInstalledGVK(
			mgr, bldr, referenceGrantObjectGVKs, r.routesForReferenceGrant,
			referenceGrantPredicate(r.RefGrantIndex),
		)
		if rgWatched {
			// Synchronously seed ReferenceGrantIndex from the synced informer cache BEFORE
			// calling MarkInitialized so startup/failover reconciles never read an empty
			// index and erroneously delete live cross-namespace HTTPRoutes.
			if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
				if !mgr.GetCache().WaitForCacheSync(ctx) {
					return nil
				}
				for _, listGVK := range referenceGrantGVKs {
					grants := &unstructured.UnstructuredList{}
					grants.SetGroupVersionKind(listGVK)
					err := mgr.GetCache().List(ctx, grants)
					if meta.IsNoMatchError(err) {
						continue
					}
					if err == nil {
						for i := range grants.Items {
							r.RefGrantIndex.Upsert(&grants.Items[i])
						}
						r.RefGrantIndex.MarkInitialized()
					}
					break
				}
				return nil
			})); err != nil {
				return err
			}
		}
		if _, err := mgr.GetRESTMapper().RESTMapping(compiler.HTTPRouteGVK.GroupKind(), compiler.HTTPRouteGVK.Version); err == nil {
			hr := &unstructured.Unstructured{}
			hr.SetGroupVersionKind(compiler.HTTPRouteGVK)
			bldr = bldr.Owns(hr, builder.WithPredicates(
				httpRouteChangedPredicate(r.Fingerprints),
			))
		}
		if _, err := mgr.GetRESTMapper().RESTMapping(compiler.InferenceModelRewriteGVK.GroupKind(), compiler.InferenceModelRewriteGVK.Version); err == nil {
			rw := &unstructured.Unstructured{}
			rw.SetGroupVersionKind(compiler.InferenceModelRewriteGVK)
			bldr = bldr.Owns(rw, builder.WithPredicates(
				markDriftOnChildEvent(specOrMetaChangedPredicate(), r.Fingerprints),
			))
		}
	}
	return bldr.
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("inferenceroute").
		Complete(r)
}
