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
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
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
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/metrics"
	"github.com/scclabs/inference/pkg/compiler"
)

const (
	inferenceRouteDeploymentIndex = "spec.referencedServices"
	inferenceRouteTargetNSIndex   = "spec.targetNamespaces"
	condFailoverActive            = "FailoverActive"
	condExposureConflict          = "ExposureConflict"
	condReasonDuplicateExposure   = "DuplicateSingleServiceExposure"
)

// InferenceRouteReconciler compiles InferenceRoute resources into Gateway API HTTPRoutes
// with automatic failover to FallbackDeploymentRef on primary Spot preemption or outage
// and dynamic target ServingPort resolution.
type InferenceRouteReconciler struct {
	client.Client
	APIReader                 client.Reader
	Scheme                    *runtime.Scheme
	Recorder                  events.EventRecorder
	MaxConcurrentReconciles   int
	ShardID                   int
	TotalShards               int
	DisableGatewayIntegration bool
	DefaultEPPMode            v1.EPPMode
	DefaultGatewayName        string
	DefaultGatewayNamespace   string
	DefaultGatewaySectionName string
	DefaultModelHeader        string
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
		return ctrl.Result{}, nil
	}

	origStatus := route.Status.DeepCopy()
	route.Status.ObservedGeneration = route.Generation
	route.Status.HTTPRouteName = compiler.HTTPRouteName(route.Name)

	if err := compiler.ValidateInferenceRoute(&route); err != nil {
		if delErr := r.deleteOwnedHTTPRoute(ctx, &route); delErr != nil {
			return ctrl.Result{}, delErr
		}
		route.Status.Phase = v1.InferenceRouteDegraded
		route.Status.Message = err.Error()
		route.Status.ActiveFailover = false
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: "InvalidSpec",
			Message: err.Error(), ObservedGeneration: route.Generation,
		})
		recordEvent(r.Recorder, &route, corev1.EventTypeWarning, "InvalidSpec", "ValidateSpec", err.Error())
		metrics.ReconcileErrors.WithLabelValues("inferenceroute", "InvalidSpec").Inc()
		if !equality.Semantic.DeepEqual(origStatus, &route.Status) {
			return ctrl.Result{}, r.Status().Update(ctx, &route)
		}
		return ctrl.Result{}, nil
	}

	if err := r.validateCrossNamespaceBackends(ctx, &route); err != nil {
		if delErr := r.deleteOwnedHTTPRoute(ctx, &route); delErr != nil {
			return ctrl.Result{}, delErr
		}
		route.Status.Phase = v1.InferenceRouteDegraded
		route.Status.Message = err.Error()
		route.Status.ActiveFailover = false
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condReady, Status: metav1.ConditionFalse, Reason: crossNamespaceDeniedReason,
			Message: err.Error(), ObservedGeneration: route.Generation,
		})
		recordEvent(r.Recorder, &route, corev1.EventTypeWarning, crossNamespaceDeniedReason, "Authorize", err.Error())
		metrics.ReconcileErrors.WithLabelValues("inferenceroute", crossNamespaceDeniedReason).Inc()
		if !equality.Semantic.DeepEqual(origStatus, &route.Status) {
			return ctrl.Result{}, r.Status().Update(ctx, &route)
		}
		return ctrl.Result{}, nil
	}

	eval, err := r.evaluateBackendsAndFailover(ctx, &route)
	if err != nil {
		return ctrl.Result{}, err
	}
	route.Status.ActiveFailover = eval.failoverActive
	if eval.failoverActive {
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condFailoverActive, Status: metav1.ConditionTrue,
			Reason: "FallbackActivated", Message: eval.failoverReason,
			ObservedGeneration: route.Generation,
		})
		if !origStatus.ActiveFailover {
			recordEvent(r.Recorder, &route, corev1.EventTypeWarning, "FailoverActivated", "AutoFailover", eval.failoverReason)
		}
	} else {
		meta.RemoveStatusCondition(&route.Status.Conditions, condFailoverActive)
		if origStatus.ActiveFailover {
			recordEvent(r.Recorder, &route, corev1.EventTypeNormal, "FailoverRecovered", "AutoFailover",
				"Primary backends recovered; restored configured HTTPRoute weights")
		}
	}

	if len(eval.duplicateExposures) > 0 {
		msg := fmt.Sprintf(
			"Overlapping single-service spec.expose detected on backend(s): %s; disable spec.expose on those services",
			strings.Join(eval.duplicateExposures, "; "),
		)
		prevCond := meta.FindStatusCondition(origStatus.Conditions, condExposureConflict)
		meta.SetStatusCondition(&route.Status.Conditions, metav1.Condition{
			Type: condExposureConflict, Status: metav1.ConditionTrue,
			Reason: condReasonDuplicateExposure, Message: msg,
			ObservedGeneration: route.Generation,
		})
		if prevCond == nil || prevCond.Message != msg {
			recordEvent(r.Recorder, &route, corev1.EventTypeWarning,
				condReasonDuplicateExposure, "DetectExposureConflict", msg)
		}
	} else {
		meta.RemoveStatusCondition(&route.Status.Conditions, condExposureConflict)
	}

	applied := false
	if !r.DisableGatewayIntegration {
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
			if !equality.Semantic.DeepEqual(origStatus, &route.Status) {
				return ctrl.Result{}, r.Status().Update(ctx, &route)
			}
			return ctrl.Result{}, nil
		}
		applied, err = serverSideApplyOwned(ctx, r.Client, r.Scheme, &route, httpRoute)
		if err != nil {
			return ctrl.Result{}, err
		}
		if err := r.reconcileModelRewrite(ctx, &route, eval); err != nil {
			return ctrl.Result{}, err
		}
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
	if !equality.Semantic.DeepEqual(origStatus, &route.Status) {
		return ctrl.Result{}, r.Status().Update(ctx, &route)
	}
	return ctrl.Result{}, nil
}

type routeBackendEvaluation struct {
	failoverActive      bool
	failoverReason      string
	backendPorts        map[string]int32
	backendKinds        map[string]v1.RouteBackendKind
	inactiveMirrors     map[string]bool
	fallbackPort        int32
	fallbackBackendKind v1.RouteBackendKind
	duplicateExposures  []string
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
		backendKinds:    make(map[string]v1.RouteBackendKind, len(route.Spec.Backends)+1),
		inactiveMirrors: make(map[string]bool, len(route.Spec.Mirrors)),
	}
	for _, m := range route.Spec.Mirrors {
		mNS := defaultNamespace(m.DeploymentRef.Namespace, route.Namespace)
		mKey := mNS + "/" + m.DeploymentRef.Name
		var mSvc v1.InferenceDeployment
		if getErr := r.Get(ctx, types.NamespacedName{Namespace: mNS, Name: m.DeploymentRef.Name}, &mSvc); getErr != nil {
			if apierrors.IsNotFound(getErr) {
				continue
			}
			return routeBackendEvaluation{}, getErr
		}
		out.backendPorts[mKey] = compiler.EffectiveServingPort(&mSvc)
		if mSvc.Spec.DesiredState == v1.DesiredStateStopped || mSvc.Status.Phase == v1.DeploymentPhaseStopped {
			out.inactiveMirrors[mKey] = true
		}
	}

	var observedPrimary int
	var healthyPrimary int
	var unhealthyReasons []string
	for _, b := range route.Spec.Backends {
		ns := defaultNamespace(b.DeploymentRef.Namespace, route.Namespace)
		key := ns + "/" + b.DeploymentRef.Name
		var svc v1.InferenceDeployment
		getErr := r.Get(ctx, types.NamespacedName{Namespace: ns, Name: b.DeploymentRef.Name}, &svc)
		if apierrors.IsNotFound(getErr) {
			out.backendKinds[key] = r.effectiveBackendKind(nil, b.BackendKind)
			continue
		}
		if getErr != nil {
			return routeBackendEvaluation{}, getErr
		}
		out.backendPorts[key] = compiler.EffectiveServingPort(&svc)
		out.backendKinds[key] = r.effectiveBackendKind(&svc, b.BackendKind)
		if conflict := r.detectDuplicateExposure(route, &svc); conflict != "" {
			out.duplicateExposures = append(out.duplicateExposures, conflict)
		}
		if b.Weight == 0 {
			continue
		}
		observedPrimary++
		if isServiceHealthyForTraffic(&svc) {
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
	var fbSvc v1.InferenceDeployment
	if getErr := r.Get(ctx, types.NamespacedName{Namespace: fbNS, Name: route.Spec.FallbackDeploymentRef.Name}, &fbSvc); getErr != nil {
		if apierrors.IsNotFound(getErr) {
			out.fallbackBackendKind = r.effectiveBackendKind(nil, route.Spec.FallbackBackendKind)
			return out, nil
		}
		return routeBackendEvaluation{}, getErr
	}
	out.fallbackPort = compiler.EffectiveServingPort(&fbSvc)
	out.backendPorts[fbKey] = out.fallbackPort
	out.fallbackBackendKind = r.effectiveBackendKind(&fbSvc, route.Spec.FallbackBackendKind)

	if route.Spec.AutoFailover != nil && !*route.Spec.AutoFailover {
		return out, nil
	}
	if observedPrimary == 0 || healthyPrimary > 0 {
		return out, nil
	}
	if !isServiceHealthyForTraffic(&fbSvc) {
		return out, nil
	}
	out.failoverActive = true
	out.failoverReason = fmt.Sprintf("Shifted traffic to fallback %s/%s (primary backends unavailable: %v)",
		fbNS, fbSvc.Name, unhealthyReasons)
	return out, nil
}

func isServiceHealthyForTraffic(svc *v1.InferenceDeployment) bool {
	switch svc.Status.Phase {
	case v1.DeploymentPhasePreempting, v1.DeploymentPhaseDegraded, v1.DeploymentPhaseStopped, v1.DeploymentPhaseQueued:
		return false
	case v1.DeploymentPhaseReady:
		return true
	}
	return svc.Status.ReadyReplicas > 0
}

func (r *InferenceRouteReconciler) validateCrossNamespaceBackends(ctx context.Context, route *v1.InferenceRoute) error {
	checkRef := func(ref v1.ObjectRef, role string) error {
		refNS := defaultNamespace(ref.Namespace, route.Namespace)
		if refNS == route.Namespace {
			return nil
		}
		reader := r.reader()
		var targetSvc v1.InferenceDeployment
		var targetObj client.Object
		err := r.Get(ctx, types.NamespacedName{Namespace: refNS, Name: ref.Name}, &targetSvc)
		switch {
		case err == nil:
			targetObj = &targetSvc
		case !apierrors.IsNotFound(err):
			return err
		}
		allowed, authErr := authorizeCrossNamespace(ctx, reader, route.Namespace, v1.GroupVersion.Group,
			"InferenceRoute", targetObj, v1.GroupVersion.Group, "InferenceDeployment", refNS, ref.Name)
		if authErr != nil {
			return authErr
		}
		if !allowed {
			allowed, authErr = checkReferenceGrants(ctx, reader, route.Namespace, gatewayAPIGroup,
				"HTTPRoute", "", "Service", refNS, ref.Name)
			if authErr != nil {
				return authErr
			}
		}
		if !allowed {
			allowed, authErr = checkReferenceGrants(ctx, reader, route.Namespace, gatewayAPIGroup,
				"HTTPRoute", compiler.InferencePoolGroup, "InferencePool", refNS, compiler.InferencePoolName(ref.Name))
			if authErr != nil {
				return authErr
			}
		}
		if !allowed {
			return fmt.Errorf("cross-namespace %s %s/%s is not authorized by target policy", role, refNS, ref.Name)
		}
		return nil
	}

	for _, b := range route.Spec.Backends {
		if err := checkRef(b.DeploymentRef, "backend"); err != nil {
			return err
		}
	}
	for _, m := range route.Spec.Mirrors {
		if err := checkRef(m.DeploymentRef, "mirror"); err != nil {
			return err
		}
	}
	if fb := route.Spec.FallbackDeploymentRef; fb != nil && fb.Name != "" {
		if err := checkRef(*fb, "fallbackDeploymentRef"); err != nil {
			return err
		}
	}
	return nil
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
	for _, b := range route.Spec.Backends {
		ns := defaultNamespace(b.DeploymentRef.Namespace, route.Namespace)
		kind := b.BackendKind
		if kind == "" {
			kind = eval.backendKinds[ns+"/"+b.DeploymentRef.Name]
		}
		if kind == v1.RouteBackendInferencePool || kind == "" {
			poolName = compiler.InferencePoolName(b.DeploymentRef.Name)
			break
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
	if isCRDNotInstalled(err) {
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
	if isCRDNotInstalled(err) {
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

func (r *InferenceRouteReconciler) reader() client.Reader {
	return directReader(r.APIReader, r.Client)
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

func serviceHealthForRoutePredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(event.CreateEvent) bool { return true },
		DeleteFunc: func(event.DeleteEvent) bool { return true },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if e.ObjectNew.GetGeneration() != e.ObjectOld.GetGeneration() {
				return true
			}
			if !maps.Equal(e.ObjectNew.GetAnnotations(), e.ObjectOld.GetAnnotations()) {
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
	bldr := ctrl.NewControllerManagedBy(mgr).
		For(&v1.InferenceRoute{}, builder.WithPredicates(
			specOrMetaChangedPredicate(),
			shardPredicate(r.ShardID, r.TotalShards),
		)).
		Watches(&v1.InferenceDeployment{},
			handler.EnqueueRequestsFromMapFunc(r.routesForService),
			builder.WithPredicates(serviceHealthForRoutePredicate()))
	if !r.DisableGatewayIntegration {
		bldr = watchFirstInstalledGVK(mgr, bldr, referenceGrantObjectGVKs, r.routesForReferenceGrant)
	}
	return bldr.
		WithOptions(controllerOptions(r.MaxConcurrentReconciles)).
		Named("inferenceroute").
		Complete(r)
}
