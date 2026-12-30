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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

type applyPlanResult struct {
	poolApplied          bool
	poolErr              error
	eppForbiddenErr      error
	exposeGatewayMissing bool
	exposeRouteApplied   bool
	exposeRouteName      string
	endpoints            []v1.ServiceEndpoint
}

func recompileWithoutEPP(svc *v1.InferenceDeployment, compileIn compiler.CompileInput) (*compiler.CompiledPlan, error) {
	fbIn := compileIn
	fbIn.ForceDisableEPP = true
	fbIn.IncludeWorkloads = false
	return compiler.Compile(svc, fbIn)
}

func (r *InferenceDeploymentReconciler) applyCompiledPlan(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
	compileIn compiler.CompileInput,
	forceReapply bool,
	effectiveStopped bool,
) (applyPlanResult, error) {
	if err := r.applyPlanGang(ctx, svc, plan, effectiveStopped); err != nil {
		return applyPlanResult{}, err
	}
	if err := r.applyPlanWorkloadsAndServices(ctx, svc, plan, forceReapply, effectiveStopped); err != nil {
		return applyPlanResult{}, err
	}

	poolCRDAbsent := plan.InferencePool != nil && r.RESTMapper != nil && !r.hasGVKInstalled(compiler.InferencePoolGVK)
	var eppForbiddenErr error
	if poolCRDAbsent {
		fbPlan, fbErr := recompileWithoutEPP(svc, compileIn)
		if fbErr != nil {
			return applyPlanResult{}, fbErr
		}
		plan = fbPlan
	} else {
		var err error
		eppForbiddenErr, err = r.applyPlanEPPObjects(ctx, svc, plan, forceReapply)
		if err != nil {
			return applyPlanResult{}, err
		}
		if eppForbiddenErr != nil {
			fbPlan, fbErr := recompileWithoutEPP(svc, compileIn)
			if fbErr != nil {
				return applyPlanResult{}, fbErr
			}
			plan = fbPlan
		}
	}

	res := applyPlanResult{
		eppForbiddenErr:      eppForbiddenErr,
		exposeGatewayMissing: plan.ExposeGatewayMissing,
		endpoints:            plan.Endpoints,
	}
	if plan.InferencePool != nil {
		res.poolApplied, res.poolErr = inferencePoolApplyResult(
			applyOwned(ctx, r.Client, r.Scheme, svc, plan.InferencePool))
		if !res.poolApplied && res.poolErr == nil {
			fbPlan, fbErr := recompileWithoutEPP(svc, compileIn)
			if fbErr != nil {
				return res, fbErr
			}
			plan = fbPlan
			res.exposeGatewayMissing = plan.ExposeGatewayMissing
			res.endpoints = plan.Endpoints
		}
	} else {
		res.poolApplied = !r.DisableGatewayIntegration && eppForbiddenErr == nil && !poolCRDAbsent
	}
	if plan.InferenceObjective != nil {
		if _, objErr := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, plan.InferenceObjective); objErr != nil {
			return res, objErr
		}
	}

	if err := r.applyPlanExposure(ctx, svc, plan, &res); err != nil {
		return res, err
	}
	if err := r.applyPlanAutoscaling(ctx, svc, plan); err != nil {
		return res, err
	}
	for _, pdb := range plan.PDBs {
		if err := applyOwnedTyped(ctx, r.Client, r.Client, r.Scheme, svc, pdb, forceReapply); err != nil {
			return res, err
		}
	}
	if err := r.prunePlanOrphans(ctx, svc, plan); err != nil {
		return res, err
	}
	return res, nil
}

func (r *InferenceDeploymentReconciler) applyPlanGang(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
	effectiveStopped bool,
) error {
	if r.DisableGangIntegration || effectiveStopped || svc.Spec.Suspend || !compiler.IsGangSchedulingEnabled(svc) {
		meta.RemoveStatusCondition(&svc.Status.Conditions, condGangSchedulingReady)
		return nil
	}
	if plan.PodGroup == nil {
		provider := compiler.EffectiveGangProvider(svc, r.detectGangProvider())
		msg := fmt.Sprintf("Gang PodGroup CRD for provider %q is not installed; falling back to default scheduler", provider)
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condGangSchedulingReady, Status: metav1.ConditionFalse,
			Reason: "GangCRDAbsent", Message: msg, ObservedGeneration: svc.Generation,
		})
		recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "GangCRDAbsent", "GangScheduling", msg)
		return nil
	}
	applied, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, plan.PodGroup)
	if err != nil {
		return err
	}
	provider := compiler.EffectiveGangProvider(svc, r.detectGangProvider())
	if !applied {
		msg := fmt.Sprintf("Gang PodGroup CRD for provider %q is not installed; falling back to default scheduler", provider)
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condGangSchedulingReady, Status: metav1.ConditionFalse,
			Reason: "GangCRDAbsent", Message: msg, ObservedGeneration: svc.Generation,
		})
		recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "GangCRDAbsent", "GangScheduling", msg)
		return nil
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: condGangSchedulingReady, Status: metav1.ConditionTrue,
		Reason: "PodGroupSynced",
		Message: fmt.Sprintf("PodGroup %s synced with provider %s (minMember=%d)",
			plan.PodGroup.GetName(), provider, compiler.EffectiveGangMinMemberFromPlans(svc, plan.RolePlans)),
		ObservedGeneration: svc.Generation,
	})
	return nil
}

func (r *InferenceDeploymentReconciler) applyPlanWorkloadsAndServices(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
	forceReapply bool,
	effectiveStopped bool,
) error {
	roleByWorkload := make(map[string]compiler.RolePlan, len(plan.RolePlans))
	for _, rp := range plan.RolePlans {
		roleByWorkload[rp.WorkloadName] = rp
	}
	stopped := effectiveStopped || svc.Spec.Suspend
	requiresLWS := false
	for _, rp := range plan.RolePlans {
		if rp.WorkloadKind == compiler.WorkloadKindLeaderWorkerSet {
			requiresLWS = true
			break
		}
	}

	lwsAbsent := false
	for _, lws := range plan.LeaderWorkerSets {
		var prevLWSReplicas *int64
		if lws.Spec.Replicas == nil {
			var err error
			prevLWSReplicas, err = r.prepareAutoscaledLWSReplicas(ctx, svc, lws, roleByWorkload[lws.Name])
			if err != nil {
				return err
			}
		}
		applied, err := applyOwnedLWS(ctx, r.Client, r.Scheme, svc, lws, forceReapply)
		if err != nil {
			return err
		}
		if !applied {
			lwsAbsent = true
			continue
		}
		if lws.Spec.Replicas == nil {
			if err := r.reconcileAutoscaledLWSReplicasPostSSA(ctx, lws, roleByWorkload[lws.Name], prevLWSReplicas, stopped); err != nil {
				return err
			}
		}
	}
	r.syncLeaderWorkerSetCondition(svc, requiresLWS, stopped, len(plan.LeaderWorkerSets) > 0, lwsAbsent)
	for _, dep := range plan.Deployments {
		var prevDepReplicas *int64
		if dep.Spec.Replicas == nil {
			var err error
			prevDepReplicas, err = r.prepareAutoscaledDeploymentReplicas(ctx, svc, dep, roleByWorkload[dep.Name])
			if err != nil {
				return err
			}
		}
		if err := applyOwnedTyped(ctx, r.Client, r.Client, r.Scheme, svc, dep, forceReapply); err != nil {
			return err
		}
		if dep.Spec.Replicas == nil {
			if err := r.reconcileAutoscaledDeploymentReplicasPostSSA(ctx, dep, roleByWorkload[dep.Name], prevDepReplicas, stopped); err != nil {
				return err
			}
		}
	}
	for _, s := range plan.Services {
		if err := applyOwnedTyped(ctx, r.Client, r.Client, r.Scheme, svc, s, forceReapply); err != nil {
			return err
		}
	}
	return nil
}

func (r *InferenceDeploymentReconciler) applyPlanEPPObjects(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
	forceReapply bool,
) (error, error) {
	for _, obj := range plan.EPPObjects {
		clientObj, ok := obj.(client.Object)
		if !ok {
			continue
		}
		// Use direct APIReader for non-watched RBAC/ServiceAccount objects so we never
		// lazily start cluster-wide List/Watch informers that hang or leak reflectors
		// when RBAC forbids dedicated EPP Role/RoleBinding management.
		var reader client.Reader = r.Client
		switch clientObj.(type) {
		case *corev1.ServiceAccount, *rbacv1.Role, *rbacv1.RoleBinding:
			reader = r.reader()
		}
		if err := applyOwnedTyped(ctx, r.Client, reader, r.Scheme, svc, clientObj, forceReapply); err != nil {
			if apierrors.IsForbidden(err) {
				return err, nil
			}
			return nil, err
		}
	}
	return nil, nil
}

func (r *InferenceDeploymentReconciler) syncLeaderWorkerSetCondition(
	svc *v1.InferenceDeployment,
	requiresLWS, stopped, hasRenderedLWS, lwsAbsent bool,
) {
	if !requiresLWS || stopped {
		meta.RemoveStatusCondition(&svc.Status.Conditions, condLeaderWorkerSetReady)
		return
	}
	if lwsAbsent || r.DisableLWSIntegration {
		msg := "LeaderWorkerSet CRD (leaderworkerset.x-k8s.io/v1) is not installed or disabled; cannot create MultiNode workloads"
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type:               condLeaderWorkerSetReady,
			Status:             metav1.ConditionFalse,
			Reason:             v1.ReasonLeaderWorkerSetCRDAbsent,
			Message:            msg,
			ObservedGeneration: svc.Generation,
		})
		recordEvent(r.Recorder, svc, corev1.EventTypeWarning, v1.ReasonLeaderWorkerSetCRDAbsent, "LeaderWorkerSet", msg)
		return
	}
	if hasRenderedLWS {
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type:               condLeaderWorkerSetReady,
			Status:             metav1.ConditionTrue,
			Reason:             "LeaderWorkerSetSynced",
			Message:            "LeaderWorkerSet workloads synchronized",
			ObservedGeneration: svc.Generation,
		})
	}
}

func autoscaledReplicaPatchTarget(
	curVal int64,
	hasCur bool,
	prevReplicas *int64,
	rp compiler.RolePlan,
	stopped bool,
) (int64, bool) {
	if stopped {
		if !hasCur || curVal != 0 {
			return 0, true
		}
		return 0, false
	}
	switch {
	case prevReplicas != nil && *prevReplicas > 1 && curVal == 1:
		return *prevReplicas, true
	case prevReplicas != nil && *prevReplicas == 0 && rp.MinReplicas == 0 && curVal == 1:
		return 0, true
	case rp.MinReplicas > 0 && curVal < int64(rp.MinReplicas):
		return int64(max(rp.DesiredReplicas, rp.MinReplicas)), true
	default:
		return 0, false
	}
}

func (r *InferenceDeploymentReconciler) patchAutoscaledReplicas(
	ctx context.Context,
	obj client.Object,
	kind, name string,
	target int64,
) error {
	patch := fmt.Appendf(nil, `{"spec":{"replicas":%d}}`, target)
	if err := r.Patch(ctx, obj, client.RawPatch(types.MergePatchType, patch)); err != nil && !isCRDNotInstalled(err) {
		return fmt.Errorf("reconcile autoscaled %s %s replicas: %w", kind, name, err)
	}
	return nil
}

func (r *InferenceDeploymentReconciler) prepareAutoscaledDeploymentReplicas(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	dep *appsv1.Deployment,
	rp compiler.RolePlan,
) (*int64, error) {
	var existing appsv1.Deployment
	err := r.Get(ctx, types.NamespacedName{Namespace: dep.Namespace, Name: dep.Name}, &existing)
	if apierrors.IsNotFound(err) {
		initDep := dep.DeepCopy()
		replicas := rp.DesiredReplicas
		initDep.Spec.Replicas = &replicas
		if err := controllerutil.SetControllerReference(svc, initDep, r.Scheme); err != nil {
			return nil, err
		}
		if err := r.Create(ctx, initDep); err != nil {
			if apierrors.IsAlreadyExists(err) {
				var live appsv1.Deployment
				if getErr := r.reader().Get(ctx, types.NamespacedName{Namespace: dep.Namespace, Name: dep.Name}, &live); getErr != nil {
					return nil, getErr
				}
				if live.Spec.Replicas != nil {
					v := int64(*live.Spec.Replicas)
					return &v, nil
				}
				return nil, nil
			}
			return nil, fmt.Errorf("create autoscaled Deployment %s: %w", dep.Name, err)
		}
		v := int64(replicas)
		return &v, nil
	}
	if err != nil {
		return nil, err
	}
	if existing.Spec.Replicas != nil {
		v := int64(*existing.Spec.Replicas)
		return &v, nil
	}
	return nil, nil
}

func (r *InferenceDeploymentReconciler) reconcileAutoscaledDeploymentReplicasPostSSA(
	ctx context.Context,
	dep *appsv1.Deployment,
	rp compiler.RolePlan,
	prevReplicas *int64,
	stopped bool,
) error {
	var cur appsv1.Deployment
	if err := r.reader().Get(ctx, types.NamespacedName{Namespace: dep.Namespace, Name: dep.Name}, &cur); err != nil {
		return client.IgnoreNotFound(err)
	}
	curVal, hasCur := int64(1), cur.Spec.Replicas != nil
	if hasCur {
		curVal = int64(*cur.Spec.Replicas)
	}
	if target, ok := autoscaledReplicaPatchTarget(curVal, hasCur, prevReplicas, rp, stopped); ok {
		return r.patchAutoscaledReplicas(ctx, &cur, "Deployment", dep.Name, target)
	}
	return nil
}

func (r *InferenceDeploymentReconciler) prepareAutoscaledLWSReplicas(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	lws *compiler.LeaderWorkerSet,
	rp compiler.RolePlan,
) (*int64, error) {
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
	err := r.Get(ctx, types.NamespacedName{Namespace: lws.Namespace, Name: lws.Name}, existing)
	if apierrors.IsNotFound(err) {
		initLWS := *lws
		replicas := rp.DesiredReplicas
		initLWS.Spec.Replicas = &replicas
		if err := controllerutil.SetControllerReference(svc, &initLWS, r.Scheme); err != nil {
			return nil, err
		}
		u, uErr := initLWS.ToUnstructured()
		if uErr != nil {
			return nil, uErr
		}
		if err := r.Create(ctx, u); err != nil {
			if isCRDNotInstalled(err) {
				return nil, nil
			}
			if apierrors.IsAlreadyExists(err) {
				live := &unstructured.Unstructured{}
				live.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
				if getErr := r.reader().Get(ctx, types.NamespacedName{Namespace: lws.Namespace, Name: lws.Name}, live); getErr != nil {
					if isCRDNotInstalled(getErr) {
						return nil, nil
					}
					return nil, getErr
				}
				if curRep, found, _ := unstructured.NestedInt64(live.Object, "spec", "replicas"); found {
					return &curRep, nil
				}
				return nil, nil
			}
			return nil, fmt.Errorf("create autoscaled LeaderWorkerSet %s: %w", lws.Name, err)
		}
		v := int64(replicas)
		return &v, nil
	}
	if err != nil {
		if isCRDNotInstalled(err) {
			return nil, nil
		}
		return nil, err
	}
	if curRep, found, _ := unstructured.NestedInt64(existing.Object, "spec", "replicas"); found {
		return &curRep, nil
	}
	return nil, nil
}

func (r *InferenceDeploymentReconciler) reconcileAutoscaledLWSReplicasPostSSA(
	ctx context.Context,
	lws *compiler.LeaderWorkerSet,
	rp compiler.RolePlan,
	prevReplicas *int64,
	stopped bool,
) error {
	cur := &unstructured.Unstructured{}
	cur.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
	err := r.reader().Get(ctx, types.NamespacedName{Namespace: lws.Namespace, Name: lws.Name}, cur)
	if apierrors.IsNotFound(err) || isCRDNotInstalled(err) {
		return nil
	}
	if err != nil {
		return err
	}
	curRep, found, _ := unstructured.NestedInt64(cur.Object, "spec", "replicas")
	if !found {
		curRep = 1
	}
	if target, ok := autoscaledReplicaPatchTarget(curRep, found, prevReplicas, rp, stopped); ok {
		return r.patchAutoscaledReplicas(ctx, cur, compiler.WorkloadKindLeaderWorkerSet, lws.Name, target)
	}
	return nil
}

func (r *InferenceDeploymentReconciler) applyPlanExposure(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
	res *applyPlanResult,
) error {
	if plan.HTTPRoute == nil {
		return nil
	}
	applied, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, plan.HTTPRoute)
	if err != nil {
		return err
	}
	res.exposeRouteApplied = applied
	res.exposeRouteName = plan.HTTPRoute.GetName()

	if plan.InferenceModelRewrite != nil {
		if _, err := serverSideApplyOwned(ctx, r.Client, r.Scheme, svc, plan.InferenceModelRewrite); err != nil {
			return err
		}
	}
	return nil
}

func (r *InferenceDeploymentReconciler) applyPlanAutoscaling(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
) error {
	if svc.Spec.Suspend || r.DisableKEDAIntegration || len(plan.ScaledObjects) == 0 {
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
	if kedaAbsent {
		msg := "KEDA ScaledObject CRD (keda.sh/v1alpha1) is not installed; autoscaling disabled"
		meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
			Type: condAutoscalingReady, Status: metav1.ConditionFalse,
			Reason: "KEDACRDAbsent", Message: msg, ObservedGeneration: svc.Generation,
		})
		recordEvent(r.Recorder, svc, corev1.EventTypeWarning, "KEDACRDAbsent", "Autoscaling", msg)
		return nil
	}
	meta.SetStatusCondition(&svc.Status.Conditions, metav1.Condition{
		Type: condAutoscalingReady, Status: metav1.ConditionTrue,
		Reason: "ScaledObjectSynced", Message: "KEDA autoscaling synchronized",
		ObservedGeneration: svc.Generation,
	})
	return nil
}

func (r *InferenceDeploymentReconciler) prunePlanOrphans(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
) error {
	matchDep := []client.ListOption{
		client.InNamespace(svc.Namespace),
		client.MatchingLabels{v1.LabelDeployment: svc.Name},
	}

	var deps appsv1.DeploymentList
	if err := r.List(ctx, &deps, matchDep...); err != nil {
		return err
	}
	for i := range deps.Items {
		d := &deps.Items[i]
		if !metav1.IsControlledBy(d, svc) {
			continue
		}
		if _, keep := plan.KeepDeployments[d.Name]; !keep {
			if err := client.IgnoreNotFound(r.Delete(ctx, d)); err != nil {
				return err
			}
		}
	}

	var svcs corev1.ServiceList
	if err := r.List(ctx, &svcs, matchDep...); err != nil {
		return err
	}
	for i := range svcs.Items {
		s := &svcs.Items[i]
		if !metav1.IsControlledBy(s, svc) {
			continue
		}
		if _, keep := plan.KeepServices[s.Name]; !keep {
			if err := client.IgnoreNotFound(r.Delete(ctx, s)); err != nil {
				return err
			}
		}
	}

	var pdbs policyv1.PodDisruptionBudgetList
	if err := r.List(ctx, &pdbs, matchDep...); err != nil {
		return err
	}
	for i := range pdbs.Items {
		p := &pdbs.Items[i]
		if !metav1.IsControlledBy(p, svc) {
			continue
		}
		if _, keep := plan.KeepPDBs[p.Name]; !keep {
			if err := client.IgnoreNotFound(r.Delete(ctx, p)); err != nil {
				return err
			}
		}
	}

	if !r.DisableLWSIntegration {
		if err := r.pruneUnstructuredNotInKeepSet(ctx, svc, compiler.LeaderWorkerSetGVK, plan.KeepLWS); err != nil {
			return err
		}
	}
	if !r.DisableKEDAIntegration {
		if err := r.pruneUnstructuredNotInKeepSet(ctx, svc, compiler.ScaledObjectGVK, plan.KeepScaledObjects); err != nil {
			return err
		}
	}

	if plan.PruneEPP {
		if err := r.pruneDedicatedEPP(ctx, svc); err != nil {
			return err
		}
	} else if plan.PruneEPPRBAC {
		if err := r.pruneDedicatedEPPRBAC(ctx, svc); err != nil {
			return err
		}
	}
	for _, target := range plan.PruneUnstructured {
		u := &unstructured.Unstructured{}
		u.SetGroupVersionKind(target.GVK)
		if err := r.deleteOwned(ctx, r.Client, svc, u, target.Name); err != nil {
			return err
		}
	}
	return nil
}

func (r *InferenceDeploymentReconciler) pruneUnstructuredNotInKeepSet(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	gvk schema.GroupVersionKind,
	keep map[string]struct{},
) error {
	list := &unstructured.UnstructuredList{}
	list.SetGroupVersionKind(schema.GroupVersionKind{
		Group:   gvk.Group,
		Version: gvk.Version,
		Kind:    gvk.Kind + "List",
	})
	err := r.List(ctx, list,
		client.InNamespace(svc.Namespace),
		client.MatchingLabels{v1.LabelDeployment: svc.Name},
	)
	if isCRDNotInstalled(err) || apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return err
	}
	for i := range list.Items {
		item := &list.Items[i]
		if !metav1.IsControlledBy(item, svc) {
			continue
		}
		if _, ok := keep[item.GetName()]; !ok {
			if err := client.IgnoreNotFound(r.Delete(ctx, item)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *InferenceDeploymentReconciler) pruneDedicatedEPP(ctx context.Context, svc *v1.InferenceDeployment) error {
	eppName := compiler.EPPName(svc.Name)
	for _, obj := range []client.Object{&appsv1.Deployment{}, &corev1.Service{}} {
		if err := r.deleteOwned(ctx, r.Client, svc, obj, eppName); err != nil {
			return err
		}
	}
	return r.pruneDedicatedEPPRBAC(ctx, svc)
}

func (r *InferenceDeploymentReconciler) pruneDedicatedEPPRBAC(ctx context.Context, svc *v1.InferenceDeployment) error {
	eppName := compiler.EPPName(svc.Name)
	for _, obj := range []client.Object{&rbacv1.RoleBinding{}, &rbacv1.Role{}, &corev1.ServiceAccount{}} {
		err := r.deleteOwned(ctx, r.reader(), svc, obj, eppName)
		if err != nil && !apierrors.IsForbidden(err) {
			return err
		}
	}
	return nil
}

func (r *InferenceDeploymentReconciler) deleteOwned(
	ctx context.Context,
	reader client.Reader,
	svc *v1.InferenceDeployment,
	obj client.Object,
	name string,
) error {
	err := reader.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: name}, obj)
	if apierrors.IsNotFound(err) || isCRDNotInstalled(err) {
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
