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
	networkingv1 "k8s.io/api/networking/v1"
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
	exposeGatewayMissing bool
	exposeRouteApplied   bool
	exposeRouteName      string
}

func (r *InferenceDeploymentReconciler) applyCompiledPlan(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	plan *compiler.CompiledPlan,
	forceReapply bool,
	effectiveStopped bool,
) (applyPlanResult, error) {
	if err := r.applyPlanGang(ctx, svc, plan); err != nil {
		return applyPlanResult{}, err
	}
	if err := r.applyPlanWorkloadsAndServices(ctx, svc, plan, forceReapply, effectiveStopped); err != nil {
		return applyPlanResult{}, err
	}

	res := applyPlanResult{
		exposeGatewayMissing: plan.ExposeGatewayMissing,
	}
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

	if err := r.applyPlanExposure(ctx, svc, plan, &res); err != nil {
		return res, err
	}
	if err := r.applyPlanAutoscaling(ctx, svc, plan); err != nil {
		return res, err
	}
	if err := r.applyPlanAvailabilityAndNetwork(ctx, svc, plan, forceReapply); err != nil {
		return res, err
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
) error {
	if r.DisableGangIntegration || !compiler.IsGangSchedulingEnabled(svc) {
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
	stopped := effectiveStopped || svc.Spec.DesiredState == v1.DesiredStateStopped

	for _, lws := range plan.LeaderWorkerSets {
		if lws.Spec.Replicas == nil {
			if err := r.ensureAutoscaledLWSReplicas(ctx, svc, lws, roleByWorkload[lws.Name], stopped); err != nil {
				return err
			}
		}
		if _, err := applyOwnedLWS(ctx, r.Client, r.Scheme, svc, lws, forceReapply); err != nil {
			return err
		}
	}
	for _, dep := range plan.Deployments {
		if dep.Spec.Replicas == nil {
			if err := r.ensureAutoscaledDeploymentReplicas(ctx, svc, dep, roleByWorkload[dep.Name], stopped); err != nil {
				return err
			}
		}
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, dep, forceReapply); err != nil {
			return err
		}
	}
	for _, s := range plan.Services {
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, s, forceReapply); err != nil {
			return err
		}
	}
	for _, obj := range plan.EPPObjects {
		if clientObj, ok := obj.(client.Object); ok {
			if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, clientObj, forceReapply); err != nil {
				return err
			}
		}
	}
	return nil
}

// ensureAutoscaledDeploymentReplicas initializes replicas on first creation or resumes
// from Stopped (0 -> minReplicas) without letting the main SSA fieldOwner take ownership
// of spec.replicas away from KEDA.
func (r *InferenceDeploymentReconciler) ensureAutoscaledDeploymentReplicas(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	dep *appsv1.Deployment,
	rp compiler.RolePlan,
	stopped bool,
) error {
	var existing appsv1.Deployment
	err := r.Get(ctx, types.NamespacedName{Namespace: dep.Namespace, Name: dep.Name}, &existing)
	if apierrors.IsNotFound(err) {
		initDep := dep.DeepCopy()
		replicas := rp.DesiredReplicas
		initDep.Spec.Replicas = &replicas
		if err := controllerutil.SetControllerReference(svc, initDep, r.Scheme); err != nil {
			return err
		}
		if err := r.Create(ctx, initDep); err != nil && !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create autoscaled Deployment %s: %w", dep.Name, err)
		}
		return nil
	}
	if err != nil {
		return err
	}
	if stopped {
		if existing.Spec.Replicas == nil || *existing.Spec.Replicas != 0 {
			if err := r.Patch(ctx, &existing, client.RawPatch(types.MergePatchType, []byte(`{"spec":{"replicas":0}}`))); err != nil {
				return fmt.Errorf("stop autoscaled Deployment %s replicas: %w", dep.Name, err)
			}
		}
		return nil
	}
	// If resuming from Stopped (replicas == 0) while minReplicas > 0, nudge replicas back
	// via MergePatch so fieldOwner never acquires SSA ownership of spec.replicas.
	if rp.MinReplicas > 0 && existing.Spec.Replicas != nil && *existing.Spec.Replicas == 0 {
		patch := fmt.Appendf(nil, `{"spec":{"replicas":%d}}`, rp.DesiredReplicas)
		if err := r.Patch(ctx, &existing, client.RawPatch(types.MergePatchType, patch)); err != nil {
			return fmt.Errorf("resume autoscaled Deployment %s replicas: %w", dep.Name, err)
		}
	}
	return nil
}

func (r *InferenceDeploymentReconciler) ensureAutoscaledLWSReplicas(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	lws *compiler.LeaderWorkerSet,
	rp compiler.RolePlan,
	stopped bool,
) error {
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(compiler.LeaderWorkerSetGVK)
	err := r.Get(ctx, types.NamespacedName{Namespace: lws.Namespace, Name: lws.Name}, existing)
	if apierrors.IsNotFound(err) {
		initLWS := *lws
		replicas := rp.DesiredReplicas
		initLWS.Spec.Replicas = &replicas
		if err := controllerutil.SetControllerReference(svc, &initLWS, r.Scheme); err != nil {
			return err
		}
		u, uErr := initLWS.ToUnstructured()
		if uErr != nil {
			return uErr
		}
		if err := r.Create(ctx, u); err != nil && !apierrors.IsAlreadyExists(err) && !isCRDNotInstalled(err) {
			return fmt.Errorf("create autoscaled LeaderWorkerSet %s: %w", lws.Name, err)
		}
		return nil
	}
	if err != nil {
		if isCRDNotInstalled(err) {
			return nil
		}
		return err
	}
	curRep, found, _ := unstructured.NestedInt64(existing.Object, "spec", "replicas")
	if stopped {
		if !found || curRep != 0 {
			if err := r.Patch(ctx, existing, client.RawPatch(types.MergePatchType, []byte(`{"spec":{"replicas":0}}`))); err != nil && !isCRDNotInstalled(err) {
				return fmt.Errorf("stop autoscaled LeaderWorkerSet %s replicas: %w", lws.Name, err)
			}
		}
		return nil
	}
	if rp.MinReplicas > 0 && found && curRep == 0 {
		patch := fmt.Appendf(nil, `{"spec":{"replicas":%d}}`, rp.DesiredReplicas)
		if err := r.Patch(ctx, existing, client.RawPatch(types.MergePatchType, patch)); err != nil && !isCRDNotInstalled(err) {
			return fmt.Errorf("resume autoscaled LeaderWorkerSet %s replicas: %w", lws.Name, err)
		}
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
	forceReapply bool,
) error {
	for _, pdb := range plan.PDBs {
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, pdb, forceReapply); err != nil {
			return err
		}
	}
	for _, np := range plan.NetworkPolicies {
		if err := applyOwnedTyped(ctx, r.Client, r.Scheme, svc, np, forceReapply); err != nil {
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
	for _, name := range plan.PruneNetworkPolicies {
		if err := r.deleteOwnedTyped(ctx, svc, &networkingv1.NetworkPolicy{}, name); err != nil {
			return err
		}
	}
	if plan.PruneEPP {
		if err := r.pruneDedicatedEPP(ctx, svc); err != nil {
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

func (r *InferenceDeploymentReconciler) pruneDedicatedEPP(ctx context.Context, svc *v1.InferenceDeployment) error {
	eppName := compiler.EPPName(svc.Name)
	for _, obj := range []client.Object{
		&appsv1.Deployment{},
		&corev1.Service{},
		&rbacv1.RoleBinding{},
		&rbacv1.Role{},
		&corev1.ServiceAccount{},
	} {
		// Ignore Forbidden when pruning RBAC/SA in EPPMode=Disabled clusters where
		// roles/rolebindings/serviceaccounts permissions were intentionally omitted.
		err := r.deleteOwnedTyped(ctx, svc, obj, eppName)
		if err != nil && !apierrors.IsForbidden(err) {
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

func (r *InferenceDeploymentReconciler) deleteOwnedUnstructured(
	ctx context.Context,
	svc *v1.InferenceDeployment,
	gvk schema.GroupVersionKind,
	name string,
) error {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(gvk)
	err := r.Get(ctx, types.NamespacedName{Namespace: svc.Namespace, Name: name}, u)
	if isCRDNotInstalled(err) || apierrors.IsNotFound(err) {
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
