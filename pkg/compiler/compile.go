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

package compiler

import (
	"encoding/hex"
	"fmt"
	"hash/fnv"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// CompileInput bundles all cluster-resolved context needed to deterministically
// compile an InferenceDeployment into its complete Kubernetes resource set without I/O.
type CompileInput struct {
	RenderOptions               RenderOptions
	DefaultEPPEnabled           bool
	DefaultGatewayName          string
	DefaultGatewayNamespace     string
	DefaultGatewaySectionName   string
	DefaultModelHeader          string
	DefaultPrometheusAddress    string
	PlanFingerprint             string
	EffectiveStopped            bool
	IncludeWorkloads            bool
	EnableGang                  bool
	EnableLWS                   bool
	EnableGateway               bool
	EnableKEDA                  bool
	ExistingAutoscaledWorkloads map[string]bool
	PrecomputedRolePlans        []RolePlan
	PrecomputedRevision         string
}

// UnstructuredTarget identifies a potentially orphaned unstructured child resource.
type UnstructuredTarget struct {
	GVK  schema.GroupVersionKind
	Name string
}

// CompiledPlan holds the complete deterministic output of Compile(svc, input),
// separating typed resources, optional CRD unstructured resources, endpoints,
// keep-sets for dynamic role pruning, and explicit prune candidates.
type CompiledPlan struct {
	RolePlans []RolePlan
	Endpoints []v1.ServiceEndpoint

	// Typed Kubernetes resources (each stamped with deterministic AnnotationSpecHash).
	Deployments      []*appsv1.Deployment
	LeaderWorkerSets []*LeaderWorkerSet
	Services         []*corev1.Service
	EPPObjects       []metav1.Object // ServiceAccount, Role, RoleBinding, Deployment, Service (when EPP enabled)
	PDBs             []*policyv1.PodDisruptionBudget

	// Optional CRD unstructured resources.
	PodGroup              *unstructured.Unstructured
	InferencePool         *unstructured.Unstructured
	InferenceObjective    *unstructured.Unstructured
	HTTPRoute             *unstructured.Unstructured
	InferenceModelRewrite *unstructured.Unstructured
	ExposeGatewayMissing  bool
	ScaledObjects         []*unstructured.Unstructured

	// Authoritative keep-sets for dynamic role-based orphan pruning in controllers.
	KeepDeployments   map[string]struct{}
	KeepLWS           map[string]struct{}
	KeepServices      map[string]struct{}
	KeepPDBs          map[string]struct{}
	KeepScaledObjects map[string]struct{}

	// Explicit prune targets for fixed-name singleton/optional objects.
	PruneEPP          bool
	PruneUnstructured []UnstructuredTarget
}

const (
	apiVersionV1Alpha1  = "v1alpha1"
	kindInferencePool   = "InferencePool"
	containerNameEngine = "engine"
)

var (
	// ScaledObjectGVK identifies KEDA ScaledObject v1alpha1 resources.
	ScaledObjectGVK = schema.GroupVersionKind{Group: "keda.sh", Version: apiVersionV1Alpha1, Kind: "ScaledObject"}
	// InferencePoolGVK identifies GAIE InferencePool v1 resources.
	InferencePoolGVK = schema.GroupVersionKind{
		Group:   InferencePoolGroup,
		Version: "v1",
		Kind:    kindInferencePool,
	}
	// InferenceObjectiveGVK identifies GAIE InferenceObjective v1alpha2 resources.
	InferenceObjectiveGVK = schema.GroupVersionKind{
		Group:   InferenceExtensionGroup,
		Version: "v1alpha2",
		Kind:    "InferenceObjective",
	}
)

// Compile deterministically renders all Kubernetes objects desired for svc
// without performing any I/O or mutating svc.
func Compile(svc *v1.InferenceDeployment, in CompileInput) (*CompiledPlan, error) {
	if svc == nil {
		return nil, fmt.Errorf("InferenceDeployment must not be nil")
	}
	rolePlans := in.PrecomputedRolePlans
	if len(rolePlans) == 0 {
		rolePlans = BuildRolePlansWithState(svc, in.EffectiveStopped)
	}
	rev := in.PrecomputedRevision
	if rev == "" {
		rev = RevisionHash(svc)
	}
	planHash := in.PlanFingerprint
	if planHash == "" {
		planHash = computeFallbackPlanHash(svc, rev, in)
	}
	stamp := func(obj metav1.Object, kind string) {
		stampDerivedSpecHash(obj, planHash, kind, obj.GetName())
	}

	plan := &CompiledPlan{
		RolePlans:         rolePlans,
		KeepDeployments:   map[string]struct{}{},
		KeepLWS:           map[string]struct{}{},
		KeepServices:      map[string]struct{}{},
		KeepPDBs:          map[string]struct{}{},
		KeepScaledObjects: map[string]struct{}{},
	}

	if in.EnableGang {
		if !in.EffectiveStopped && IsGangSchedulingEnabled(svc) && in.RenderOptions.GangProvider != "" {
			plan.PodGroup = renderPodGroupFromPlans(svc, rolePlans, in.RenderOptions.GangProvider, in.EffectiveStopped)
			if plan.PodGroup != nil {
				if plan.PodGroup.GroupVersionKind() == VolcanoPodGroupGVK {
					plan.PruneUnstructured = append(plan.PruneUnstructured,
						UnstructuredTarget{GVK: SchedulerPluginsPodGroupGVK, Name: PodGroupName(svc.Name)})
				} else {
					plan.PruneUnstructured = append(plan.PruneUnstructured,
						UnstructuredTarget{GVK: VolcanoPodGroupGVK, Name: PodGroupName(svc.Name)})
				}
			}
		} else {
			plan.PruneUnstructured = append(plan.PruneUnstructured,
				UnstructuredTarget{GVK: VolcanoPodGroupGVK, Name: PodGroupName(svc.Name)},
				UnstructuredTarget{GVK: SchedulerPluginsPodGroupGVK, Name: PodGroupName(svc.Name)},
			)
		}
	}

	compileWorkloads(svc, rolePlans, rev, planHash, in, plan)

	servingSvc := renderServingService(svc, rev, in.RenderOptions)
	stamp(servingSvc, "Service")
	plan.Services = append(plan.Services, servingSvc)
	plan.KeepServices[servingSvc.Name] = struct{}{}

	if workersSvc := renderWorkersHeadlessService(svc, rolePlans, rev, in.RenderOptions); workersSvc != nil {
		stamp(workersSvc, "Service")
		plan.Services = append(plan.Services, workersSvc)
		plan.KeepServices[workersSvc.Name] = struct{}{}
	}

	for _, s := range renderRoleInternalServices(svc, rolePlans, rev, in.RenderOptions) {
		stamp(s, "Service")
		plan.Services = append(plan.Services, s)
		plan.KeepServices[s.Name] = struct{}{}
	}

	portSvcs, portEndpoints := renderExposedPortServices(svc, rolePlans, rev, in.RenderOptions)
	for _, s := range portSvcs {
		stamp(s, "Service")
		plan.Services = append(plan.Services, s)
		plan.KeepServices[s.Name] = struct{}{}
	}

	eppEnabled := in.EnableGateway && EffectiveEPPEnabled(svc, in.DefaultEPPEnabled)
	if eppEnabled {
		for _, item := range []struct {
			kind string
			obj  metav1.Object
		}{
			{"ServiceAccount", renderEPPServiceAccount(svc, rev, in.RenderOptions)},
			{"Role", renderEPPRole(svc, rev, in.RenderOptions)},
			{"RoleBinding", renderEPPRoleBinding(svc, rev, in.RenderOptions)},
			{"Deployment", renderEPPDeployment(svc, rev, in.RenderOptions, in.EffectiveStopped)},
			{"Service", renderEPPService(svc, rev, in.RenderOptions)},
		} {
			stamp(item.obj, item.kind)
			plan.EPPObjects = append(plan.EPPObjects, item.obj)
		}
		plan.KeepDeployments[EPPName(svc.Name)] = struct{}{}
		plan.KeepServices[EPPName(svc.Name)] = struct{}{}
	} else {
		plan.PruneEPP = true
	}

	if !in.EffectiveStopped && !svc.Spec.Suspend {
		plan.Endpoints = buildDeploymentEndpoints(svc, rolePlans, eppEnabled, portEndpoints)
	}

	if in.EnableGateway {
		plan.InferencePool = renderInferencePool(svc, eppEnabled)
		if plan.InferencePool == nil {
			plan.PruneUnstructured = append(plan.PruneUnstructured,
				UnstructuredTarget{GVK: InferencePoolGVK, Name: InferencePoolName(svc.Name)},
			)
		}
		plan.InferenceObjective = renderInferenceObjective(svc, eppEnabled, in.EffectiveStopped)
		if plan.InferenceObjective == nil {
			plan.PruneUnstructured = append(plan.PruneUnstructured,
				UnstructuredTarget{GVK: InferenceObjectiveGVK, Name: inferenceObjectiveName(svc.Name)},
			)
		}
		compileServiceExposure(svc, eppEnabled, in, plan)
	}

	if in.EnableKEDA && !in.EffectiveStopped && !svc.Spec.Suspend {
		for _, so := range renderScaledObjectsFromPlans(svc, rolePlans, in.DefaultPrometheusAddress, in.EffectiveStopped) {
			plan.ScaledObjects = append(plan.ScaledObjects, so)
			plan.KeepScaledObjects[so.GetName()] = struct{}{}
		}
	}

	if !in.EffectiveStopped {
		plan.PDBs = renderPodDisruptionBudgetsFromPlans(svc, rolePlans)
	}
	for _, pdb := range plan.PDBs {
		stamp(pdb, "PodDisruptionBudget")
		plan.KeepPDBs[pdb.Name] = struct{}{}
	}

	return plan, nil
}

func compileServiceExposure(svc *v1.InferenceDeployment, eppEnabled bool, in CompileInput, plan *CompiledPlan) {
	if svc.Spec.Expose == nil || in.EffectiveStopped || svc.Spec.Suspend {
		plan.PruneUnstructured = append(plan.PruneUnstructured,
			UnstructuredTarget{GVK: HTTPRouteGVK, Name: serviceHTTPRouteName(svc.Name)},
			UnstructuredTarget{GVK: InferenceModelRewriteGVK, Name: serviceModelRewriteName(svc.Name)},
		)
		return
	}
	hr := renderServiceHTTPRoute(svc, serviceExposeOptions{
		EPPEnabled:                eppEnabled,
		DefaultGatewayName:        in.DefaultGatewayName,
		DefaultGatewayNamespace:   in.DefaultGatewayNamespace,
		DefaultGatewaySectionName: in.DefaultGatewaySectionName,
		DefaultModelHeader:        in.DefaultModelHeader,
	}, in.EffectiveStopped)
	if hr == nil {
		plan.ExposeGatewayMissing = true
		plan.PruneUnstructured = append(plan.PruneUnstructured,
			UnstructuredTarget{GVK: HTTPRouteGVK, Name: serviceHTTPRouteName(svc.Name)},
			UnstructuredTarget{GVK: InferenceModelRewriteGVK, Name: serviceModelRewriteName(svc.Name)},
		)
		return
	}
	plan.HTTPRoute = hr
	emitRewrite := svc.Spec.Expose.Match != nil && svc.Spec.Expose.Match.EmitInferenceModelRewrite && eppEnabled
	if emitRewrite {
		plan.InferenceModelRewrite = RenderInferenceModelRewrite(
			svc.Namespace,
			serviceModelRewriteName(svc.Name),
			InferencePoolName(svc.Name),
			EffectiveServiceExposeModelNames(svc),
			map[string]any{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelAppName:    svc.Name,
				v1.LabelDeployment: svc.Name,
			},
		)
	} else {
		plan.PruneUnstructured = append(plan.PruneUnstructured,
			UnstructuredTarget{GVK: InferenceModelRewriteGVK, Name: serviceModelRewriteName(svc.Name)},
		)
	}
}

func compileWorkloads(
	svc *v1.InferenceDeployment,
	rolePlans []RolePlan,
	rev, planHash string,
	in CompileInput,
	plan *CompiledPlan,
) {
	for _, rp := range rolePlans {
		switch rp.WorkloadKind {
		case WorkloadKindDeployment:
			plan.KeepDeployments[rp.WorkloadName] = struct{}{}
		case WorkloadKindLeaderWorkerSet:
			plan.KeepLWS[rp.WorkloadName] = struct{}{}
		}
	}

	if in.IncludeWorkloads {
		deps, lwsList := renderWorkloadsFromPlans(
			svc, rolePlans, rev, in.RenderOptions,
			in.EnableLWS, in.EnableKEDA, in.ExistingAutoscaledWorkloads,
		)
		for _, d := range deps {
			stampDerivedSpecHash(d, planHash, "Deployment", d.Name)
		}
		for _, lws := range lwsList {
			stampDerivedSpecHash(lws, planHash, WorkloadKindLeaderWorkerSet, lws.Name)
		}
		plan.Deployments = deps
		plan.LeaderWorkerSets = lwsList
	}
}

func stampDerivedSpecHash(obj metav1.Object, planFingerprint, kind, name string) {
	if obj == nil {
		return
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(planFingerprint))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(kind))
	_, _ = h.Write([]byte{'|'})
	_, _ = h.Write([]byte(name))
	var sum [8]byte
	hash := hex.EncodeToString(h.Sum(sum[:0]))

	ann := obj.GetAnnotations()
	if ann == nil {
		ann = map[string]string{v1.AnnotationSpecHash: hash}
	} else {
		ann[v1.AnnotationSpecHash] = hash
	}
	obj.SetAnnotations(ann)
}

func computeFallbackPlanHash(svc *v1.InferenceDeployment, rev string, in CompileInput) string {
	h := fnv.New128a()
	writeStr := func(s string) {
		_, _ = h.Write([]byte(s))
		_, _ = h.Write([]byte{'|'})
	}
	writeStr(svc.Namespace)
	writeStr(svc.Name)
	writeStr(rev)
	if svc.Spec.Suspend {
		writeStr("suspended")
	}
	if EffectiveEPPEnabled(svc, in.DefaultEPPEnabled) {
		writeStr("epp:1")
	} else {
		writeStr("epp:0")
	}
	writeStr(in.RenderOptions.GangProvider)
	writeStr(in.DefaultGatewayName)
	writeStr(in.DefaultPrometheusAddress)
	if in.EffectiveStopped {
		writeStr("stopped")
	}
	var sum [16]byte
	return hex.EncodeToString(h.Sum(sum[:0]))
}
