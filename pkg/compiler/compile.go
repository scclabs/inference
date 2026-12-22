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
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// CompileInput bundles all cluster-resolved context needed to deterministically
// compile an InferenceDeployment into its complete Kubernetes resource set without I/O.
type CompileInput struct {
	Flavors                     map[string]FlavorSpec
	ModelMount                  ModelMountSpec
	RenderOptions               RenderOptions
	DefaultEPPMode              v1.EPPMode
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
	// PrecomputedRolePlans optionally reuses RolePlans already computed in the caller
	// so Reconcile computes BuildRolePlansWithFlavors only once.
	PrecomputedRolePlans []RolePlan
	// PrecomputedRevision optionally reuses RevisionHash computed in the caller.
	PrecomputedRevision string
}

// UnstructuredTarget identifies a potentially orphaned unstructured child resource.
type UnstructuredTarget struct {
	GVK  schema.GroupVersionKind
	Name string
}

// CompiledPlan holds the complete deterministic output of Compile(svc, input),
// separating typed resources, optional CRD unstructured resources, and prune candidates.
type CompiledPlan struct {
	Topology  v1.TopologyMode
	RolePlans []RolePlan

	// Typed Kubernetes resources (each stamped with deterministic AnnotationSpecHash).
	Deployments      []*appsv1.Deployment
	LeaderWorkerSets []*LeaderWorkerSet
	Services         []*corev1.Service
	EPPObjects       []metav1.Object // ServiceAccount, Role, RoleBinding, Deployment, Service (when Dedicated)
	PDBs             []*policyv1.PodDisruptionBudget
	NetworkPolicies  []*networkingv1.NetworkPolicy

	// Optional CRD unstructured resources.
	PodGroup              *unstructured.Unstructured
	InferencePool         *unstructured.Unstructured
	InferenceObjective    *unstructured.Unstructured
	HTTPRoute             *unstructured.Unstructured
	InferenceModelRewrite *unstructured.Unstructured
	ExposeGatewayMissing  bool
	ScaledObjects         []*unstructured.Unstructured
	HTTPScaledObject      *unstructured.Unstructured

	// Prune targets to clean up when no longer desired.
	PruneDeployments     []string
	PruneServices        []string
	PrunePDBs            []string
	PruneNetworkPolicies []string
	PruneEPP             bool
	PruneUnstructured    []UnstructuredTarget
}

const (
	apiVersionV1Alpha1  = "v1alpha1"
	kindInferencePool   = "InferencePool"
	containerNameEngine = "engine"
)

var (
	// ScaledObjectGVK identifies KEDA ScaledObject v1alpha1 resources.
	ScaledObjectGVK = schema.GroupVersionKind{Group: "keda.sh", Version: apiVersionV1Alpha1, Kind: "ScaledObject"}
	// HTTPScaledObjectGVK identifies KEDA HTTP add-on HTTPScaledObject v1alpha1 resources.
	HTTPScaledObjectGVK = schema.GroupVersionKind{
		Group:   "http.keda.sh",
		Version: apiVersionV1Alpha1,
		Kind:    "HTTPScaledObject",
	}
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
		rolePlans = BuildRolePlansWithFlavors(svc, in.Flavors, in.EffectiveStopped)
	}
	rev := in.PrecomputedRevision
	if rev == "" {
		rev = RevisionHash(svc)
	}
	topo := EffectiveTopology(svc.Spec.Topology)
	if len(rolePlans) == 1 && rolePlans[0].Role == roleServing {
		topo = rolePlans[0].EffectiveTopology
	}
	planHash := in.PlanFingerprint
	if planHash == "" {
		planHash = computeFallbackPlanHash(svc, rev, in)
	}
	stamp := func(obj metav1.Object, kind string) {
		StampDerivedSpecHash(obj, planHash, kind, obj.GetName())
	}

	plan := &CompiledPlan{
		Topology:  topo,
		RolePlans: rolePlans,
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

	if err := compileWorkloads(svc, rolePlans, rev, planHash, in, plan); err != nil {
		return nil, err
	}

	servingSvc := renderServingService(svc, rev, in.RenderOptions)
	stamp(servingSvc, "Service")
	plan.Services = append(plan.Services, servingSvc)

	if workersSvc := renderWorkersHeadlessService(svc, rev, in.RenderOptions); workersSvc != nil {
		stamp(workersSvc, "Service")
		plan.Services = append(plan.Services, workersSvc)
	} else {
		plan.PruneServices = append(plan.PruneServices, WorkersHeadlessServiceName(svc.Name))
	}

	pdServices := renderDisaggregatedPoolServices(svc, rolePlans, rev, in.RenderOptions)
	keepPD := make(map[string]struct{}, len(pdServices))
	for _, s := range pdServices {
		stamp(s, "Service")
		keepPD[s.Name] = struct{}{}
		plan.Services = append(plan.Services, s)
	}
	for _, name := range []string{PrefillServiceName(svc.Name), DecodeServiceName(svc.Name)} {
		if _, ok := keepPD[name]; !ok {
			plan.PruneServices = append(plan.PruneServices, name)
		}
	}

	eppMode := EffectiveEPPMode(svc, in.DefaultEPPMode)
	if !in.EnableGateway {
		eppMode = v1.EPPModeDisabled
	}
	if eppMode == v1.EPPModeDedicated {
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
	} else {
		plan.PruneEPP = true
	}

	if in.EnableGateway {
		plan.InferencePool = renderInferencePool(svc, eppMode)
		if plan.InferencePool == nil {
			plan.PruneUnstructured = append(plan.PruneUnstructured,
				UnstructuredTarget{GVK: InferencePoolGVK, Name: InferencePoolName(svc.Name)},
			)
		}
		plan.InferenceObjective = renderInferenceObjective(svc, eppMode, in.EffectiveStopped)
		if plan.InferenceObjective == nil {
			plan.PruneUnstructured = append(plan.PruneUnstructured,
				UnstructuredTarget{GVK: InferenceObjectiveGVK, Name: InferenceObjectiveName(svc.Name)},
			)
		}
		compileServiceExposure(svc, in, plan)
	}

	compileAutoscaling(svc, rolePlans, in, plan)
	compileAvailabilityAndNetwork(svc, rolePlans, eppMode, stamp, in, plan)

	return plan, nil
}

func compileAutoscaling(
	svc *v1.InferenceDeployment,
	rolePlans []RolePlan,
	in CompileInput,
	plan *CompiledPlan,
) {
	if !in.EnableKEDA {
		return
	}
	keepScaled := map[string]struct{}{}
	if !in.EffectiveStopped && svc.Spec.DesiredState != v1.DesiredStateStopped {
		plan.HTTPScaledObject = renderHTTPScaledObject(svc, rolePlans, in.EffectiveStopped)
		scaled := renderScaledObjectsFromPlans(
			svc, rolePlans, in.DefaultPrometheusAddress, in.RenderOptions.EngineProfiles, in.EffectiveStopped,
		)
		for _, so := range scaled {
			// Avoid KEDA scaleTargetRef collision when HTTPScaledObject manages roleServing scale-to-zero.
			if plan.HTTPScaledObject != nil && so.GetName() == scaledObjectNameForRole(svc.Name, roleServing) {
				continue
			}
			plan.ScaledObjects = append(plan.ScaledObjects, so)
			keepScaled[so.GetName()] = struct{}{}
		}
	}
	for _, candidate := range []string{
		scaledObjectNameForRole(svc.Name, roleServing),
		scaledObjectNameForRole(svc.Name, rolePrefill),
		scaledObjectNameForRole(svc.Name, roleDecode),
	} {
		if _, ok := keepScaled[candidate]; !ok {
			plan.PruneUnstructured = append(plan.PruneUnstructured,
				UnstructuredTarget{GVK: ScaledObjectGVK, Name: candidate})
		}
	}
	if plan.HTTPScaledObject == nil {
		plan.PruneUnstructured = append(plan.PruneUnstructured,
			UnstructuredTarget{GVK: HTTPScaledObjectGVK, Name: HTTPScaledObjectName(svc.Name)})
	}
}

func compileAvailabilityAndNetwork(
	svc *v1.InferenceDeployment,
	rolePlans []RolePlan,
	eppMode v1.EPPMode,
	stamp func(metav1.Object, string),
	in CompileInput,
	plan *CompiledPlan,
) {
	if !in.EffectiveStopped {
		plan.PDBs = RenderPodDisruptionBudgets(svc)
	}
	keepPDB := make(map[string]struct{}, len(plan.PDBs))
	for _, pdb := range plan.PDBs {
		stamp(pdb, "PodDisruptionBudget")
		keepPDB[pdb.Name] = struct{}{}
	}
	for _, role := range []string{roleServing, rolePrefill, roleDecode, rolePDRouter} {
		name := PDBName(svc.Name, role)
		if _, ok := keepPDB[name]; !ok {
			plan.PrunePDBs = append(plan.PrunePDBs, name)
		}
	}

	plan.NetworkPolicies = renderNetworkPolicies(svc, rolePlans, eppMode, in.EffectiveStopped)
	keepNP := make(map[string]struct{}, len(plan.NetworkPolicies))
	for _, np := range plan.NetworkPolicies {
		stamp(np, "NetworkPolicy")
		keepNP[np.Name] = struct{}{}
	}
	for _, name := range []string{NetworkPolicyName(svc.Name), EPPNetworkPolicyName(svc.Name)} {
		if _, ok := keepNP[name]; !ok {
			plan.PruneNetworkPolicies = append(plan.PruneNetworkPolicies, name)
		}
	}
}

func compileServiceExposure(svc *v1.InferenceDeployment, in CompileInput, plan *CompiledPlan) {
	if svc.Spec.Expose == nil || !svc.Spec.Expose.Enabled ||
		in.EffectiveStopped || svc.Spec.DesiredState == v1.DesiredStateStopped {
		plan.PruneUnstructured = append(plan.PruneUnstructured,
			UnstructuredTarget{GVK: HTTPRouteGVK, Name: ServiceHTTPRouteName(svc.Name)},
			UnstructuredTarget{GVK: InferenceModelRewriteGVK, Name: ServiceModelRewriteName(svc.Name)},
		)
		return
	}
	hr := renderServiceHTTPRoute(svc, ServiceExposeOptions{
		DefaultEPPMode:            in.DefaultEPPMode,
		DefaultGatewayName:        in.DefaultGatewayName,
		DefaultGatewayNamespace:   in.DefaultGatewayNamespace,
		DefaultGatewaySectionName: in.DefaultGatewaySectionName,
		DefaultModelHeader:        in.DefaultModelHeader,
	}, in.EffectiveStopped)
	if hr == nil {
		plan.ExposeGatewayMissing = true
		plan.PruneUnstructured = append(plan.PruneUnstructured,
			UnstructuredTarget{GVK: HTTPRouteGVK, Name: ServiceHTTPRouteName(svc.Name)},
			UnstructuredTarget{GVK: InferenceModelRewriteGVK, Name: ServiceModelRewriteName(svc.Name)},
		)
		return
	}
	plan.HTTPRoute = hr
	emitRewrite := svc.Spec.Expose.Match != nil &&
		svc.Spec.Expose.Match.EmitInferenceModelRewrite &&
		EffectiveEPPMode(svc, in.DefaultEPPMode) != v1.EPPModeDisabled
	if emitRewrite {
		plan.InferenceModelRewrite = RenderInferenceModelRewrite(
			svc.Namespace,
			ServiceModelRewriteName(svc.Name),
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
			UnstructuredTarget{GVK: InferenceModelRewriteGVK, Name: ServiceModelRewriteName(svc.Name)},
		)
	}
}

func compileWorkloads(
	svc *v1.InferenceDeployment,
	rolePlans []RolePlan,
	rev, planHash string,
	in CompileInput,
	plan *CompiledPlan,
) error {
	keepDeployments := map[string]struct{}{}
	keepLWS := map[string]struct{}{}
	for _, rp := range rolePlans {
		switch rp.WorkloadKind {
		case WorkloadKindDeployment:
			keepDeployments[rp.WorkloadName] = struct{}{}
		case WorkloadKindLeaderWorkerSet:
			keepLWS[rp.WorkloadName] = struct{}{}
		}
	}

	if in.IncludeWorkloads {
		deps, lwsList, err := renderWorkloadsFromPlans(
			svc, rolePlans, in.ModelMount, rev, in.RenderOptions,
			in.EnableLWS, in.EnableKEDA, in.ExistingAutoscaledWorkloads,
		)
		if err != nil {
			return err
		}
		for _, d := range deps {
			StampDerivedSpecHash(d, planHash, "Deployment", d.Name)
		}
		for _, lws := range lwsList {
			StampDerivedSpecHash(lws, planHash, WorkloadKindLeaderWorkerSet, lws.Name)
		}
		plan.Deployments = deps
		plan.LeaderWorkerSets = lwsList
	}

	for _, candidate := range []string{
		RoleDeploymentName(svc.Name, roleServing),
		RoleDeploymentName(svc.Name, rolePrefill),
		RoleDeploymentName(svc.Name, roleDecode),
		PDRouterName(svc.Name),
	} {
		if _, ok := keepDeployments[candidate]; !ok {
			plan.PruneDeployments = append(plan.PruneDeployments, candidate)
		}
	}
	if in.EnableLWS {
		for _, candidate := range []string{
			RoleLeaderWorkerSetName(svc.Name, roleServing),
			RoleLeaderWorkerSetName(svc.Name, rolePrefill),
			RoleLeaderWorkerSetName(svc.Name, roleDecode),
		} {
			if _, ok := keepLWS[candidate]; !ok {
				plan.PruneUnstructured = append(plan.PruneUnstructured,
					UnstructuredTarget{GVK: LeaderWorkerSetGVK, Name: candidate})
			}
		}
	}
	return nil
}

// StampDerivedSpecHash writes a zero-reflection deterministic 64-bit FNV-1a spec hash
// derived from the compiled plan fingerprint and child identity, eliminating per-object
// JSON reflection encoding on the compilation hot path.
func StampDerivedSpecHash(obj metav1.Object, planFingerprint, kind, name string) string {
	if obj == nil {
		return ""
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
	return hash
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
	writeStr(string(svc.Spec.DesiredState))
	writeStr(in.ModelMount.PVCName)
	writeStr(in.ModelMount.SubPath)
	writeStr(in.ModelMount.OCIImage)
	writeStr(string(EffectiveEPPMode(svc, in.DefaultEPPMode)))
	writeStr(in.RenderOptions.GangProvider)
	writeStr(in.DefaultGatewayName)
	writeStr(in.DefaultPrometheusAddress)
	if in.EffectiveStopped {
		writeStr("stopped")
	}
	var sum [16]byte
	return hex.EncodeToString(h.Sum(sum[:0]))
}
