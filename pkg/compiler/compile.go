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
	"encoding/json"
	"hash/fnv"
	"time"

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
	ModelMount                ModelMountSpec
	RenderOptions             RenderOptions
	DefaultEPPMode            v1.EPPMode
	SharedEPPServiceRef       *v1.ObjectRef
	DefaultGatewayName        string
	DefaultGatewayNamespace   string
	DefaultGatewaySectionName string
	DefaultModelHeader        string
	DefaultPrometheusAddress  string
	Now                       time.Time
	IncludeWorkloads          bool
	EnableGang                bool
	EnableLWS                 bool
	EnableGateway             bool
	EnableKEDA                bool
}

// UnstructuredTarget identifies a potentially orphaned unstructured child resource.
type UnstructuredTarget struct {
	GVK  schema.GroupVersionKind
	Name string
}

// CompiledPlan holds the complete deterministic output of Compile(svc, input),
// separating typed resources, optional CRD unstructured resources, and prune candidates.
type CompiledPlan struct {
	Topology v1.TopologyMode

	// Typed Kubernetes resources (each stamped with AnnotationSpecHash).
	Deployments   []*appsv1.Deployment
	Services      []*corev1.Service
	EPPObjects    []metav1.Object // ServiceAccount, Role, RoleBinding, Deployment, Service (when Dedicated)
	PDBs          []*policyv1.PodDisruptionBudget
	NetworkPolicy *networkingv1.NetworkPolicy

	// Optional CRD unstructured resources.
	LeaderWorkerSet       *unstructured.Unstructured
	LeaderWorkerSets      []*unstructured.Unstructured
	PodGroup              *unstructured.Unstructured
	InferencePool         *unstructured.Unstructured
	InferenceObjective    *unstructured.Unstructured
	HTTPRoute             *unstructured.Unstructured
	InferenceModelRewrite *unstructured.Unstructured
	ExposeGatewayMissing  bool
	ScaledObjects         []*unstructured.Unstructured
	HTTPScaledObject      *unstructured.Unstructured

	// Prune targets to clean up when no longer desired.
	PruneDeployments   []string
	PruneServices      []string
	PrunePDBs          []string
	PruneNetworkPolicy string
	PruneUnstructured  []UnstructuredTarget
}

const apiVersionV1Alpha1 = "v1alpha1"

var (
	scaledObjectGVK     = schema.GroupVersionKind{Group: "keda.sh", Version: apiVersionV1Alpha1, Kind: "ScaledObject"}
	httpScaledObjectGVK = schema.GroupVersionKind{
		Group:   "http.keda.sh",
		Version: apiVersionV1Alpha1,
		Kind:    "HTTPScaledObject",
	}
	inferenceObjectiveGVK = schema.GroupVersionKind{
		Group:   InferenceExtensionGroup,
		Version: "v1alpha2",
		Kind:    "InferenceObjective",
	}
)

// Compile deterministically renders all Kubernetes objects desired for svc
// without performing any I/O or mutating svc.
func Compile(svc *v1.InferenceDeployment, in CompileInput) (*CompiledPlan, error) {
	topo := EffectiveTopology(svc.Spec.Topology)
	plan := &CompiledPlan{Topology: topo}

	if in.EnableGang {
		if IsGangSchedulingEnabled(svc) {
			plan.PodGroup = RenderPodGroup(svc, in.RenderOptions.GangProvider)
		} else {
			plan.PruneUnstructured = append(plan.PruneUnstructured,
				UnstructuredTarget{GVK: VolcanoPodGroupGVK, Name: PodGroupName(svc.Name)},
				UnstructuredTarget{GVK: SchedulerPluginsPodGroupGVK, Name: PodGroupName(svc.Name)},
			)
		}
	}

	if err := compileWorkloads(svc, in, plan); err != nil {
		return nil, err
	}

	servingSvc := RenderServingService(svc)
	StampSpecHash(servingSvc)
	plan.Services = append(plan.Services, servingSvc)

	if workersSvc := RenderWorkersHeadlessService(svc); workersSvc != nil {
		StampSpecHash(workersSvc)
		plan.Services = append(plan.Services, workersSvc)
	} else {
		plan.PruneServices = append(plan.PruneServices, WorkersHeadlessServiceName(svc.Name))
	}

	pdServices := RenderDisaggregatedPoolServices(svc)
	keepPD := make(map[string]struct{}, len(pdServices))
	for _, s := range pdServices {
		StampSpecHash(s)
		keepPD[s.Name] = struct{}{}
		plan.Services = append(plan.Services, s)
	}
	for _, name := range []string{PrefillServiceName(svc.Name), DecodeServiceName(svc.Name)} {
		if _, ok := keepPD[name]; !ok {
			plan.PruneServices = append(plan.PruneServices, name)
		}
	}

	switch EffectiveEPPMode(svc, in.DefaultEPPMode) {
	case v1.EPPModeDedicated:
		for _, obj := range []metav1.Object{
			RenderEPPServiceAccount(svc),
			RenderEPPRole(svc),
			RenderEPPRoleBinding(svc),
			RenderEPPDeployment(svc),
			RenderEPPService(svc),
		} {
			StampSpecHash(obj)
			plan.EPPObjects = append(plan.EPPObjects, obj)
		}
	case v1.EPPModeShared:
		if extSvc := RenderSharedEPPExternalNameService(svc, in.DefaultEPPMode, in.SharedEPPServiceRef); extSvc != nil {
			StampSpecHash(extSvc)
			plan.Services = append(plan.Services, extSvc)
		}
	}

	if in.EnableGateway {
		plan.InferencePool = RenderInferencePool(svc, in.DefaultEPPMode, in.SharedEPPServiceRef)
		if svc.Spec.DesiredState != v1.DesiredStateStopped {
			plan.InferenceObjective = RenderInferenceObjective(svc)
		}
		compileServiceExposure(svc, in, plan)
	} else {
		plan.PruneUnstructured = append(plan.PruneUnstructured,
			UnstructuredTarget{GVK: HTTPRouteGVK, Name: ServiceHTTPRouteName(svc.Name)},
			UnstructuredTarget{GVK: InferenceModelRewriteGVK, Name: ServiceModelRewriteName(svc.Name)},
		)
	}

	if svc.Spec.DesiredState == v1.DesiredStateStopped {
		plan.PruneUnstructured = append(plan.PruneUnstructured,
			UnstructuredTarget{GVK: scaledObjectGVK, Name: svc.Name + "-keda"},
			UnstructuredTarget{GVK: scaledObjectGVK, Name: svc.Name + "-prefill-keda"},
			UnstructuredTarget{GVK: scaledObjectGVK, Name: svc.Name + "-decode-keda"},
			UnstructuredTarget{GVK: httpScaledObjectGVK, Name: HTTPScaledObjectName(svc.Name)},
			UnstructuredTarget{GVK: inferenceObjectiveGVK, Name: InferenceObjectiveName(svc.Name)},
		)
	} else if in.EnableKEDA {
		if topo == v1.TopologyDisaggregated {
			plan.ScaledObjects = append(plan.ScaledObjects,
				RenderDisaggregatedScaledObjectsWithRegistry(
					svc, in.DefaultPrometheusAddress, in.Now, in.RenderOptions.EngineProfiles,
				)...)
		}
		if so := RenderScaledObjectWithRegistry(
			svc, svc.Name, svc.Name+"-keda", svc.Spec.Autoscaling,
			in.DefaultPrometheusAddress, in.Now, in.RenderOptions.EngineProfiles,
		); so != nil {
			plan.ScaledObjects = append(plan.ScaledObjects, so)
		}
		plan.HTTPScaledObject = RenderHTTPScaledObject(svc, svc.Name, in.Now)
	}

	plan.PDBs = RenderPodDisruptionBudgets(svc)
	keepPDB := make(map[string]struct{}, len(plan.PDBs))
	for _, pdb := range plan.PDBs {
		StampSpecHash(pdb)
		keepPDB[pdb.Name] = struct{}{}
	}
	for _, role := range []string{roleServing, rolePrefill, roleDecode} {
		name := PDBName(svc.Name, role)
		if _, ok := keepPDB[name]; !ok {
			plan.PrunePDBs = append(plan.PrunePDBs, name)
		}
	}

	if netpol := RenderNetworkPolicy(svc); netpol != nil {
		StampSpecHash(netpol)
		plan.NetworkPolicy = netpol
	} else {
		plan.PruneNetworkPolicy = NetworkPolicyName(svc.Name)
	}

	return plan, nil
}

func compileServiceExposure(svc *v1.InferenceDeployment, in CompileInput, plan *CompiledPlan) {
	if svc.Spec.Expose == nil || !svc.Spec.Expose.Enabled || svc.Spec.DesiredState == v1.DesiredStateStopped {
		plan.PruneUnstructured = append(plan.PruneUnstructured,
			UnstructuredTarget{GVK: HTTPRouteGVK, Name: ServiceHTTPRouteName(svc.Name)},
			UnstructuredTarget{GVK: InferenceModelRewriteGVK, Name: ServiceModelRewriteName(svc.Name)},
		)
		return
	}
	hr := RenderServiceHTTPRoute(svc, ServiceExposeOptions{
		DefaultEPPMode:            in.DefaultEPPMode,
		DefaultGatewayName:        in.DefaultGatewayName,
		DefaultGatewayNamespace:   in.DefaultGatewayNamespace,
		DefaultGatewaySectionName: in.DefaultGatewaySectionName,
		DefaultModelHeader:        in.DefaultModelHeader,
	})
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

func compileWorkloads(svc *v1.InferenceDeployment, in CompileInput, plan *CompiledPlan) error {
	rolePlans := BuildRolePlans(svc)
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
		deps, lwsList, err := RenderWorkloadsFromPlans(
			svc, rolePlans, in.ModelMount, in.RenderOptions, in.EnableLWS,
		)
		if err != nil {
			return err
		}
		for _, d := range deps {
			StampSpecHash(d)
		}
		plan.Deployments = deps
		plan.LeaderWorkerSets = lwsList
		if len(lwsList) > 0 {
			plan.LeaderWorkerSet = lwsList[0]
		}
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

// StampSpecHash computes a fast deterministic 64-bit FNV-1a hash of obj (excluding
// AnnotationSpecHash itself) and writes it to obj's annotations so controllers can
// skip redundant reflection and APIServer apply requests in steady state.
func StampSpecHash(obj metav1.Object) string {
	if obj == nil {
		return ""
	}
	ann := obj.GetAnnotations()
	if ann != nil {
		delete(ann, v1.AnnotationSpecHash)
		if len(ann) == 0 {
			obj.SetAnnotations(nil)
		}
	}
	h := fnv.New64a()
	_ = json.NewEncoder(h).Encode(obj)
	var sum [8]byte
	hash := hex.EncodeToString(h.Sum(sum[:0]))

	ann = obj.GetAnnotations()
	if ann == nil {
		ann = map[string]string{}
	}
	ann[v1.AnnotationSpecHash] = hash
	obj.SetAnnotations(ann)
	return hash
}
