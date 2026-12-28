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
	"slices"
	"strconv"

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
	ForceDisableEPP             bool
	DefaultGatewayName          string
	DefaultGatewayNamespace     string
	DefaultGatewaySectionName   string
	DefaultGatewayBaseDomain    string
	DefaultGatewayScheme        string
	DefaultGatewayPort          int32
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
	RolePlans   []RolePlan
	Endpoints   []v1.ServiceEndpoint
	ExternalURL string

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
			plan.PodGroup = renderPodGroupFromPlans(svc, rolePlans, rev, in.RenderOptions, in.EffectiveStopped)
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

	eppEnabled := !in.ForceDisableEPP && in.EnableGateway && EffectiveEPPEnabled(svc, in.DefaultEPPEnabled)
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
		plan.InferencePool = renderInferencePool(svc, rev, in.RenderOptions, eppEnabled)
		if plan.InferencePool == nil {
			plan.PruneUnstructured = append(plan.PruneUnstructured,
				UnstructuredTarget{GVK: InferencePoolGVK, Name: InferencePoolName(svc.Name)},
			)
		}
		plan.InferenceObjective = renderInferenceObjective(svc, rev, in.RenderOptions, eppEnabled, in.EffectiveStopped)
		if plan.InferenceObjective == nil {
			plan.PruneUnstructured = append(plan.PruneUnstructured,
				UnstructuredTarget{GVK: InferenceObjectiveGVK, Name: inferenceObjectiveName(svc.Name)},
			)
		}
		compileServiceExposure(svc, eppEnabled, in, plan)
	}

	if in.EnableKEDA && !in.EffectiveStopped && !svc.Spec.Suspend {
		scaledObjs := renderScaledObjectsFromPlans(
			svc, rolePlans, rev, in.RenderOptions, in.DefaultPrometheusAddress, in.EffectiveStopped,
		)
		for _, so := range scaledObjs {
			plan.ScaledObjects = append(plan.ScaledObjects, so)
			plan.KeepScaledObjects[so.GetName()] = struct{}{}
		}
	}

	if !in.EffectiveStopped {
		plan.PDBs = renderPodDisruptionBudgetsFromPlans(svc, rolePlans, rev, in.RenderOptions)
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
		DefaultGatewayBaseDomain:  in.DefaultGatewayBaseDomain,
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
	hosts := EffectiveServiceExposeHostnames(svc, in.DefaultGatewayBaseDomain)
	if len(hosts) > 0 {
		scheme := EffectiveGatewayScheme(in.DefaultGatewayScheme)
		epPort := in.DefaultGatewayPort
		if epPort <= 0 {
			if scheme == portNameHTTP {
				epPort = 80
			} else {
				epPort = 443
			}
		}
		pathPrefix := EffectiveExposePathPrefix(svc.Spec.Expose.Match)
		for i, host := range hosts {
			published := PublishedExposeURL(host, pathPrefix, scheme, in.DefaultGatewayPort)
			if published == "" {
				continue
			}
			if plan.ExternalURL == "" {
				plan.ExternalURL = published
			}
			epName := "external"
			if i > 0 {
				epName = fmt.Sprintf("external-%d", i)
			}
			plan.Endpoints = append(plan.Endpoints, v1.ServiceEndpoint{
				Name:        epName,
				Port:        epPort,
				Protocol:    corev1.ProtocolTCP,
				AppProtocol: scheme,
				URL:         published,
			})
		}
	}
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
	hw := revisionHasher{d: fnv.New128a()}
	hw.pipe(svc.Namespace)
	hw.pipe(svc.Name)
	hw.pipe(rev)
	hw.flag(svc.Spec.Suspend)
	hw.flag(svc.Spec.HeadlessService)
	hw.flag(in.EffectiveStopped)
	hw.flag(!in.ForceDisableEPP && EffectiveEPPEnabled(svc, in.DefaultEPPEnabled))
	hw.pipe(in.DefaultGatewayName + "/" + in.DefaultGatewayNamespace + "#" + in.DefaultGatewaySectionName +
		"@" + in.DefaultGatewayBaseDomain + "|" + in.DefaultGatewayScheme + ":" + strconv.Itoa(int(in.DefaultGatewayPort)))
	hw.pipe(in.DefaultModelHeader)
	hw.pipe(in.DefaultPrometheusAddress)
	hashRenderOptions(&hw, in.RenderOptions)
	hw.strMap(workloadLabelsWithOptions(svc, primaryRoleLabel(svc), rev, in.RenderOptions))
	hw.strMap(propagatedAnnotationsWithOptions(svc, in.RenderOptions.PropagateAnnotationPrefixes))
	hashNonTemplateSpec(&hw, svc, in.ExistingAutoscaledWorkloads)

	var sum [16]byte
	return hex.EncodeToString(hw.d.Sum(sum[:0]))
}

func hashRenderOptions(hw *revisionHasher, opts RenderOptions) {
	hw.pipe(opts.GangProvider)
	hw.strList(opts.PropagateLabelPrefixes)
	hw.strList(opts.PropagateAnnotationPrefixes)
	hw.flag(opts.UseExecPreStop)
	hw.flag(opts.OmitDefaultResources)
	hw.flag(opts.RequireNonRoot)
	hw.pipe(opts.DefaultWorkerCPU + ":" + opts.DefaultWorkerMemory + ":" + opts.DefaultShmSize)
	hw.pipe(opts.DefaultEPPImage)
}

func hashNonTemplateSpec(hw *revisionHasher, svc *v1.InferenceDeployment, autoscaled map[string]bool) {
	for i := range svc.Spec.Roles {
		r := &svc.Spec.Roles[i]
		hw.optInt32(r.Replicas)
		if as := r.Autoscaling; as != nil {
			hw.optInt32(as.MinReplicas)
			hw.int(int64(as.MaxReplicas))
			hw.optInt32(as.PollingInterval)
			hw.optInt32(as.CooldownPeriod)
			hw.optInt32(as.ScaleDownStabilizationSeconds)
			hw.optInt32(as.MaxScaleDownPods)
			for _, tr := range as.Triggers {
				hw.pipe(tr.Type + ":" + tr.Name)
				hw.flag(tr.UseCachedMetrics)
				hw.strMap(tr.Metadata)
			}
		}
	}
	if len(autoscaled) > 0 {
		keys := make([]string, 0, len(autoscaled))
		for k, v := range autoscaled {
			if v {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		hw.strList(keys)
	}
	if epp := svc.Spec.EPP; epp != nil {
		hw.optBool(epp.Enabled)
		hw.optInt32(epp.Replicas)
		hw.pipe(string(epp.FailureMode) + ":" + epp.Image)
		hw.optInt32(epp.Priority)
		if epp.ConfigMapRef != nil {
			hw.pipe(epp.ConfigMapRef.Name)
		}
		hw.strList(epp.Args)
		hashEnvVars(hw, epp.Env)
		hw.resources(epp.Resources)
	}
	if av := svc.Spec.Availability; av != nil {
		if ro := av.Rollout; ro != nil {
			hw.int(int64(ro.MaxSurge))
			hw.int(int64(ro.MaxUnavailable))
		}
		if pdb := av.PDB; pdb != nil {
			hw.pipe("pdb:" + pdb.MinAvailable + ":" + pdb.MaxUnavailable)
		}
	}
	if ex := svc.Spec.Expose; ex != nil {
		hw.pipe("expose")
		if ex.GatewayRef != nil {
			hw.pipe(ex.GatewayRef.Namespace + "/" + ex.GatewayRef.Name)
		}
		hw.pipe(ex.GatewaySectionName)
		hw.strList(ex.ModelNames)
		hw.strList(ex.Hostnames)
		if ex.Match != nil {
			hw.pipe(ex.Match.PathPrefix + ":" + ex.Match.ModelHeaderName)
			hw.flag(ex.Match.EmitInferenceModelRewrite)
		}
		if ex.Auth != nil {
			hw.pipe("auth:" + string(ex.Auth.Mode) + ":" + ex.Auth.SecretRef.Name)
			hw.optBool(ex.Auth.StripAuthorization)
		}
		hw.int(int64(ex.RequestTimeoutSeconds))
		hw.strMap(ex.RouteAnnotations)
	}
}
