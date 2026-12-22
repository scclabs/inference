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
	"fmt"
	"maps"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const (
	// DefaultRequestTimeoutSeconds is the default Gateway API HTTPRoute request timeout
	// suited for streaming LLM inference responses.
	DefaultRequestTimeoutSeconds = int32(300)
	// DefaultModelHeaderName is the standard upstream header key used to match logical
	// model names across Envoy AI Gateway / Kgateway / GAIE Body-Based Routing.
	DefaultModelHeaderName = "X-Gateway-Model-Name"
	// DefaultRoutePathPrefix is the default OpenAI-compatible API path prefix.
	DefaultRoutePathPrefix = "/v1"
	// ModelHeaderDisabled disables header-based model matching when configured as modelHeaderName.
	ModelHeaderDisabled = "-"
	// InferenceExtensionGroup is the GAIE experimental API group (InferenceObjective / InferenceModelRewrite).
	InferenceExtensionGroup = "inference.networking.x-k8s.io"

	fieldGroup  = "group"
	fieldValue  = "value"
	fieldWeight = "weight"
)

var (
	// HTTPRouteGVK identifies Gateway API v1 HTTPRoute resources.
	HTTPRouteGVK = schema.GroupVersionKind{
		Group:   "gateway.networking.k8s.io",
		Version: "v1",
		Kind:    "HTTPRoute",
	}
	// InferenceModelRewriteGVK identifies GAIE InferenceModelRewrite resources.
	InferenceModelRewriteGVK = schema.GroupVersionKind{
		Group:   InferenceExtensionGroup,
		Version: "v1alpha2",
		Kind:    "InferenceModelRewrite",
	}
)

// HTTPRouteName returns the deterministic Gateway API HTTPRoute name for an InferenceRoute.
func HTTPRouteName(routeName string) string {
	return "iroute-" + routeName
}

// ServiceHTTPRouteName returns the deterministic Gateway API HTTPRoute name for a
// single-pool InferenceDeployment using spec.expose.
func ServiceHTTPRouteName(svcName string) string {
	return "ideploy-route-" + svcName
}

// ServiceModelRewriteName returns the deterministic GAIE InferenceModelRewrite name
// for a single-pool InferenceDeployment using spec.expose.match.emitInferenceModelRewrite.
func ServiceModelRewriteName(svcName string) string {
	return "ideploy-rewrite-" + svcName
}

// InferenceRouteRewriteName returns the deterministic GAIE InferenceModelRewrite name
// for an InferenceRoute using spec.match.emitInferenceModelRewrite.
func InferenceRouteRewriteName(routeName string) string {
	return "iroute-rewrite-" + routeName
}

// EffectiveInferenceRouteModelNames returns the deduplicated list of logical model names
// declared on route via spec.modelNames.
func EffectiveInferenceRouteModelNames(route *v1.InferenceRoute) []string {
	if route == nil {
		return nil
	}
	var out []string
	for _, raw := range route.Spec.ModelNames {
		if s := strings.TrimSpace(raw); s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	return out
}

// EffectiveServiceExposeModelNames returns the deduplicated logical model names
// exposed by svc.Spec.Expose, defaulting to [svc.Name] when omitted.
func EffectiveServiceExposeModelNames(svc *v1.InferenceDeployment) []string {
	if svc == nil || svc.Spec.Expose == nil {
		return nil
	}
	var out []string
	for _, raw := range svc.Spec.Expose.ModelNames {
		if s := strings.TrimSpace(raw); s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	if len(out) == 0 && svc.Name != "" {
		return []string{svc.Name}
	}
	return out
}

// ValidateRouteMatchSpec validates path prefix and model header settings.
func ValidateRouteMatchSpec(path string, m *v1.RouteMatchSpec) error {
	if m == nil {
		return nil
	}
	if p := strings.TrimSpace(m.PathPrefix); p != "" {
		if !strings.HasPrefix(p, "/") || strings.ContainsAny(p, " \t\x00\r\n") {
			return fmt.Errorf("%s.pathPrefix %q must start with '/' and contain no whitespace", path, m.PathPrefix)
		}
	}
	if h := strings.TrimSpace(m.ModelHeaderName); h != "" && h != ModelHeaderDisabled {
		if strings.ContainsAny(h, " \t:\x00\r\n") {
			return fmt.Errorf("%s.modelHeaderName %q contains invalid HTTP header characters", path, m.ModelHeaderName)
		}
	}
	return nil
}

func validateRouteHostnames(fieldPath string, hostnames []string) error {
	for i, h := range hostnames {
		trimmed := strings.TrimSpace(h)
		if trimmed == "" || len(trimmed) > 253 || strings.ContainsAny(trimmed, " \t/\x00\r\n:") {
			return fmt.Errorf("%s[%d] %q is invalid", fieldPath, i, h)
		}
	}
	return nil
}

func validateRouteAnnotations(fieldPath string, ann map[string]string) error {
	for k, v := range ann {
		if strings.TrimSpace(k) == "" || strings.ContainsAny(k, " \t\x00\r\n") {
			return fmt.Errorf("%s key %q is invalid", fieldPath, k)
		}
		if strings.ContainsAny(v, "\x00\r\n") {
			return fmt.Errorf("%s[%q] contains forbidden control characters", fieldPath, k)
		}
	}
	return nil
}

// ValidateServiceExposeSpec validates InferenceDeployment.spec.expose.
func ValidateServiceExposeSpec(expose *v1.InferExposeSpec) error {
	if expose == nil {
		return nil
	}
	if expose.RequestTimeoutSeconds < 0 {
		return fmt.Errorf("spec.expose.requestTimeoutSeconds must be non-negative")
	}
	if sec := strings.TrimSpace(expose.GatewaySectionName); sec != "" {
		if len(sec) > 253 || strings.ContainsAny(sec, "\x00\r\n") {
			return fmt.Errorf("spec.expose.gatewaySectionName %q is invalid", expose.GatewaySectionName)
		}
	}
	for i, name := range expose.ModelNames {
		if strings.TrimSpace(name) == "" || strings.ContainsAny(name, "\x00\r\n") {
			return fmt.Errorf("spec.expose.modelNames[%d] %q is invalid", i, name)
		}
	}
	if err := validateRouteHostnames("spec.expose.hostnames", expose.Hostnames); err != nil {
		return err
	}
	if err := validateRouteAnnotations("spec.expose.routeAnnotations", expose.RouteAnnotations); err != nil {
		return err
	}
	return ValidateRouteMatchSpec("spec.expose.match", expose.Match)
}

// ValidateInferenceRoute checks semantic validity of an InferenceRoute spec.
func ValidateInferenceRoute(route *v1.InferenceRoute) error {
	if route == nil {
		return fmt.Errorf("InferenceRoute must not be nil")
	}
	if len(EffectiveInferenceRouteModelNames(route)) == 0 {
		return fmt.Errorf("spec.modelNames must specify at least one model name")
	}
	for i, name := range route.Spec.ModelNames {
		if strings.TrimSpace(name) == "" || strings.ContainsAny(name, "\x00\r\n") {
			return fmt.Errorf("spec.modelNames[%d] %q is invalid", i, name)
		}
	}
	if err := ValidateRouteMatchSpec("spec.match", route.Spec.Match); err != nil {
		return err
	}
	if err := validateRouteHostnames("spec.hostnames", route.Spec.Hostnames); err != nil {
		return err
	}
	if err := validateRouteAnnotations("spec.routeAnnotations", route.Spec.RouteAnnotations); err != nil {
		return err
	}
	if err := validateRouteBackends(route.Spec.Backends); err != nil {
		return err
	}
	if err := validateRouteMirrors(route.Spec.Mirrors); err != nil {
		return err
	}
	if fb := route.Spec.FallbackDeploymentRef; fb != nil && strings.TrimSpace(fb.Name) == "" {
		return fmt.Errorf("spec.fallbackDeploymentRef.name must not be empty")
	}
	if err := validateRouteBackendKind("spec.fallbackBackendKind", route.Spec.FallbackBackendKind); err != nil {
		return err
	}
	if route.Spec.RequestTimeoutSeconds < 0 || route.Spec.BackendRequestTimeoutSeconds < 0 {
		return fmt.Errorf("timeout seconds must be non-negative")
	}
	effReqTimeout := route.Spec.RequestTimeoutSeconds
	if effReqTimeout == 0 {
		effReqTimeout = DefaultRequestTimeoutSeconds
	}
	if route.Spec.BackendRequestTimeoutSeconds > effReqTimeout {
		return fmt.Errorf("spec.backendRequestTimeoutSeconds (%d) cannot exceed effective requestTimeoutSeconds (%d)",
			route.Spec.BackendRequestTimeoutSeconds, effReqTimeout)
	}
	if sec := strings.TrimSpace(route.Spec.GatewaySectionName); sec != "" {
		if len(sec) > 253 || strings.ContainsAny(sec, "\x00\r\n") {
			return fmt.Errorf("spec.gatewaySectionName %q is invalid", route.Spec.GatewaySectionName)
		}
	}
	return nil
}

func validateRouteBackends(backends []v1.RouteBackend) error {
	if len(backends) == 0 {
		return fmt.Errorf("spec.backends must define at least one backend")
	}
	var totalWeight int64
	for i, b := range backends {
		if strings.TrimSpace(b.DeploymentRef.Name) == "" {
			return fmt.Errorf("spec.backends[%d].deploymentRef.name must not be empty", i)
		}
		if b.Weight < 0 {
			return fmt.Errorf("spec.backends[%d].weight must be non-negative", i)
		}
		if err := validateRouteBackendKind(fmt.Sprintf("spec.backends[%d].backendKind", i), b.BackendKind); err != nil {
			return err
		}
		totalWeight += int64(b.Weight)
	}
	if totalWeight == 0 {
		return fmt.Errorf("spec.backends total weight must be greater than 0")
	}
	return nil
}

func validateRouteMirrors(mirrors []v1.RouteMirrorBackend) error {
	for i, m := range mirrors {
		if strings.TrimSpace(m.DeploymentRef.Name) == "" {
			return fmt.Errorf("spec.mirrors[%d].deploymentRef.name must not be empty", i)
		}
		if err := validateRouteBackendKind(fmt.Sprintf("spec.mirrors[%d].backendKind", i), m.BackendKind); err != nil {
			return err
		}
		if m.Percent != nil && (*m.Percent < 1 || *m.Percent > 100) {
			return fmt.Errorf("spec.mirrors[%d].percent %d must be in [1, 100]", i, *m.Percent)
		}
	}
	return nil
}

func validateRouteBackendKind(path string, kind v1.RouteBackendKind) error {
	if kind != "" && kind != v1.RouteBackendInferencePool && kind != v1.RouteBackendService {
		return fmt.Errorf("%s %q is invalid", path, kind)
	}
	return nil
}

// HTTPRouteOptions configures dynamic port resolution, backend kind overrides,
// default Gateway parentRef fields, model header key, and automatic failover for RenderHTTPRoute.
type HTTPRouteOptions struct {
	FailoverActive            bool
	BackendPorts              map[string]int32
	BackendKinds              map[string]v1.RouteBackendKind
	InactiveMirrors           map[string]bool
	FallbackPort              int32
	FallbackBackendKind       v1.RouteBackendKind
	DefaultGatewayName        string
	DefaultGatewayNamespace   string
	DefaultGatewaySectionName string
	DefaultModelHeader        string
}

// ServiceExposeOptions configures 1:1 HTTPRoute rendering for InferenceDeployment.spec.expose.
type ServiceExposeOptions struct {
	DefaultEPPMode            v1.EPPMode
	BackendKind               v1.RouteBackendKind
	DefaultGatewayName        string
	DefaultGatewayNamespace   string
	DefaultGatewaySectionName string
	DefaultModelHeader        string
}

// ResolveGatewayParentRef resolves the target Gateway (name, namespace, optional sectionName)
// without falling back to any hardcoded private gateway name. Returns (nil, false) when
// neither explicitRef.Name nor defaultName is configured.
func ResolveGatewayParentRef(
	ownerNamespace string,
	explicitRef *v1.ObjectRef,
	explicitSection string,
	defaultName, defaultNS, defaultSection string,
) (map[string]any, bool) {
	gwName := strings.TrimSpace(defaultName)
	gwNS := strings.TrimSpace(defaultNS)
	if gwNS == "" {
		gwNS = ownerNamespace
	}
	if explicitRef != nil && strings.TrimSpace(explicitRef.Name) != "" {
		gwName = strings.TrimSpace(explicitRef.Name)
		if ns := strings.TrimSpace(explicitRef.Namespace); ns != "" {
			gwNS = ns
		} else {
			gwNS = ownerNamespace
		}
	}
	if gwName == "" {
		return nil, false
	}
	parentRef := map[string]any{
		fieldName:      gwName,
		fieldNamespace: gwNS,
	}
	gwSection := strings.TrimSpace(explicitSection)
	if gwSection == "" {
		gwSection = strings.TrimSpace(defaultSection)
	}
	if gwSection != "" {
		parentRef["sectionName"] = gwSection
	}
	return parentRef, true
}

// RenderHTTPRoute compiles an InferenceRoute into a Gateway API v1 HTTPRoute with
// resolved per-backend ports, zero-leak fallback weights, and configurable header matching.
// Returns nil when neither spec.gatewayRef.name nor opts.DefaultGatewayName is configured.
func RenderHTTPRoute(route *v1.InferenceRoute, opts HTTPRouteOptions) *unstructured.Unstructured {
	if route == nil {
		return nil
	}
	parentRef, ok := ResolveGatewayParentRef(
		route.Namespace,
		route.Spec.GatewayRef,
		route.Spec.GatewaySectionName,
		opts.DefaultGatewayName,
		opts.DefaultGatewayNamespace,
		opts.DefaultGatewaySectionName,
	)
	if !ok {
		return nil
	}

	hasFallback := route.Spec.FallbackDeploymentRef != nil && route.Spec.FallbackDeploymentRef.Name != ""
	effectiveFailover := opts.FailoverActive && hasFallback

	backendRefs := make([]any, 0, len(route.Spec.Backends)+1)
	for _, b := range route.Spec.Backends {
		bName := strings.TrimSpace(b.DeploymentRef.Name)
		ns := strings.TrimSpace(b.DeploymentRef.Namespace)
		if ns == "" {
			ns = route.Namespace
		}
		weight := b.Weight
		if effectiveFailover {
			weight = 0
		}
		port := resolveRoutePort(opts.BackendPorts, ns, bName, DefaultServingPort)
		kind := b.BackendKind
		if kind == "" {
			kind = opts.BackendKinds[ns+"/"+bName]
		}
		backendRefs = append(backendRefs, renderHTTPRouteBackendRef(bName, ns, kind, weight, port))
	}
	if hasFallback {
		fb := route.Spec.FallbackDeploymentRef
		fbName := strings.TrimSpace(fb.Name)
		ns := strings.TrimSpace(fb.Namespace)
		if ns == "" {
			ns = route.Namespace
		}
		fbKind := route.Spec.FallbackBackendKind
		if fbKind == "" {
			if opts.FallbackBackendKind != "" {
				fbKind = opts.FallbackBackendKind
			} else if k := opts.BackendKinds[ns+"/"+fbName]; k != "" {
				fbKind = k
			} else {
				fbKind = v1.RouteBackendInferencePool
			}
		}
		fbWeight := int32(0)
		if effectiveFailover {
			fbWeight = 100
		}
		fbPort := opts.FallbackPort
		if fbPort <= 0 {
			fbPort = resolveRoutePort(opts.BackendPorts, ns, fbName, DefaultServingPort)
		}
		backendRefs = append(backendRefs, renderHTTPRouteBackendRef(fbName, ns, fbKind, fbWeight, fbPort))
	}

	var filters []any
	for _, m := range route.Spec.Mirrors {
		mName := strings.TrimSpace(m.DeploymentRef.Name)
		ns := strings.TrimSpace(m.DeploymentRef.Namespace)
		if ns == "" {
			ns = route.Namespace
		}
		if opts.InactiveMirrors[ns+"/"+mName] {
			continue
		}
		kind := m.BackendKind
		if kind == "" {
			kind = v1.RouteBackendService
		}
		port := resolveRoutePort(opts.BackendPorts, ns, mName, DefaultServingPort)
		mirrorSpec := map[string]any{
			"backendRef": renderHTTPRouteMirrorBackendRef(mName, ns, kind, port),
		}
		if m.Percent != nil {
			mirrorSpec["percent"] = int64(*m.Percent)
		}
		filters = append(filters, map[string]any{
			fieldType:       "RequestMirror",
			"requestMirror": mirrorSpec,
		})
	}

	return renderHTTPRouteObject(
		route.Namespace,
		HTTPRouteName(route.Name),
		map[string]any{
			v1.LabelManagedBy:                       v1.ManagedBy,
			"inference.scclabs.dev/inference-route": route.Name,
		},
		maps.Clone(route.Spec.RouteAnnotations),
		parentRef,
		route.Spec.Hostnames,
		EffectiveInferenceRouteModelNames(route),
		route.Spec.Match,
		opts.DefaultModelHeader,
		backendRefs,
		filters,
		route.Spec.RequestTimeoutSeconds,
		route.Spec.BackendRequestTimeoutSeconds,
	)
}

func renderServiceHTTPRoute(
	svc *v1.InferenceDeployment,
	opts ServiceExposeOptions,
	effectiveStopped bool,
) *unstructured.Unstructured {
	if svc == nil || svc.Spec.Expose == nil || !svc.Spec.Expose.Enabled ||
		effectiveStopped || svc.Spec.DesiredState == v1.DesiredStateStopped {
		return nil
	}
	expose := svc.Spec.Expose
	parentRef, ok := ResolveGatewayParentRef(
		svc.Namespace,
		expose.GatewayRef,
		expose.GatewaySectionName,
		opts.DefaultGatewayName,
		opts.DefaultGatewayNamespace,
		opts.DefaultGatewaySectionName,
	)
	if !ok {
		return nil
	}

	kind := opts.BackendKind
	if kind == "" {
		if EffectiveEPPMode(svc, opts.DefaultEPPMode) == v1.EPPModeDisabled {
			kind = v1.RouteBackendService
		} else {
			kind = v1.RouteBackendInferencePool
		}
	}
	backendRefs := []any{
		renderHTTPRouteBackendRef(svc.Name, svc.Namespace, kind, 100, EffectiveServingPort(svc)),
	}

	return renderHTTPRouteObject(
		svc.Namespace,
		ServiceHTTPRouteName(svc.Name),
		map[string]any{
			v1.LabelManagedBy:  v1.ManagedBy,
			v1.LabelAppName:    svc.Name,
			v1.LabelDeployment: svc.Name,
		},
		maps.Clone(expose.RouteAnnotations),
		parentRef,
		expose.Hostnames,
		EffectiveServiceExposeModelNames(svc),
		expose.Match,
		opts.DefaultModelHeader,
		backendRefs,
		nil,
		expose.RequestTimeoutSeconds,
		0,
	)
}

// RenderInferenceModelRewrite builds a GAIE InferenceModelRewrite object mapping
// logical model names onto targetPoolName.
func RenderInferenceModelRewrite(
	namespace, name, targetPoolName string,
	modelNames []string,
	labels map[string]any,
) *unstructured.Unstructured {
	if strings.TrimSpace(targetPoolName) == "" || len(modelNames) == 0 {
		return nil
	}
	rules := make([]any, 0, len(modelNames))
	for _, m := range modelNames {
		rules = append(rules, map[string]any{
			"matches": []any{map[string]any{
				fieldType:  "Exact",
				fieldValue: m,
			}},
			"targets": []any{map[string]any{
				"modelRewrite": m,
				fieldWeight:    int64(100),
			}},
		})
	}
	return newNamespacedUnstructured(
		InferenceModelRewriteGVK.GroupVersion().String(),
		InferenceModelRewriteGVK.Kind,
		name,
		namespace,
		labels,
		map[string]any{
			"poolRef": map[string]any{
				fieldGroup: InferencePoolGroup,
				fieldName:  targetPoolName,
			},
			"rules": rules,
		},
	)
}

func renderHTTPRouteObject(
	namespace, name string,
	labels map[string]any,
	annotations map[string]string,
	parentRef map[string]any,
	hostnames []string,
	modelNames []string,
	match *v1.RouteMatchSpec,
	defaultModelHeader string,
	backendRefs []any,
	filters []any,
	reqTimeout, backendTimeout int32,
) *unstructured.Unstructured {
	if reqTimeout == 0 {
		reqTimeout = DefaultRequestTimeoutSeconds
	}
	timeouts := map[string]any{
		"request": fmt.Sprintf("%ds", reqTimeout),
	}
	if backendTimeout > 0 {
		timeouts["backendRequest"] = fmt.Sprintf("%ds", backendTimeout)
	}

	// Gateway API v1 caps HTTPRouteRule.matches at 8 items; split into multiple
	// identical rules when > 8 logical models are matched via headers.
	const maxMatchesPerRule = 8
	allMatches := buildHTTPRouteMatches(modelNames, match, defaultModelHeader)
	rules := make([]any, 0, (len(allMatches)+maxMatchesPerRule-1)/maxMatchesPerRule)
	for start := 0; start < len(allMatches); start += maxMatchesPerRule {
		end := min(start+maxMatchesPerRule, len(allMatches))
		rule := map[string]any{
			"matches":     allMatches[start:end],
			"backendRefs": backendRefs,
			"timeouts":    timeouts,
		}
		if len(filters) > 0 {
			rule["filters"] = filters
		}
		rules = append(rules, rule)
	}

	specMap := map[string]any{
		"parentRefs": []any{parentRef},
		"rules":      rules,
	}
	if len(hostnames) > 0 {
		hosts := make([]any, 0, len(hostnames))
		for _, h := range hostnames {
			if trimmed := strings.TrimSpace(h); trimmed != "" {
				hosts = append(hosts, trimmed)
			}
		}
		if len(hosts) > 0 {
			specMap["hostnames"] = hosts
		}
	}

	hr := newNamespacedUnstructured(
		HTTPRouteGVK.GroupVersion().String(),
		HTTPRouteGVK.Kind,
		name,
		namespace,
		labels,
		specMap,
	)
	if len(annotations) > 0 {
		hr.SetAnnotations(annotations)
	}
	return hr
}

func buildHTTPRouteMatches(modelNames []string, match *v1.RouteMatchSpec, defaultModelHeader string) []any {
	pathPrefix := DefaultRoutePathPrefix
	headerName := strings.TrimSpace(defaultModelHeader)
	if match != nil {
		if p := strings.TrimSpace(match.PathPrefix); p != "" {
			pathPrefix = p
		}
		if h := strings.TrimSpace(match.ModelHeaderName); h != "" {
			headerName = h
		}
	}
	if headerName == "" {
		headerName = DefaultModelHeaderName
	}
	if headerName == ModelHeaderDisabled || len(modelNames) == 0 {
		return []any{map[string]any{
			"path": map[string]any{fieldType: "PathPrefix", fieldValue: pathPrefix},
		}}
	}
	matches := make([]any, 0, len(modelNames))
	for _, model := range modelNames {
		matches = append(matches, map[string]any{
			"path": map[string]any{fieldType: "PathPrefix", fieldValue: pathPrefix},
			"headers": []any{map[string]any{
				fieldName:  headerName,
				fieldValue: model,
			}},
		})
	}
	return matches
}

func resolveRoutePort(ports map[string]int32, ns, name string, fallback int32) int32 {
	if p := ports[ns+"/"+name]; p > 0 {
		return p
	}
	return fallback
}

func renderHTTPRouteBackendRef(svcName, ns string, kind v1.RouteBackendKind, weight, port int32) map[string]any {
	if port <= 0 {
		port = DefaultServingPort
	}
	if kind == v1.RouteBackendService {
		return map[string]any{
			fieldName:      svcName,
			fieldNamespace: ns,
			fieldPort:      int64(port),
			fieldWeight:    int64(weight),
		}
	}
	return map[string]any{
		fieldGroup:     InferencePoolGroup,
		fieldKind:      kindInferencePool,
		fieldName:      InferencePoolName(svcName),
		fieldNamespace: ns,
		fieldPort:      int64(port),
		fieldWeight:    int64(weight),
	}
}

func renderHTTPRouteMirrorBackendRef(svcName, ns string, kind v1.RouteBackendKind, port int32) map[string]any {
	if port <= 0 {
		port = DefaultServingPort
	}
	if kind == v1.RouteBackendInferencePool {
		return map[string]any{
			fieldGroup:     InferencePoolGroup,
			fieldKind:      kindInferencePool,
			fieldName:      InferencePoolName(svcName),
			fieldNamespace: ns,
			fieldPort:      int64(port),
		}
	}
	return map[string]any{
		fieldName:      svcName,
		fieldNamespace: ns,
		fieldPort:      int64(port),
	}
}
