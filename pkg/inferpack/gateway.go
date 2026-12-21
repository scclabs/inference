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

package inferpack

import (
	"fmt"
	"maps"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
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

// HTTPRouteName returns the deterministic Gateway API HTTPRoute name for a ModelRoute.
func HTTPRouteName(routeName string) string {
	return "mroute-" + routeName
}

// ServiceHTTPRouteName returns the deterministic Gateway API HTTPRoute name for a
// single-pool InferenceService using spec.expose.
func ServiceHTTPRouteName(svcName string) string {
	return "isvc-route-" + svcName
}

// ServiceModelRewriteName returns the deterministic GAIE InferenceModelRewrite name
// for a single-pool InferenceService using spec.expose.match.emitInferenceModelRewrite.
func ServiceModelRewriteName(svcName string) string {
	return "isvc-rewrite-" + svcName
}

// ModelRouteRewriteName returns the deterministic GAIE InferenceModelRewrite name
// for a ModelRoute using spec.match.emitInferenceModelRewrite.
func ModelRouteRewriteName(routeName string) string {
	return "mroute-rewrite-" + routeName
}

// EffectiveModelRouteModelNames returns the deduplicated list of logical model names
// declared on route via spec.modelName and spec.modelNames.
func EffectiveModelRouteModelNames(route *v1.ModelRoute) []string {
	if route == nil {
		return nil
	}
	var out []string
	add := func(raw string) {
		if s := strings.TrimSpace(raw); s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	add(route.Spec.ModelName)
	for _, n := range route.Spec.ModelNames {
		add(n)
	}
	return out
}

// EffectiveServiceExposeModelNames returns the deduplicated logical model names
// exposed by svc.Spec.Expose, defaulting to [svc.Name] when omitted.
func EffectiveServiceExposeModelNames(svc *v1.InferenceService) []string {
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

// ValidateServiceExposeSpec validates InferenceService.spec.expose.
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
	return ValidateRouteMatchSpec("spec.expose.match", expose.Match)
}

// ValidateModelRoute checks semantic validity of a ModelRoute spec.
func ValidateModelRoute(route *v1.ModelRoute) error {
	if len(EffectiveModelRouteModelNames(route)) == 0 {
		return fmt.Errorf("spec.modelName or spec.modelNames must specify at least one model name")
	}
	for i, name := range route.Spec.ModelNames {
		if strings.TrimSpace(name) == "" || strings.ContainsAny(name, "\x00\r\n") {
			return fmt.Errorf("spec.modelNames[%d] %q is invalid", i, name)
		}
	}
	if err := ValidateRouteMatchSpec("spec.match", route.Spec.Match); err != nil {
		return err
	}
	if len(route.Spec.Backends) == 0 {
		return fmt.Errorf("spec.backends must define at least one backend")
	}
	var totalWeight int64
	for i, b := range route.Spec.Backends {
		if strings.TrimSpace(b.ServiceRef.Name) == "" {
			return fmt.Errorf("spec.backends[%d].serviceRef.name must not be empty", i)
		}
		if b.Weight < 0 {
			return fmt.Errorf("spec.backends[%d].weight must be non-negative", i)
		}
		if b.BackendKind != "" && b.BackendKind != v1.RouteBackendInferencePool && b.BackendKind != v1.RouteBackendService {
			return fmt.Errorf("spec.backends[%d].backendKind %q is invalid", i, b.BackendKind)
		}
		totalWeight += int64(b.Weight)
	}
	if totalWeight == 0 {
		return fmt.Errorf("spec.backends total weight must be greater than 0")
	}
	if route.Spec.RequestTimeoutSeconds < 0 || route.Spec.BackendRequestTimeoutSeconds < 0 {
		return fmt.Errorf("timeout seconds must be non-negative")
	}
	if sec := strings.TrimSpace(route.Spec.GatewaySectionName); sec != "" {
		if len(sec) > 253 || strings.ContainsAny(sec, "\x00\r\n") {
			return fmt.Errorf("spec.gatewaySectionName %q is invalid", route.Spec.GatewaySectionName)
		}
	}
	return nil
}

// HTTPRouteOptions configures dynamic port resolution, backend kind overrides,
// default Gateway parentRef fields, model header key, and automatic failover for RenderHTTPRoute.
type HTTPRouteOptions struct {
	FailoverActive bool
	// BackendPorts maps "<namespace>/<serviceName>" to the target InferenceService's EffectiveServingPort.
	// Unspecified entries fall back to DefaultServingPort (8000).
	BackendPorts map[string]int32
	// BackendKinds optionally sets the effective RouteBackendKind per "<namespace>/<serviceName>"
	// when a ModelRoute backend omits backendKind (for example, falling back to Service when EPP is disabled or blocked).
	BackendKinds map[string]v1.RouteBackendKind
	// FallbackPort optionally overrides the fallback backend port when FallbackServiceRef is set.
	FallbackPort int32
	// FallbackBackendKind optionally sets the effective fallback RouteBackendKind when
	// route.Spec.FallbackBackendKind is omitted.
	FallbackBackendKind v1.RouteBackendKind
	// DefaultGatewayName sets the Gateway name when route.Spec.GatewayRef.Name is omitted.
	// When both are empty, RenderHTTPRoute returns nil (no hardcoded gateway name fallback).
	DefaultGatewayName string
	// DefaultGatewayNamespace sets the Gateway namespace when route.Spec.GatewayRef.Name is omitted.
	DefaultGatewayNamespace string
	// DefaultGatewaySectionName sets parentRefs[0].sectionName when route.Spec.GatewaySectionName is omitted.
	DefaultGatewaySectionName string
	// DefaultModelHeader sets the header key matched against model names when spec.match.modelHeaderName is empty.
	DefaultModelHeader string
}

// ServiceExposeOptions configures 1:1 HTTPRoute rendering for InferenceService.spec.expose.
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

// RenderHTTPRoute compiles a ModelRoute into a Gateway API v1 HTTPRoute with
// resolved per-backend ports, zero-leak fallback weights, and configurable header matching.
// Returns nil when neither spec.gatewayRef.name nor opts.DefaultGatewayName is configured.
func RenderHTTPRoute(route *v1.ModelRoute, opts HTTPRouteOptions) *unstructured.Unstructured {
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

	hasFallback := route.Spec.FallbackServiceRef != nil && route.Spec.FallbackServiceRef.Name != ""
	effectiveFailover := opts.FailoverActive && hasFallback

	backendRefs := make([]any, 0, len(route.Spec.Backends)+1)
	for _, b := range route.Spec.Backends {
		ns := b.ServiceRef.Namespace
		if ns == "" {
			ns = route.Namespace
		}
		weight := b.Weight
		if effectiveFailover {
			weight = 0
		}
		port := resolveRoutePort(opts.BackendPorts, ns, b.ServiceRef.Name, DefaultServingPort)
		kind := b.BackendKind
		if kind == "" {
			kind = opts.BackendKinds[ns+"/"+b.ServiceRef.Name]
		}
		backendRefs = append(backendRefs, renderHTTPRouteBackendRef(b.ServiceRef.Name, ns, kind, weight, port))
	}
	if hasFallback {
		fb := route.Spec.FallbackServiceRef
		ns := fb.Namespace
		if ns == "" {
			ns = route.Namespace
		}
		fbKind := route.Spec.FallbackBackendKind
		if fbKind == "" {
			if opts.FallbackBackendKind != "" {
				fbKind = opts.FallbackBackendKind
			} else if k := opts.BackendKinds[ns+"/"+fb.Name]; k != "" {
				fbKind = k
			} else {
				fbKind = v1.RouteBackendInferencePool
			}
		}
		// Keep fallback at weight 0 during normal operation so zero traffic leaks to
		// the backup pool until failover is activated (Gateway API v1 supports weight 0).
		fbWeight := int32(0)
		if effectiveFailover {
			fbWeight = 100
		}
		fbPort := opts.FallbackPort
		if fbPort <= 0 {
			fbPort = resolveRoutePort(opts.BackendPorts, ns, fb.Name, DefaultServingPort)
		}
		backendRefs = append(backendRefs, renderHTTPRouteBackendRef(fb.Name, ns, fbKind, fbWeight, fbPort))
	}

	annotations := maps.Clone(route.Spec.RouteAnnotations)
	if route.Spec.Visibility != "" {
		if annotations == nil {
			annotations = map[string]string{}
		}
		if _, exists := annotations[v1.AnnotationVisibility]; !exists {
			annotations[v1.AnnotationVisibility] = string(route.Spec.Visibility)
		}
	}

	return renderHTTPRouteObject(
		route.Namespace,
		HTTPRouteName(route.Name),
		map[string]any{
			v1.LabelManagedBy:               v1.ManagedBy,
			"infer.scclabs.dev/model-route": route.Name,
		},
		annotations,
		parentRef,
		route.Spec.Hostnames,
		EffectiveModelRouteModelNames(route),
		route.Spec.Match,
		opts.DefaultModelHeader,
		backendRefs,
		route.Spec.RequestTimeoutSeconds,
		route.Spec.BackendRequestTimeoutSeconds,
		route.Spec.CORS,
	)
}

// RenderServiceHTTPRoute compiles a single-pool InferenceService.spec.expose into a
// Gateway API v1 HTTPRoute (isvc-route-<name>). Returns nil when expose is disabled,
// the service is Stopped, or neither spec.expose.gatewayRef.name nor opts.DefaultGatewayName is set.
func RenderServiceHTTPRoute(svc *v1.InferenceService, opts ServiceExposeOptions) *unstructured.Unstructured {
	if svc == nil || svc.Spec.Expose == nil || !svc.Spec.Expose.Enabled ||
		svc.Spec.DesiredState == v1.DesiredStateStopped {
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
			v1.LabelManagedBy: v1.ManagedBy,
			v1.LabelAppName:   svc.Name,
			v1.LabelService:   svc.Name,
		},
		maps.Clone(expose.RouteAnnotations),
		parentRef,
		expose.Hostnames,
		EffectiveServiceExposeModelNames(svc),
		expose.Match,
		opts.DefaultModelHeader,
		backendRefs,
		expose.RequestTimeoutSeconds,
		0,
		nil,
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
				"group":   InferencePoolGroup,
				fieldName: targetPoolName,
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
	reqTimeout, backendTimeout int32,
	cors *v1.RouteCORSSpec,
) *unstructured.Unstructured {
	rule := map[string]any{
		"matches":     buildHTTPRouteMatches(modelNames, match, defaultModelHeader),
		"backendRefs": backendRefs,
	}

	if reqTimeout == 0 {
		reqTimeout = DefaultRequestTimeoutSeconds
	}
	timeouts := map[string]any{
		"request": fmt.Sprintf("%ds", reqTimeout),
	}
	if backendTimeout > 0 {
		timeouts["backendRequest"] = fmt.Sprintf("%ds", backendTimeout)
	}
	rule["timeouts"] = timeouts

	if filter := buildCORSFilter(cors); filter != nil {
		rule["filters"] = []any{filter}
	}

	specMap := map[string]any{
		"parentRefs": []any{parentRef},
		"rules":      []any{rule},
	}
	if len(hostnames) > 0 {
		hosts := make([]any, len(hostnames))
		for i, h := range hostnames {
			hosts[i] = h
		}
		specMap["hostnames"] = hosts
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

func buildCORSFilter(cors *v1.RouteCORSSpec) map[string]any {
	if cors == nil {
		return nil
	}
	corsMap := map[string]any{}
	if len(cors.AllowOrigins) > 0 {
		origins := make([]any, len(cors.AllowOrigins))
		for i, o := range cors.AllowOrigins {
			origins[i] = o
		}
		corsMap["allowOrigins"] = origins
	}
	if len(cors.AllowMethods) > 0 {
		methods := make([]any, len(cors.AllowMethods))
		for i, m := range cors.AllowMethods {
			methods[i] = m
		}
		corsMap["allowMethods"] = methods
	}
	if len(cors.AllowHeaders) > 0 {
		headers := make([]any, len(cors.AllowHeaders))
		for i, h := range cors.AllowHeaders {
			headers[i] = h
		}
		corsMap["allowHeaders"] = headers
	}
	if cors.MaxAgeSeconds > 0 {
		corsMap["maxAge"] = int64(cors.MaxAgeSeconds)
	}
	return map[string]any{
		fieldType: "CORS",
		"cors":    corsMap,
	}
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
		"group":        InferencePoolGroup,
		fieldKind:      "InferencePool",
		fieldName:      InferencePoolName(svcName),
		fieldNamespace: ns,
		fieldPort:      int64(port),
		fieldWeight:    int64(weight),
	}
}
