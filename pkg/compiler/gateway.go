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

	authModeLowerBearer = "bearer"
	authModeLowerBasic  = "basic"
	boolStringTrue      = "true"
	boolStringFalse     = "false"
)

var managedExposeAuthAnnotations = []string{
	v1.AnnotationAuthMode,
	v1.AnnotationAuthSecret,
	v1.AnnotationAuthStripAuthorization,
}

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

func serviceHTTPRouteName(svcName string) string {
	return "ideploy-route-" + svcName
}

func serviceModelRewriteName(svcName string) string {
	return "ideploy-rewrite-" + svcName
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

func validateRouteMatchSpec(path string, m *v1.RouteMatchSpec) error {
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

// ExposeAuthSecretName returns the same-namespace Secret name referenced for gateway
// ext_authz authentication on svc's HTTPRoute, checking both spec.expose.auth.secretRef
// and manual spec.expose.routeAnnotations["auth.scclabs.dev/secret"].
func ExposeAuthSecretName(svc *v1.InferenceDeployment) string {
	if svc == nil || svc.Spec.Expose == nil {
		return ""
	}
	if auth := svc.Spec.Expose.Auth; auth != nil {
		if name := strings.TrimSpace(auth.SecretRef.Name); name != "" {
			return name
		}
	}
	if ann := svc.Spec.Expose.RouteAnnotations; len(ann) > 0 {
		if name := strings.TrimSpace(ann[v1.AnnotationAuthSecret]); name != "" {
			return name
		}
	}
	return ""
}

func validateExposeAuthSpec(auth *v1.ExposeAuthSpec, routeAnn map[string]string) error {
	if auth == nil {
		return nil
	}
	switch auth.Mode {
	case v1.ExposeAuthModeBearer, v1.ExposeAuthModeBasic:
	default:
		return fmt.Errorf("spec.expose.auth.mode %q must be Bearer or Basic", auth.Mode)
	}
	secName := strings.TrimSpace(auth.SecretRef.Name)
	if secName == "" {
		return fmt.Errorf("spec.expose.auth.secretRef.name is required")
	}
	if len(secName) > 253 || strings.ContainsAny(secName, " \t/\x00\r\n") {
		return fmt.Errorf("spec.expose.auth.secretRef.name %q is invalid", auth.SecretRef.Name)
	}
	for _, key := range managedExposeAuthAnnotations {
		if _, exists := routeAnn[key]; exists {
			return fmt.Errorf("spec.expose.routeAnnotations[%q] cannot be set when spec.expose.auth is configured", key)
		}
	}
	return nil
}

func buildExposeRouteAnnotations(expose *v1.ExposeSpec) map[string]string {
	if expose == nil {
		return nil
	}
	annotations := maps.Clone(expose.RouteAnnotations)
	if expose.Auth == nil {
		return annotations
	}
	if annotations == nil {
		annotations = make(map[string]string, 3)
	}
	modeVal := authModeLowerBasic
	strip := false
	if expose.Auth.Mode == v1.ExposeAuthModeBearer {
		modeVal = authModeLowerBearer
		strip = true
	}
	if expose.Auth.StripAuthorization != nil {
		strip = *expose.Auth.StripAuthorization
	}
	annotations[v1.AnnotationAuthMode] = modeVal
	annotations[v1.AnnotationAuthSecret] = strings.TrimSpace(expose.Auth.SecretRef.Name)
	if strip {
		annotations[v1.AnnotationAuthStripAuthorization] = boolStringTrue
	} else {
		annotations[v1.AnnotationAuthStripAuthorization] = boolStringFalse
	}
	return annotations
}

func validateServiceExposeSpec(expose *v1.ExposeSpec) error {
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
	if err := validateExposeAuthSpec(expose.Auth, expose.RouteAnnotations); err != nil {
		return err
	}
	return validateRouteMatchSpec("spec.expose.match", expose.Match)
}

type serviceExposeOptions struct {
	EPPEnabled                bool
	DefaultGatewayName        string
	DefaultGatewayNamespace   string
	DefaultGatewaySectionName string
	DefaultModelHeader        string
}

// ResolveGatewayParentRef resolves the target Gateway (name, namespace, optional sectionName).
// Returns (nil, false) when neither explicitRef.Name nor defaultName is configured.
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

func renderServiceHTTPRoute(
	svc *v1.InferenceDeployment,
	opts serviceExposeOptions,
	effectiveStopped bool,
) *unstructured.Unstructured {
	if svc == nil || svc.Spec.Expose == nil || effectiveStopped || svc.Spec.Suspend {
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

	port := EffectiveServingPort(svc)
	var backendRef map[string]any
	if opts.EPPEnabled {
		backendRef = map[string]any{
			fieldGroup:     InferencePoolGroup,
			fieldKind:      kindInferencePool,
			fieldName:      InferencePoolName(svc.Name),
			fieldNamespace: svc.Namespace,
			fieldPort:      int64(port),
			fieldWeight:    int64(100),
		}
	} else {
		backendRef = map[string]any{
			fieldName:      svc.Name,
			fieldNamespace: svc.Namespace,
			fieldPort:      int64(port),
			fieldWeight:    int64(100),
		}
	}

	return renderHTTPRouteObject(
		svc.Namespace,
		serviceHTTPRouteName(svc.Name),
		map[string]any{
			v1.LabelManagedBy:  v1.ManagedBy,
			v1.LabelAppName:    svc.Name,
			v1.LabelDeployment: svc.Name,
		},
		buildExposeRouteAnnotations(expose),
		parentRef,
		expose.Hostnames,
		EffectiveServiceExposeModelNames(svc),
		expose.Match,
		opts.DefaultModelHeader,
		[]any{backendRef},
		expose.RequestTimeoutSeconds,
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
	reqTimeout int32,
) *unstructured.Unstructured {
	if reqTimeout == 0 {
		reqTimeout = DefaultRequestTimeoutSeconds
	}
	timeouts := map[string]any{
		"request": fmt.Sprintf("%ds", reqTimeout),
	}

	// Gateway API v1 caps HTTPRouteRule.matches at 8 items; split into multiple
	// identical rules when > 8 logical models are matched via headers.
	const maxMatchesPerRule = 8
	allMatches := buildHTTPRouteMatches(modelNames, match, defaultModelHeader)
	rules := make([]any, 0, (len(allMatches)+maxMatchesPerRule-1)/maxMatchesPerRule)
	for start := 0; start < len(allMatches); start += maxMatchesPerRule {
		end := min(start+maxMatchesPerRule, len(allMatches))
		rules = append(rules, map[string]any{
			"matches":     allMatches[start:end],
			"backendRefs": backendRefs,
			"timeouts":    timeouts,
		})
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
