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
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// DefaultRequestTimeoutSeconds is the default Gateway API HTTPRoute request timeout
// suited for streaming LLM inference responses.
const DefaultRequestTimeoutSeconds = int32(300)

// HTTPRouteName returns the deterministic Gateway API HTTPRoute name for a ModelRoute.
func HTTPRouteName(routeName string) string {
	return "mroute-" + routeName
}

// ValidateModelRoute checks semantic validity of a ModelRoute spec.
func ValidateModelRoute(route *v1.ModelRoute) error {
	if strings.TrimSpace(route.Spec.ModelName) == "" {
		return fmt.Errorf("spec.modelName must not be empty")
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
// default Gateway parentRef fields, and automatic failover for RenderHTTPRoute.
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
	// DefaultGatewayName overrides the default Gateway name ("infersvc-ai-gateway")
	// when route.Spec.GatewayRef.Name is omitted.
	DefaultGatewayName string
	// DefaultGatewayNamespace overrides the default Gateway namespace (route.Namespace)
	// when route.Spec.GatewayRef.Name is omitted.
	DefaultGatewayNamespace string
	// DefaultGatewaySectionName sets parentRefs[0].sectionName when route.Spec.GatewaySectionName is omitted.
	DefaultGatewaySectionName string
}

func renderHTTPRouteParentRef(route *v1.ModelRoute, opts HTTPRouteOptions) map[string]any {
	gwName := strings.TrimSpace(opts.DefaultGatewayName)
	if gwName == "" {
		gwName = "infersvc-ai-gateway"
	}
	gwNS := strings.TrimSpace(opts.DefaultGatewayNamespace)
	if gwNS == "" {
		gwNS = route.Namespace
	}
	if route.Spec.GatewayRef != nil && strings.TrimSpace(route.Spec.GatewayRef.Name) != "" {
		gwName = strings.TrimSpace(route.Spec.GatewayRef.Name)
		if ns := strings.TrimSpace(route.Spec.GatewayRef.Namespace); ns != "" {
			gwNS = ns
		} else {
			gwNS = route.Namespace
		}
	}
	parentRef := map[string]any{
		fieldName:      gwName,
		fieldNamespace: gwNS,
	}
	gwSection := strings.TrimSpace(route.Spec.GatewaySectionName)
	if gwSection == "" {
		gwSection = strings.TrimSpace(opts.DefaultGatewaySectionName)
	}
	if gwSection != "" {
		parentRef["sectionName"] = gwSection
	}
	return parentRef
}

// RenderHTTPRoute compiles a ModelRoute into a Gateway API v1 HTTPRoute with
// resolved per-backend ports, zero-leak fallback weights, and visibility annotations.
func RenderHTTPRoute(route *v1.ModelRoute, opts HTTPRouteOptions) *unstructured.Unstructured {
	parentRef := renderHTTPRouteParentRef(route, opts)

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

	rule := map[string]any{
		"matches": []any{map[string]any{
			"path": map[string]any{fieldType: "PathPrefix", "value": "/v1"},
			"headers": []any{map[string]any{
				fieldName: "x-infersvc-model",
				"value":   route.Spec.ModelName,
			}},
		}},
		"backendRefs": backendRefs,
	}

	reqTimeout := route.Spec.RequestTimeoutSeconds
	if reqTimeout == 0 {
		reqTimeout = DefaultRequestTimeoutSeconds
	}
	timeouts := map[string]any{
		"request": fmt.Sprintf("%ds", reqTimeout),
	}
	if route.Spec.BackendRequestTimeoutSeconds > 0 {
		timeouts["backendRequest"] = fmt.Sprintf("%ds", route.Spec.BackendRequestTimeoutSeconds)
	}
	rule["timeouts"] = timeouts

	if cors := route.Spec.CORS; cors != nil {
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
		rule["filters"] = []any{map[string]any{
			fieldType: "CORS",
			"cors":    corsMap,
		}}
	}

	specMap := map[string]any{
		"parentRefs": []any{parentRef},
		"rules":      []any{rule},
	}
	if len(route.Spec.Hostnames) > 0 {
		hosts := make([]any, len(route.Spec.Hostnames))
		for i, h := range route.Spec.Hostnames {
			hosts[i] = h
		}
		specMap["hostnames"] = hosts
	}

	hr := newNamespacedUnstructured(
		"gateway.networking.k8s.io/v1",
		"HTTPRoute",
		HTTPRouteName(route.Name),
		route.Namespace,
		map[string]any{
			v1.LabelManagedBy:               v1.ManagedBy,
			"infer.scclabs.dev/model-route": route.Name,
		},
		specMap,
	)
	if route.Spec.Visibility != "" {
		hr.SetAnnotations(map[string]string{
			v1.AnnotationVisibility: string(route.Spec.Visibility),
		})
	}
	return hr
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
			"weight":       int64(weight),
		}
	}
	return map[string]any{
		"group":        InferencePoolGroup,
		fieldKind:      "InferencePool",
		fieldName:      InferencePoolName(svcName),
		fieldNamespace: ns,
		fieldPort:      int64(port),
		"weight":       int64(weight),
	}
}
