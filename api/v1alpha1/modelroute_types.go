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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// +kubebuilder:validation:Enum=Public;TenantPrivate
type RouteVisibility string

const (
	RouteVisibilityPublic        RouteVisibility = "Public"
	RouteVisibilityTenantPrivate RouteVisibility = "TenantPrivate"
)

// ModelRoutePhase summarizes gateway route readiness.
type ModelRoutePhase string

const (
	ModelRouteReady    ModelRoutePhase = "Ready"
	ModelRouteDegraded ModelRoutePhase = "Degraded"
)

// +kubebuilder:validation:Enum=InferencePool;Service
type RouteBackendKind string

const (
	RouteBackendInferencePool RouteBackendKind = "InferencePool"
	RouteBackendService       RouteBackendKind = "Service"
)

// RouteCORSSpec configures Gateway API HTTPRoute CORS headers.
type RouteCORSSpec struct {
	// +optional
	AllowOrigins []string `json:"allowOrigins,omitempty"`
	// +optional
	AllowMethods []string `json:"allowMethods,omitempty"`
	// +optional
	AllowHeaders []string `json:"allowHeaders,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxAgeSeconds int32 `json:"maxAgeSeconds,omitempty"`
}

// RouteBackend assigns traffic weight to a target InferenceService.
type RouteBackend struct {
	ServiceRef ObjectRef `json:"serviceRef"`
	// BackendKind selects whether this backend targets an InferencePool (default) or a Service.
	// +optional
	BackendKind RouteBackendKind `json:"backendKind,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	Weight int32 `json:"weight"`
}

// ModelRouteSpec exposes a logical model name over Gateway API HTTPRoute + weighted pools.
type ModelRouteSpec struct {
	// +kubebuilder:validation:MinLength=1
	ModelName string `json:"modelName"`
	// +kubebuilder:default=TenantPrivate
	// +optional
	Visibility RouteVisibility `json:"visibility,omitempty"`
	// +optional
	GatewayRef *ObjectRef `json:"gatewayRef,omitempty"`
	// GatewaySectionName optionally sets Gateway API HTTPRoute parentRefs[0].sectionName
	// (e.g. "https"). Falls back to the controller's --default-gateway-section-name when omitted.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	GatewaySectionName string `json:"gatewaySectionName,omitempty"`
	// Hostnames optionally restricts the HTTPRoute to these hostnames.
	// +optional
	Hostnames []string `json:"hostnames,omitempty"`
	// RequestTimeoutSeconds sets Gateway API HTTPRoute timeouts.request (default 300s).
	// +kubebuilder:validation:Minimum=0
	// +optional
	RequestTimeoutSeconds int32 `json:"requestTimeoutSeconds,omitempty"`
	// BackendRequestTimeoutSeconds sets Gateway API HTTPRoute timeouts.backendRequest.
	// +kubebuilder:validation:Minimum=0
	// +optional
	BackendRequestTimeoutSeconds int32 `json:"backendRequestTimeoutSeconds,omitempty"`
	// CORS optionally adds a CORS response filter to the HTTPRoute.
	// +optional
	CORS *RouteCORSSpec `json:"cors,omitempty"`
	// +kubebuilder:validation:MinItems=1
	Backends []RouteBackend `json:"backends"`
	// +optional
	FallbackServiceRef *ObjectRef `json:"fallbackServiceRef,omitempty"`
	// FallbackBackendKind selects whether fallbackServiceRef targets InferencePool (default) or Service.
	// +optional
	FallbackBackendKind RouteBackendKind `json:"fallbackBackendKind,omitempty"`
	// AutoFailover shifts 100% of HTTPRoute traffic to fallbackServiceRef when all primary
	// backends are Preempting, Degraded, Stopped, or have zero ready replicas (default true
	// when fallbackServiceRef is configured).
	// +optional
	AutoFailover *bool `json:"autoFailover,omitempty"`
}

// ModelRouteStatus reports HTTPRoute sync status.
type ModelRouteStatus struct {
	Phase              ModelRoutePhase    `json:"phase,omitempty"`
	Message            string             `json:"message,omitempty"`
	HTTPRouteName      string             `json:"httpRouteName,omitempty"`
	ActiveFailover     bool               `json:"activeFailover,omitempty"`
	ObservedGeneration int64              `json:"observedGeneration,omitempty"`
	Conditions         []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=mroute
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Model",type=string,JSONPath=`.spec.modelName`
// +kubebuilder:printcolumn:name="Failover",type=boolean,JSONPath=`.status.activeFailover`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ModelRoute exposes logical models over Gateway API HTTPRoutes with weighted canary backends.
type ModelRoute struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   ModelRouteSpec   `json:"spec,omitempty"`
	Status ModelRouteStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// ModelRouteList contains a list of ModelRoute.
type ModelRouteList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ModelRoute `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &ModelRoute{}, &ModelRouteList{})
		return nil
	})
}
