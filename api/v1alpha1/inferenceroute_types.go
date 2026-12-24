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

// InferenceRoutePhase summarizes gateway route readiness.
type InferenceRoutePhase string

const (
	InferenceRouteReady    InferenceRoutePhase = "Ready"
	InferenceRouteDegraded InferenceRoutePhase = "Degraded"
)

// +kubebuilder:validation:Enum=InferencePool;Service
type RouteBackendKind string

const (
	RouteBackendInferencePool RouteBackendKind = "InferencePool"
	RouteBackendService       RouteBackendKind = "Service"
)

// RouteBackend assigns traffic weight to a target InferenceDeployment.
type RouteBackend struct {
	DeploymentRef ObjectRef `json:"deploymentRef"`
	// BackendKind selects whether this backend targets an InferencePool (default) or a Service.
	// +optional
	BackendKind RouteBackendKind `json:"backendKind,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1000
	Weight int32 `json:"weight"`
}

// RouteMirrorBackend mirrors a percentage of matched live traffic asynchronously
// to a target InferenceDeployment for shadow validation without affecting live responses.
type RouteMirrorBackend struct {
	DeploymentRef ObjectRef `json:"deploymentRef"`
	// BackendKind selects Service (default for RequestMirror compatibility) or InferencePool.
	// +optional
	BackendKind RouteBackendKind `json:"backendKind,omitempty"`
	// Percent specifies the percentage (1..100) of requests mirrored.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +optional
	Percent *int32 `json:"percent,omitempty"`
}

// InferenceRouteSpec exposes one or more logical model names over a Gateway API HTTPRoute
// backed by weighted InferenceDeployment pools and optional cross-pool autoFailover.
// +kubebuilder:validation:XValidation:rule="self.backends.exists(b, b.weight > 0)",message="backends total weight must be greater than 0"
// +kubebuilder:validation:XValidation:rule="self.modelNames.all(m, size(m) > 0)",message="modelNames entries must not be empty"
// +kubebuilder:validation:XValidation:rule="!has(self.backendRequestTimeoutSeconds) || self.backendRequestTimeoutSeconds == 0 || self.backendRequestTimeoutSeconds <= ((has(self.requestTimeoutSeconds) && self.requestTimeoutSeconds > 0) ? self.requestTimeoutSeconds : 300)",message="backendRequestTimeoutSeconds cannot exceed effective requestTimeoutSeconds"
type InferenceRouteSpec struct {
	// ModelNames exposes one or more logical model names over the same backend deployment set
	// (e.g. a shared base model and its sidecar/static LoRA adapters).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	ModelNames []string `json:"modelNames"`
	// +optional
	GatewayRef *ObjectRef `json:"gatewayRef,omitempty"`
	// GatewaySectionName optionally sets Gateway API HTTPRoute parentRefs[0].sectionName
	// (e.g. "https"). Falls back to the controller's --default-gateway-section-name when omitted.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	GatewaySectionName string `json:"gatewaySectionName,omitempty"`
	// Hostnames optionally restricts the HTTPRoute to these hostnames.
	// +kubebuilder:validation:MaxItems=16
	// +optional
	Hostnames []string `json:"hostnames,omitempty"`
	// Match customizes path prefix, model header key, and optional InferenceModelRewrite output.
	// +optional
	Match *RouteMatchSpec `json:"match,omitempty"`
	// RequestTimeoutSeconds sets Gateway API HTTPRoute timeouts.request (default 300s).
	// +kubebuilder:validation:Minimum=0
	// +optional
	RequestTimeoutSeconds int32 `json:"requestTimeoutSeconds,omitempty"`
	// BackendRequestTimeoutSeconds sets Gateway API HTTPRoute timeouts.backendRequest.
	// +kubebuilder:validation:Minimum=0
	// +optional
	BackendRequestTimeoutSeconds int32 `json:"backendRequestTimeoutSeconds,omitempty"`
	// RouteAnnotations propagates custom annotations onto the generated HTTPRoute.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	RouteAnnotations map[string]string `json:"routeAnnotations,omitempty"`
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	Backends []RouteBackend `json:"backends"`
	// Mirrors asynchronously copies matched live requests to shadow InferenceDeployments
	// via Gateway API HTTPRoute RequestMirror filters.
	// +kubebuilder:validation:MaxItems=8
	// +optional
	Mirrors []RouteMirrorBackend `json:"mirrors,omitempty"`
	// +optional
	FallbackDeploymentRef *ObjectRef `json:"fallbackDeploymentRef,omitempty"`
	// FallbackBackendKind selects whether fallbackDeploymentRef targets InferencePool (default) or Service.
	// +optional
	FallbackBackendKind RouteBackendKind `json:"fallbackBackendKind,omitempty"`
	// AutoFailover shifts 100% of HTTPRoute traffic to fallbackDeploymentRef when all primary
	// backends are Preempting, Degraded, Stopped, or have zero ready replicas (default true
	// when fallbackDeploymentRef is configured).
	// +optional
	AutoFailover *bool `json:"autoFailover,omitempty"`
}

// InferenceRouteStatus reports HTTPRoute sync status.
type InferenceRouteStatus struct {
	Phase              InferenceRoutePhase `json:"phase,omitempty"`
	Message            string              `json:"message,omitempty"`
	HTTPRouteName      string              `json:"httpRouteName,omitempty"`
	ActiveFailover     bool                `json:"activeFailover,omitempty"`
	ObservedGeneration int64               `json:"observedGeneration,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=iroute,categories=all
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Route",type=string,JSONPath=`.status.httpRouteName`
// +kubebuilder:printcolumn:name="Failover",type=boolean,JSONPath=`.status.activeFailover`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// InferenceRoute exposes logical models over Gateway API HTTPRoutes with weighted deployment pools and failover.
type InferenceRoute struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   InferenceRouteSpec   `json:"spec,omitempty"`
	Status InferenceRouteStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// InferenceRouteList contains a list of InferenceRoute.
type InferenceRouteList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []InferenceRoute `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &InferenceRoute{}, &InferenceRouteList{})
		return nil
	})
}
