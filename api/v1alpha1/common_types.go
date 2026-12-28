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

const (
	// LabelQueueName is the standard Kueue LocalQueue label.
	LabelQueueName = "kueue.x-k8s.io/queue-name"
	// LabelManagedBy identifies Kubernetes objects managed by Inference controllers.
	LabelManagedBy = "app.kubernetes.io/managed-by"
	// LabelAppName is the standard Kubernetes application name label. External metering
	// reads it together with LabelAppComponent to attribute Pods to their InferenceDeployment.
	LabelAppName = "app.kubernetes.io/name"
	// LabelAppComponent is the standard Kubernetes component label; its value is the
	// role name (e.g. "serving", "prefill", "decode", "router", "epp").
	LabelAppComponent = "app.kubernetes.io/component"
	// ManagedBy is the LabelManagedBy value written by Inference controllers.
	ManagedBy = "inference"
	// LabelDeployment links workloads, Services, and EPP objects back to their InferenceDeployment.
	LabelDeployment = "inference.scclabs.dev/deployment"
	// LabelRole identifies the role name (e.g. "serving", "prefill", "decode", "router", "epp").
	LabelRole = "inference.scclabs.dev/role"
	// LabelServing marks Pods that accept primary inference traffic ("true").
	// LWS headless worker, non-ingress role, isolated, and EPP Pods do not carry it.
	LabelServing = "inference.scclabs.dev/serving"
	// LabelServingValue is the LabelServing value that marks a Pod as accepting user traffic.
	LabelServingValue = "true"
	// LabelEngineWorker marks all workload Pods rendered from spec.roles[] across every
	// topology (Deployment and LeaderWorkerSet leader+worker), strictly excluding EPP Pods.
	LabelEngineWorker = "inference.scclabs.dev/engine-worker"
	// LabelEngineWorkerValue is the LabelEngineWorker value stamped onto workload Pods.
	LabelEngineWorkerValue = "true"
	// LabelLWSNode distinguishes the two Pod templates of a MultiNode LeaderWorkerSet:
	// the leader accepts ingress/role Service traffic, while workers run headless processes.
	LabelLWSNode = "inference.scclabs.dev/lws-node"
	// LabelLWSNodeLeader is the LabelLWSNode value for the LWS leader Pod.
	LabelLWSNodeLeader = "leader"
	// LabelLWSNodeWorker is the LabelLWSNode value for LWS worker Pods.
	LabelLWSNodeWorker = "worker"
	// LabelRevision records the deterministic Pod template revision hash on workloads.
	LabelRevision = "inference.scclabs.dev/revision"
	// LabelIsolate marks a Pod isolated from serving traffic (e.g. due to node hardware fault).
	LabelIsolate = "inference.scclabs.dev/isolated"
	// LabelAllowSecretMount opts a Secret into being mounted by InferenceDeployment
	// when strict secret mount labels are enforced.
	LabelAllowSecretMount = "inference.scclabs.dev/allow-mount"
	// LabelAuthCredentials opts an Opaque Secret into gateway ext_authz credential watching
	// (e.g. gateway-authz --secret-label-selector=auth.scclabs.dev/credentials=true).
	LabelAuthCredentials = "auth.scclabs.dev/credentials"

	// AnnotationAuthMode selects the gateway ext_authz authentication mode ("bearer" or "basic") on an HTTPRoute.
	AnnotationAuthMode = "auth.scclabs.dev/mode"
	// AnnotationAuthSecret names the same-namespace Secret referenced by gateway ext_authz.
	AnnotationAuthSecret = "auth.scclabs.dev/secret"
	// AnnotationAuthStripAuthorization controls upstream removal of Authorization / X-Api-Key headers.
	AnnotationAuthStripAuthorization = "auth.scclabs.dev/strip-authorization"

	// AnnotationSpecHash records a deterministic content hash on managed resources so controllers
	// can skip redundant APIServer applies in steady state.
	AnnotationSpecHash = "inference.scclabs.dev/spec-hash"

	// EventReasonSuspectedNodeFault is the standard Warning Event reason emitted with a
	// Related Node reference when host hardware faults impact workload Pods.
	EventReasonSuspectedNodeFault = "SuspectedNodeFault"
)

// ObjectRef identifies a namespaced Kubernetes object.
type ObjectRef struct {
	// Namespace defaults to the referencing resource's namespace when omitted.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace,omitempty"`
	// Name of the target resource.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
}

// ExposeAuthMode selects the gateway ext_authz authentication scheme rendered onto
// the generated HTTPRoute via auth.scclabs.dev/* annotations.
// +kubebuilder:validation:Enum=Bearer;Basic
type ExposeAuthMode string

const (
	// ExposeAuthModeBearer enables Bearer token / X-Api-Key authentication (OpenAI compatible).
	ExposeAuthModeBearer ExposeAuthMode = "Bearer"
	// ExposeAuthModeBasic enables HTTP Basic authentication.
	ExposeAuthModeBasic ExposeAuthMode = "Basic"
)

// RouteMatchSpec configures Gateway API HTTPRoute path/header matching and optional
// GAIE InferenceModelRewrite generation for InferenceDeployment.spec.expose.
type RouteMatchSpec struct {
	// PathPrefix sets the Gateway API PathPrefix match value (default "/v1").
	// +kubebuilder:default="/v1"
	// +kubebuilder:validation:MaxLength=256
	// +optional
	PathPrefix string `json:"pathPrefix,omitempty"`
	// ModelHeaderName sets the HTTP header key used to match logical model names.
	// Empty inherits the manager's --default-model-header (default "X-Gateway-Model-Name").
	// Set to "-" to omit header matching (for dedicated hostnames or path prefixes).
	// +kubebuilder:validation:MaxLength=128
	// +optional
	ModelHeaderName string `json:"modelHeaderName,omitempty"`
	// EmitInferenceModelRewrite renders a GAIE InferenceModelRewrite resource alongside
	// the HTTPRoute when true.
	// +optional
	EmitInferenceModelRewrite bool `json:"emitInferenceModelRewrite,omitempty"`
}
