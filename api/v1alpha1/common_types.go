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

import corev1 "k8s.io/api/core/v1"

const (
	// LabelFlavor stamps the resolved cluster compute flavor name onto Pods.
	LabelFlavor = "inference.scclabs.dev/flavor"
	// LabelQueueName is the standard Kueue LocalQueue label.
	LabelQueueName = "kueue.x-k8s.io/queue-name"
	// LabelManagedBy identifies Kubernetes objects managed by Inference controllers.
	LabelManagedBy = "app.kubernetes.io/managed-by"
	// LabelAppName is the standard Kubernetes application name label. External metering
	// reads it together with LabelAppComponent to attribute Pods to their InferenceDeployment.
	LabelAppName = "app.kubernetes.io/name"
	// LabelAppComponent is the standard Kubernetes component label; its value is the
	// serving role name (e.g. "serving", "prefill", "decode", "router", "epp").
	LabelAppComponent = "app.kubernetes.io/component"
	// ManagedBy is the LabelManagedBy value written by Inference controllers.
	ManagedBy = "inference"
	// LabelDeployment links workloads, Services, and EPP objects back to their InferenceDeployment.
	LabelDeployment = "inference.scclabs.dev/deployment"
	// LabelRole identifies the role name (e.g. "serving", "prefill", "decode", "router", "epp").
	LabelRole = "inference.scclabs.dev/role"
	// LabelRoleKind identifies the normalized role kind ("serving", "prefill", "decode", "router", "worker", "epp").
	LabelRoleKind = "inference.scclabs.dev/role-kind"
	// LabelPDRole identifies the disaggregated role ("prefill" or "decode") on Pods and Services.
	LabelPDRole = "inference.scclabs.dev/pd-role"
	// LabelPDRolePrefill marks Prefill pool pods in disaggregated deployments.
	LabelPDRolePrefill = "prefill"
	// LabelPDRoleDecode marks Decode pool pods in disaggregated deployments.
	LabelPDRoleDecode = "decode"
	// LabelServing marks Pods that accept external user traffic ("true").
	// LWS worker, prefill, worker, isolated, and EPP Pods do not carry it.
	LabelServing = "inference.scclabs.dev/serving"
	// LabelServingValue is the LabelServing value that marks a Pod as accepting user traffic.
	LabelServingValue = "true"
	// LabelEngineWorker marks Pods running actual inference engine workers across every
	// topology (SingleNode, MultiNode LWS leader+worker, Disaggregated prefill+decode+worker),
	// strictly excluding Router and EPP Pods.
	LabelEngineWorker = "inference.scclabs.dev/engine-worker"
	// LabelEngineWorkerValue is the LabelEngineWorker value stamped onto engine worker Pods.
	LabelEngineWorkerValue = "true"
	// LabelLWSNode distinguishes the two Pod templates of a MultiNode LeaderWorkerSet:
	// the leader runs the OpenAI API server and serves user traffic, while workers run
	// headless engine processes and must not be selected by the serving Service or
	// InferencePool.
	LabelLWSNode = "inference.scclabs.dev/lws-node"
	// LabelLWSNodeLeader is the LabelLWSNode value for the LWS leader Pod.
	LabelLWSNodeLeader = "leader"
	// LabelLWSNodeWorker is the LabelLWSNode value for LWS worker Pods.
	LabelLWSNodeWorker = "worker"
	// LabelRevision records the revision hash on workload deployments.
	LabelRevision = "inference.scclabs.dev/revision"
	// LabelIsolate marks a Pod isolated from serving traffic (e.g. due to hardware fault).
	LabelIsolate = "inference.scclabs.dev/isolated"
	// LabelAllowSecretMount opts a Secret into being mounted by InferenceDeployment
	// credentialsSecretRef or volumes[].secret.secretName when strict secret mount labels are enforced.
	LabelAllowSecretMount = "inference.scclabs.dev/allow-mount"
	// LabelShard tags resources with their deterministic shard index for shard-scoped informer filtering.
	LabelShard = "inference.scclabs.dev/shard"

	// AnnotationSpecHash records a deterministic content hash on managed resources so controllers
	// can skip redundant APIServer applies and reflection in steady state.
	AnnotationSpecHash = "inference.scclabs.dev/spec-hash"
	// AnnotationAllowCrossNamespace opts a target InferenceDeployment or external model object
	// into cross-namespace references when set to "true".
	AnnotationAllowCrossNamespace = "inference.scclabs.dev/allow-cross-namespace"
	// AnnotationAllowedNamespaces specifies a comma-separated allowlist of source
	// namespaces (or "*") permitted to reference this target resource across namespaces.
	AnnotationAllowedNamespaces = "inference.scclabs.dev/allowed-namespaces"
	// AnnotationLastActiveAt records an RFC3339 heartbeat timestamp written by an external
	// gateway or activator so idleStopSeconds can observe real request activity without
	// colliding on InferenceDeployment /status updates.
	AnnotationLastActiveAt = "inference.scclabs.dev/last-active-at"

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

// TypedObjectRef identifies a cluster-scoped (or typed) Kubernetes resource by optional
// API group and kind plus resource name.
type TypedObjectRef struct {
	// APIGroup selects the target resource API group (defaults to inference.scclabs.dev when empty).
	// +optional
	// +kubebuilder:validation:MaxLength=253
	APIGroup string `json:"apiGroup,omitempty"`
	// Kind selects the target resource kind (defaults to ClusterInferenceFlavor when empty).
	// +optional
	// +kubebuilder:validation:MaxLength=63
	Kind string `json:"kind,omitempty"`
	// Name of the target resource.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
}

// ExternalModelRef references a model managed by an external registry/catalog CRD
// (such as Kubeflow Model Registry, Fluid Dataset, or an optional platform adapter).
type ExternalModelRef struct {
	// APIGroup optionally specifies the external model CRD API group.
	// +optional
	// +kubebuilder:validation:MaxLength=253
	APIGroup string `json:"apiGroup,omitempty"`
	// Kind optionally specifies the external model CRD kind.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	Kind string `json:"kind,omitempty"`
	// Namespace optionally specifies the namespace of a namespaced external model object.
	// +optional
	// +kubebuilder:validation:MaxLength=63
	Namespace string `json:"namespace,omitempty"`
	// Name identifies the external model resource.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`
	// Version optionally pins a specific model version.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Version string `json:"version,omitempty"`
}

// RouteMatchSpec configures Gateway API HTTPRoute path/header matching and optional
// GAIE InferenceModelRewrite generation shared by InferenceDeployment.spec.expose and InferenceRoute.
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

// PVCModelSource locates model weights on a PersistentVolumeClaim in the deployment namespace.
type PVCModelSource struct {
	// ClaimName names an existing PersistentVolumeClaim mounted read-only into worker Pods.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	ClaimName string `json:"claimName"`
	// SubPath specifies an optional directory inside the PVC.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	SubPath string `json:"subPath,omitempty"`
	// CheckpointSubPath appends a training checkpoint subdirectory (e.g. "step-1200")
	// under SubPath on a shared PVC, enabling direct checkpoint hot-switching.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	CheckpointSubPath string `json:"checkpointSubPath,omitempty"`
}

// ModelSource locates model weights via a native OCI ImageVolume (ociImage), a direct
// PersistentVolumeClaim (pvc), a remote storageUri, or a pluggable external registry (externalRef).
type ModelSource struct {
	// OCIImage mounts an OCI model artifact directly via Kubernetes native ImageVolume,
	// avoiding init-container downloads and duplicate EmptyDir copies.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	OCIImage string `json:"ociImage,omitempty"`
	// OCIImagePullPolicy controls the kubelet pull policy for OCIImage (default IfNotPresent).
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	// +optional
	OCIImagePullPolicy corev1.PullPolicy `json:"ociImagePullPolicy,omitempty"`
	// PVC mounts model weights directly from an existing PersistentVolumeClaim.
	// +optional
	PVC *PVCModelSource `json:"pvc,omitempty"`
	// StorageURI specifies a remote model source (e.g. s3://..., hf://..., gs://...)
	// fetched by a storage initializer initContainer when neither ociImage nor pvc is set.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	StorageURI string `json:"storageUri,omitempty"`
	// CredentialsSecretRef names a Secret in the same namespace mounted read-only into
	// the storage initializer initContainer at /var/run/model-credentials.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	CredentialsSecretRef string `json:"credentialsSecretRef,omitempty"`
	// FetcherImage overrides the default storage initializer initContainer image.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	FetcherImage string `json:"fetcherImage,omitempty"`
	// ExternalRef locates model weights via a pluggable external model registry adapter.
	// +optional
	ExternalRef *ExternalModelRef `json:"externalRef,omitempty"`
	// SubPath optionally appends a subdirectory when ExternalRef or OCIImage is used.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	SubPath string `json:"subPath,omitempty"`
	// MountPath overrides the default /models mount path inside engine containers.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	MountPath string `json:"mountPath,omitempty"`
}

// RDMAMode values select how worker Pods attach high-speed network fabrics.
const (
	// RDMAModeHostNetwork shares the host network namespace (opt-in only; denied for direct tenant
	// specs by default unless allowed by SecurityPolicy or expanded via a cluster-scoped flavor).
	RDMAModeHostNetwork = "HostNetwork"
	// RDMAModeMultus attaches a secondary CNI through pod annotations.
	RDMAModeMultus = "Multus"
	// RDMAModeIB injects the extended resource only and leaves networking alone.
	RDMAModeIB = "IB"
)
