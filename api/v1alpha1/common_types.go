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
	LabelFlavor = "infer.scclabs.dev/flavor"
	// LabelQueueName is the standard Kueue LocalQueue label.
	LabelQueueName = "kueue.x-k8s.io/queue-name"
	// LabelManagedBy identifies Kubernetes objects managed by InferSvc.
	LabelManagedBy = "app.kubernetes.io/managed-by"
	// LabelAppName is the standard Kubernetes application name label. External metering
	// reads it together with LabelAppComponent to attribute Pods to their InferenceService.
	LabelAppName = "app.kubernetes.io/name"
	// LabelAppComponent is the standard Kubernetes component label; its value is the
	// serving role ("serving", "prefill", "decode", "pd-router", "epp").
	LabelAppComponent = "app.kubernetes.io/component"
	// ManagedBy is the LabelManagedBy value written by InferSvc controllers.
	ManagedBy = "infersvc"
	// LabelService links workloads, Services, and EPP objects back to their InferenceService.
	LabelService = "infer.scclabs.dev/service"
	// LabelRole identifies the serving role ("serving", "canary", "prefill", "decode", "pd-router", "epp").
	LabelRole = "infer.scclabs.dev/role"
	// LabelPDRole identifies the disaggregated role ("prefill" or "decode") on Pods and Services.
	LabelPDRole = "infer.scclabs.dev/pd-role"
	// LabelPDRolePrefill marks Prefill pool pods in Disaggregated topology.
	LabelPDRolePrefill = "prefill"
	// LabelPDRoleDecode marks Decode pool pods in Disaggregated topology.
	LabelPDRoleDecode = "decode"
	// LabelServing marks Pods that accept external user traffic ("true").
	// Canary, LWS worker, isolated, and EPP Pods do not carry it.
	LabelServing = "infer.scclabs.dev/serving"
	// LabelServingValue is the LabelServing value that marks a Pod as accepting user traffic.
	LabelServingValue = "true"
	// LabelEngineWorker marks Pods running actual inference engine workers across every
	// topology (SingleNode, MultiNode LWS leader+worker, Disaggregated prefill+decode),
	// strictly excluding pd-router, canary, and EPP Pods.
	LabelEngineWorker = "infer.scclabs.dev/engine-worker"
	// LabelEngineWorkerValue is the LabelEngineWorker value stamped onto engine worker Pods.
	LabelEngineWorkerValue = "true"
	// LabelLWSNode distinguishes the two Pod templates of a MultiNode LeaderWorkerSet:
	// the leader runs the OpenAI API server and serves user traffic, while workers run
	// headless engine processes and must not be selected by the serving Service or
	// InferencePool (#59).
	LabelLWSNode = "infer.scclabs.dev/lws-node"
	// LabelLWSNodeLeader is the LabelLWSNode value for the LWS leader Pod.
	LabelLWSNodeLeader = "leader"
	// LabelLWSNodeWorker is the LabelLWSNode value for LWS worker Pods.
	LabelLWSNodeWorker = "worker"
	// LabelRevision records the revision hash on rollout deployments.
	LabelRevision = "infer.scclabs.dev/revision"
	// LabelIsolate marks a Pod isolated from serving traffic (e.g. due to hardware fault).
	LabelIsolate = "infer.scclabs.dev/isolated"
	// LabelAllowSecretMount opts a Secret into being mounted by InferenceService
	// credentialsSecretRef or volumes[].secretName when strict secret mount labels are enforced.
	LabelAllowSecretMount = "infer.scclabs.dev/allow-mount"
	// LabelShard tags resources with their deterministic shard index for shard-scoped informer filtering.
	LabelShard = "infer.scclabs.dev/shard"

	// AnnotationSpecHash records a deterministic content hash on managed resources so controllers
	// can skip redundant APIServer applies and reflection in steady state.
	AnnotationSpecHash = "infer.scclabs.dev/spec-hash"
	// AnnotationVisibility records the declared ModelRoute visibility onto the rendered HTTPRoute.
	AnnotationVisibility = "infer.scclabs.dev/visibility"
	// AnnotationAllowCrossNamespace opts a target InferenceService or ModelArtifact
	// into cross-namespace references when set to "true".
	AnnotationAllowCrossNamespace = "infer.scclabs.dev/allow-cross-namespace"
	// AnnotationAllowedNamespaces specifies a comma-separated allowlist of source
	// namespaces (or "*") permitted to reference this target resource across namespaces.
	AnnotationAllowedNamespaces = "infer.scclabs.dev/allowed-namespaces"
	// AnnotationLastActiveAt records an RFC3339 heartbeat timestamp written by an external
	// gateway or activator so idleStopSeconds can observe real request activity without
	// colliding on InferenceService /status updates.
	AnnotationLastActiveAt = "infer.scclabs.dev/last-active-at"
)

// ObjectRef identifies a namespaced Kubernetes object.
type ObjectRef struct {
	// Namespace defaults to the referencing resource's namespace when omitted.
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// Name of the target resource.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

// TypedObjectRef identifies a cluster-scoped (or typed) Kubernetes resource by optional
// API group and kind plus resource name.
type TypedObjectRef struct {
	// APIGroup selects the target resource API group (defaults to infer.scclabs.dev when empty).
	// +optional
	APIGroup string `json:"apiGroup,omitempty"`
	// Kind selects the target resource kind (defaults to ClusterInferenceFlavor when empty).
	// +optional
	Kind string `json:"kind,omitempty"`
	// Name of the target resource.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

// ExternalModelRef references a model managed by an external registry/catalog CRD
// (such as Kubeflow Model Registry, Fluid Dataset, or an optional platform ModelHub adapter).
type ExternalModelRef struct {
	// APIGroup optionally specifies the external model CRD API group.
	// +optional
	APIGroup string `json:"apiGroup,omitempty"`
	// Kind optionally specifies the external model CRD kind.
	// +optional
	Kind string `json:"kind,omitempty"`
	// Namespace optionally specifies the namespace of a namespaced external model object.
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// Name identifies the external model resource.
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// Version optionally pins a specific model version.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Version string `json:"version,omitempty"`
}

// RouteMatchSpec configures Gateway API HTTPRoute path/header matching and optional
// GAIE InferenceModelRewrite generation shared by InferenceService.spec.expose and ModelRoute.
type RouteMatchSpec struct {
	// PathPrefix sets the Gateway API PathPrefix match value (default "/v1").
	// +kubebuilder:default="/v1"
	// +optional
	PathPrefix string `json:"pathPrefix,omitempty"`
	// ModelHeaderName sets the HTTP header key used to match logical model names.
	// Empty inherits the manager's --default-model-header (default "X-Gateway-Model-Name").
	// Set to "-" to omit header matching (for dedicated hostnames or path prefixes).
	// +optional
	ModelHeaderName string `json:"modelHeaderName,omitempty"`
	// EmitInferenceModelRewrite renders a GAIE InferenceModelRewrite resource alongside
	// the HTTPRoute when true.
	// +optional
	EmitInferenceModelRewrite bool `json:"emitInferenceModelRewrite,omitempty"`
}

// ModelRef locates model weights via an OCI ImageVolume (ociImage), a direct PVC
// (optionally selecting a training checkpoint subdirectory), a remote storageUri,
// or an optional external model catalog reference (externalRef or legacy name/version).
type ModelRef struct {
	// OCIImage mounts an OCI model artifact directly via Kubernetes native ImageVolume,
	// avoiding init-container downloads and duplicate EmptyDir copies.
	// +optional
	OCIImage string `json:"ociImage,omitempty"`
	// OCIImagePullPolicy controls the kubelet pull policy for OCIImage (default IfNotPresent).
	// +optional
	OCIImagePullPolicy corev1.PullPolicy `json:"ociImagePullPolicy,omitempty"`
	// ExternalRef locates model weights via a pluggable external model registry adapter.
	// +optional
	ExternalRef *ExternalModelRef `json:"externalRef,omitempty"`
	// Namespace containing a namespaced external model or PVC.
	// Defaults to the InferenceService namespace.
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// Name references an external model catalog entry when an external model adapter is enabled.
	// +optional
	Name string `json:"name,omitempty"`
	// Version selects a specific external model version when Name is used.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Version string `json:"version,omitempty"`
	// PVCName mounts an existing PVC directly without requiring ModelHub CRDs.
	// +optional
	PVCName string `json:"pvcName,omitempty"`
	// SubPath specifies a directory inside the resolved CAS/PVC volume.
	// +optional
	SubPath string `json:"subPath,omitempty"`
	// CheckpointSubPath appends a training checkpoint subdirectory (e.g. "step-1200")
	// under SubPath on a shared PVC, enabling direct checkpoint hot-switching without
	// repackaging into ModelHub.
	// +optional
	CheckpointSubPath string `json:"checkpointSubPath,omitempty"`
	// MountPath overrides the default /models mount path inside engine containers.
	// +optional
	MountPath string `json:"mountPath,omitempty"`
	// StorageURI specifies a remote model source (e.g. s3://..., hf://..., gs://...)
	// fetched by an init container when neither ModelHub name nor pvcName is set.
	// +optional
	StorageURI string `json:"storageUri,omitempty"`
	// CredentialsSecretRef names a Secret in the same namespace mounted read-only into
	// the model-fetcher init container at /var/run/model-credentials.
	// +optional
	CredentialsSecretRef string `json:"credentialsSecretRef,omitempty"`
	// FetcherImage overrides the default model-fetcher init container image.
	// +optional
	FetcherImage string `json:"fetcherImage,omitempty"`
}

// RDMAMode values select how worker Pods attach the RDMA fabric. The names
// match workspace InstanceType spec.rdma.mode.
const (
	// RDMAModeHostNetwork shares the host network namespace (opt-in only; denied for direct tenant
	// specs by default unless allowed by SecurityPolicy or expanded via a cluster-scoped InstanceType).
	RDMAModeHostNetwork = "HostNetwork"
	// RDMAModeMultus attaches a secondary CNI through pod annotations.
	RDMAModeMultus = "Multus"
	// RDMAModeIB injects the extended resource only and leaves networking alone.
	RDMAModeIB = "IB"
)

// AcceleratorSpec declares vendor-neutral accelerator compute resources and optional
// Kubernetes Dynamic Resource Allocation (DRA) claim wiring.
type AcceleratorSpec struct {
	// ResourceName selects the Kubernetes extended resource name (default "nvidia.com/gpu",
	// or e.g. "amd.com/gpu", "huawei.com/Ascend910", "google.com/tpu").
	// +kubebuilder:default="nvidia.com/gpu"
	// +optional
	ResourceName string `json:"resourceName,omitempty"`
	// Count sets the number of accelerators requested per worker Pod.
	// +kubebuilder:validation:Minimum=0
	Count int32 `json:"count"`
	// ProductLabelKey explicitly names the node product selector label key
	// (e.g. "nvidia.com/gpu.product" or "amd.com/gpu.product"). No implicit label is
	// inferred when omitted.
	// +optional
	ProductLabelKey string `json:"productLabelKey,omitempty"`
	// ProductLabelValue sets the node product selector label value paired with ProductLabelKey.
	// +optional
	ProductLabelValue string `json:"productLabelValue,omitempty"`
	// ResourceClaimTemplateName wires a Kubernetes DRA ResourceClaimTemplate onto worker Pods.
	// +optional
	ResourceClaimTemplateName string `json:"resourceClaimTemplateName,omitempty"`
}

// NetworkDeviceSpec declares vendor-neutral high-speed fabric resources (IB, RoCE, EFA, etc.).
type NetworkDeviceSpec struct {
	// ResourceName selects the extended network device resource (default "rdma/hca",
	// or e.g. "vpc.amazonaws.com/efa").
	// +kubebuilder:default="rdma/hca"
	// +optional
	ResourceName string `json:"resourceName,omitempty"`
	// Count sets the number of fabric devices requested per worker Pod.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Count int32 `json:"count,omitempty"`
	// Mode selects how the fabric attaches to worker Pods: IB (secure default), Multus, or HostNetwork.
	// +kubebuilder:validation:Enum=HostNetwork;Multus;IB
	// +optional
	Mode string `json:"mode,omitempty"`
	// Annotations carries Multus CNI Pod annotations when Mode is Multus.
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
	// EnvOverrides injects fabric-specific environment variables (replacing default NCCL_* hints).
	// +optional
	EnvOverrides map[string]string `json:"envOverrides,omitempty"`
}

// WorkerResources declares the per-worker compute, accelerator, high-speed fabric, and /dev/shm shape.
type WorkerResources struct {
	// Accelerator configures vendor-neutral accelerator resources (takes precedence over legacy GPUs/GPUModel).
	// +optional
	Accelerator *AcceleratorSpec `json:"accelerator,omitempty"`
	// NetworkDevice configures vendor-neutral high-speed fabric devices (takes precedence over legacy RDMA fields).
	// +optional
	NetworkDevice *NetworkDeviceSpec `json:"networkDevice,omitempty"`
	// +optional
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	GPUs int32 `json:"gpus,omitempty"`
	// +optional
	GPUModel string `json:"gpuModel,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	RDMAHCA int32 `json:"rdmaHCA,omitempty"`
	// RDMAMode selects how the RDMA fabric reaches worker Pods: IB
	// (secure default when empty), Multus, or HostNetwork. spec.instanceTypeRef fills it from
	// the flavor's rdma.mode when unset.
	// +optional
	// +kubebuilder:validation:Enum=HostNetwork;Multus;IB
	RDMAMode string `json:"rdmaMode,omitempty"`
	// RDMAAnnotations are Pod annotations the Multus CNI needs, inherited from
	// the flavor's rdma.annotations. They only apply when RDMAMode is Multus.
	// +optional
	RDMAAnnotations map[string]string `json:"rdmaAnnotations,omitempty"`
	// +optional
	// +kubebuilder:default="8"
	CPU string `json:"cpu,omitempty"`
	// +optional
	// +kubebuilder:default="32Gi"
	Memory string `json:"memory,omitempty"`
	// ShmRatio sets /dev/shm size relative to Memory (default "0.5").
	// +optional
	ShmRatio string `json:"shmRatio,omitempty"`
}
