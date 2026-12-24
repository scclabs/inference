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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// CapacityPolicy controls preemption toleration, Surge-before-Evict defaults, and
// host-node preemption observation.
// +kubebuilder:validation:Enum=Guaranteed;Preemptible
type CapacityPolicy string

const (
	CapacityPolicyGuaranteed  CapacityPolicy = "Guaranteed"
	CapacityPolicyPreemptible CapacityPolicy = "Preemptible"
)

// EngineType names an inference engine profile (e.g. "vllm", "vllm-mp", "sglang",
// "triton", "custom", or a custom profile registered via EngineProfileRegistry).
type EngineType string

const (
	EngineVLLM   EngineType = "vllm"
	EngineVLLMMP EngineType = "vllm-mp"
	EngineSGLang EngineType = "sglang"
	EngineTriton EngineType = "triton"
	EngineCustom EngineType = "custom"
)

// TopologyMode describes the effective compiled topology of a role or deployment.
// +kubebuilder:validation:Enum=Auto;SingleNode;MultiNode;Disaggregated
type TopologyMode string

const (
	TopologyAuto          TopologyMode = "Auto"
	TopologySingleNode    TopologyMode = "SingleNode"
	TopologyMultiNode     TopologyMode = "MultiNode"
	TopologyDisaggregated TopologyMode = "Disaggregated"
)

// RoleKind classifies a role's serving and disaggregation behavior within spec.roles[].
// +kubebuilder:validation:Enum=Serving;Prefill;Decode;Router;Worker
type RoleKind string

const (
	// RoleKindServing serves user inference traffic directly (SingleNode or MultiNode LWS).
	RoleKindServing RoleKind = "Serving"
	// RoleKindPrefill executes prefill computation in a disaggregated deployment
	// (never carries inference.scclabs.dev/serving=true).
	RoleKindPrefill RoleKind = "Prefill"
	// RoleKindDecode executes decode generation in a disaggregated deployment
	// (carries serving=true unless a Router role is present).
	RoleKindDecode RoleKind = "Decode"
	// RoleKindRouter runs a data-plane coordinator fronting Prefill/Decode roles
	// (not an engine worker; carries serving=true).
	RoleKindRouter RoleKind = "Router"
	// RoleKindWorker runs an auxiliary engine role (e.g. multimodal Encoder or Draft model)
	// included in <name>-workers headless discovery without directly serving external traffic.
	RoleKindWorker RoleKind = "Worker"
)

// RoleWorkloadMode controls whether a role compiles to Deployment or LeaderWorkerSet.
// +kubebuilder:validation:Enum=Auto;SingleNode;MultiNode
type RoleWorkloadMode string

const (
	RoleWorkloadAuto       RoleWorkloadMode = "Auto"
	RoleWorkloadSingleNode RoleWorkloadMode = "SingleNode"
	RoleWorkloadMultiNode  RoleWorkloadMode = "MultiNode"
)

// KVCacheRoutingMode selects llm-d EPP KV-cache awareness mode.
// +kubebuilder:validation:Enum=Heuristic;PreciseEvents
type KVCacheRoutingMode string

const (
	KVCacheRoutingHeuristic     KVCacheRoutingMode = "Heuristic"
	KVCacheRoutingPreciseEvents KVCacheRoutingMode = "PreciseEvents"
)

// EPPMode selects Dedicated per-deployment EPP or Disabled direct Service routing.
// +kubebuilder:validation:Enum=Dedicated;Disabled
type EPPMode string

const (
	EPPModeDedicated EPPMode = "Dedicated"
	EPPModeDisabled  EPPMode = "Disabled"
)

// PodSecurityContextSpec exposes only safe UID/GID identity controls (compatible with PSA restricted).
type PodSecurityContextSpec struct {
	// RunAsUser sets the UID for workload containers.
	// +kubebuilder:validation:Minimum=0
	// +optional
	RunAsUser *int64 `json:"runAsUser,omitempty"`
	// RunAsGroup sets the primary GID for workload containers.
	// +kubebuilder:validation:Minimum=0
	// +optional
	RunAsGroup *int64 `json:"runAsGroup,omitempty"`
	// FSGroup sets the supplemental filesystem group for mounted volumes.
	// +kubebuilder:validation:Minimum=0
	// +optional
	FSGroup *int64 `json:"fsGroup,omitempty"`
	// RunAsNonRoot requires containers to run as a non-root user.
	// +optional
	RunAsNonRoot *bool `json:"runAsNonRoot,omitempty"`
}

// TCPSocketProbeSpec checks readiness by opening a TCP connection on Port.
type TCPSocketProbeSpec struct {
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
}

// HTTPGetProbeSpec checks readiness by issuing an HTTP(S) GET request.
type HTTPGetProbeSpec struct {
	// +kubebuilder:default="/"
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^/[^ ]*$`
	// +optional
	Path string `json:"path,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
	// +kubebuilder:validation:Enum=HTTP;HTTPS
	// +optional
	Scheme corev1.URIScheme `json:"scheme,omitempty"`
}

// ExecProbeSpec checks readiness by executing Command directly as argv (not via shell).
type ExecProbeSpec struct {
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	Command []string `json:"command"`
}

// ReadyCheckSpec defines a restricted startup probe for native sidecar containers so the
// engine container starts only after the sidecar is ready.
// +kubebuilder:validation:XValidation:rule="(has(self.tcpSocket) ? 1 : 0) + (has(self.httpGet) ? 1 : 0) + (has(self.exec) ? 1 : 0) == 1",message="readyCheck must specify exactly one of tcpSocket, httpGet, or exec"
type ReadyCheckSpec struct {
	// +optional
	TCPSocket *TCPSocketProbeSpec `json:"tcpSocket,omitempty"`
	// +optional
	HTTPGet *HTTPGetProbeSpec `json:"httpGet,omitempty"`
	// +optional
	Exec *ExecProbeSpec `json:"exec,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=600
	// +optional
	InitialDelaySeconds int32 `json:"initialDelaySeconds,omitempty"`
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=60
	// +optional
	PeriodSeconds int32 `json:"periodSeconds,omitempty"`
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=30
	// +optional
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=360
	// +optional
	FailureThreshold int32 `json:"failureThreshold,omitempty"`
}

// InferProbeSpec configures one HTTP health probe for the engine container.
type InferProbeSpec struct {
	// Enabled toggles this probe. When omitted, defaults depend on probe type.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// Path overrides the default HTTP health endpoint path.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	Path string `json:"path,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	InitialDelaySeconds int32 `json:"initialDelaySeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +optional
	PeriodSeconds int32 `json:"periodSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +optional
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +optional
	FailureThreshold int32 `json:"failureThreshold,omitempty"`
}

// InferProbesSpec groups startup, readiness, and liveness probe overrides.
type InferProbesSpec struct {
	// +optional
	Startup *InferProbeSpec `json:"startup,omitempty"`
	// +optional
	Readiness *InferProbeSpec `json:"readiness,omitempty"`
	// +optional
	Liveness *InferProbeSpec `json:"liveness,omitempty"`
}

// PortExposeTarget selects which pods receive traffic from an exposed port Service.
// +kubebuilder:validation:Enum=Leader;All
type PortExposeTarget string

const (
	// PortExposeTargetLeader routes Service traffic to leader/rank-0 pods (or all pods on SingleNode).
	PortExposeTargetLeader PortExposeTarget = "Leader"
	// PortExposeTargetAll load-balances Service traffic across all replicas/workers of the role.
	PortExposeTargetAll PortExposeTarget = "All"
)

// ContainerPortSpec declares a container port and optionally creates a ClusterIP Service
// exposing it (e.g. metrics, control plane, profiling, or RL weight sync).
// +kubebuilder:validation:XValidation:rule="!has(self.exposeTarget) || (has(self.expose) && self.expose)",message="exposeTarget requires expose=true"
type ContainerPortSpec struct {
	// Name uniquely identifies the port (RFC-1123 label, <=15 chars).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=15
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`
	// ContainerPort is the TCP/UDP port number inside the container (1-65535).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	ContainerPort int32 `json:"containerPort"`
	// Protocol defaults to TCP.
	// +kubebuilder:validation:Enum=TCP;UDP;SCTP
	// +optional
	Protocol corev1.Protocol `json:"protocol,omitempty"`
	// AppProtocol optionally names the application protocol (e.g. "http", "https", "grpc", "tcp"),
	// propagated to ServicePort.appProtocol and used as the URL scheme in status.endpoints[].
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9.+]*[a-z0-9])?$`
	// +optional
	AppProtocol string `json:"appProtocol,omitempty"`
	// Expose creates a dedicated ClusterIP Service for this port and reports it in status.endpoints[].
	// +optional
	Expose bool `json:"expose,omitempty"`
	// ExposeTarget selects Leader (default) or All pods of the role when Expose is true.
	// +optional
	ExposeTarget PortExposeTarget `json:"exposeTarget,omitempty"`
}

// EffectiveExposeTarget returns All only when explicitly requested, otherwise Leader.
func (p ContainerPortSpec) EffectiveExposeTarget() PortExposeTarget {
	if p.ExposeTarget == PortExposeTargetAll {
		return PortExposeTargetAll
	}
	return PortExposeTargetLeader
}

// ParallelismSpec configures tensor/pipeline/expert parallelism for a role.
type ParallelismSpec struct {
	// TP is the tensor parallel size (default 1).
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	TP int32 `json:"tp,omitempty"`
	// PP is the pipeline parallel size (default 1).
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	PP int32 `json:"pp,omitempty"`
	// ExpertParallel enables MoE expert parallelism (e.g. vLLM --enable-expert-parallel).
	// +optional
	ExpertParallel bool `json:"expertParallel,omitempty"`
	// GroupSize optionally overrides the derived LeaderWorkerSet group size (>=2) when
	// accelerator counts are injected externally by a Mutating Webhook.
	// +kubebuilder:validation:Minimum=2
	// +optional
	GroupSize *int32 `json:"groupSize,omitempty"`
}

// RoleSpec defines one workload role inside an InferenceDeployment (single-role or
// heterogeneous multi-role such as Prefill/Decode/Router/Encoder/Draft).
// +kubebuilder:validation:XValidation:rule="self.name != 'epp'",message="role.name 'epp' is reserved by the operator"
// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="role.script is mutually exclusive with role.command and role.args"
// +kubebuilder:validation:XValidation:rule="!has(self.workingDir) || size(self.workingDir) == 0 || (self.workingDir.startsWith('/') && !self.workingDir.split('/').exists(seg, seg == '..'))",message="role.workingDir must be an absolute path without '..'"
// +kubebuilder:validation:XValidation:rule="!has(self.resources) || self.resources.all(k, !k.startsWith('hugepages-'))",message="role.resources cannot request hugepages-*"
// +kubebuilder:validation:XValidation:rule="!has(self.podLabels) || self.podLabels.all(k, !k.startsWith('kueue.x-k8s.io/') && !k.startsWith('inference.scclabs.dev/') && !k.startsWith('app.kubernetes.io/') && !k.startsWith('leaderworkerset.x-k8s.io/'))",message="role.podLabels cannot use reserved kueue.x-k8s.io/, inference.scclabs.dev/, app.kubernetes.io/, or leaderworkerset.x-k8s.io/ prefixes"
// +kubebuilder:validation:XValidation:rule="!has(self.podAnnotations) || self.podAnnotations.all(k, !k.startsWith('kueue.x-k8s.io/') && !k.startsWith('inference.scclabs.dev/') && !k.startsWith('leaderworkerset.x-k8s.io/'))",message="role.podAnnotations cannot use reserved kueue.x-k8s.io/, inference.scclabs.dev/, or leaderworkerset.x-k8s.io/ prefixes"
// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each role.envFrom entry must set exactly one of configMapRef or secretRef"
// +kubebuilder:validation:XValidation:rule="(!has(self.kind) || self.kind != 'Router') || (!has(self.workloadMode) || self.workloadMode != 'MultiNode')",message="Router role cannot use workloadMode MultiNode"
type RoleSpec struct {
	// Name uniquely identifies the role (DNS-1123 label, <=24 chars).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=24
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Kind classifies the role's traffic and disaggregation behavior (default Serving).
	// +kubebuilder:default=Serving
	// +optional
	Kind RoleKind `json:"kind,omitempty"`

	// WorkloadMode selects Auto (default), SingleNode (Deployment), or MultiNode (LeaderWorkerSet).
	// +kubebuilder:default=Auto
	// +optional
	WorkloadMode RoleWorkloadMode `json:"workloadMode,omitempty"`

	// Replicas is the desired replica count (Deployment Pods or LWS groups; default 1).
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	// +optional
	Replicas int32 `json:"replicas,omitempty"`

	// Parallelism configures tensor/pipeline/expert parallelism for this role.
	// +optional
	Parallelism *ParallelismSpec `json:"parallelism,omitempty"`

	// FlavorRef optionally overrides top-level spec.flavorRef for this role
	// (expanded strictly in memory without mutating user spec).
	// +optional
	FlavorRef *TypedObjectRef `json:"flavorRef,omitempty"`

	// Image optionally overrides spec.engine.image for this role (e.g. dedicated P/D router image).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +optional
	Image string `json:"image,omitempty"`

	// Command sets Kubernetes-native exec argv for this role (mutually exclusive with script).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Command []string `json:"command,omitempty"`

	// Args overrides container args for this role (mutually exclusive with script).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	// +optional
	Args []string `json:"args,omitempty"`

	// Script runs a non-login POSIX shell script for this role (mutually exclusive with command/args).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	// +optional
	Script string `json:"script,omitempty"`

	// ExtraArgs appends role-specific CLI arguments to generated or inherited engine args.
	// +kubebuilder:validation:MaxItems=128
	// +optional
	ExtraArgs []string `json:"extraArgs,omitempty"`

	// WorkingDir overrides spec.engine.workingDir for this role.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	WorkingDir string `json:"workingDir,omitempty"`

	// Resources merges per-role Kubernetes ResourceList keys over spec.resources and renders
	// symmetrically into container Requests == Limits (Guaranteed QoS).
	// Omitting accelerator keys creates a CPU-only role unless flavorRef or an external webhook supplies them.
	// +kubebuilder:validation:MaxProperties=12
	// +optional
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources,omitempty"`

	// ResourceClaimTemplateName wires a Kubernetes DRA ResourceClaimTemplate onto this role's Pods.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ResourceClaimTemplateName string `json:"resourceClaimTemplateName,omitempty"`

	// ShmRatio overrides /dev/shm size relative to Memory for this role (default "0.5").
	// +optional
	ShmRatio string `json:"shmRatio,omitempty"`

	// RDMA explicitly enables or disables high-speed fabric attachment for this role, overriding spec.rdma.
	// +optional
	RDMA *bool `json:"rdma,omitempty"`

	// RDMAMode selects IB (default), Multus, or HostNetwork for this role (overrides spec.rdmaMode).
	// +kubebuilder:validation:Enum=HostNetwork;Multus;IB
	// +optional
	RDMAMode string `json:"rdmaMode,omitempty"`

	// Ports exposes additional ports on this role's containers and optionally creates Services.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	// +optional
	Ports []ContainerPortSpec `json:"ports,omitempty"`

	// Env merges role-specific environment variables (role entries win on key collision).
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=128
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom appends role-specific ConfigMap or Secret environment sources.
	// +kubebuilder:validation:MaxItems=32
	// +optional
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// PodLabels merges custom labels into this role's PodTemplate (e.g. external Mutating Webhook selectors).
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	PodLabels map[string]string `json:"podLabels,omitempty"`

	// PodAnnotations merges custom annotations into this role's PodTemplate (e.g. Multus CNI).
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// NodeSelector merges role-specific node selector constraints (e.g. nvidia.com/gpu.product).
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations appends role-specific tolerations.
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Autoscaling configures independent KEDA scaling for this role.
	// +optional
	Autoscaling *AutoscalingSpec `json:"autoscaling,omitempty"`
}

// EffectiveKind returns Serving when Kind is omitted.
func (r RoleSpec) EffectiveKind() RoleKind {
	if r.Kind == "" {
		return RoleKindServing
	}
	return r.Kind
}

// InitContainerSpec defines a restricted pre-start container sharing the role's volumes.
// Non-privileged security context (AllowPrivilegeEscalation=false, RunAsNonRoot=true,
// Capabilities.Drop=["ALL"], Seccomp=RuntimeDefault) is enforced unconditionally.
// +kubebuilder:validation:XValidation:rule="!(self.name in ['engine', 'model-fetcher'])",message="initContainer.name collides with a reserved operator container name"
// +kubebuilder:validation:XValidation:rule="!(has(self.leaderOnly) && self.leaderOnly && has(self.roles) && size(self.roles) > 0)",message="initContainer.leaderOnly and initContainer.roles are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="initContainer.script is mutually exclusive with initContainer.command and initContainer.args"
// +kubebuilder:validation:XValidation:rule="!has(self.resources) || self.resources.all(k, !k.startsWith('hugepages-') && (type(self.resources[k]) == int ? self.resources[k] > 0 : quantity(self.resources[k]).compareTo(quantity('0')) > 0))",message="initContainer.resources entries must be > 0 and cannot request hugepages-*"
// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each initContainer.envFrom entry must set exactly one of configMapRef or secretRef"
type InitContainerSpec struct {
	// Name identifies the init container within the pod.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`
	// Image is the container image for the init container.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image"`
	// Command sets Kubernetes-native exec argv for the init container. Mutually exclusive with script.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Command []string `json:"command,omitempty"`
	// Args sets Kubernetes-native exec args for the init container. Mutually exclusive with script.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	// +optional
	Args []string `json:"args,omitempty"`
	// Script runs a non-login POSIX shell script for the init container. Mutually exclusive with command/args.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	// +optional
	Script string `json:"script,omitempty"`
	// Env injects extra environment variables into the init container.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`
	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +kubebuilder:validation:MaxItems=16
	// +optional
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`
	// Resources sets symmetric Requests == Limits for the init container (cannot request accelerators/fabric).
	// +kubebuilder:validation:MaxProperties=6
	// +optional
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources,omitempty"`
	// ShareModelVolume mounts the resolved /models weight volume (read-only) and role volumes when true (default true).
	// +kubebuilder:default=true
	// +optional
	ShareModelVolume *bool `json:"shareModelVolume,omitempty"`
	// LeaderOnly runs this init container only on LWS leader Pods (or SingleNode Pods). Mutually exclusive with roles.
	// +optional
	LeaderOnly bool `json:"leaderOnly,omitempty"`
	// Roles restricts this init container to the listed role names in spec.roles[]. Mutually exclusive with leaderOnly.
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	// +optional
	Roles []string `json:"roles,omitempty"`
}

// SidecarSpec defines a restricted Kubernetes native sidecar container (initContainer with
// restartPolicy=Always) running alongside engine workers (e.g. dynamic LoRA syncer, weight streamer).
// Non-privileged security context is enforced unconditionally.
// +kubebuilder:validation:XValidation:rule="!(self.name in ['engine', 'model-fetcher'])",message="sidecar.name collides with a reserved operator container name"
// +kubebuilder:validation:XValidation:rule="!(has(self.leaderOnly) && self.leaderOnly && has(self.roles) && size(self.roles) > 0)",message="sidecar.leaderOnly and sidecar.roles are mutually exclusive"
// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="sidecar.script is mutually exclusive with sidecar.command and sidecar.args"
// +kubebuilder:validation:XValidation:rule="!has(self.resources) || self.resources.all(k, !k.startsWith('hugepages-') && (type(self.resources[k]) == int ? self.resources[k] > 0 : quantity(self.resources[k]).compareTo(quantity('0')) > 0))",message="sidecar.resources entries must be > 0 and cannot request hugepages-*"
// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each sidecar.envFrom entry must set exactly one of configMapRef or secretRef"
type SidecarSpec struct {
	// Name identifies the sidecar container within the pod.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`
	// Image is the container image for the sidecar.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image"`
	// Command sets Kubernetes-native exec argv for the sidecar. Mutually exclusive with script.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Command []string `json:"command,omitempty"`
	// Args sets Kubernetes-native exec args for the sidecar. Mutually exclusive with script.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	// +optional
	Args []string `json:"args,omitempty"`
	// Script runs a non-login POSIX shell script for the sidecar. Mutually exclusive with command/args.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	// +optional
	Script string `json:"script,omitempty"`
	// Ports optionally exposes ports served by the sidecar.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=8
	// +optional
	Ports []ContainerPortSpec `json:"ports,omitempty"`
	// Env injects extra environment variables into the sidecar container.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`
	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +kubebuilder:validation:MaxItems=16
	// +optional
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`
	// Resources sets symmetric Requests == Limits for the sidecar (cannot request accelerators/fabric).
	// +kubebuilder:validation:MaxProperties=6
	// +optional
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources,omitempty"`
	// ReadyCheck renders as the native sidecar's startupProbe so the engine container starts only after readiness.
	// +optional
	ReadyCheck *ReadyCheckSpec `json:"readyCheck,omitempty"`
	// ShareModelVolume mounts the resolved /models weight volume (read-only) and role volumes when true (default true).
	// +kubebuilder:default=true
	// +optional
	ShareModelVolume *bool `json:"shareModelVolume,omitempty"`
	// LeaderOnly runs this sidecar only on LWS leader Pods (or SingleNode Pods). Mutually exclusive with roles.
	// +optional
	LeaderOnly bool `json:"leaderOnly,omitempty"`
	// Roles restricts this sidecar to the listed role names in spec.roles[]. Mutually exclusive with leaderOnly.
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	// +optional
	Roles []string `json:"roles,omitempty"`
}

// InferVolume defines a controlled volume mount attached to all engine roles or scoped to specific roles.
// +kubebuilder:validation:XValidation:rule="!['dshm', 'model-weights', 'model-credentials'].exists(r, r == self.name)",message="volumes[].name uses a reserved operator volume name"
// +kubebuilder:validation:XValidation:rule="(has(self.persistentVolumeClaim) ? 1 : 0) + (has(self.secret) ? 1 : 0) + (has(self.configMap) ? 1 : 0) + (has(self.emptyDir) ? 1 : 0) + (has(self.csi) ? 1 : 0) == 1",message="volumes[] must specify exactly one of persistentVolumeClaim, secret, configMap, emptyDir, or csi"
// +kubebuilder:validation:XValidation:rule="!has(self.persistentVolumeClaim) || (has(self.persistentVolumeClaim.claimName) && size(self.persistentVolumeClaim.claimName) > 0)",message="volumes[].persistentVolumeClaim.claimName is required"
// +kubebuilder:validation:XValidation:rule="!has(self.secret) || (has(self.secret.secretName) && size(self.secret.secretName) > 0)",message="volumes[].secret.secretName is required"
// +kubebuilder:validation:XValidation:rule="!has(self.configMap) || (has(self.configMap.name) && size(self.configMap.name) > 0)",message="volumes[].configMap.name is required"
// +kubebuilder:validation:XValidation:rule="!has(self.csi) || (has(self.csi.driver) && size(self.csi.driver) > 0)",message="volumes[].csi.driver is required"
// +kubebuilder:validation:XValidation:rule="!has(self.emptyDir) || !has(self.emptyDir.medium) || size(self.emptyDir.medium) == 0 || self.emptyDir.medium == 'Memory'",message="volumes[].emptyDir.medium must be empty or Memory"
// +kubebuilder:validation:XValidation:rule="!has(self.subPath) || size(self.subPath) == 0 || (!self.subPath.startsWith('/') && !self.subPath.endsWith('/') && !self.subPath.contains('//') && !self.subPath.split('/').exists(seg, seg == '.' || seg == '..'))",message="volumes[].subPath must be a clean relative path without leading/trailing '/', '//', '.' or '..'"
// +kubebuilder:validation:XValidation:rule="self.mountPath.startsWith('/') && self.mountPath != '/'",message="volumes[].mountPath must be a non-root absolute path"
// +kubebuilder:validation:XValidation:rule="!self.mountPath.endsWith('/') && !self.mountPath.contains('//') && !self.mountPath.split('/').exists(seg, seg == '.' || seg == '..')",message="volumes[].mountPath must be a clean normalized path without trailing '/', '//', '.' or '..'"
// +kubebuilder:validation:XValidation:rule="!['/dev/shm', '/proc', '/sys', '/dev', '/etc', '/bin', '/sbin', '/usr', '/lib', '/lib64', '/run', '/var/run/secrets', '/var/run/model-credentials'].exists(p, self.mountPath == p || self.mountPath.startsWith(p + '/'))",message="volumes[].mountPath must not shadow or mount inside reserved operator or system paths"
type InferVolume struct {
	// Name identifies the volume and must follow DNS-1123 label rules.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`
	// MountPath is where the volume is mounted inside containers.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	MountPath string `json:"mountPath"`
	// SubPath mounts a single file or subdirectory from the referenced volume.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	SubPath string `json:"subPath,omitempty"`
	// ReadOnly mounts the volume read-only (Secrets and ConfigMaps are always read-only).
	// +optional
	ReadOnly bool `json:"readOnly,omitempty"`
	// Roles restricts this volume mount to the listed role names in spec.roles[]; empty mounts on all engine roles.
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	// +optional
	Roles []string `json:"roles,omitempty"`
	// PersistentVolumeClaim references an existing claim in the same namespace.
	// +optional
	PersistentVolumeClaim *corev1.PersistentVolumeClaimVolumeSource `json:"persistentVolumeClaim,omitempty"`
	// Secret references an existing Secret in the same namespace mounted read-only (defaultMode 0400).
	// +optional
	Secret *corev1.SecretVolumeSource `json:"secret,omitempty"`
	// ConfigMap references an existing ConfigMap in the same namespace mounted read-only.
	// +optional
	ConfigMap *corev1.ConfigMapVolumeSource `json:"configMap,omitempty"`
	// EmptyDir provisions an ephemeral scratch volume scoped to the Pod lifetime.
	// +optional
	EmptyDir *corev1.EmptyDirVolumeSource `json:"emptyDir,omitempty"`
	// CSI mounts an inline CSI ephemeral volume (subject to SecurityPolicy CSI allowlist).
	// +optional
	CSI *corev1.CSIVolumeSource `json:"csi,omitempty"`
}

// InferEngineSpec configures the default model serving engine container.
// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="spec.engine.script is mutually exclusive with command and args"
// +kubebuilder:validation:XValidation:rule="!has(self.workingDir) || size(self.workingDir) == 0 || (self.workingDir.startsWith('/') && !self.workingDir.split('/').exists(seg, seg == '..'))",message="spec.engine.workingDir must be an absolute path without '..'"
// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each spec.engine.envFrom entry must set exactly one of configMapRef or secretRef"
type InferEngineSpec struct {
	// +kubebuilder:default=vllm
	// +optional
	Type EngineType `json:"type,omitempty"`
	// Image is the default serving container image (required unless every role specifies its own image).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	// +optional
	Image string `json:"image,omitempty"`
	// ImagePullPolicy controls the container image pull policy (Always, IfNotPresent, Never).
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	// +optional
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`
	// Command optionally overrides the container entrypoint (mutually exclusive with script).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Command []string `json:"command,omitempty"`
	// Args optionally sets explicit arguments for engine.type=custom or overrides generated args.
	// Mutually exclusive with script.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	// +optional
	Args []string `json:"args,omitempty"`
	// Script runs a non-login POSIX shell script (mutually exclusive with command and args).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	// +optional
	Script string `json:"script,omitempty"`
	// WorkingDir optionally sets the working directory of the engine container.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	WorkingDir string `json:"workingDir,omitempty"`
	// ServingPort overrides the default HTTP serving port (8000) across container, Service,
	// probes, InferencePool, and NetworkPolicy.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +optional
	ServingPort int32 `json:"servingPort,omitempty"`
	// +optional
	MaxModelLen int32 `json:"maxModelLen,omitempty"`
	// +optional
	GPUMemoryUtilization string `json:"gpuMemoryUtilization,omitempty"`
	// +kubebuilder:validation:MaxItems=128
	// +optional
	ExtraArgs []string `json:"extraArgs,omitempty"`
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=256
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`
	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +kubebuilder:validation:MaxItems=64
	// +optional
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`
	// +kubebuilder:validation:MaxItems=16
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
	// Probes customizes startup, readiness, and liveness probes for the engine container.
	// +optional
	Probes *InferProbesSpec `json:"probes,omitempty"`
}

// InferPDBSpec configures a PodDisruptionBudget for serving workloads.
// +kubebuilder:validation:XValidation:rule="!(has(self.enabled) && self.enabled) || !(has(self.minAvailable) && size(self.minAvailable) > 0 && has(self.maxUnavailable) && size(self.maxUnavailable) > 0)",message="minAvailable and maxUnavailable are mutually exclusive"
type InferPDBSpec struct {
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// MinAvailable accepts an integer or percentage string (e.g. "1" or "50%").
	// Mutually exclusive with MaxUnavailable.
	// +optional
	MinAvailable string `json:"minAvailable,omitempty"`
	// MaxUnavailable accepts an integer or percentage string (e.g. "1" or "25%").
	// Mutually exclusive with MinAvailable.
	// +optional
	MaxUnavailable string `json:"maxUnavailable,omitempty"`
}

// InferHardwareFaultHealingSpec configures automatic GPU/RDMA hardware fault isolation
// and eviction when a serving Pod's host node reports unhealthy hardware conditions or taints.
type InferHardwareFaultHealingSpec struct {
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// AutoIsolate removes inference.scclabs.dev/serving and inference.scclabs.dev/pd-role and sets
	// inference.scclabs.dev/isolated=true on Pods running on unhealthy nodes (defaults to true).
	// +optional
	AutoIsolate *bool `json:"autoIsolate,omitempty"`
	// AutoEvict deletes isolated Pods on faulty nodes so the workload controller reschedules them.
	// +optional
	AutoEvict bool `json:"autoEvict,omitempty"`
	// UnhealthyNodeConditions optionally overrides the list of Node Condition types
	// considered fatal when Status=True (e.g. "GPUProblem", "RDMAUnhealthy", "NVLinkUnhealthy").
	// +kubebuilder:validation:MaxItems=32
	// +optional
	UnhealthyNodeConditions []string `json:"unhealthyNodeConditions,omitempty"`
}

// InferAvailabilitySpec configures PodDisruptionBudget, hardware fault healing, and graceful shutdown behavior.
type InferAvailabilitySpec struct {
	// +optional
	PDB *InferPDBSpec `json:"pdb,omitempty"`
	// HardwareFaultHealing monitors host node GPU/RDMA health and isolates/evicts impacted Pods.
	// +optional
	HardwareFaultHealing *InferHardwareFaultHealingSpec `json:"hardwareFaultHealing,omitempty"`
	// TerminationGracePeriodSeconds overrides Pod terminationGracePeriodSeconds (default 120).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	// +optional
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
	// PreStopSleepSeconds injects a preStop sleep hook before SIGTERM (default 15 when >0).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=600
	// +optional
	PreStopSleepSeconds *int32 `json:"preStopSleepSeconds,omitempty"`
}

// InferLifecycleSpec configures automatic TTL and idle shutdown to prevent runaway GPU cost.
type InferLifecycleSpec struct {
	// TTLSecondsAfterReady automatically stops workloads after the deployment has been Ready
	// for this many seconds.
	// +kubebuilder:validation:Minimum=1
	// +optional
	TTLSecondsAfterReady *int64 `json:"ttlSecondsAfterReady,omitempty"`
	// IdleStopSeconds automatically transitions workloads to Stopped when no activity has been
	// recorded since status.lastActiveTime (or status.readySince) for this duration.
	// +kubebuilder:validation:Minimum=1
	// +optional
	IdleStopSeconds *int64 `json:"idleStopSeconds,omitempty"`
}

// InferPort declares an explicit port number/protocol in NetworkPolicy extraIngressRules.
type InferPort struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=15
	Name string `json:"name"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
	// +kubebuilder:validation:Enum=TCP;UDP;SCTP
	// +optional
	Protocol corev1.Protocol `json:"protocol,omitempty"`
}

// InferNetworkPeerRule permits specific peer namespaces/Pods (such as a training cluster)
// to reach servingPort, extra ports, or explicit ports on engine worker Pods.
// +kubebuilder:validation:XValidation:rule="(has(self.namespace) && size(self.namespace) > 0) || has(self.podSelector)",message="namespace or podSelector must be specified"
// +kubebuilder:validation:XValidation:rule="(has(self.allowExtraPorts) && self.allowExtraPorts) || (has(self.ports) && size(self.ports) > 0)",message="allowExtraPorts must be true or ports must be non-empty"
type InferNetworkPeerRule struct {
	// Namespace matches the peer namespace via kubernetes.io/metadata.name.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// PodSelector optionally narrows peer Pods within Namespace (or the deployment's own
	// namespace when Namespace is empty).
	// +optional
	PodSelector *metav1.LabelSelector `json:"podSelector,omitempty"`
	// AllowExtraPorts permits traffic to servingPort and every extra port declared on the deployment/roles.
	// +optional
	AllowExtraPorts bool `json:"allowExtraPorts,omitempty"`
	// Ports explicitly lists additional permitted ingress ports for this peer.
	// +kubebuilder:validation:MaxItems=16
	// +optional
	Ports []InferPort `json:"ports,omitempty"`
}

// InferNetworkPolicySpec controls automatic NetworkPolicy generation for tenant isolation.
type InferNetworkPolicySpec struct {
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// AllowedIngressNamespaces lists namespaces permitted to reach the serving port
	// (in addition to the deployment's own namespace).
	// +kubebuilder:validation:MaxItems=32
	// +optional
	AllowedIngressNamespaces []string `json:"allowedIngressNamespaces,omitempty"`
	// MonitoringNamespace permits Prometheus scraping on the serving port from this namespace.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	MonitoringNamespace string `json:"monitoringNamespace,omitempty"`
	// ExtraIngressRules grants fine-grained peer ingress (e.g. cross-namespace RL trainers
	// reaching extra control or RDMA rendezvous ports).
	// +kubebuilder:validation:MaxItems=16
	// +optional
	ExtraIngressRules []InferNetworkPeerRule `json:"extraIngressRules,omitempty"`
}

// InferDiscoverySpec configures Pod-level direct discovery for external co-scheduled
// systems (such as distributed RL training frameworks).
type InferDiscoverySpec struct {
	// HeadlessService renders <name>-workers (clusterIP: None) selecting every real
	// engine worker Pod across all roles while excluding Router and EPP Pods.
	// +optional
	HeadlessService bool `json:"headlessService,omitempty"`
	// PublishNotReadyAddresses publishes DNS records before Pods become Ready so
	// distributed process groups can bootstrap rendezvous connections early.
	// +optional
	PublishNotReadyAddresses bool `json:"publishNotReadyAddresses,omitempty"`
}

// RoutingAndCacheSpec configures llm-d EPP routing, GAIE InferenceObjective SLO/priority, and KV caching.
type RoutingAndCacheSpec struct {
	// +kubebuilder:default=Heuristic
	// +optional
	KVCacheRoutingMode KVCacheRoutingMode `json:"kvCacheRoutingMode,omitempty"`
	// +optional
	EnforceTenantCacheSalt bool `json:"enforceTenantCacheSalt,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	CPUOffloadGiB int32 `json:"cpuOffloadGiB,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	TargetTTFTMilliseconds int32 `json:"targetTTFTMilliseconds,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	TargetTPOTMilliseconds int32 `json:"targetTPOTMilliseconds,omitempty"`
	// Priority sets the GAIE InferenceObjective priority level for EPP scheduling.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Priority *int32 `json:"priority,omitempty"`
	// EPPImage optionally overrides the Endpoint Picker deployment image.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	EPPImage string `json:"eppImage,omitempty"`
	// EPPMode selects Dedicated (per-deployment EPP Deployment) or Disabled (no EPP/InferencePool).
	// When omitted, inherits manager default.
	// +optional
	EPPMode EPPMode `json:"eppMode,omitempty"`
}

// InferCronSchedule defines a recurring UTC schedule compiled natively into a KEDA cron trigger.
type InferCronSchedule struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=23
	StartHourUTC int32 `json:"startHourUTC"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=23
	EndHourUTC int32 `json:"endHourUTC"`
	// +kubebuilder:validation:Minimum=1
	// +optional
	MinReplicas *int32 `json:"minReplicas,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxReplicas *int32 `json:"maxReplicas,omitempty"`
	// DaysOfWeek uses Go time.Weekday (0=Sunday .. 6=Saturday). Empty matches every day.
	// +kubebuilder:validation:MaxItems=7
	// +optional
	DaysOfWeek []int32 `json:"daysOfWeek,omitempty"`
}

// AutoscalingSpec configures KEDA scaling and scheduled cron triggers.
type AutoscalingSpec struct {
	// +kubebuilder:validation:Minimum=0
	// +optional
	MinReplicas *int32 `json:"minReplicas,omitempty"`
	// +kubebuilder:validation:Minimum=1
	MaxReplicas int32 `json:"maxReplicas"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	ScaleUpQueueDepthThreshold int32 `json:"scaleUpQueueDepthThreshold,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	ScaleUpKVCacheThresholdPercent int32 `json:"scaleUpKVCacheThresholdPercent,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	StabilizationWindowSeconds int32 `json:"stabilizationWindowSeconds,omitempty"`
	// +kubebuilder:validation:MaxItems=16
	// +optional
	CronSchedules []InferCronSchedule `json:"cronSchedules,omitempty"`
	// PrometheusAddress overrides the cluster default Prometheus URL used by KEDA triggers.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	PrometheusAddress string `json:"prometheusAddress,omitempty"`
	// CustomMetricQueries overrides default PromQL queries keyed by "queueDepth" or "kvCache".
	// +kubebuilder:validation:MaxProperties=8
	// +optional
	CustomMetricQueries map[string]string `json:"customMetricQueries,omitempty"`
	// IdleTimeoutSeconds scales the workload to zero after this many seconds of inactivity
	// when minReplicas is 0.
	// +kubebuilder:validation:Minimum=0
	// +optional
	IdleTimeoutSeconds int32 `json:"idleTimeoutSeconds,omitempty"`
	// ScaleToZeroActivatorService names the activator Service that buffers requests while
	// waking a scaled-to-zero InferenceDeployment.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ScaleToZeroActivatorService string `json:"scaleToZeroActivatorService,omitempty"`
}

// RolloutSpec configures declarative Deployment RollingUpdate bounds.
type RolloutSpec struct {
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxSurge int32 `json:"maxSurge,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxUnavailable int32 `json:"maxUnavailable,omitempty"`
}

// InferGangSchedulingSpec configures all-or-nothing gang scheduling via Volcano or scheduler-plugins PodGroups.
type InferGangSchedulingSpec struct {
	// Enabled renders a PodGroup and wires the workload Pods to the gang scheduler.
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// Provider selects "volcano" (scheduling.volcano.sh/v1beta1), "scheduler-plugins"
	// (scheduling.x-k8s.io/v1alpha1), or "auto" (prefers Volcano when installed).
	// +kubebuilder:default=auto
	// +kubebuilder:validation:Enum=auto;volcano;scheduler-plugins
	// +optional
	Provider string `json:"provider,omitempty"`
	// Queue specifies the Volcano queue name (defaults to metadata.labels["kueue.x-k8s.io/queue-name"], then "default").
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Queue string `json:"queue,omitempty"`
	// SchedulerName optionally overrides the Pod schedulerName used for gang scheduling.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	SchedulerName string `json:"schedulerName,omitempty"`
	// MinMember optionally overrides the minimum co-scheduled Pod count.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MinMember int32 `json:"minMember,omitempty"`
	// MinResources optionally specifies minimum aggregate resource requirements on the PodGroup.
	// +kubebuilder:validation:MaxProperties=12
	// +optional
	MinResources map[corev1.ResourceName]resource.Quantity `json:"minResources,omitempty"`
}

// InferExposeSpec optionally exposes a single InferenceDeployment over Gateway API
// HTTPRoute (ideploy-route-<name>) without requiring an extra InferenceRoute object.
type InferExposeSpec struct {
	// Enabled turns on 1:1 HTTPRoute generation for this InferenceDeployment.
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// GatewayRef targets the parent Gateway; inherits --default-gateway-name /
	// --default-gateway-namespace when omitted.
	// +optional
	GatewayRef *ObjectRef `json:"gatewayRef,omitempty"`
	// GatewaySectionName sets parentRefs[0].sectionName; inherits
	// --default-gateway-section-name when omitted.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	GatewaySectionName string `json:"gatewaySectionName,omitempty"`
	// ModelNames lists one or more logical model names served by this pool.
	// Defaults to [metadata.name] when empty.
	// +kubebuilder:validation:MaxItems=32
	// +optional
	ModelNames []string `json:"modelNames,omitempty"`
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
	// RouteAnnotations propagates custom annotations onto the generated HTTPRoute.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	RouteAnnotations map[string]string `json:"routeAnnotations,omitempty"`
}

// InferSchedulingSpec places workers on matching nodes. A configured flavorRef or role-level
// selector merges cleanly with these fields, with explicit entries winning on conflict.
type InferSchedulingSpec struct {
	// CapacityPolicy controls preemption toleration, Surge-before-Evict defaults, and
	// host-node preemption observation ("Guaranteed" vs "Preemptible").
	// +kubebuilder:default=Guaranteed
	// +optional
	CapacityPolicy CapacityPolicy `json:"capacityPolicy,omitempty"`
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
	// +kubebuilder:validation:MaxItems=16
	// +optional
	TopologySpreadConstraints []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
	// +kubebuilder:validation:MaxLength=253
	// +optional
	PriorityClassName string `json:"priorityClassName,omitempty"`
	// +kubebuilder:validation:MaxLength=253
	// +optional
	RuntimeClassName *string `json:"runtimeClassName,omitempty"`
	// SpreadAcrossZones automatically adds a zone-level TopologySpreadConstraint when true.
	// +optional
	SpreadAcrossZones bool `json:"spreadAcrossZones,omitempty"`
	// GangScheduling enables co-scheduling via Volcano or scheduler-plugins PodGroups.
	// +optional
	GangScheduling *InferGangSchedulingSpec `json:"gangScheduling,omitempty"`
}

// InferenceDeploymentSpec defines the desired serving deployment roles, engine, model, and policies.
type InferenceDeploymentSpec struct {
	// DisplayName is a human-readable description or label for this deployment (<=200 chars).
	// +kubebuilder:validation:MaxLength=200
	// +optional
	DisplayName string `json:"displayName,omitempty"`

	// Suspend stops all workloads, EPP, KEDA, and HTTPRoutes without deleting the resource;
	// clearing Suspend resumes serving.
	// +optional
	Suspend bool `json:"suspend,omitempty"`

	// FlavorRef references a cluster-scoped compute flavor (defaults to built-in
	// ClusterInferenceFlavor, or an external flavor adapter via apiGroup/kind).
	// Expanded strictly in memory without mutating user spec; overridable per role.
	// +optional
	FlavorRef *TypedObjectRef `json:"flavorRef,omitempty"`

	// ModelSource locates the model weights mounted into inference workers.
	// +optional
	ModelSource ModelSource `json:"modelSource,omitempty"`

	// Engine configures the default serving engine type, image, flags, and health probes.
	Engine InferEngineSpec `json:"engine"`

	// Roles defines the workload topology (1-8 roles). Single-node and multi-node deployments
	// typically declare 1 Serving role; disaggregated P/D or multimodal E/P/D deployments declare
	// multiple heterogeneous roles (Prefill, Decode, Router, Worker).
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=8
	Roles []RoleSpec `json:"roles"`

	// Resources defines default Kubernetes-native ResourceList keys inherited and merged by
	// engine worker roles (rendered symmetrically Requests == Limits for Guaranteed QoS).
	// +kubebuilder:validation:MaxProperties=12
	// +optional
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources,omitempty"`

	// ResourceClaimTemplateName wires a default Kubernetes DRA ResourceClaimTemplate onto engine worker Pods.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ResourceClaimTemplateName string `json:"resourceClaimTemplateName,omitempty"`

	// ShmRatio sets default /dev/shm size relative to Memory (default "0.5").
	// +optional
	ShmRatio string `json:"shmRatio,omitempty"`

	// RDMA explicitly enables or disables default high-speed fabric attachment for engine worker roles.
	// +optional
	RDMA *bool `json:"rdma,omitempty"`

	// RDMAMode selects default IB (default), Multus, or HostNetwork mode for fabric attachment.
	// +kubebuilder:validation:Enum=HostNetwork;Multus;IB
	// +optional
	RDMAMode string `json:"rdmaMode,omitempty"`

	// KVTransferBackend sets the P/D KV-cache transfer backend (e.g. "nixl-rdma" or "mooncake-rdma").
	// +kubebuilder:validation:MaxLength=64
	// +optional
	KVTransferBackend string `json:"kvTransferBackend,omitempty"`

	// PodLabels attaches shared custom labels to all rendered workload Pods
	// (e.g. external Mutating Webhook selectors). Reserved prefixes are forbidden.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	PodLabels map[string]string `json:"podLabels,omitempty"`

	// PodAnnotations attaches shared custom annotations to all rendered workload Pods
	// (e.g. Multus CNI annotations). Reserved prefixes are forbidden.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// SecurityContext configures safe pod-level UID/GID/FSGroup/RunAsNonRoot identity controls.
	// +optional
	SecurityContext *PodSecurityContextSpec `json:"securityContext,omitempty"`

	// Ports exposes additional ports on all engine worker roles and optionally creates Services.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	// +optional
	Ports []ContainerPortSpec `json:"ports,omitempty"`

	// Volumes mounts PVCs, Secrets, ConfigMaps, EmptyDir, or inline CSI volumes into all or selected roles.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Volumes []InferVolume `json:"volumes,omitempty"`

	// InitContainers defines restricted pre-start containers sharing role volumes.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=4
	// +optional
	InitContainers []InitContainerSpec `json:"initContainers,omitempty"`

	// Sidecars defines restricted Kubernetes native sidecar containers injected into engine worker Pods.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=4
	// +optional
	Sidecars []SidecarSpec `json:"sidecars,omitempty"`

	// Discovery configures optional Pod-level headless Service discovery for engine workers.
	// +optional
	Discovery *InferDiscoverySpec `json:"discovery,omitempty"`

	// Expose optionally exposes this single InferenceDeployment directly via a Gateway API
	// HTTPRoute (ideploy-route-<name>) without creating a separate InferenceRoute.
	// +optional
	Expose *InferExposeSpec `json:"expose,omitempty"`

	// RoutingAndCache configures llm-d EPP, InferenceObjective SLO/priority, and KV caching.
	// +optional
	RoutingAndCache RoutingAndCacheSpec `json:"routingAndCache,omitempty"`

	// Autoscaling configures KEDA scaling for single-role deployments (for multi-role deployments,
	// configure spec.roles[].autoscaling per role).
	// +optional
	Autoscaling *AutoscalingSpec `json:"autoscaling,omitempty"`

	// Rollout configures declarative Deployment RollingUpdate bounds.
	// +optional
	Rollout *RolloutSpec `json:"rollout,omitempty"`

	// Scheduling constrains where workload Pods run.
	// +kubebuilder:default={}
	// +optional
	Scheduling InferSchedulingSpec `json:"scheduling,omitempty"`

	// Availability configures PodDisruptionBudget, hardware fault healing, and graceful shutdown.
	// +optional
	Availability *InferAvailabilitySpec `json:"availability,omitempty"`

	// Lifecycle configures automatic TTL and idle shutdown.
	// +optional
	Lifecycle *InferLifecycleSpec `json:"lifecycle,omitempty"`

	// NetworkPolicy optionally renders a NetworkPolicy restricting access to serving and internal ports.
	// +optional
	NetworkPolicy *InferNetworkPolicySpec `json:"networkPolicy,omitempty"`
}
