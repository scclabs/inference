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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// +kubebuilder:validation:Enum=Running;Stopped
type DesiredState string

const (
	DesiredStateRunning DesiredState = "Running"
	DesiredStateStopped DesiredState = "Stopped"
)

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

// +kubebuilder:validation:Enum=Auto;SingleNode;MultiNode;Disaggregated
type TopologyMode string

const (
	TopologyAuto          TopologyMode = "Auto"
	TopologySingleNode    TopologyMode = "SingleNode"
	TopologyMultiNode     TopologyMode = "MultiNode"
	TopologyDisaggregated TopologyMode = "Disaggregated"
)

// +kubebuilder:validation:Enum=Heuristic;PreciseEvents
type KVCacheRoutingMode string

const (
	KVCacheRoutingHeuristic     KVCacheRoutingMode = "Heuristic"
	KVCacheRoutingPreciseEvents KVCacheRoutingMode = "PreciseEvents"
)

// +kubebuilder:validation:Enum=Dedicated;Disabled
type EPPMode string

const (
	EPPModeDedicated EPPMode = "Dedicated"
	EPPModeDisabled  EPPMode = "Disabled"
)

// DeploymentPhase represents the reconciled status of an InferenceDeployment.
type DeploymentPhase string

const (
	DeploymentPhaseWarmingCache DeploymentPhase = "WarmingCache"
	DeploymentPhaseQueued       DeploymentPhase = "Queued"
	DeploymentPhaseStarting     DeploymentPhase = "Starting"
	DeploymentPhaseReady        DeploymentPhase = "Ready"
	DeploymentPhaseUpdating     DeploymentPhase = "Updating"
	DeploymentPhasePreempting   DeploymentPhase = "Preempting"
	DeploymentPhaseDegraded     DeploymentPhase = "Degraded"
	DeploymentPhaseStopped      DeploymentPhase = "Stopped"
	DeploymentPhaseScaledToZero DeploymentPhase = "ScaledToZero"
)

// Standardized machine-readable Condition Reason constants for InferenceDeployment.
const (
	ReasonDeploymentReady       = "DeploymentReady"
	ReasonWarmingCache          = "WarmingCache"
	ReasonQueuePending          = "QueuePending"
	ReasonUnschedulable         = "Unschedulable"
	ReasonStarting              = "Starting"
	ReasonUpdating              = "Updating"
	ReasonPreempting            = "Preempting"
	ReasonStopped               = "Stopped"
	ReasonScaledToZero          = "ScaledToZero"
	ReasonInvalidSpec           = "InvalidSpec"
	ReasonImagePullFailure      = "ImagePullFailure"
	ReasonInitContainerFailed   = "InitContainerFailed"
	ReasonOOMKilled             = "OOMKilled"
	ReasonEngineCrash           = "EngineCrash"
	ReasonHardwareFaultIsolated = "HardwareFaultIsolated"
	ReasonEPPDisabled           = "EPPDisabled"
	ReasonNoAvailableBackends   = "NoAvailableBackends"
	ReasonBackendsMissing       = "BackendsMissing"
)

// InferProbeSpec configures one HTTP health probe for the engine container.
type InferProbeSpec struct {
	// Enabled toggles this probe. When omitted, defaults depend on probe type.
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// Path overrides the default HTTP health endpoint path.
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
	// AutoIsolate removes inference.scclabs.dev/serving and sets inference.scclabs.dev/isolated=true
	// on Pods running on unhealthy nodes (defaults to true when Enabled is true).
	// +optional
	AutoIsolate *bool `json:"autoIsolate,omitempty"`
	// AutoEvict deletes isolated Pods on faulty nodes so the workload controller reschedules them.
	// +optional
	AutoEvict bool `json:"autoEvict,omitempty"`
	// UnhealthyNodeConditions optionally overrides the list of Node Condition types
	// considered fatal when Status=True (e.g. "GPUProblem", "RDMAUnhealthy", "NVLinkUnhealthy").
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
	// +optional
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
	// PreStopSleepSeconds injects a preStop sleep hook before SIGTERM (default 15 when >0).
	// +kubebuilder:validation:Minimum=0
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

// InferNetworkPeerRule permits specific peer namespaces/Pods (such as a training cluster)
// to reach servingPort, extraPorts, or explicit ports on engine worker Pods.
// +kubebuilder:validation:XValidation:rule="(has(self.namespace) && size(self.namespace) > 0) || has(self.podSelector)",message="namespace or podSelector must be specified"
// +kubebuilder:validation:XValidation:rule="(has(self.allowExtraPorts) && self.allowExtraPorts) || (has(self.ports) && size(self.ports) > 0)",message="allowExtraPorts must be true or ports must be non-empty"
type InferNetworkPeerRule struct {
	// Namespace matches the peer namespace via kubernetes.io/metadata.name.
	// +optional
	Namespace string `json:"namespace,omitempty"`
	// PodSelector optionally narrows peer Pods within Namespace (or the deployment's own
	// namespace when Namespace is empty).
	// +optional
	PodSelector *metav1.LabelSelector `json:"podSelector,omitempty"`
	// AllowExtraPorts permits traffic to servingPort and every port in spec.extraPorts.
	// +optional
	AllowExtraPorts bool `json:"allowExtraPorts,omitempty"`
	// Ports explicitly lists additional permitted ingress ports for this peer.
	// +optional
	Ports []InferPort `json:"ports,omitempty"`
}

// InferNetworkPolicySpec controls automatic NetworkPolicy generation for tenant isolation.
type InferNetworkPolicySpec struct {
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// AllowedIngressNamespaces lists namespaces permitted to reach the serving port
	// (in addition to the deployment's own namespace).
	// +optional
	AllowedIngressNamespaces []string `json:"allowedIngressNamespaces,omitempty"`
	// MonitoringNamespace permits Prometheus scraping on the serving port from this namespace.
	// +optional
	MonitoringNamespace string `json:"monitoringNamespace,omitempty"`
	// ExtraIngressRules grants fine-grained peer ingress (e.g. cross-namespace RL trainers
	// reaching extra control or RDMA rendezvous ports).
	// +optional
	ExtraIngressRules []InferNetworkPeerRule `json:"extraIngressRules,omitempty"`
}

// InferSidecarSpec declares an auxiliary container mounted alongside engine workers
// (e.g. a dynamic LoRA syncer, weight streamer, or telemetry sidecar).
type InferSidecarSpec struct {
	// Container defines the auxiliary container specification. Non-privileged security
	// defaults (AllowPrivilegeEscalation=false, Capabilities.Drop=["ALL"]) are enforced.
	Container corev1.Container `json:"container"`
	// TargetRoles restricts injection to specific topology roles (e.g. "serving", "prefill",
	// "decode", "leader", "worker"). Empty injects into all engine worker Pods.
	// +optional
	TargetRoles []string `json:"targetRoles,omitempty"`
	// ShareModelVolume mounts the resolved /models weight volume and spec.volumes into
	// the sidecar when true (default true).
	// +kubebuilder:default=true
	// +optional
	ShareModelVolume *bool `json:"shareModelVolume,omitempty"`
}

// InferDiscoverySpec configures Pod-level direct discovery for external co-scheduled
// systems (such as distributed RL training frameworks).
type InferDiscoverySpec struct {
	// HeadlessService renders <name>-workers (clusterIP: None) selecting every real
	// engine worker Pod across all topologies (SingleNode, MultiNode LWS leader+worker,
	// Disaggregated prefill+decode) while excluding pd-router and EPP Pods.
	// +optional
	HeadlessService bool `json:"headlessService,omitempty"`
	// PublishNotReadyAddresses publishes DNS records before Pods become Ready so
	// distributed process groups can bootstrap rendezvous connections early.
	// +optional
	PublishNotReadyAddresses bool `json:"publishNotReadyAddresses,omitempty"`
}

// InferEngineSpec configures the model serving engine container.
type InferEngineSpec struct {
	// +kubebuilder:default=vllm
	// +optional
	Type EngineType `json:"type,omitempty"`
	// +kubebuilder:validation:MinLength=1
	Image string `json:"image"`
	// Command optionally overrides the container entrypoint (required or standard for engine.type=custom).
	// +optional
	Command []string `json:"command,omitempty"`
	// Args optionally sets explicit arguments for engine.type=custom or overrides generated args.
	// +optional
	Args []string `json:"args,omitempty"`
	// WorkingDir optionally sets the working directory of the engine container.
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
	// +optional
	ExtraArgs []string `json:"extraArgs,omitempty"`
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`
	// Probes customizes startup, readiness, and liveness probes for the engine container.
	// +optional
	Probes *InferProbesSpec `json:"probes,omitempty"`
}

// InferDisaggRoleSpec configures prefill or decode pools for Disaggregated topology.
type InferDisaggRoleSpec struct {
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	Replicas int32 `json:"replicas,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	TensorParallelSize int32 `json:"tensorParallelSize,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	PipelineParallelSize int32 `json:"pipelineParallelSize,omitempty"`
	// FlavorRef optionally overrides spec.flavorRef for this specific role
	// (e.g. compute-optimized flavor for prefill, bandwidth-optimized flavor for decode).
	// Expanded strictly in memory without mutating user spec.
	// +optional
	FlavorRef *TypedObjectRef `json:"flavorRef,omitempty"`
	// ExtraArgs appends role-specific engine CLI arguments.
	// +optional
	ExtraArgs []string `json:"extraArgs,omitempty"`
	// Env merges role-specific environment variables (role entries win on key collision).
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`
	// +optional
	ResourcesPerWorker WorkerResources `json:"resourcesPerWorker,omitempty"`
	// Autoscaling configures independent scaling for this prefill/decode pool.
	// +optional
	Autoscaling *AutoscalingSpec `json:"autoscaling,omitempty"`
}

// InferDisaggRouterSpec configures a dedicated data-plane P/D disaggregation router
// coordinating requests between Prefill and Decode pools.
type InferDisaggRouterSpec struct {
	// Enabled deploys a dedicated P/D router Deployment fronted by the primary Service.
	// +kubebuilder:default=true
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// Image specifies the P/D coordinator/router container image.
	// +optional
	Image string `json:"image,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	Replicas int32 `json:"replicas,omitempty"`
	// +optional
	ExtraArgs []string `json:"extraArgs,omitempty"`
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`
}

// InferTopologySpec declares single-node, multi-node LWS, or P/D-disaggregated topology.
type InferTopologySpec struct {
	// +kubebuilder:default=Auto
	// +optional
	Mode TopologyMode `json:"mode,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	Replicas int32 `json:"replicas,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	TensorParallelSize int32 `json:"tensorParallelSize,omitempty"`
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +optional
	PipelineParallelSize int32 `json:"pipelineParallelSize,omitempty"`
	// +optional
	ExpertParallel bool `json:"expertParallel,omitempty"`
	// KVTransferBackend sets the P/D transfer backend ("nixl-rdma" or "mooncake-rdma").
	// +optional
	KVTransferBackend string `json:"kvTransferBackend,omitempty"`
	// +optional
	ResourcesPerWorker WorkerResources `json:"resourcesPerWorker,omitempty"`
	// +optional
	PrefillPool *InferDisaggRoleSpec `json:"prefillPool,omitempty"`
	// +optional
	DecodePool *InferDisaggRoleSpec `json:"decodePool,omitempty"`
	// DisaggregatedRouter optionally deploys a data-plane P/D coordinator Deployment
	// so traffic to the primary Service never lands randomly on Prefill pods.
	// +optional
	DisaggregatedRouter *InferDisaggRouterSpec `json:"disaggregatedRouter,omitempty"`
}

// RoutingAndCacheSpec configures llm-d EPP routing, GAIE InferenceObjective SLO/priority, and KV caching.
type RoutingAndCacheSpec struct {
	// +kubebuilder:default=Heuristic
	// +optional
	KVCacheRoutingMode KVCacheRoutingMode `json:"kvCacheRoutingMode,omitempty"`
	// +optional
	EnforceTenantCacheSalt bool `json:"enforceTenantCacheSalt,omitempty"`
	// +optional
	CPUOffloadGiB int32 `json:"cpuOffloadGiB,omitempty"`
	// +optional
	TargetTTFTMilliseconds int32 `json:"targetTTFTMilliseconds,omitempty"`
	// +optional
	TargetTPOTMilliseconds int32 `json:"targetTPOTMilliseconds,omitempty"`
	// Priority sets the GAIE InferenceObjective priority level for EPP scheduling.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Priority *int32 `json:"priority,omitempty"`
	// EPPImage optionally overrides the Endpoint Picker deployment image.
	// +optional
	EPPImage string `json:"eppImage,omitempty"`
	// EPPMode selects Dedicated (per-deployment EPP Deployment) or Disabled (no EPP/InferencePool).
	// When omitted, inherits manager default.
	// +optional
	EPPMode EPPMode `json:"eppMode,omitempty"`
}

// InferCronSchedule defines a recurring UTC schedule compiled natively into a KEDA cron trigger.
type InferCronSchedule struct {
	Name string `json:"name"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=23
	StartHourUTC int32 `json:"startHourUTC"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=23
	EndHourUTC int32 `json:"endHourUTC"`
	// +optional
	MinReplicas *int32 `json:"minReplicas,omitempty"`
	// +optional
	MaxReplicas *int32 `json:"maxReplicas,omitempty"`
	// DaysOfWeek uses Go time.Weekday (0=Sunday .. 6=Saturday). Empty matches every day.
	// +optional
	DaysOfWeek []int32 `json:"daysOfWeek,omitempty"`
}

// AutoscalingSpec configures KEDA scaling and scheduled cron triggers.
type AutoscalingSpec struct {
	// +optional
	MinReplicas *int32 `json:"minReplicas,omitempty"`
	// +kubebuilder:validation:Minimum=1
	MaxReplicas int32 `json:"maxReplicas"`
	// +optional
	ScaleUpQueueDepthThreshold int32 `json:"scaleUpQueueDepthThreshold,omitempty"`
	// +optional
	ScaleUpKVCacheThresholdPercent int32 `json:"scaleUpKVCacheThresholdPercent,omitempty"`
	// +optional
	StabilizationWindowSeconds int32 `json:"stabilizationWindowSeconds,omitempty"`
	// +optional
	CronSchedules []InferCronSchedule `json:"cronSchedules,omitempty"`
	// PrometheusAddress overrides the cluster default Prometheus URL used by KEDA triggers.
	// +optional
	PrometheusAddress string `json:"prometheusAddress,omitempty"`
	// CustomMetricQueries overrides default PromQL queries keyed by "queueDepth" or "kvCache".
	// +optional
	CustomMetricQueries map[string]string `json:"customMetricQueries,omitempty"`
	// IdleTimeoutSeconds scales the workload to zero after this many seconds of inactivity
	// when minReplicas is 0.
	// +kubebuilder:validation:Minimum=0
	// +optional
	IdleTimeoutSeconds int32 `json:"idleTimeoutSeconds,omitempty"`
	// ScaleToZeroActivatorService names the activator Service that buffers requests while
	// waking a scaled-to-zero InferenceDeployment.
	// +optional
	ScaleToZeroActivatorService string `json:"scaleToZeroActivatorService,omitempty"`
}

// RolloutSpec configures declarative Deployment RollingUpdate bounds.
// Multi-version canary traffic splitting is expressed via separate InferenceDeployments
// weighted under InferenceRoute.spec.backends.
type RolloutSpec struct {
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxSurge int32 `json:"maxSurge,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxUnavailable int32 `json:"maxUnavailable,omitempty"`
}

// InferPort declares an extra container/service port.
type InferPort struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
	// +optional
	Protocol corev1.Protocol `json:"protocol,omitempty"`
}

// InferVolume declares an extra volume mount into worker containers.
// Exactly one volume source (claimName, emptyDir, configMapName, secretName, or csi) must be set.
// +kubebuilder:validation:XValidation:rule="(has(self.claimName) && size(self.claimName) > 0 ? 1 : 0) + (has(self.emptyDir) ? 1 : 0) + (has(self.configMapName) && size(self.configMapName) > 0 ? 1 : 0) + (has(self.secretName) && size(self.secretName) > 0 ? 1 : 0) + (has(self.csi) ? 1 : 0) == 1",message="exactly one volume source (claimName, emptyDir, configMapName, secretName, or csi) must be specified"
type InferVolume struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// ClaimName mounts an existing PersistentVolumeClaim.
	// +optional
	ClaimName string `json:"claimName,omitempty"`
	// EmptyDir mounts an ephemeral directory (e.g. NVMe or RAM-backed compile cache).
	// +optional
	EmptyDir *corev1.EmptyDirVolumeSource `json:"emptyDir,omitempty"`
	// ConfigMapName mounts a ConfigMap as files.
	// +optional
	ConfigMapName string `json:"configMapName,omitempty"`
	// SecretName mounts a Secret read-only (0400) as files.
	// +optional
	SecretName string `json:"secretName,omitempty"`
	// CSI mounts an inline CSI ephemeral volume (e.g. object storage / parallel filesystem CSI).
	// +optional
	CSI *corev1.CSIVolumeSource `json:"csi,omitempty"`
	// +kubebuilder:validation:MinLength=1
	MountPath string `json:"mountPath"`
	// +optional
	SubPath string `json:"subPath,omitempty"`
	// +optional
	ReadOnly bool `json:"readOnly,omitempty"`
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
	// Queue specifies the Volcano queue name (defaults to spec.queueName, then "default").
	// +optional
	Queue string `json:"queue,omitempty"`
	// SchedulerName optionally overrides the Pod schedulerName used for gang scheduling
	// (defaults to "volcano" for volcano provider, empty/cluster-default for scheduler-plugins).
	// +optional
	SchedulerName string `json:"schedulerName,omitempty"`
	// MinMember optionally overrides the minimum co-scheduled Pod count.
	// Defaults to MultiNode groupSize or Disaggregated total pool replicas (minimum 2).
	// +kubebuilder:validation:Minimum=1
	// +optional
	MinMember int32 `json:"minMember,omitempty"`
	// MinResources optionally specifies minimum aggregate resource requirements on the PodGroup.
	// +optional
	MinResources corev1.ResourceList `json:"minResources,omitempty"`
}

// InferenceDeploymentSpec defines the desired serving deployment topology and policies.
type InferenceDeploymentSpec struct {
	// +optional
	DisplayName string `json:"displayName,omitempty"`
	// +kubebuilder:default=Running
	// +optional
	DesiredState DesiredState `json:"desiredState,omitempty"`
	// +optional
	QueueName string `json:"queueName,omitempty"`
	// FlavorRef references a cluster-scoped compute flavor (defaults to built-in
	// ClusterInferenceFlavor, or an external flavor adapter via apiGroup/kind).
	// Expanded strictly in memory without mutating user spec; recorded in status.flavor.
	// +optional
	FlavorRef *TypedObjectRef `json:"flavorRef,omitempty"`
	// ModelSource locates the model weights mounted into inference workers.
	// +optional
	ModelSource ModelSource     `json:"modelSource,omitempty"`
	Engine      InferEngineSpec `json:"engine"`
	// +optional
	Topology InferTopologySpec `json:"topology,omitempty"`
	// +optional
	RoutingAndCache RoutingAndCacheSpec `json:"routingAndCache,omitempty"`
	// +optional
	Autoscaling *AutoscalingSpec `json:"autoscaling,omitempty"`
	// +optional
	Rollout *RolloutSpec `json:"rollout,omitempty"`
	// +optional
	ExtraPorts []InferPort `json:"extraPorts,omitempty"`
	// +optional
	Volumes []InferVolume `json:"volumes,omitempty"`
	// InitContainers declares extra init containers run before the engine container.
	// +optional
	InitContainers []corev1.Container `json:"initContainers,omitempty"`
	// Sidecars declares auxiliary containers injected into engine worker Pods.
	// +optional
	Sidecars []InferSidecarSpec `json:"sidecars,omitempty"`
	// Discovery configures optional Pod-level headless Service discovery for engine workers.
	// +optional
	Discovery *InferDiscoverySpec `json:"discovery,omitempty"`
	// Expose optionally exposes this single InferenceDeployment directly via a Gateway API
	// HTTPRoute (ideploy-route-<name>) without creating a separate InferenceRoute. For multi-pool
	// canary weights or cross-pool autoFailover, leave Expose disabled and use InferenceRoute.
	// +optional
	Expose *InferExposeSpec `json:"expose,omitempty"`
	// Scheduling constrains where serving, prefill, and decode workers run.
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
	// ModelNames lists one or more logical model names served by this pool (e.g. base
	// model plus static/sidecar LoRA names). Defaults to [metadata.name] when empty.
	// +optional
	ModelNames []string `json:"modelNames,omitempty"`
	// Hostnames optionally restricts the HTTPRoute to these hostnames.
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
	// +optional
	RouteAnnotations map[string]string `json:"routeAnnotations,omitempty"`
}

// InferSchedulingSpec places workers on matching nodes. A configured
// flavorRef merges its flavor into these fields, with explicit entries winning on conflict.
type InferSchedulingSpec struct {
	// CapacityPolicy controls preemption toleration, Surge-before-Evict defaults, and
	// host-node preemption observation ("Guaranteed" vs "Preemptible").
	// +kubebuilder:default=Guaranteed
	// +optional
	CapacityPolicy CapacityPolicy `json:"capacityPolicy,omitempty"`
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
	// +optional
	TopologySpreadConstraints []corev1.TopologySpreadConstraint `json:"topologySpreadConstraints,omitempty"`
	// +optional
	PriorityClassName string `json:"priorityClassName,omitempty"`
	// +optional
	RuntimeClassName *string `json:"runtimeClassName,omitempty"`
	// SpreadAcrossZones automatically adds a zone-level TopologySpreadConstraint when true.
	// +optional
	SpreadAcrossZones bool `json:"spreadAcrossZones,omitempty"`
	// GangScheduling enables co-scheduling via Volcano or scheduler-plugins PodGroups.
	// +optional
	GangScheduling *InferGangSchedulingSpec `json:"gangScheduling,omitempty"`
}

// RoleStatus summarizes observed replica progress for a single workload role
// (e.g. "serving", "prefill", "decode", "pd-router").
type RoleStatus struct {
	Name            string `json:"name"`
	WorkloadKind    string `json:"workloadKind,omitempty"`
	Flavor          string `json:"flavor,omitempty"`
	DesiredReplicas int32  `json:"desiredReplicas"`
	ReadyReplicas   int32  `json:"readyReplicas"`
	UpdatedReplicas int32  `json:"updatedReplicas,omitempty"`
}

// InferenceDeploymentStatus reports observed compilation, llm-d endpoints, and runtime diagnosis.
type InferenceDeploymentStatus struct {
	Phase              DeploymentPhase    `json:"phase,omitempty"`
	Message            string             `json:"message,omitempty"`
	FailureDiagnosis   string             `json:"failureDiagnosis,omitempty"`
	ObservedGeneration int64              `json:"observedGeneration,omitempty"`
	ActiveModelDigest  string             `json:"activeModelDigest,omitempty"`
	Flavor             string             `json:"flavor,omitempty"`
	BoundModelCache    string             `json:"boundModelCache,omitempty"`
	InferencePoolName  string             `json:"inferencePoolName,omitempty"`
	EPPServiceEndpoint string             `json:"eppServiceEndpoint,omitempty"`
	HTTPRouteName      string             `json:"httpRouteName,omitempty"`
	ReadyReplicas      int32              `json:"readyReplicas,omitempty"`
	DesiredReplicas    int32              `json:"desiredReplicas,omitempty"`
	IsolatedPods       int32              `json:"isolatedPods,omitempty"`
	Roles              []RoleStatus       `json:"roles,omitempty"`
	CurrentRevision    string             `json:"currentRevision,omitempty"`
	ReadySince         *metav1.Time       `json:"readySince,omitempty"`
	LastActiveTime     *metav1.Time       `json:"lastActiveTime,omitempty"`
	Conditions         []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=ideploy
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Desired",type=integer,JSONPath=`.status.desiredReplicas`
// +kubebuilder:printcolumn:name="EPP",type=string,JSONPath=`.status.eppServiceEndpoint`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// InferenceDeployment declares a distributed inference deployment group backed by Deployments/LWS and llm-d.
type InferenceDeployment struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   InferenceDeploymentSpec   `json:"spec,omitempty"`
	Status InferenceDeploymentStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// InferenceDeploymentList contains a list of InferenceDeployment.
type InferenceDeploymentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []InferenceDeployment `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &InferenceDeployment{}, &InferenceDeploymentList{})
		return nil
	})
}
