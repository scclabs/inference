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
)

// PortNumber represents a valid TCP/UDP/SCTP port number (1-65535).
// +kubebuilder:validation:Minimum=1
// +kubebuilder:validation:Maximum=65535
type PortNumber int32

// EPPFailureMode selects how Envoy / Gateway handles Endpoint Picker unavailability.
// +kubebuilder:validation:Enum=FailClose;FailOpen
type EPPFailureMode string

const (
	EPPFailureModeFailClose EPPFailureMode = "FailClose"
	EPPFailureModeFailOpen  EPPFailureMode = "FailOpen"
)

// PodSecurityContextSpec exposes safe UID/GID identity controls (compatible with PSA restricted).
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

// TCPSocketProbeSpec checks health by opening a TCP connection on Port.
type TCPSocketProbeSpec struct {
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
}

// HTTPGetProbeSpec checks health via HTTP(S) GET on the Pod IP (explicitly omitting host to prevent kubelet SSRF).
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

// GRPCProbeSpec checks health via the standard gRPC health checking protocol on the Pod IP.
type GRPCProbeSpec struct {
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	Port int32 `json:"port"`
	// +kubebuilder:validation:MaxLength=256
	// +optional
	Service *string `json:"service,omitempty"`
}

// ExecProbeSpec checks health by executing Command directly as argv (not via shell).
type ExecProbeSpec struct {
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	Command []string `json:"command"`
}

// ProbeSpec defines a compact, SSRF-safe container probe aligned with Kubernetes native Probe field names.
// +kubebuilder:validation:XValidation:rule="(has(self.tcpSocket) ? 1 : 0) + (has(self.httpGet) ? 1 : 0) + (has(self.grpc) ? 1 : 0) + (has(self.exec) ? 1 : 0) == 1",message="probe must specify exactly one of tcpSocket, httpGet, grpc, or exec"
type ProbeSpec struct {
	// +optional
	HTTPGet *HTTPGetProbeSpec `json:"httpGet,omitempty"`
	// +optional
	TCPSocket *TCPSocketProbeSpec `json:"tcpSocket,omitempty"`
	// +optional
	GRPC *GRPCProbeSpec `json:"grpc,omitempty"`
	// +optional
	Exec *ExecProbeSpec `json:"exec,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=600
	// +optional
	InitialDelaySeconds int32 `json:"initialDelaySeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=300
	// +optional
	PeriodSeconds int32 `json:"periodSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=300
	// +optional
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=30
	// +optional
	SuccessThreshold int32 `json:"successThreshold,omitempty"`
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=360
	// +optional
	FailureThreshold int32 `json:"failureThreshold,omitempty"`
}

// PortExposeTarget selects which pods receive traffic from an exposed port Service.
// +kubebuilder:validation:Enum=Leader;All
type PortExposeTarget string

const (
	// PortExposeTargetLeader routes Service traffic to leader/rank-0 pods (or all pods on groupSize=1).
	PortExposeTargetLeader PortExposeTarget = "Leader"
	// PortExposeTargetAll load-balances Service traffic across all replicas/workers of the role.
	PortExposeTargetAll PortExposeTarget = "All"
)

// ContainerPortSpec declares a container port and optionally creates a dedicated ClusterIP Service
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

// WorkerExecSpec optionally overrides the container command/args/script used by headless
// LeaderWorkerSet worker Pods when groupSize >= 2 (e.g. vLLM Ray worker nodes).
// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="worker.script is mutually exclusive with worker.command and worker.args"
// +kubebuilder:validation:XValidation:rule="(has(self.script) && size(self.script) > 0) || (has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)",message="worker must set command, args, or script"
type WorkerExecSpec struct {
	// Command sets Kubernetes-native exec argv for LWS worker Pods (mutually exclusive with script).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Command []string `json:"command,omitempty"`
	// Args sets container args for LWS worker Pods (mutually exclusive with script).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	// +optional
	Args []string `json:"args,omitempty"`
	// Script runs a non-login POSIX shell script on LWS worker Pods (mutually exclusive with command/args).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	// +optional
	Script string `json:"script,omitempty"`
}

// KEDATriggerSpec maps directly onto a KEDA ScaledObject ScaleTriggers entry.
type KEDATriggerSpec struct {
	// Type names the KEDA scaler (e.g. "prometheus", "cron", "cpu", "memory"), subject to
	// SecurityPolicy.AllowedKEDATriggerTypes.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Type string `json:"type"`
	// Name optionally names this trigger in the KEDA ScaledObject.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Name string `json:"name,omitempty"`
	// Metadata passes scaler-specific key-value parameters to KEDA. For type="prometheus",
	// omitting serverAddress automatically injects the cluster default Prometheus URL.
	// +kubebuilder:validation:MinProperties=1
	// +kubebuilder:validation:MaxProperties=32
	Metadata map[string]string `json:"metadata"`
	// AuthenticationRef optionally references a KEDA TriggerAuthentication in the same namespace.
	// +optional
	AuthenticationRef *corev1.LocalObjectReference `json:"authenticationRef,omitempty"`
	// UseCachedMetrics forwards KEDA trigger useCachedMetrics.
	// +optional
	UseCachedMetrics bool `json:"useCachedMetrics,omitempty"`
}

// AutoscalingSpec configures KEDA ScaledObject generation and HPA scale-down stabilization for a role.
// +kubebuilder:validation:XValidation:rule="!has(self.minReplicas) || self.minReplicas <= self.maxReplicas",message="autoscaling.minReplicas cannot exceed autoscaling.maxReplicas"
type AutoscalingSpec struct {
	// MinReplicas sets KEDA minReplicaCount (default 1; 0 enables scale-to-zero and is mutually exclusive with gangScheduling).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=512
	// +optional
	MinReplicas *int32 `json:"minReplicas,omitempty"`
	// MaxReplicas sets KEDA maxReplicaCount.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=512
	MaxReplicas int32 `json:"maxReplicas"`
	// PollingInterval sets KEDA pollingInterval in seconds.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=3600
	// +optional
	PollingInterval *int32 `json:"pollingInterval,omitempty"`
	// CooldownPeriod sets KEDA cooldownPeriod (1 -> 0 scale-to-zero wait window in seconds).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=86400
	// +optional
	CooldownPeriod *int32 `json:"cooldownPeriod,omitempty"`
	// ScaleDownStabilizationSeconds compiles into HPA behavior.scaleDown.stabilizationWindowSeconds
	// to prevent GPU thrashing during non-zero scale-downs (N -> N-1).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	// +optional
	ScaleDownStabilizationSeconds *int32 `json:"scaleDownStabilizationSeconds,omitempty"`
	// MaxScaleDownPods limits HPA non-zero scale-down speed to at most this many replicas per 60 seconds.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	// +optional
	MaxScaleDownPods *int32 `json:"maxScaleDownPods,omitempty"`
	// Triggers defines native KEDA triggers for this role.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	Triggers []KEDATriggerSpec `json:"triggers"`
}

// RoleSpec defines one workload role inside an InferenceDeployment.
// groupSize=1 compiles to a Kubernetes Deployment; groupSize>=2 compiles to a LeaderWorkerSet.
// +kubebuilder:validation:XValidation:rule="self.name != 'epp'",message="role.name 'epp' is reserved by the operator"
// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="role.script is mutually exclusive with role.command and role.args"
// +kubebuilder:validation:XValidation:rule="!has(self.worker) || (has(self.groupSize) && self.groupSize >= 2)",message="role.worker requires role.groupSize >= 2"
// +kubebuilder:validation:XValidation:rule="!has(self.workingDir) || size(self.workingDir) == 0 || (self.workingDir.startsWith('/') && !self.workingDir.split('/').exists(seg, seg == '..'))",message="role.workingDir must be an absolute path without '..'"
// +kubebuilder:validation:XValidation:rule="!has(self.resources) || self.resources.all(k, !k.startsWith('hugepages-'))",message="role.resources cannot request hugepages-*"
// +kubebuilder:validation:XValidation:rule="!has(self.podLabels) || self.podLabels.all(k, !k.startsWith('kueue.x-k8s.io/') && !k.startsWith('inference.scclabs.dev/') && !k.startsWith('app.kubernetes.io/') && !k.startsWith('leaderworkerset.x-k8s.io/') && k != 'pod-group.scheduling.sigs.k8s.io')",message="role.podLabels cannot use reserved kueue.x-k8s.io/, inference.scclabs.dev/, app.kubernetes.io/, leaderworkerset.x-k8s.io/, or pod-group.scheduling.sigs.k8s.io keys"
// +kubebuilder:validation:XValidation:rule="!has(self.podAnnotations) || self.podAnnotations.all(k, !k.startsWith('kueue.x-k8s.io/') && !k.startsWith('inference.scclabs.dev/') && !k.startsWith('leaderworkerset.x-k8s.io/') && k != 'scheduling.k8s.io/group-name')",message="role.podAnnotations cannot use reserved kueue.x-k8s.io/, inference.scclabs.dev/, leaderworkerset.x-k8s.io/, or scheduling.k8s.io/group-name keys"
// +kubebuilder:validation:XValidation:rule="!has(self.startupProbe) || !has(self.startupProbe.successThreshold) || self.startupProbe.successThreshold == 1",message="role.startupProbe.successThreshold must be 1"
// +kubebuilder:validation:XValidation:rule="!has(self.livenessProbe) || !has(self.livenessProbe.successThreshold) || self.livenessProbe.successThreshold == 1",message="role.livenessProbe.successThreshold must be 1"
// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each role.envFrom entry must set exactly one of configMapRef or secretRef"
type RoleSpec struct {
	// Name uniquely identifies the role (DNS-1123 label, <=24 chars).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=24
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`

	// Ingress marks whether Pods of this role (Leader Pods when groupSize>=2) receive primary
	// serving traffic via the main Service and GAIE InferencePool. Defaults to true when
	// spec.roles has length 1; in multi-role deployments at least one role must set ingress=true.
	// +optional
	Ingress *bool `json:"ingress,omitempty"`

	// Replicas sets the desired static replica count (Deployment Pods or LWS groups; defaults to 1
	// when omitted and autoscaling is nil).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=256
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`

	// GroupSize sets Pods per replica: 1 (default) renders a Deployment; >=2 renders a LeaderWorkerSet.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=128
	// +optional
	GroupSize int32 `json:"groupSize,omitempty"`

	// Image is the container image for this role.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image"`

	// ImagePullPolicy controls container image pull policy (Always, IfNotPresent, Never).
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	// +optional
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`

	// Command sets Kubernetes-native exec argv (mutually exclusive with script).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Command []string `json:"command,omitempty"`

	// Args sets container args (mutually exclusive with script).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	// +optional
	Args []string `json:"args,omitempty"`

	// Script runs a non-login POSIX shell script via /bin/sh -c (mutually exclusive with command/args).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	// +optional
	Script string `json:"script,omitempty"`

	// Worker optionally overrides command/args/script for headless LWS worker Pods when groupSize >= 2.
	// +optional
	Worker *WorkerExecSpec `json:"worker,omitempty"`

	// WorkingDir sets the container working directory.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	WorkingDir string `json:"workingDir,omitempty"`

	// Ports exposes additional ports on this role's containers and optionally creates Services.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=16
	// +optional
	Ports []ContainerPortSpec `json:"ports,omitempty"`

	// Env sets environment variables on the role container.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=128
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`

	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +kubebuilder:validation:MaxItems=32
	// +optional
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`

	// Resources renders symmetric container Requests == Limits (Guaranteed QoS).
	// +kubebuilder:validation:MaxProperties=12
	// +optional
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources,omitempty"`

	// ResourceClaimTemplateName wires a Kubernetes DRA ResourceClaimTemplate onto this role's Pods.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ResourceClaimTemplateName string `json:"resourceClaimTemplateName,omitempty"`

	// ShmRatio sets /dev/shm memory EmptyDir size relative to container memory (default "0.5").
	// +optional
	ShmRatio string `json:"shmRatio,omitempty"`

	// StartupProbe configures container startup health checking (Leader-only when groupSize >= 2).
	// +optional
	StartupProbe *ProbeSpec `json:"startupProbe,omitempty"`

	// ReadinessProbe configures container readiness checking (Leader-only when groupSize >= 2).
	// +optional
	ReadinessProbe *ProbeSpec `json:"readinessProbe,omitempty"`

	// LivenessProbe configures container liveness checking.
	// +optional
	LivenessProbe *ProbeSpec `json:"livenessProbe,omitempty"`

	// NodeSelector constrains scheduling onto matching nodes.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations allows scheduling onto tainted nodes.
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// RuntimeClassName sets PodSpec.runtimeClassName for this role.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	RuntimeClassName *string `json:"runtimeClassName,omitempty"`

	// HostNetwork shares the host network namespace (denied by default unless allowed by SecurityPolicy;
	// automatically sets dnsPolicy=ClusterFirstWithHostNet).
	// +optional
	HostNetwork bool `json:"hostNetwork,omitempty"`

	// PodLabels merges custom labels into this role's PodTemplate.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	PodLabels map[string]string `json:"podLabels,omitempty"`

	// PodAnnotations merges custom annotations into this role's PodTemplate (e.g. Multus CNI).
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// Autoscaling configures independent KEDA scaling for this role.
	// +optional
	Autoscaling *AutoscalingSpec `json:"autoscaling,omitempty"`
}

// EffectiveGroupSize returns at least 1.
func (r RoleSpec) EffectiveGroupSize() int32 {
	if r.GroupSize >= 2 {
		return r.GroupSize
	}
	return 1
}

// AuxContainerSpec defines common fields shared by restricted init containers and native sidecars.
// Non-privileged security context (AllowPrivilegeEscalation=false, RunAsNonRoot=true,
// Capabilities.Drop=["ALL"], Seccomp=RuntimeDefault) is enforced unconditionally.
// +kubebuilder:validation:XValidation:rule="self.name != 'engine'",message="auxiliary container name 'engine' is reserved"
// +kubebuilder:validation:XValidation:rule="!(has(self.script) && size(self.script) > 0 && ((has(self.command) && size(self.command) > 0) || (has(self.args) && size(self.args) > 0)))",message="script is mutually exclusive with command and args"
// +kubebuilder:validation:XValidation:rule="!has(self.resources) || self.resources.all(k, !k.startsWith('hugepages-') && (type(self.resources[k]) == int ? self.resources[k] > 0 : quantity(self.resources[k]).compareTo(quantity('0')) > 0))",message="resources entries must be > 0 and cannot request hugepages-*"
// +kubebuilder:validation:XValidation:rule="!has(self.envFrom) || self.envFrom.all(s, has(s.configMapRef) != has(s.secretRef))",message="each envFrom entry must set exactly one of configMapRef or secretRef"
type AuxContainerSpec struct {
	// Name identifies the auxiliary container within the pod.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`
	// Image is the container image for the auxiliary container.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	Image string `json:"image"`
	// Command sets Kubernetes-native exec argv (mutually exclusive with script).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Command []string `json:"command,omitempty"`
	// Args sets Kubernetes-native exec args (mutually exclusive with script).
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	// +optional
	Args []string `json:"args,omitempty"`
	// Script runs a non-login POSIX shell script (mutually exclusive with command/args).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=65536
	// +optional
	Script string `json:"script,omitempty"`
	// Env injects environment variables into the container.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`
	// EnvFrom populates environment variables from ConfigMaps or Secrets.
	// +kubebuilder:validation:MaxItems=16
	// +optional
	EnvFrom []corev1.EnvFromSource `json:"envFrom,omitempty"`
	// Resources sets symmetric Requests == Limits (cannot request accelerators/fabric).
	// +kubebuilder:validation:MaxProperties=6
	// +optional
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources,omitempty"`
	// ShareVolumes mounts the role's non-credential volumes into this container when true (default true).
	// +kubebuilder:default=true
	// +optional
	ShareVolumes *bool `json:"shareVolumes,omitempty"`
	// LeaderOnly restricts this container to LWS leader Pods (and groupSize=1 Pods); composes orthogonally with roles[].
	// +optional
	LeaderOnly bool `json:"leaderOnly,omitempty"`
	// Roles restricts this container to the listed role names in spec.roles[]; empty matches all roles.
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	// +optional
	Roles []string `json:"roles,omitempty"`
}

// InitContainerSpec defines a restricted pre-start container sharing the role's volumes.
type InitContainerSpec = AuxContainerSpec

// SidecarSpec defines a restricted Kubernetes native sidecar container (initContainer with
// restartPolicy=Always) running alongside workload containers (e.g. P/D routing proxy, LoRA syncer).
// +kubebuilder:validation:XValidation:rule="!has(self.leaderOnly) || !self.leaderOnly || !has(self.ports) || self.ports.all(p, !has(p.exposeTarget) || p.exposeTarget != 'All')",message="leaderOnly sidecar ports cannot set exposeTarget=All"
// +kubebuilder:validation:XValidation:rule="!has(self.readyCheck) || !has(self.readyCheck.successThreshold) || self.readyCheck.successThreshold == 1",message="sidecar.readyCheck.successThreshold must be 1"
type SidecarSpec struct {
	AuxContainerSpec `json:",inline"`
	// Ports optionally exposes ports served by the sidecar.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=8
	// +optional
	Ports []ContainerPortSpec `json:"ports,omitempty"`
	// ReadyCheck renders as the native sidecar's startupProbe so the main container starts only after readiness.
	// +optional
	ReadyCheck *ProbeSpec `json:"readyCheck,omitempty"`
}

// VolumeSpec defines a standard Kubernetes volume mounted onto all roles or scoped to specific roles.
// +kubebuilder:validation:XValidation:rule="!['dshm', 'epp-config'].exists(r, r == self.name)",message="volumes[].name uses a reserved operator volume name"
// +kubebuilder:validation:XValidation:rule="(has(self.image) ? 1 : 0) + (has(self.persistentVolumeClaim) ? 1 : 0) + (has(self.secret) ? 1 : 0) + (has(self.configMap) ? 1 : 0) + (has(self.emptyDir) ? 1 : 0) + (has(self.csi) ? 1 : 0) == 1",message="volumes[] must specify exactly one of image, persistentVolumeClaim, secret, configMap, emptyDir, or csi"
// +kubebuilder:validation:XValidation:rule="!has(self.image) || (has(self.image.reference) && size(self.image.reference) > 0)",message="volumes[].image.reference is required"
// +kubebuilder:validation:XValidation:rule="!has(self.persistentVolumeClaim) || (has(self.persistentVolumeClaim.claimName) && size(self.persistentVolumeClaim.claimName) > 0)",message="volumes[].persistentVolumeClaim.claimName is required"
// +kubebuilder:validation:XValidation:rule="!has(self.secret) || (has(self.secret.secretName) && size(self.secret.secretName) > 0)",message="volumes[].secret.secretName is required"
// +kubebuilder:validation:XValidation:rule="!has(self.configMap) || (has(self.configMap.name) && size(self.configMap.name) > 0)",message="volumes[].configMap.name is required"
// +kubebuilder:validation:XValidation:rule="!has(self.csi) || (has(self.csi.driver) && size(self.csi.driver) > 0)",message="volumes[].csi.driver is required"
// +kubebuilder:validation:XValidation:rule="!has(self.emptyDir) || !has(self.emptyDir.medium) || size(self.emptyDir.medium) == 0 || self.emptyDir.medium == 'Memory'",message="volumes[].emptyDir.medium must be empty or Memory"
// +kubebuilder:validation:XValidation:rule="!has(self.subPath) || size(self.subPath) == 0 || (!self.subPath.startsWith('/') && !self.subPath.endsWith('/') && !self.subPath.contains('//') && !self.subPath.split('/').exists(seg, seg == '.' || seg == '..'))",message="volumes[].subPath must be a clean relative path without leading/trailing '/', '//', '.' or '..'"
// +kubebuilder:validation:XValidation:rule="self.mountPath.startsWith('/') && self.mountPath != '/'",message="volumes[].mountPath must be a non-root absolute path"
// +kubebuilder:validation:XValidation:rule="!self.mountPath.endsWith('/') && !self.mountPath.contains('//') && !self.mountPath.split('/').exists(seg, seg == '.' || seg == '..')",message="volumes[].mountPath must be a clean normalized path without trailing '/', '//', '.' or '..'"
// +kubebuilder:validation:XValidation:rule="!['/dev/shm', '/proc', '/sys', '/dev', '/etc', '/bin', '/sbin', '/usr', '/lib', '/lib64', '/run', '/var/run/secrets'].exists(p, self.mountPath == p || self.mountPath.startsWith(p + '/'))",message="volumes[].mountPath must not shadow or mount inside reserved system paths"
type VolumeSpec struct {
	// Name identifies the volume (DNS-1123 label).
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	Name string `json:"name"`
	// MountPath is where the volume is mounted inside containers.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=512
	MountPath string `json:"mountPath"`
	// SubPath mounts a single file or subdirectory from the referenced volume (e.g. model or checkpoint directory).
	// +kubebuilder:validation:MaxLength=512
	// +optional
	SubPath string `json:"subPath,omitempty"`
	// ReadOnly mounts the volume read-only (Image, Secret, and ConfigMap volumes are always mounted read-only).
	// +optional
	ReadOnly bool `json:"readOnly,omitempty"`
	// Roles restricts this volume mount to the listed role names in spec.roles[]; empty mounts on all roles.
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	// +optional
	Roles []string `json:"roles,omitempty"`
	// Image mounts an OCI artifact/model image directly via Kubernetes native ImageVolume.
	// +optional
	Image *corev1.ImageVolumeSource `json:"image,omitempty"`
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

// EPPSpec configures GAIE / llm-d InferencePool, InferenceObjective, and Dedicated Endpoint Picker (EPP).
type EPPSpec struct {
	// Enabled toggles InferencePool and Dedicated EPP creation (inherits manager default when omitted).
	// +optional
	Enabled *bool `json:"enabled,omitempty"`
	// Replicas sets the Dedicated EPP Deployment replica count (default 1; set >=2 for HA).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=16
	// +optional
	Replicas *int32 `json:"replicas,omitempty"`
	// FailureMode sets InferencePool.spec.endpointPickerRef.failureMode (FailClose or FailOpen).
	// +optional
	FailureMode EPPFailureMode `json:"failureMode,omitempty"`
	// Priority renders a GAIE InferenceObjective with this priority level when set.
	// +kubebuilder:validation:Minimum=0
	// +optional
	Priority *int32 `json:"priority,omitempty"`
	// Image overrides the default Endpoint Picker container image.
	// +kubebuilder:validation:MaxLength=512
	// +optional
	Image string `json:"image,omitempty"`
	// ConfigMapRef mounts a ConfigMap read-only at /etc/epp inside the EPP container (e.g. EndpointPickerConfig).
	// +optional
	ConfigMapRef *corev1.LocalObjectReference `json:"configMapRef,omitempty"`
	// Args appends extra CLI flags to the EPP container (e.g. "--config-file=/etc/epp/config.yaml").
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Args []string `json:"args,omitempty"`
	// Env appends environment variables to the EPP container.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=64
	// +optional
	Env []corev1.EnvVar `json:"env,omitempty"`
	// Resources overrides EPP container CPU/memory requests and limits.
	// +kubebuilder:validation:MaxProperties=4
	// +optional
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources,omitempty"`
}

// ExposeAuthSpec configures gateway-level ext_authz authentication on the generated
// HTTPRoute using the standard auth.scclabs.dev/* annotation contract (e.g. gateway-authz).
// The operator never creates or mutates the referenced Secret; it validates that existing
// Secrets are Opaque and labeled auth.scclabs.dev/credentials=true while preserving
// read-only Secret RBAC.
type ExposeAuthSpec struct {
	// Mode selects the authentication mode ("Bearer" for Authorization: Bearer / X-Api-Key,
	// or "Basic" for HTTP Basic Auth).
	Mode ExposeAuthMode `json:"mode"`
	// SecretRef references an existing same-namespace Opaque Secret labeled
	// auth.scclabs.dev/credentials=true containing credentials for gateway ext_authz.
	// +kubebuilder:validation:XValidation:rule="has(self.name) && size(self.name) > 0",message="spec.expose.auth.secretRef.name is required"
	SecretRef corev1.LocalObjectReference `json:"secretRef"`
	// StripAuthorization controls whether the gateway removes Authorization / X-Api-Key headers
	// before forwarding upstream. Defaults to true for Bearer and false for Basic when omitted.
	// +optional
	StripAuthorization *bool `json:"stripAuthorization,omitempty"`
}

// ExposeSpec exposes this InferenceDeployment directly over a same-namespace Gateway API
// HTTPRoute (ideploy-route-<name>) when non-nil.
// +kubebuilder:validation:XValidation:rule="!has(self.auth) || !has(self.routeAnnotations) || !['auth.scclabs.dev/mode', 'auth.scclabs.dev/secret', 'auth.scclabs.dev/strip-authorization'].exists(k, k in self.routeAnnotations)",message="spec.expose.routeAnnotations must not override auth.scclabs.dev/* keys when spec.expose.auth is set"
type ExposeSpec struct {
	// GatewayRef targets the parent Gateway; inherits --default-gateway-name /
	// --default-gateway-namespace when omitted.
	// +optional
	GatewayRef *ObjectRef `json:"gatewayRef,omitempty"`
	// GatewaySectionName sets parentRefs[0].sectionName; inherits --default-gateway-section-name when omitted.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	GatewaySectionName string `json:"gatewaySectionName,omitempty"`
	// ModelNames lists logical model names matched by the HTTPRoute (defaults to [metadata.name] when empty).
	// +kubebuilder:validation:MaxItems=32
	// +optional
	ModelNames []string `json:"modelNames,omitempty"`
	// Hostnames restricts the HTTPRoute to these hostnames. When omitted and the
	// operator is configured with --default-gateway-base-domain, a collision-free
	// single-level hostname "<label>--<namespace>.<baseDomain>" is generated automatically.
	// +kubebuilder:validation:MaxItems=16
	// +optional
	Hostnames []string `json:"hostnames,omitempty"`
	// Match customizes path prefix, model header key, and optional InferenceModelRewrite output.
	// +optional
	Match *RouteMatchSpec `json:"match,omitempty"`
	// Auth configures gateway-level Bearer (OpenAI API Key) or Basic authentication
	// on the generated HTTPRoute via auth.scclabs.dev/* annotations.
	// +optional
	Auth *ExposeAuthSpec `json:"auth,omitempty"`
	// RequestTimeoutSeconds sets Gateway API HTTPRoute timeouts.request (default 300s).
	// +kubebuilder:validation:Minimum=0
	// +optional
	RequestTimeoutSeconds int32 `json:"requestTimeoutSeconds,omitempty"`
	// RouteAnnotations propagates custom annotations onto the generated HTTPRoute.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	RouteAnnotations map[string]string `json:"routeAnnotations,omitempty"`
}

// GangSchedulingSpec configures all-or-nothing gang scheduling via Volcano or scheduler-plugins PodGroups when non-nil.
type GangSchedulingSpec struct {
	// Provider selects "volcano" (scheduling.volcano.sh/v1beta1), "scheduler-plugins"
	// (scheduling.x-k8s.io/v1alpha1), or "auto" (prefers Volcano when installed).
	// +kubebuilder:default=auto
	// +kubebuilder:validation:Enum=auto;volcano;scheduler-plugins
	// +optional
	Provider string `json:"provider,omitempty"`
	// Queue specifies the Volcano queue name (defaults to "default").
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Queue string `json:"queue,omitempty"`
	// SchedulerName optionally overrides the Pod schedulerName used for gang scheduling.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	SchedulerName string `json:"schedulerName,omitempty"`
	// MinMember optionally overrides the aggregate co-scheduled Pod count.
	// +kubebuilder:validation:Minimum=1
	// +optional
	MinMember int32 `json:"minMember,omitempty"`
	// MinResources optionally overrides minimum aggregate resource requirements on the PodGroup.
	// +kubebuilder:validation:MaxProperties=12
	// +optional
	MinResources map[corev1.ResourceName]resource.Quantity `json:"minResources,omitempty"`
}

// RolloutSpec configures RollingUpdate bounds applied to both Deployments and LeaderWorkerSets.
// +kubebuilder:validation:XValidation:rule="(has(self.maxSurge) ? self.maxSurge : 0) + (has(self.maxUnavailable) ? self.maxUnavailable : 0) > 0",message="rollout must set maxSurge > 0 or maxUnavailable > 0"
type RolloutSpec struct {
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxSurge int32 `json:"maxSurge,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxUnavailable int32 `json:"maxUnavailable,omitempty"`
}

// PDBSpec configures a PodDisruptionBudget for serving workloads when non-nil.
// +kubebuilder:validation:XValidation:rule="!(has(self.minAvailable) && size(self.minAvailable) > 0 && has(self.maxUnavailable) && size(self.maxUnavailable) > 0)",message="minAvailable and maxUnavailable are mutually exclusive"
type PDBSpec struct {
	// MinAvailable accepts an integer or percentage string (e.g. "1" or "50%"). Mutually exclusive with MaxUnavailable.
	// +optional
	MinAvailable string `json:"minAvailable,omitempty"`
	// MaxUnavailable accepts an integer or percentage string (e.g. "1" or "25%"). Mutually exclusive with MinAvailable.
	// +optional
	MaxUnavailable string `json:"maxUnavailable,omitempty"`
}

// HardwareFaultHealingSpec configures automatic GPU/RDMA hardware fault isolation
// (including full LWS replica-group leader isolation) and eviction when non-nil.
type HardwareFaultHealingSpec struct {
	// AutoIsolate removes inference.scclabs.dev/serving and sets inference.scclabs.dev/isolated=true
	// on impacted Pods (and co-grouped LWS Leader Pods) running on unhealthy nodes (default true).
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

// AvailabilitySpec configures rollout bounds, PDB, hardware fault healing, and graceful shutdown.
type AvailabilitySpec struct {
	// Rollout configures RollingUpdate maxSurge / maxUnavailable across Deployments and LeaderWorkerSets.
	// +optional
	Rollout *RolloutSpec `json:"rollout,omitempty"`
	// PDB renders PodDisruptionBudgets when non-nil.
	// +optional
	PDB *PDBSpec `json:"pdb,omitempty"`
	// HardwareFaultHealing monitors host node GPU/RDMA health and isolates/evicts impacted Pods when non-nil.
	// +optional
	HardwareFaultHealing *HardwareFaultHealingSpec `json:"hardwareFaultHealing,omitempty"`
	// TerminationGracePeriodSeconds overrides Pod terminationGracePeriodSeconds (default 120).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3600
	// +optional
	TerminationGracePeriodSeconds *int64 `json:"terminationGracePeriodSeconds,omitempty"`
	// PreStopSleepSeconds injects a preStop sleep hook before SIGTERM (default 15 when omitted).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=600
	// +optional
	PreStopSleepSeconds *int32 `json:"preStopSleepSeconds,omitempty"`
}

// InferenceDeploymentSpec defines the desired multi-role inference workloads, volumes, gateway pool, and policies.
type InferenceDeploymentSpec struct {
	// Suspend stops all workloads, EPP, ScaledObjects, and HTTPRoutes without deleting the resource.
	// +optional
	Suspend bool `json:"suspend,omitempty"`

	// ServingPorts lists primary inference HTTP/gRPC ports (defaults to [8000] when omitted; max 8 matching GAIE InferencePool),
	// exposed on the main Service and GAIE InferencePool.spec.targetPorts[].
	// +listType=set
	// +kubebuilder:validation:MaxItems=8
	// +optional
	ServingPorts []PortNumber `json:"servingPorts,omitempty"`

	// PriorityClassName applies uniformly across all role Pods and the Gang PodGroup.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	PriorityClassName string `json:"priorityClassName,omitempty"`

	// ImagePullSecrets configures image pull credentials shared across all roles and auxiliary containers.
	// +kubebuilder:validation:MaxItems=16
	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// SecurityContext configures safe Pod-level UID/GID/FSGroup/RunAsNonRoot identity controls.
	// +optional
	SecurityContext *PodSecurityContextSpec `json:"securityContext,omitempty"`

	// Volumes mounts OCI images, PVCs, Secrets, ConfigMaps, EmptyDirs, or inline CSI volumes into all or selected roles.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Volumes []VolumeSpec `json:"volumes,omitempty"`

	// InitContainers defines restricted pre-start containers sharing role volumes.
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=4
	// +optional
	InitContainers []InitContainerSpec `json:"initContainers,omitempty"`

	// Sidecars defines restricted Kubernetes native sidecar containers (initContainers with restartPolicy=Always).
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=4
	// +optional
	Sidecars []SidecarSpec `json:"sidecars,omitempty"`

	// Roles defines the workload topology (1-8 roles; groupSize=1 Deployment or groupSize>=2 LeaderWorkerSet).
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=8
	Roles []RoleSpec `json:"roles"`

	// EPP configures GAIE / llm-d InferencePool, InferenceObjective, and Dedicated Endpoint Picker.
	// +optional
	EPP *EPPSpec `json:"epp,omitempty"`

	// Expose renders a same-namespace 1:1 Gateway API HTTPRoute (ideploy-route-<name>) when non-nil.
	// +optional
	Expose *ExposeSpec `json:"expose,omitempty"`

	// HeadlessService renders <name>-workers (clusterIP: None, publishNotReadyAddresses: true)
	// selecting all workload Pods across spec.roles[] (excluding EPP Pods).
	// +optional
	HeadlessService bool `json:"headlessService,omitempty"`

	// GangScheduling enables co-scheduling across all roles via Volcano or scheduler-plugins PodGroups when non-nil.
	// +optional
	GangScheduling *GangSchedulingSpec `json:"gangScheduling,omitempty"`

	// Availability configures rollout bounds, PDB, hardware fault healing, and graceful shutdown.
	// +optional
	Availability *AvailabilitySpec `json:"availability,omitempty"`

	// TTLSecondsAfterReady automatically transitions workloads to Stopped after the deployment
	// has been Ready (tracked via status.readySince) for this many seconds.
	// +kubebuilder:validation:Minimum=1
	// +optional
	TTLSecondsAfterReady *int64 `json:"ttlSecondsAfterReady,omitempty"`
}
