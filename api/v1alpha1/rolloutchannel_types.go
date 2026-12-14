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

// RolloutChannelPhase tracks atomic weight sync state between RL actors and rollout engines.
type RolloutChannelPhase string

const (
	RolloutChannelIdle           RolloutChannelPhase = "Idle"
	RolloutChannelDraining       RolloutChannelPhase = "Draining"
	RolloutChannelSyncingWeights RolloutChannelPhase = "SyncingWeights"
	RolloutChannelFlushingCache  RolloutChannelPhase = "FlushingCache"
	RolloutChannelServing        RolloutChannelPhase = "Serving"
	RolloutChannelFaulted        RolloutChannelPhase = "Faulted"
)

// RolloutRendezvousSpec configures NCCL/NIXL process-group rendezvous parameters
// shared between training actors and rollout inference replicas.
type RolloutRendezvousSpec struct {
	// MasterAddr specifies the rendezvous master hostname or IP (e.g. trainer rank-0 Pod/Service).
	// +optional
	MasterAddr string `json:"masterAddr,omitempty"`
	// MasterPort specifies the rendezvous port (default 29500).
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=65535
	// +optional
	MasterPort int32 `json:"masterPort,omitempty"`
	// WorldSize specifies the total participant count in the weight sync process group.
	// +kubebuilder:validation:Minimum=1
	// +optional
	WorldSize int32 `json:"worldSize,omitempty"`
	// GroupName names the distributed weight-sync communication group.
	// +optional
	GroupName string `json:"groupName,omitempty"`
}

// RolloutTransportSpec configures drain, sleep-level memory offloading, RDMA weight broadcast,
// rendezvous, and KV flush behavior.
type RolloutTransportSpec struct {
	// +kubebuilder:default=nccl-rdma
	// +kubebuilder:validation:Enum=nccl-rdma;nixl-rdma
	// +optional
	Protocol string `json:"protocol,omitempty"`
	// SleepLevel controls engine GPU memory offloading during drain/sync:
	// 1 offloads weights to CPU RAM (fast wake-up); 2 discards weights and KV cache
	// for full GPU sharing with co-located RL training actors.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Enum=1;2
	// +optional
	SleepLevel int32 `json:"sleepLevel,omitempty"`
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=0
	// +optional
	DrainTimeoutSeconds int32 `json:"drainTimeoutSeconds,omitempty"`
	// +optional
	AbortInFlightOnTimeout bool `json:"abortInFlightOnTimeout,omitempty"`
	// +kubebuilder:default=true
	// +optional
	FlushEPPAndEngineKVCache *bool `json:"flushEPPAndEngineKVCache,omitempty"`
	// Rendezvous carries distributed process-group bootstrap coordinates for NCCL/NIXL broadcast.
	// +optional
	Rendezvous *RolloutRendezvousSpec `json:"rendezvous,omitempty"`
}

// RolloutChannelSpec couples an upstream RL actor workload to an RLRollout InferenceService.
type RolloutChannelSpec struct {
	TrainTaskRef ObjectRef `json:"trainTaskRef"`
	// TrainTaskAPIGroup optionally overrides the upstream actor API group (default trainjob.scclabs.dev).
	// +optional
	TrainTaskAPIGroup string `json:"trainTaskAPIGroup,omitempty"`
	// TrainTaskKind optionally overrides the upstream actor Kind (default TrainTask).
	// +optional
	TrainTaskKind     string               `json:"trainTaskKind,omitempty"`
	RolloutServiceRef ObjectRef            `json:"rolloutServiceRef"`
	Transport         RolloutTransportSpec `json:"transport,omitempty"`
	// TargetPolicyVersion triggers a new synchronized policy barrier when updated.
	// +optional
	TargetPolicyVersion string `json:"targetPolicyVersion,omitempty"`
	// CheckpointPath optionally names a shared-storage checkpoint directory (e.g. "/checkpoints/step-1200")
	// passed to rollout engines during weight synchronization.
	// +optional
	CheckpointPath string `json:"checkpointPath,omitempty"`
}

// RolloutChannelStatus reports synchronization version, synced endpoint count, and timings.
type RolloutChannelStatus struct {
	Phase                        RolloutChannelPhase `json:"phase,omitempty"`
	Message                      string              `json:"message,omitempty"`
	ActivePolicyVersion          string              `json:"activePolicyVersion,omitempty"`
	SyncedEndpoints              int32               `json:"syncedEndpoints,omitempty"`
	SyncStartedAt                *metav1.Time        `json:"syncStartedAt,omitempty"`
	LastSyncDurationMilliseconds int64               `json:"lastSyncDurationMilliseconds,omitempty"`
	TotalSyncCount               int64               `json:"totalSyncCount,omitempty"`
	ObservedGeneration           int64               `json:"observedGeneration,omitempty"`
	Conditions                   []metav1.Condition  `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=rchan
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Policy",type=string,JSONPath=`.status.activePolicyVersion`
// +kubebuilder:printcolumn:name="Endpoints",type=integer,JSONPath=`.status.syncedEndpoints`
// +kubebuilder:printcolumn:name="Syncs",type=integer,JSONPath=`.status.totalSyncCount`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// RolloutChannel coordinates RL online sampling drains, per-pod weight broadcasts, and KV flushes.
type RolloutChannel struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   RolloutChannelSpec   `json:"spec,omitempty"`
	Status RolloutChannelStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// RolloutChannelList contains a list of RolloutChannel.
type RolloutChannelList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RolloutChannel `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &RolloutChannel{}, &RolloutChannelList{})
		return nil
	})
}
