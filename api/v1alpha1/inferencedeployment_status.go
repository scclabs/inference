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
	ReasonDeploymentReady          = "DeploymentReady"
	ReasonWarmingCache             = "WarmingCache"
	ReasonQueuePending             = "QueuePending"
	ReasonUnschedulable            = "Unschedulable"
	ReasonStarting                 = "Starting"
	ReasonUpdating                 = "Updating"
	ReasonPreempting               = "Preempting"
	ReasonStopped                  = "Stopped"
	ReasonScaledToZero             = "ScaledToZero"
	ReasonInvalidSpec              = "InvalidSpec"
	ReasonImagePullFailure         = "ImagePullFailure"
	ReasonInitContainerFailed      = "InitContainerFailed"
	ReasonOOMKilled                = "OOMKilled"
	ReasonEngineCrash              = "EngineCrash"
	ReasonHardwareFaultIsolated    = "HardwareFaultIsolated"
	ReasonLeaderWorkerSetCRDAbsent = "LeaderWorkerSetCRDAbsent"
	ReasonEPPDisabled              = "EPPDisabled"
	ReasonNoAvailableBackends      = "NoAvailableBackends"
	ReasonBackendsMissing          = "BackendsMissing"
)

// Starting steps reported alongside Starting phase for cold-start visibility.
const (
	StepAllocatingResources = "AllocatingResources"
	StepPullingImage        = "PullingImage"
	StepMountingStorage     = "MountingStorage"
	StepStartingContainers  = "StartingContainers"
)

// WorkerSummary provides a compact count summary of workload pod states across all roles.
type WorkerSummary struct {
	Total   int32 `json:"total"`
	Pending int32 `json:"pending,omitempty"`
	Running int32 `json:"running,omitempty"`
	Ready   int32 `json:"ready,omitempty"`
	Failed  int32 `json:"failed,omitempty"`
}

// ServiceEndpoint describes an exposed Service or EPP endpoint created for an InferenceDeployment.
type ServiceEndpoint struct {
	Name        string          `json:"name"`
	Role        string          `json:"role,omitempty"`
	ServiceName string          `json:"serviceName,omitempty"`
	Port        int32           `json:"port,omitempty"`
	Protocol    corev1.Protocol `json:"protocol,omitempty"`
	AppProtocol string          `json:"appProtocol,omitempty"`
	URL         string          `json:"url"`
}

// RoleStatus summarizes effective compute shape (including resources mutated by external
// webhooks) and live replica progress for a single workload role.
type RoleStatus struct {
	Name            string              `json:"name"`
	Kind            RoleKind            `json:"kind,omitempty"`
	WorkloadKind    string              `json:"workloadKind,omitempty"`
	WorkloadName    string              `json:"workloadName,omitempty"`
	Flavor          string              `json:"flavor,omitempty"`
	GPUType         string              `json:"gpuType,omitempty"`
	GPUs            int32               `json:"gpus,omitempty"`
	Resources       corev1.ResourceList `json:"resources,omitempty"`
	DesiredReplicas int32               `json:"desiredReplicas"`
	ReadyReplicas   int32               `json:"readyReplicas"`
	UpdatedReplicas int32               `json:"updatedReplicas,omitempty"`
}

// InferenceDeploymentStatus reports O(1) observed compilation, endpoints, resolved resources, and runtime diagnosis.
type InferenceDeploymentStatus struct {
	Phase              DeploymentPhase `json:"phase,omitempty"`
	StartingStep       string          `json:"startingStep,omitempty"`
	Message            string          `json:"message,omitempty"`
	FailureDiagnosis   string          `json:"failureDiagnosis,omitempty"`
	ObservedGeneration int64           `json:"observedGeneration,omitempty"`
	ActiveModelDigest  string          `json:"activeModelDigest,omitempty"`
	Flavor             string          `json:"flavor,omitempty"`
	BoundModelCache    string          `json:"boundModelCache,omitempty"`
	InferencePoolName  string          `json:"inferencePoolName,omitempty"`
	EPPServiceEndpoint string          `json:"eppServiceEndpoint,omitempty"`
	HTTPRouteName      string          `json:"httpRouteName,omitempty"`
	ReadyReplicas      int32           `json:"readyReplicas,omitempty"`
	DesiredReplicas    int32           `json:"desiredReplicas,omitempty"`
	ResolvedTotalGPUs  int32           `json:"resolvedTotalGPUs,omitempty"`
	IsolatedPods       int32           `json:"isolatedPods,omitempty"`
	WorkerSummary      *WorkerSummary  `json:"workerSummary,omitempty"`
	// +listType=atomic
	Endpoints []ServiceEndpoint `json:"endpoints,omitempty"`
	// +listType=map
	// +listMapKey=name
	// +kubebuilder:validation:MaxItems=8
	Roles           []RoleStatus `json:"roles,omitempty"`
	CurrentRevision string       `json:"currentRevision,omitempty"`
	ReadySince      *metav1.Time `json:"readySince,omitempty"`
	LastActiveTime  *metav1.Time `json:"lastActiveTime,omitempty"`
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}
