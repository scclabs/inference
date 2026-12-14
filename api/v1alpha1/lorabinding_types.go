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

// LoRABindingPhase summarizes dynamic LoRA adapter attachment state.
type LoRABindingPhase string

const (
	LoRAPhasePending      LoRABindingPhase = "Pending"
	LoRAPhaseWarmingCache LoRABindingPhase = "WarmingCache"
	LoRAPhaseLoading      LoRABindingPhase = "Loading"
	LoRAPhaseActive       LoRABindingPhase = "Active"
	LoRAPhaseUnloading    LoRABindingPhase = "Unloading"
	LoRAPhaseFailed       LoRABindingPhase = "Failed"
)

// LoRAAdapterSource locates a LoRA adapter directly via a PVC or remote storage URI
// without requiring ModelHub CRDs.
type LoRAAdapterSource struct {
	// PVCName mounts or references an existing PVC in the base service namespace.
	// +optional
	PVCName string `json:"pvcName,omitempty"`
	// SubPath selects the adapter directory inside the PVC.
	// +optional
	SubPath string `json:"subPath,omitempty"`
	// StorageURI specifies a remote LoRA adapter URI (e.g. s3://..., hf://..., gs://...).
	// +optional
	StorageURI string `json:"storageUri,omitempty"`
}

// LoRABindingSpec binds a LoRA adapter onto a SharedMultiLoRA base InferenceService,
// sourced either from a ModelHub ModelArtifact (adapterArtifactRef) or directly from
// a PVC/storageUri (adapterSource).
type LoRABindingSpec struct {
	// +kubebuilder:validation:MinLength=1
	ExposedModelName string `json:"exposedModelName"`
	// AdapterArtifactRef optionally references a ModelHub ModelArtifact when the ModelHub
	// adapter is enabled.
	// +optional
	AdapterArtifactRef ObjectRef `json:"adapterArtifactRef,omitempty"`
	// AdapterSource optionally locates the LoRA adapter directly via PVC or storageUri
	// without requiring ModelHub.
	// +optional
	AdapterSource        *LoRAAdapterSource `json:"adapterSource,omitempty"`
	TargetBaseServiceRef ObjectRef          `json:"targetBaseServiceRef"`
}

// LoRABindingStatus reports validation, loaded replica count, and EPP registration.
type LoRABindingStatus struct {
	Phase              LoRABindingPhase   `json:"phase,omitempty"`
	Message            string             `json:"message,omitempty"`
	LoadedReplicas     int32              `json:"loadedReplicas,omitempty"`
	RegisteredInEPP    bool               `json:"registeredInEPP,omitempty"`
	ObservedGeneration int64              `json:"observedGeneration,omitempty"`
	Conditions         []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=lora
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Model",type=string,JSONPath=`.spec.exposedModelName`
// +kubebuilder:printcolumn:name="Registered",type=boolean,JSONPath=`.status.registeredInEPP`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// LoRABinding attaches a tenant LoRA adapter dynamically onto a shared base pool.
type LoRABinding struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   LoRABindingSpec   `json:"spec,omitempty"`
	Status LoRABindingStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// LoRABindingList contains a list of LoRABinding.
type LoRABindingList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []LoRABinding `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &LoRABinding{}, &LoRABindingList{})
		return nil
	})
}
