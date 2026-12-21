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

// ClusterInferenceFlavorSpec defines a cluster-administrator-curated compute,
// accelerator, high-speed fabric, and placement profile expanded read-only into
// referencing InferenceDeployments in memory.
type ClusterInferenceFlavorSpec struct {
	// Accelerator specifies the per-worker accelerator shape (GPU/NPU/TPU or DRA claim).
	// +optional
	Accelerator *AcceleratorSpec `json:"accelerator,omitempty"`
	// NetworkDevice specifies the per-worker high-speed fabric shape (IB, Multus, HostNetwork, EFA).
	// +optional
	NetworkDevice *NetworkDeviceSpec `json:"networkDevice,omitempty"`
	// CPU specifies the per-worker CPU request/limit quantity (e.g. "16").
	// +optional
	CPU string `json:"cpu,omitempty"`
	// Memory specifies the per-worker memory request/limit quantity (e.g. "128Gi").
	// +optional
	Memory string `json:"memory,omitempty"`
	// ShmRatio sets /dev/shm size relative to Memory (default "0.5").
	// +optional
	ShmRatio string `json:"shmRatio,omitempty"`
	// NodeSelector constrains worker Pods to matching nodes.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`
	// Tolerations allow worker Pods to schedule onto tainted accelerator nodes.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=cif
// +kubebuilder:printcolumn:name="CPU",type=string,JSONPath=`.spec.cpu`
// +kubebuilder:printcolumn:name="Memory",type=string,JSONPath=`.spec.memory`
// +kubebuilder:printcolumn:name="Accel",type=integer,JSONPath=`.spec.accelerator.count`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ClusterInferenceFlavor is a built-in cluster-scoped read-only compute flavor
// referenced by InferenceDeployment.spec.flavorRef.
type ClusterInferenceFlavor struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec ClusterInferenceFlavorSpec `json:"spec,omitempty"`
}

// +kubebuilder:object:root=true

// ClusterInferenceFlavorList contains a list of ClusterInferenceFlavor.
type ClusterInferenceFlavorList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ClusterInferenceFlavor `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(scheme *runtime.Scheme) error {
		scheme.AddKnownTypes(SchemeGroupVersion, &ClusterInferenceFlavor{}, &ClusterInferenceFlavorList{})
		return nil
	})
}
