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
	"k8s.io/apimachinery/pkg/runtime"
)

// ClusterInferenceFlavorSpec defines a cluster-administrator-curated compute,
// accelerator, high-speed fabric, and placement profile expanded read-only into
// referencing InferenceDeployments in memory using Kubernetes-native ResourceList.
// +kubebuilder:validation:XValidation:rule="!has(self.resources) || self.resources.all(k, !k.startsWith('hugepages-') && (type(self.resources[k]) == int ? self.resources[k] > 0 : quantity(self.resources[k]).compareTo(quantity('0')) > 0))",message="spec.resources entries must be > 0 and cannot request hugepages-*"
// +kubebuilder:validation:XValidation:rule="!has(self.podAnnotations) || self.podAnnotations.all(k, !k.startsWith('kueue.x-k8s.io/') && !k.startsWith('inference.scclabs.dev/') && !k.startsWith('leaderworkerset.x-k8s.io/'))",message="spec.podAnnotations cannot use reserved kueue.x-k8s.io/, inference.scclabs.dev/, or leaderworkerset.x-k8s.io/ prefixes"
type ClusterInferenceFlavorSpec struct {
	// Resources declares per-worker Kubernetes-native compute, accelerator, and fabric
	// resources (e.g. cpu, memory, nvidia.com/gpu, amd.com/gpu, rdma/hca, vpc.amazonaws.com/efa).
	// +kubebuilder:validation:MaxProperties=12
	// +optional
	Resources map[corev1.ResourceName]resource.Quantity `json:"resources,omitempty"`

	// ResourceClaimTemplateName optionally wires a Kubernetes DRA ResourceClaimTemplate
	// onto worker Pods as an alternative to extended accelerator keys in resources.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ResourceClaimTemplateName string `json:"resourceClaimTemplateName,omitempty"`

	// ShmRatio sets /dev/shm size relative to Memory (default "0.5").
	// +optional
	ShmRatio string `json:"shmRatio,omitempty"`

	// RDMAMode selects how high-speed fabric attaches to worker Pods: IB (default), Multus, or HostNetwork.
	// Admin-curated cluster flavors may grant HostNetwork even when tenant HostNetwork is denied.
	// +kubebuilder:validation:Enum=HostNetwork;Multus;IB
	// +optional
	RDMAMode string `json:"rdmaMode,omitempty"`

	// PodAnnotations attaches flavor-curated annotations (e.g. Multus CNI networks) onto worker Pods.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	PodAnnotations map[string]string `json:"podAnnotations,omitempty"`

	// EnvOverrides injects fabric-specific environment variables (e.g. NCCL_IB_DISABLE, FI_PROVIDER).
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	EnvOverrides map[string]string `json:"envOverrides,omitempty"`

	// NodeSelector constrains worker Pods to matching nodes (e.g. nvidia.com/gpu.product).
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Tolerations allow worker Pods to schedule onto tainted accelerator nodes.
	// +kubebuilder:validation:MaxItems=32
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// RuntimeClassName optionally selects the Kubernetes RuntimeClass (e.g. "nvidia")
	// for engine worker Pods using this flavor, unless explicitly overridden by
	// InferenceDeployment.spec.scheduling.runtimeClassName.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	RuntimeClassName string `json:"runtimeClassName,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=cif
// +kubebuilder:printcolumn:name="CPU",type=string,JSONPath=`.spec.resources.cpu`
// +kubebuilder:printcolumn:name="Memory",type=string,JSONPath=`.spec.resources.memory`
// +kubebuilder:printcolumn:name="RDMA",type=string,JSONPath=`.spec.rdmaMode`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ClusterInferenceFlavor is a built-in cluster-scoped read-only compute flavor
// referenced by InferenceDeployment.spec.flavorRef or spec.roles[].flavorRef.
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
