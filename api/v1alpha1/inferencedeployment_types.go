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

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=ideploy,categories=all
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Ready",type=integer,JSONPath=`.status.readyReplicas`
// +kubebuilder:printcolumn:name="Desired",type=integer,JSONPath=`.status.desiredReplicas`
// +kubebuilder:printcolumn:name="GPUs",type=integer,JSONPath=`.status.resolvedTotalGPUs`
// +kubebuilder:printcolumn:name="EPP",type=string,JSONPath=`.status.eppServiceEndpoint`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// InferenceDeployment declares a distributed inference deployment group backed by
// Deployments / LeaderWorkerSets and Gateway API / llm-d using a unified roles[] topology.
type InferenceDeployment struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:XValidation:rule="self.roles.all(r, (has(r.image) && size(r.image) > 0) || (has(self.engine.image) && size(self.engine.image) > 0))",message="spec.engine.image is required (or set image on every role)"
	// +kubebuilder:validation:XValidation:rule="!has(self.resources) || self.resources.all(k, !k.startsWith('hugepages-') && (type(self.resources[k]) == int ? self.resources[k] > 0 : quantity(self.resources[k]).compareTo(quantity('0')) > 0))",message="spec.resources entries must be > 0 and cannot request hugepages-*"
	// +kubebuilder:validation:XValidation:rule="[0,1].all(i, i >= size(self.roles) || !has(self.roles[i].resources) || self.roles[i].resources.all(k, type(self.roles[i].resources[k]) == int ? self.roles[i].resources[k] > 0 : quantity(self.roles[i].resources[k]).compareTo(quantity('0')) > 0))",message="roles[].resources entries must be > 0"
	// +kubebuilder:validation:XValidation:rule="[2,3].all(i, i >= size(self.roles) || !has(self.roles[i].resources) || self.roles[i].resources.all(k, type(self.roles[i].resources[k]) == int ? self.roles[i].resources[k] > 0 : quantity(self.roles[i].resources[k]).compareTo(quantity('0')) > 0))",message="roles[].resources entries must be > 0"
	// +kubebuilder:validation:XValidation:rule="[4,5].all(i, i >= size(self.roles) || !has(self.roles[i].resources) || self.roles[i].resources.all(k, type(self.roles[i].resources[k]) == int ? self.roles[i].resources[k] > 0 : quantity(self.roles[i].resources[k]).compareTo(quantity('0')) > 0))",message="roles[].resources entries must be > 0"
	// +kubebuilder:validation:XValidation:rule="[6,7].all(i, i >= size(self.roles) || !has(self.roles[i].resources) || self.roles[i].resources.all(k, type(self.roles[i].resources[k]) == int ? self.roles[i].resources[k] > 0 : quantity(self.roles[i].resources[k]).compareTo(quantity('0')) > 0))",message="roles[].resources entries must be > 0"
	// +kubebuilder:validation:XValidation:rule="!has(self.volumes) || self.volumes.all(v, !has(v.roles) || v.roles.all(rn, self.roles.exists(r, r.name == rn)))",message="volumes[].roles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="!has(self.initContainers) || self.initContainers.all(c, !has(c.roles) || size(c.roles) == 0 || c.roles.all(rn, self.roles.exists(r, r.name == rn)))",message="initContainers[].roles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="!has(self.sidecars) || self.sidecars.all(s, !has(s.roles) || size(s.roles) == 0 || s.roles.all(rn, self.roles.exists(r, r.name == rn)))",message="sidecars[].roles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="!has(self.podLabels) || self.podLabels.all(k, !k.startsWith('kueue.x-k8s.io/') && !k.startsWith('inference.scclabs.dev/') && !k.startsWith('app.kubernetes.io/') && !k.startsWith('leaderworkerset.x-k8s.io/'))",message="spec.podLabels cannot use reserved kueue.x-k8s.io/, inference.scclabs.dev/, app.kubernetes.io/, or leaderworkerset.x-k8s.io/ prefixes"
	// +kubebuilder:validation:XValidation:rule="!has(self.podAnnotations) || self.podAnnotations.all(k, !k.startsWith('kueue.x-k8s.io/') && !k.startsWith('inference.scclabs.dev/') && !k.startsWith('leaderworkerset.x-k8s.io/'))",message="spec.podAnnotations cannot use reserved kueue.x-k8s.io/, inference.scclabs.dev/, or leaderworkerset.x-k8s.io/ prefixes"
	// +kubebuilder:validation:XValidation:rule="!has(self.autoscaling) || size(self.roles) == 1",message="spec.autoscaling is only allowed for single-role deployments; configure spec.roles[].autoscaling for multi-role deployments"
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

// WantsRunning reports whether the deployment should currently serve traffic.
func (s *InferenceDeploymentSpec) WantsRunning() bool {
	return !s.Suspend
}
