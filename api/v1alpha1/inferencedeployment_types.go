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
// +kubebuilder:printcolumn:name="URL",type=string,JSONPath=`.status.url`
// +kubebuilder:printcolumn:name="EPP",type=string,JSONPath=`.status.eppServiceEndpoint`,priority=1
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// InferenceDeployment declares a multi-role inference workload group backed by
// Deployments / LeaderWorkerSets, Volcano / scheduler-plugins PodGroups, KEDA ScaledObjects,
// and Gateway API / llm-d InferencePools.
type InferenceDeployment struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// +kubebuilder:validation:XValidation:rule="size(self.roles) == 1 ? (!has(self.roles[0].ingress) || self.roles[0].ingress) : self.roles.exists(r, has(r.ingress) && r.ingress)",message="at least one role must set ingress=true (and single-role deployments cannot set ingress=false)"
	// +kubebuilder:validation:XValidation:rule="!has(self.gangScheduling) || self.roles.all(r, !has(r.autoscaling) || !has(r.autoscaling.minReplicas) || r.autoscaling.minReplicas > 0)",message="gangScheduling cannot be combined with autoscaling.minReplicas=0"
	// +kubebuilder:validation:XValidation:rule="[0,1].all(i, i >= size(self.roles) || !has(self.roles[i].resources) || self.roles[i].resources.all(k, type(self.roles[i].resources[k]) == int ? self.roles[i].resources[k] > 0 : quantity(self.roles[i].resources[k]).compareTo(quantity('0')) > 0))",message="roles[].resources entries must be > 0"
	// +kubebuilder:validation:XValidation:rule="[2,3].all(i, i >= size(self.roles) || !has(self.roles[i].resources) || self.roles[i].resources.all(k, type(self.roles[i].resources[k]) == int ? self.roles[i].resources[k] > 0 : quantity(self.roles[i].resources[k]).compareTo(quantity('0')) > 0))",message="roles[].resources entries must be > 0"
	// +kubebuilder:validation:XValidation:rule="[4,5].all(i, i >= size(self.roles) || !has(self.roles[i].resources) || self.roles[i].resources.all(k, type(self.roles[i].resources[k]) == int ? self.roles[i].resources[k] > 0 : quantity(self.roles[i].resources[k]).compareTo(quantity('0')) > 0))",message="roles[].resources entries must be > 0"
	// +kubebuilder:validation:XValidation:rule="[6,7].all(i, i >= size(self.roles) || !has(self.roles[i].resources) || self.roles[i].resources.all(k, type(self.roles[i].resources[k]) == int ? self.roles[i].resources[k] > 0 : quantity(self.roles[i].resources[k]).compareTo(quantity('0')) > 0))",message="roles[].resources entries must be > 0"
	// +kubebuilder:validation:XValidation:rule="!has(self.epp) || !has(self.epp.resources) || self.epp.resources.all(k, !k.startsWith('hugepages-') && (type(self.epp.resources[k]) == int ? self.epp.resources[k] > 0 : quantity(self.epp.resources[k]).compareTo(quantity('0')) > 0))",message="epp.resources entries must be > 0 and cannot request hugepages-*"
	// +kubebuilder:validation:XValidation:rule="!has(self.volumes) || self.volumes.all(v, !has(v.roles) || v.roles.all(rn, self.roles.exists(r, r.name == rn)))",message="volumes[].roles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="!has(self.initContainers) || self.initContainers.all(c, !has(c.roles) || size(c.roles) == 0 || c.roles.all(rn, self.roles.exists(r, r.name == rn)))",message="initContainers[].roles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="!has(self.sidecars) || self.sidecars.all(s, !has(s.roles) || size(s.roles) == 0 || s.roles.all(rn, self.roles.exists(r, r.name == rn)))",message="sidecars[].roles entries must reference defined spec.roles[].name values"
	// +kubebuilder:validation:XValidation:rule="!has(self.headlessService) || !self.headlessService || size(self.roles) == 1 || self.roles.all(r, r.name != 'workers')",message="multi-role deployments with headlessService=true cannot name a role 'workers'"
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
