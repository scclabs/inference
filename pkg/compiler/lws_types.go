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

package compiler

import (
	"encoding/json"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// LeaderWorkerSet is a zero-external-dependency typed representation of
// leaderworkerset.x-k8s.io/v1 LeaderWorkerSet used to eliminate heavy
// DefaultUnstructuredConverter reflection on the hot compilation path.
type LeaderWorkerSet struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              LeaderWorkerSetSpec `json:"spec"`
}

// LWSRollingUpdateConfig configures LeaderWorkerSet RollingUpdate bounds.
type LWSRollingUpdateConfig struct {
	MaxUnavailable intstr.IntOrString `json:"maxUnavailable"`
	MaxSurge       intstr.IntOrString `json:"maxSurge"`
}

// LWSRolloutStrategy configures LeaderWorkerSet rollout strategy.
type LWSRolloutStrategy struct {
	Type                       string                  `json:"type"`
	RollingUpdateConfiguration *LWSRollingUpdateConfig `json:"rollingUpdateConfiguration,omitempty"`
}

// LeaderWorkerSetSpec models the subset of LeaderWorkerSet spec emitted by inference.
type LeaderWorkerSetSpec struct {
	// Replicas is omitted (nil) when KEDA owns scaling on an existing LeaderWorkerSet.
	Replicas             *int32               `json:"replicas,omitempty"`
	RolloutStrategy      *LWSRolloutStrategy  `json:"rolloutStrategy,omitempty"`
	LeaderWorkerTemplate LeaderWorkerTemplate `json:"leaderWorkerTemplate"`
}

// LeaderWorkerTemplate defines the leader and worker pod templates for a multi-node group.
type LeaderWorkerTemplate struct {
	Size           int32                  `json:"size"`
	RestartPolicy  string                 `json:"restartPolicy"`
	LeaderTemplate corev1.PodTemplateSpec `json:"leaderTemplate"`
	WorkerTemplate corev1.PodTemplateSpec `json:"workerTemplate"`
}

// IsApplyConfiguration implements runtime.ApplyConfiguration so LeaderWorkerSet
// can be passed directly to controller-runtime SSA helpers.
func (*LeaderWorkerSet) IsApplyConfiguration() {}

// DeepCopyObject implements runtime.Object.
func (l *LeaderWorkerSet) DeepCopyObject() runtime.Object {
	if l == nil {
		return nil
	}
	out := &LeaderWorkerSet{
		TypeMeta: l.TypeMeta,
		Spec: LeaderWorkerSetSpec{
			LeaderWorkerTemplate: LeaderWorkerTemplate{
				Size:          l.Spec.LeaderWorkerTemplate.Size,
				RestartPolicy: l.Spec.LeaderWorkerTemplate.RestartPolicy,
			},
		},
	}
	l.DeepCopyInto(&out.ObjectMeta)
	if l.Spec.Replicas != nil {
		r := *l.Spec.Replicas
		out.Spec.Replicas = &r
	}
	if l.Spec.RolloutStrategy != nil {
		rs := &LWSRolloutStrategy{Type: l.Spec.RolloutStrategy.Type}
		if l.Spec.RolloutStrategy.RollingUpdateConfiguration != nil {
			cfg := *l.Spec.RolloutStrategy.RollingUpdateConfiguration
			rs.RollingUpdateConfiguration = &cfg
		}
		out.Spec.RolloutStrategy = rs
	}
	l.Spec.LeaderWorkerTemplate.LeaderTemplate.DeepCopyInto(&out.Spec.LeaderWorkerTemplate.LeaderTemplate)
	l.Spec.LeaderWorkerTemplate.WorkerTemplate.DeepCopyInto(&out.Spec.LeaderWorkerTemplate.WorkerTemplate)
	return out
}

type lwsApplyMeta struct {
	Name            string                  `json:"name,omitempty"`
	Namespace       string                  `json:"namespace,omitempty"`
	Labels          map[string]string       `json:"labels,omitempty"`
	Annotations     map[string]string       `json:"annotations,omitempty"`
	OwnerReferences []metav1.OwnerReference `json:"ownerReferences,omitempty"`
}

type lwsApplyPayload struct {
	APIVersion string              `json:"apiVersion"`
	Kind       string              `json:"kind"`
	Metadata   lwsApplyMeta        `json:"metadata"`
	Spec       LeaderWorkerSetSpec `json:"spec"`
}

// MarshalApplyJSON encodes l directly to SSA-clean JSON (omitting zero creationTimestamp
// and status) without constructing intermediate map[string]any reflection trees.
func (l *LeaderWorkerSet) MarshalApplyJSON() ([]byte, error) {
	return json.Marshal(lwsApplyPayload{
		APIVersion: l.APIVersion,
		Kind:       l.Kind,
		Metadata: lwsApplyMeta{
			Name:            l.Name,
			Namespace:       l.Namespace,
			Labels:          l.Labels,
			Annotations:     l.Annotations,
			OwnerReferences: l.OwnerReferences,
		},
		Spec: l.Spec,
	})
}

// ToUnstructured converts l to an *unstructured.Unstructured when callers or tests
// need map-based inspection.
func (l *LeaderWorkerSet) ToUnstructured() (*unstructured.Unstructured, error) {
	raw, err := l.MarshalApplyJSON()
	if err != nil {
		return nil, err
	}
	u := &unstructured.Unstructured{}
	if err := u.UnmarshalJSON(raw); err != nil {
		return nil, err
	}
	return u, nil
}
