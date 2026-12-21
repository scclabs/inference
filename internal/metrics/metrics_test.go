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

package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestAggregatedPhaseMetricsAndZeroLeakDeletion(t *testing.T) {
	SetPerServiceMetricsEnabled(false)
	defer SetPerServiceMetricsEnabled(true)

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "m-svc-1", Namespace: "ns-metrics"},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Type: v1.EngineVLLM, Image: "img"},
			Scheduling: v1.InferSchedulingSpec{
				CapacityPolicy: v1.CapacityPolicyGuaranteed,
			},
		},
		Status: v1.InferenceDeploymentStatus{Phase: v1.DeploymentPhaseStarting},
	}
	ObserveServiceStatus(svc)
	if got := testutil.ToFloat64(ServicesByPhase.WithLabelValues("ns-metrics", "Guaranteed", "vllm", "Starting")); got != 1 {
		t.Fatalf("Starting count = %v, want 1", got)
	}

	svc.Status.Phase = v1.DeploymentPhaseReady
	ObserveServiceStatus(svc)
	if got := testutil.ToFloat64(ServicesByPhase.WithLabelValues("ns-metrics", "Guaranteed", "vllm", "Ready")); got != 1 {
		t.Fatalf("Ready count = %v, want 1", got)
	}

	DeleteServiceMetrics("ns-metrics", "m-svc-1")
	if got := testutil.ToFloat64(ServicesByPhase.WithLabelValues("ns-metrics", "Guaranteed", "vllm", "Ready")); got != 0 {
		t.Fatalf("Ready count after delete = %v, want 0", got)
	}
}
