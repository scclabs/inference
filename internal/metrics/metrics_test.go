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
	SetPerDeploymentMetricsEnabled(false)
	defer SetPerDeploymentMetricsEnabled(false)

	// Empty phase must be ignored without creating a dirty phase="" time series.
	ObserveDeploymentStatus(&v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "uninit", Namespace: "ns-metrics"},
	})
	if got := testutil.ToFloat64(DeploymentsByPhase.WithLabelValues("ns-metrics", "")); got != 0 {
		t.Fatalf("empty phase count = %v, want 0", got)
	}

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "m-svc-1", Namespace: "ns-metrics"},
		Status:     v1.InferenceDeploymentStatus{Phase: v1.DeploymentPhaseStarting},
	}
	ObserveDeploymentStatus(svc)
	if got := testutil.ToFloat64(DeploymentsByPhase.WithLabelValues("ns-metrics", "Starting")); got != 1 {
		t.Fatalf("Starting count = %v, want 1", got)
	}

	svc.Status.Phase = v1.DeploymentPhaseReady
	ObserveDeploymentStatus(svc)
	if got := testutil.ToFloat64(DeploymentsByPhase.WithLabelValues("ns-metrics", "Ready")); got != 1 {
		t.Fatalf("Ready count = %v, want 1", got)
	}
	if got := testutil.ToFloat64(DeploymentsByPhase.WithLabelValues("ns-metrics", "Starting")); got != 0 {
		t.Fatalf("Starting count after transition = %v, want 0", got)
	}

	SetPerDeploymentMetricsEnabled(true)
	svc.Status.ReadyReplicas = 2
	svc.Status.DesiredReplicas = 2
	ObserveDeploymentStatus(svc)
	if got := testutil.ToFloat64(DeploymentPhase.WithLabelValues("ns-metrics", "m-svc-1", "Ready")); got != 1 {
		t.Fatalf("per-deployment Ready gauge = %v, want 1", got)
	}

	DeleteDeploymentMetrics("ns-metrics", "m-svc-1")
	if got := testutil.ToFloat64(DeploymentsByPhase.WithLabelValues("ns-metrics", "Ready")); got != 0 {
		t.Fatalf("Ready count after delete = %v, want 0", got)
	}
	if got := testutil.ToFloat64(DeploymentReadyReplicas.WithLabelValues("ns-metrics", "m-svc-1")); got != 0 {
		t.Fatalf("DeploymentReadyReplicas after delete = %v, want 0", got)
	}
}

func TestNormalizeHardwareFaultReason(t *testing.T) {
	cases := map[string]string{
		"NodeReady=False":                    "NodeNotReady",
		"NodeTaint nvidia.com/gpu=unhealthy": "NodeTaint",
		"GPUProblem=True: XID 79":            "GPUProblem",
		"RDMAUnhealthy=True":                 "RDMAUnhealthy",
		"arbitrary custom error 12345":       "HardwareFault",
	}
	for raw, want := range cases {
		if got := NormalizeHardwareFaultReason(raw); got != want {
			t.Errorf("NormalizeHardwareFaultReason(%q) = %q, want %q", raw, got, want)
		}
	}
}
