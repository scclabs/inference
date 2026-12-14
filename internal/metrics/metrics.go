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
	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

const (
	labelNamespace = "namespace"
	labelName      = "name"
)

var (
	allPhases = []v1.ServicePhase{
		v1.ServicePhaseWarmingCache,
		v1.ServicePhaseStarting,
		v1.ServicePhaseReady,
		v1.ServicePhaseUpdating,
		v1.ServicePhasePreempting,
		v1.ServicePhaseDegraded,
		v1.ServicePhaseStopped,
		v1.ServicePhaseScaledToZero,
	}

	// ServicePhase tracks the current phase of each InferenceService (1 for active phase, 0 otherwise).
	ServicePhase = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "infersvc_service_phase",
			Help: "Current phase of each InferenceService (1 for current phase, 0 otherwise).",
		},
		[]string{labelNamespace, labelName, "pool_mode", "engine", "phase"},
	)

	// ServiceReadyReplicas reports the observed ready replica count for an InferenceService.
	ServiceReadyReplicas = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "infersvc_service_ready_replicas",
			Help: "Number of ready serving replicas for an InferenceService.",
		},
		[]string{labelNamespace, labelName},
	)

	// ServiceDesiredReplicas reports the desired replica count for an InferenceService.
	ServiceDesiredReplicas = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "infersvc_service_desired_replicas",
			Help: "Number of desired serving replicas for an InferenceService.",
		},
		[]string{labelNamespace, labelName},
	)

	// ServiceActiveLoRAs reports the number of active LoRA adapters attached to a base InferenceService.
	ServiceActiveLoRAs = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "infersvc_service_active_loras",
			Help: "Number of active LoRABindings attached to an InferenceService.",
		},
		[]string{labelNamespace, labelName},
	)

	// ColdStartDuration observes the time from InferenceService creation to Ready phase.
	ColdStartDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "infersvc_cold_start_duration_seconds",
			Help:    "Duration in seconds from InferenceService creation to first Ready state.",
			Buckets: []float64{5, 15, 30, 60, 120, 300, 600, 1200, 1800},
		},
		[]string{labelNamespace, "engine", "topology"},
	)

	// ReconcileErrors counts controller reconcile errors categorized by controller and reason.
	ReconcileErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "infersvc_reconcile_errors_total",
			Help: "Total number of controller reconcile errors by controller and reason.",
		},
		[]string{"controller", "reason"},
	)

	// HardwareFaultIsolations counts pods isolated or evicted due to host hardware faults.
	HardwareFaultIsolations = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "infersvc_hardware_fault_isolations_total",
			Help: "Total number of serving pods isolated or evicted due to host hardware faults.",
		},
		[]string{labelNamespace, "action", "reason"},
	)

	// PodDiagnosisEvents counts structured pod failure diagnoses detected by the controller.
	PodDiagnosisEvents = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "infersvc_pod_diagnosis_total",
			Help: "Total number of workload pod failure diagnoses categorized by root cause.",
		},
		[]string{labelNamespace, "category"},
	)
)

func init() {
	ctrlmetrics.Registry.MustRegister(
		ServicePhase,
		ServiceReadyReplicas,
		ServiceDesiredReplicas,
		ServiceActiveLoRAs,
		ColdStartDuration,
		ReconcileErrors,
		HardwareFaultIsolations,
		PodDiagnosisEvents,
	)
}

// ObserveServiceStatus updates Prometheus gauges for an InferenceService.
func ObserveServiceStatus(svc *v1.InferenceService) {
	engine := string(svc.Spec.Engine.Type)
	if engine == "" {
		engine = string(v1.EngineVLLM)
	}
	poolMode := string(svc.Spec.PoolMode)
	if poolMode == "" {
		poolMode = string(v1.PoolModeDedicatedTenant)
	}
	for _, p := range allPhases {
		val := float64(0)
		if svc.Status.Phase == p {
			val = 1
		}
		ServicePhase.WithLabelValues(svc.Namespace, svc.Name, poolMode, engine, string(p)).Set(val)
	}
	ServiceReadyReplicas.WithLabelValues(svc.Namespace, svc.Name).Set(float64(svc.Status.ReadyReplicas))
	ServiceDesiredReplicas.WithLabelValues(svc.Namespace, svc.Name).Set(float64(svc.Status.DesiredReplicas))
	ServiceActiveLoRAs.WithLabelValues(svc.Namespace, svc.Name).Set(float64(svc.Status.ActiveLoRABindings))
}

// DeleteServiceMetrics removes all per-service Prometheus time series when an
// InferenceService is deleted so long-running operators never leak cardinality.
func DeleteServiceMetrics(namespace, name string) {
	match := prometheus.Labels{labelNamespace: namespace, labelName: name}
	ServicePhase.DeletePartialMatch(match)
	ServiceReadyReplicas.DeleteLabelValues(namespace, name)
	ServiceDesiredReplicas.DeleteLabelValues(namespace, name)
	ServiceActiveLoRAs.DeleteLabelValues(namespace, name)
}
