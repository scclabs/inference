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
	"strings"
	"sync"
	"sync/atomic"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const (
	labelNamespace = "namespace"
	labelName      = "name"
	labelEngine    = "engine"
)

type deploymentMetricKey struct {
	namespace string
	name      string
}

type aggregatedPhaseKey struct {
	namespace      string
	capacityPolicy string
	engine         string
	phase          v1.DeploymentPhase
}

type trackedDeploymentState struct {
	key               aggregatedPhaseKey
	emittedPerDeploy  bool
	prevCapacity      string
	prevEngine        string
	prevReady         int32
	prevDesired       int32
	hasPerDeployCache bool
}

var (
	// Default false: emit only low-cardinality aggregated gauges so 100k+ deployments
	// never trigger Prometheus time-series cardinality explosions.
	perDeploymentMetricsEnabled atomic.Bool

	aggMu               sync.Mutex
	deploymentPrevState = map[deploymentMetricKey]trackedDeploymentState{}
	phaseCounts         = map[aggregatedPhaseKey]float64{}

	allPhases = []v1.DeploymentPhase{
		v1.DeploymentPhaseWarmingCache,
		v1.DeploymentPhaseQueued,
		v1.DeploymentPhaseStarting,
		v1.DeploymentPhaseReady,
		v1.DeploymentPhaseUpdating,
		v1.DeploymentPhasePreempting,
		v1.DeploymentPhaseDegraded,
		v1.DeploymentPhaseStopped,
		v1.DeploymentPhaseScaledToZero,
	}

	// DeploymentsByPhase tracks low-cardinality aggregated deployment counts by
	// namespace, capacity_policy, engine, and phase. Safe at 100,000+ scale.
	DeploymentsByPhase = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "inference_deployments_by_phase",
			Help: "Aggregated count of InferenceDeployments grouped by namespace, capacity_policy, engine, and phase.",
		},
		[]string{labelNamespace, "capacity_policy", labelEngine, "phase"},
	)

	// DeploymentPhase tracks the current phase of each InferenceDeployment (1 active, 0 otherwise)
	// when per-deployment metrics are explicitly enabled.
	DeploymentPhase = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "inference_deployment_phase",
			Help: "Current phase of each InferenceDeployment (1 for current phase, 0 otherwise).",
		},
		[]string{labelNamespace, labelName, "capacity_policy", labelEngine, "phase"},
	)

	// DeploymentReadyReplicas reports the observed ready replica count for an InferenceDeployment.
	DeploymentReadyReplicas = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "inference_deployment_ready_replicas",
			Help: "Number of ready serving replicas for an InferenceDeployment.",
		},
		[]string{labelNamespace, labelName},
	)

	// DeploymentDesiredReplicas reports the desired replica count for an InferenceDeployment.
	DeploymentDesiredReplicas = prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "inference_deployment_desired_replicas",
			Help: "Number of desired serving replicas for an InferenceDeployment.",
		},
		[]string{labelNamespace, labelName},
	)

	// ColdStartDuration observes the time from InferenceDeployment creation to Ready phase.
	ColdStartDuration = prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Name:    "inference_cold_start_duration_seconds",
			Help:    "Duration in seconds from InferenceDeployment creation to first Ready state.",
			Buckets: []float64{5, 15, 30, 60, 120, 300, 600, 1200, 1800},
		},
		[]string{labelNamespace, labelEngine, "topology"},
	)

	// ReconcileErrors counts controller reconcile errors categorized by controller and reason.
	ReconcileErrors = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "inference_reconcile_errors_total",
			Help: "Total number of controller reconcile errors by controller and reason.",
		},
		[]string{"controller", "reason"},
	)

	// HardwareFaultIsolations counts pods isolated or evicted due to host hardware faults
	// using a bounded, normalized reason enum to prevent label cardinality explosion.
	HardwareFaultIsolations = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "inference_hardware_fault_isolations_total",
			Help: "Total number of serving pods isolated or evicted due to host hardware faults.",
		},
		[]string{labelNamespace, "action", "reason"},
	)

	// PodDiagnosisEvents counts structured pod failure diagnoses detected by the controller.
	PodDiagnosisEvents = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "inference_pod_diagnosis_total",
			Help: "Total number of workload pod failure diagnoses categorized by root cause.",
		},
		[]string{labelNamespace, "category"},
	)

	// ActivityProbeErrors counts failed background Prometheus activity batch syncs.
	ActivityProbeErrors = prometheus.NewCounter(
		prometheus.CounterOpts{
			Name: "inference_activity_probe_errors_total",
			Help: "Total number of background Prometheus activity batch sync failures.",
		},
	)
)

func init() {
	perDeploymentMetricsEnabled.Store(false)
	ctrlmetrics.Registry.MustRegister(
		DeploymentsByPhase,
		DeploymentPhase,
		DeploymentReadyReplicas,
		DeploymentDesiredReplicas,
		ColdStartDuration,
		ReconcileErrors,
		HardwareFaultIsolations,
		PodDiagnosisEvents,
		ActivityProbeErrors,
	)
}

// SetPerDeploymentMetricsEnabled controls whether high-cardinality per-deployment gauges
// are emitted alongside low-cardinality aggregated inference_deployments_by_phase gauges.
func SetPerDeploymentMetricsEnabled(enabled bool) {
	perDeploymentMetricsEnabled.Store(enabled)
}

// NormalizeHardwareFaultReason maps arbitrary node condition/taint fault details onto a
// small bounded Prometheus label enum so malicious or dynamic node messages cannot cause
// metric cardinality explosion.
func NormalizeHardwareFaultReason(raw string) string {
	switch {
	case strings.HasPrefix(raw, "NodeReady="):
		return "NodeNotReady"
	case strings.HasPrefix(raw, "NodeTaint "):
		return "NodeTaint"
	case strings.Contains(raw, "GPUProblem"):
		return "GPUProblem"
	case strings.Contains(raw, "RDMAUnhealthy"):
		return "RDMAUnhealthy"
	case strings.Contains(raw, "NVLinkUnhealthy"):
		return "NVLinkUnhealthy"
	case strings.Contains(raw, "NetworkUnavailable"):
		return "NetworkUnavailable"
	case strings.Contains(raw, "DCGMHealthError"):
		return "DCGMHealthError"
	case strings.Contains(raw, "NodeHealthUnhealthy"):
		return "NodeHealthUnhealthy"
	default:
		return "HardwareFault"
	}
}

// NormalizeEngineLabel bounds the Prometheus engine label to known built-in engine
// types (mapping arbitrary tenant strings to "other") to prevent metric cardinality explosion.
func NormalizeEngineLabel(et v1.EngineType) string {
	switch et {
	case "", v1.EngineVLLM:
		return string(v1.EngineVLLM)
	case v1.EngineVLLMMP, v1.EngineSGLang, v1.EngineTriton, v1.EngineCustom:
		return string(et)
	default:
		return "other"
	}
}

// ObserveDeploymentStatus updates Prometheus gauges for an InferenceDeployment without
// leaking stale label tuples on capacity_policy or engine mutations.
func ObserveDeploymentStatus(svc *v1.InferenceDeployment) {
	engine := NormalizeEngineLabel(svc.Spec.Engine.Type)
	capacityPolicy := string(svc.Spec.Scheduling.CapacityPolicy)
	if capacityPolicy == "" {
		capacityPolicy = string(v1.CapacityPolicyGuaranteed)
	}

	sk := deploymentMetricKey{namespace: svc.Namespace, name: svc.Name}
	nextKey := aggregatedPhaseKey{
		namespace:      svc.Namespace,
		capacityPolicy: capacityPolicy,
		engine:         engine,
		phase:          svc.Status.Phase,
	}
	perDeploy := perDeploymentMetricsEnabled.Load()

	aggMu.Lock()
	defer aggMu.Unlock()

	prev, existed := deploymentPrevState[sk]
	if existed {
		if prev.key != nextKey {
			decrementAggregatedLocked(prev.key)
			incrementAggregatedLocked(nextKey)
		}
		// Clean up old per-deployment phase series if capacity_policy or engine mutated.
		if prev.emittedPerDeploy && (prev.prevCapacity != capacityPolicy || prev.prevEngine != engine || !perDeploy) {
			deletePerDeploymentPhaseSeriesLocked(sk.namespace, sk.name, prev.prevCapacity, prev.prevEngine)
			if !perDeploy {
				DeploymentReadyReplicas.DeleteLabelValues(sk.namespace, sk.name)
				DeploymentDesiredReplicas.DeleteLabelValues(sk.namespace, sk.name)
			}
		}
	} else {
		incrementAggregatedLocked(nextKey)
	}

	state := trackedDeploymentState{
		key:              nextKey,
		emittedPerDeploy: perDeploy,
		prevCapacity:     capacityPolicy,
		prevEngine:       engine,
		prevReady:        svc.Status.ReadyReplicas,
		prevDesired:      svc.Status.DesiredReplicas,
	}

	if perDeploy {
		if !existed || !prev.emittedPerDeploy || prev.key != nextKey {
			for _, p := range allPhases {
				val := float64(0)
				if svc.Status.Phase == p {
					val = 1
				}
				DeploymentPhase.WithLabelValues(sk.namespace, sk.name, capacityPolicy, engine, string(p)).Set(val)
			}
		}
		if !existed || !prev.hasPerDeployCache || prev.prevReady != svc.Status.ReadyReplicas {
			DeploymentReadyReplicas.WithLabelValues(sk.namespace, sk.name).Set(float64(svc.Status.ReadyReplicas))
		}
		if !existed || !prev.hasPerDeployCache || prev.prevDesired != svc.Status.DesiredReplicas {
			DeploymentDesiredReplicas.WithLabelValues(sk.namespace, sk.name).Set(float64(svc.Status.DesiredReplicas))
		}
		state.hasPerDeployCache = true
	}

	deploymentPrevState[sk] = state
}

func incrementAggregatedLocked(next aggregatedPhaseKey) {
	phaseCounts[next]++
	DeploymentsByPhase.WithLabelValues(
		next.namespace, next.capacityPolicy, next.engine, string(next.phase),
	).Set(phaseCounts[next])
}

func decrementAggregatedLocked(prev aggregatedPhaseKey) {
	if c := phaseCounts[prev]; c <= 1 {
		delete(phaseCounts, prev)
		DeploymentsByPhase.DeleteLabelValues(prev.namespace, prev.capacityPolicy, prev.engine, string(prev.phase))
	} else {
		phaseCounts[prev] = c - 1
		DeploymentsByPhase.WithLabelValues(prev.namespace, prev.capacityPolicy, prev.engine, string(prev.phase)).Set(c - 1)
	}
}

func deletePerDeploymentPhaseSeriesLocked(namespace, name, capacityPolicy, engine string) {
	for _, p := range allPhases {
		DeploymentPhase.DeleteLabelValues(namespace, name, capacityPolicy, engine, string(p))
	}
}

// DeleteDeploymentMetrics removes all Prometheus time series in O(1) exact label deletion
// (avoiding O(N) DeletePartialMatch scans) when an InferenceDeployment is deleted.
func DeleteDeploymentMetrics(namespace, name string) {
	sk := deploymentMetricKey{namespace: namespace, name: name}
	aggMu.Lock()
	defer aggMu.Unlock()

	prev, ok := deploymentPrevState[sk]
	if !ok {
		return
	}
	delete(deploymentPrevState, sk)
	decrementAggregatedLocked(prev.key)
	if prev.emittedPerDeploy {
		deletePerDeploymentPhaseSeriesLocked(namespace, name, prev.prevCapacity, prev.prevEngine)
		DeploymentReadyReplicas.DeleteLabelValues(namespace, name)
		DeploymentDesiredReplicas.DeleteLabelValues(namespace, name)
	}
}
