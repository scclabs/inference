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
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func resolveTerminationGracePeriod(svc *v1.InferenceDeployment) *int64 {
	if svc.Spec.Availability != nil && svc.Spec.Availability.TerminationGracePeriodSeconds != nil {
		v := *svc.Spec.Availability.TerminationGracePeriodSeconds
		return &v
	}
	v := DefaultTerminationGracePeriodSeconds
	return &v
}

// buildGracefulShutdownLifecycle uses Kubernetes native SleepAction by default so Distroless
// and shell-less engine/router containers drain gracefully without requiring /bin/sh.
func buildGracefulShutdownLifecycle(svc *v1.InferenceDeployment, opts RenderOptions) *corev1.Lifecycle {
	sleepSec := DefaultPreStopSleepSeconds
	if svc.Spec.Availability != nil && svc.Spec.Availability.PreStopSleepSeconds != nil {
		sleepSec = *svc.Spec.Availability.PreStopSleepSeconds
	}
	if sleepSec <= 0 {
		return nil
	}
	if opts.UseExecPreStop {
		return &corev1.Lifecycle{
			PreStop: &corev1.LifecycleHandler{
				Exec: &corev1.ExecAction{
					Command: []string{defaultShellBin, "-c", fmt.Sprintf("sleep %d", sleepSec)},
				},
			},
		}
	}
	return &corev1.Lifecycle{
		PreStop: &corev1.LifecycleHandler{
			Sleep: &corev1.SleepAction{Seconds: int64(sleepSec)},
		},
	}
}

func applyRoleSchedulingSpec(
	svc *v1.InferenceDeployment,
	rp RolePlan,
	podSpec *corev1.PodSpec,
	opts RenderOptions,
) {
	if len(rp.NodeSelector) > 0 {
		podSpec.NodeSelector = rp.NodeSelector
	}
	podSpec.Tolerations = buildEffectiveTolerationsWithOptions(svc, rp.Tolerations, opts.SpotTolerationKey)
	if svc.Spec.Scheduling.Affinity != nil {
		podSpec.Affinity = svc.Spec.Scheduling.Affinity.DeepCopy()
	}
	podSpec.TopologySpreadConstraints = buildTopologySpreadConstraints(svc, rp.Role)
	if svc.Spec.Scheduling.PriorityClassName != "" {
		podSpec.PriorityClassName = svc.Spec.Scheduling.PriorityClassName
	}
	if rp.RuntimeClassName != "" {
		rc := rp.RuntimeClassName
		podSpec.RuntimeClassName = &rc
	} else if svc.Spec.Scheduling.RuntimeClassName != nil {
		rc := *svc.Spec.Scheduling.RuntimeClassName
		podSpec.RuntimeClassName = &rc
	}
}

func buildEffectiveTolerationsWithOptions(
	svc *v1.InferenceDeployment,
	base []corev1.Toleration,
	spotKey string,
) []corev1.Toleration {
	out := make([]corev1.Toleration, 0, len(base)+1)
	out = append(out, base...)
	if svc.Spec.Scheduling.CapacityPolicy == v1.CapacityPolicyPreemptible {
		if strings.TrimSpace(spotKey) == "" {
			spotKey = DefaultSpotTolerationKey
		}
		spotTol := corev1.Toleration{
			Key:      spotKey,
			Operator: corev1.TolerationOpEqual,
			Value:    "true",
			Effect:   corev1.TaintEffectNoSchedule,
		}
		found := false
		for _, t := range out {
			if t.Key == spotTol.Key && t.Effect == spotTol.Effect {
				found = true
				break
			}
		}
		if !found {
			out = append(out, spotTol)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func buildTopologySpreadConstraints(svc *v1.InferenceDeployment, role string) []corev1.TopologySpreadConstraint {
	out := make([]corev1.TopologySpreadConstraint, 0, len(svc.Spec.Scheduling.TopologySpreadConstraints)+1)
	out = append(out, svc.Spec.Scheduling.TopologySpreadConstraints...)
	if svc.Spec.Scheduling.SpreadAcrossZones {
		hasZone := false
		for _, c := range out {
			if c.TopologyKey == corev1.LabelTopologyZone {
				hasZone = true
				break
			}
		}
		if !hasZone {
			out = append(out, corev1.TopologySpreadConstraint{
				MaxSkew:           1,
				TopologyKey:       corev1.LabelTopologyZone,
				WhenUnsatisfiable: corev1.ScheduleAnyway,
				LabelSelector: &metav1.LabelSelector{
					MatchLabels: map[string]string{
						v1.LabelDeployment: svc.Name,
						v1.LabelRole:       role,
					},
				},
			})
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
