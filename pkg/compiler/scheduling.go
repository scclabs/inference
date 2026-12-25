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

	corev1 "k8s.io/api/core/v1"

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
// and shell-less workload containers drain gracefully without requiring /bin/sh.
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
) {
	if len(rp.NodeSelector) > 0 {
		podSpec.NodeSelector = rp.NodeSelector
	}
	if len(rp.Tolerations) > 0 {
		podSpec.Tolerations = rp.Tolerations
	}
	if svc.Spec.PriorityClassName != "" {
		podSpec.PriorityClassName = svc.Spec.PriorityClassName
	}
	if rp.RuntimeClassName != "" {
		rc := rp.RuntimeClassName
		podSpec.RuntimeClassName = &rc
	}
	if rp.HostNetwork {
		podSpec.HostNetwork = true
		podSpec.DNSPolicy = corev1.DNSClusterFirstWithHostNet
	}
}
