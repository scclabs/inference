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

package controller

import (
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

const (
	labelTrue = "true"
	// DiagnosisCategoryOOMKilled indicates a container exceeded its memory limit (ExitCode 137 / OOMKilled).
	DiagnosisCategoryOOMKilled = v1.ReasonOOMKilled
	// DiagnosisCategoryImagePullFailure indicates container image pull or registry auth failure.
	DiagnosisCategoryImagePullFailure = v1.ReasonImagePullFailure
	// DiagnosisCategoryInitContainerFailed indicates model-fetcher or another init container failed.
	DiagnosisCategoryInitContainerFailed = v1.ReasonInitContainerFailed
	// DiagnosisCategoryEngineCrash indicates engine CrashLoopBackOff or non-zero termination (e.g. CUDA OOM / NCCL error).
	DiagnosisCategoryEngineCrash = v1.ReasonEngineCrash
)

// PodHealthSummary aggregates structured root-cause diagnosis, preemption signals,
// unschedulable queue signals, and isolated pod counts across all workload Pods.
type PodHealthSummary struct {
	FailureCategory      string
	FailureMessage       string
	Preempting           bool
	Unschedulable        bool
	UnschedulableMessage string
	IsolatedPods         int32
}

// DiagnoseServicePods inspects workload Pods for container failure root causes,
// Kubernetes DisruptionTarget preemption signals, and hardware fault isolation labels.
func DiagnoseServicePods(pods []corev1.Pod) PodHealthSummary {
	var summary PodHealthSummary
	for i := range pods {
		pod := &pods[i]
		if !compiler.IsWorkloadRole(pod.Labels[v1.LabelRole]) {
			continue
		}
		if pod.Labels[v1.LabelIsolate] == labelTrue {
			summary.IsolatedPods++
		}
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.DisruptionTarget && cond.Status == corev1.ConditionTrue {
				summary.Preempting = true
			}
		}
		// Skip container crash/OOM diagnosis on intentionally terminating Pods
		// (scale-down, TTL auto-stop, rolling updates) so SIGKILL (exit 137) during
		// graceful shutdown is never misclassified as OOMKilled.
		if !pod.DeletionTimestamp.IsZero() {
			continue
		}
		if !summary.Unschedulable {
			if unsched, msg := podUnschedulable(pod); unsched {
				summary.Unschedulable = true
				summary.UnschedulableMessage = msg
			}
		}
		if summary.FailureCategory != "" {
			continue
		}
		if cat, msg := diagnosePodContainers(pod); cat != "" {
			summary.FailureCategory = cat
			summary.FailureMessage = msg
		}
	}
	return summary
}

func diagnosePodContainers(pod *corev1.Pod) (string, string) {
	for _, cs := range pod.Status.InitContainerStatuses {
		if w := cs.State.Waiting; w != nil {
			if isImagePullReason(w.Reason) {
				return DiagnosisCategoryImagePullFailure,
					fmt.Sprintf("Pod %s initContainer %s image pull failed (%s): %s", pod.Name, cs.Name, w.Reason, w.Message)
			}
			if w.Reason == "CrashLoopBackOff" {
				return DiagnosisCategoryInitContainerFailed,
					fmt.Sprintf("Pod %s initContainer %s is in CrashLoopBackOff: %s", pod.Name, cs.Name, w.Message)
			}
		}
		if t := cs.State.Terminated; t != nil && t.ExitCode != 0 {
			if t.Reason == DiagnosisCategoryOOMKilled || t.ExitCode == 137 {
				return DiagnosisCategoryOOMKilled,
					fmt.Sprintf("Pod %s initContainer %s OOMKilled (exit %d)", pod.Name, cs.Name, t.ExitCode)
			}
			return DiagnosisCategoryInitContainerFailed,
				fmt.Sprintf("Pod %s initContainer %s exited with code %d (%s): %s",
					pod.Name, cs.Name, t.ExitCode, t.Reason, strings.TrimSpace(t.Message))
		}
	}

	for _, cs := range pod.Status.ContainerStatuses {
		if w := cs.State.Waiting; w != nil {
			if isImagePullReason(w.Reason) {
				return DiagnosisCategoryImagePullFailure,
					fmt.Sprintf("Pod %s container %s image pull failed (%s): %s", pod.Name, cs.Name, w.Reason, w.Message)
			}
			if w.Reason == "CreateContainerConfigError" || w.Reason == "CreateContainerError" {
				return DiagnosisCategoryEngineCrash,
					fmt.Sprintf("Pod %s container %s failed to start (%s): %s", pod.Name, cs.Name, w.Reason, w.Message)
			}
			if w.Reason == "CrashLoopBackOff" {
				if lt := cs.LastTerminationState.Terminated; lt != nil {
					if lt.Reason == DiagnosisCategoryOOMKilled || lt.ExitCode == 137 {
						return DiagnosisCategoryOOMKilled,
							fmt.Sprintf("Pod %s container %s OOMKilled (exit %d) and in CrashLoopBackOff", pod.Name, cs.Name, lt.ExitCode)
					}
					return DiagnosisCategoryEngineCrash,
						fmt.Sprintf("Pod %s container %s CrashLoopBackOff (last exit %d, %s): %s",
							pod.Name, cs.Name, lt.ExitCode, lt.Reason, strings.TrimSpace(lt.Message))
				}
				return DiagnosisCategoryEngineCrash,
					fmt.Sprintf("Pod %s container %s is in CrashLoopBackOff: %s", pod.Name, cs.Name, w.Message)
			}
		}
		if t := cs.State.Terminated; t != nil && t.ExitCode != 0 {
			if t.Reason == DiagnosisCategoryOOMKilled || t.ExitCode == 137 {
				return DiagnosisCategoryOOMKilled,
					fmt.Sprintf("Pod %s container %s OOMKilled (exit %d)", pod.Name, cs.Name, t.ExitCode)
			}
			return DiagnosisCategoryEngineCrash,
				fmt.Sprintf("Pod %s container %s exited with code %d (%s): %s",
					pod.Name, cs.Name, t.ExitCode, t.Reason, strings.TrimSpace(t.Message))
		}
	}
	return "", ""
}

func isImagePullReason(reason string) bool {
	switch reason {
	case "ImagePullBackOff", "ErrImagePull", "InvalidImageName":
		return true
	}
	return false
}
