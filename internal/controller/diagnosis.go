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
	// DiagnosisCategoryInitContainerFailed indicates an init or native sidecar container failed.
	DiagnosisCategoryInitContainerFailed = v1.ReasonInitContainerFailed
	// DiagnosisCategoryEngineCrash indicates workload container CrashLoopBackOff or non-zero termination.
	DiagnosisCategoryEngineCrash = v1.ReasonEngineCrash
)

// PodHealthSummary aggregates structured root-cause diagnosis, unschedulable queue signals,
// worker counts, cold-start step, and isolated pod counts.
type PodHealthSummary struct {
	FailureCategory      string
	FailureMessage       string
	Unschedulable        bool
	UnschedulableMessage string
	IsolatedPods         int32
	StartingStep         string
	WorkerSummary        *v1.WorkerSummary
}

// DiagnoseServicePods inspects workload Pods for container failure root causes,
// worker counts, starting step, and hardware fault isolation labels.
func DiagnoseServicePods(pods []corev1.Pod) PodHealthSummary {
	var summary PodHealthSummary
	var ws v1.WorkerSummary
	for i := range pods {
		pod := &pods[i]
		if !compiler.IsWorkloadRole(pod.Labels[v1.LabelRole]) {
			continue
		}
		if pod.Labels[v1.LabelIsolate] == labelTrue {
			summary.IsolatedPods++
		}
		if !pod.DeletionTimestamp.IsZero() {
			continue
		}
		ws.Total++
		switch pod.Status.Phase {
		case corev1.PodPending:
			ws.Pending++
		case corev1.PodRunning:
			ws.Running++
			if isPodReady(pod) {
				ws.Ready++
			}
		case corev1.PodFailed:
			ws.Failed++
		}
		if step := derivePodStartingStep(pod); step != "" {
			summary.StartingStep = mergeStartingStep(summary.StartingStep, step)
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
	if ws.Total > 0 {
		summary.WorkerSummary = &ws
	}
	return summary
}

func isPodReady(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

func derivePodStartingStep(pod *corev1.Pod) string {
	if pod == nil || !pod.DeletionTimestamp.IsZero() {
		return ""
	}
	if pod.Status.Phase == corev1.PodRunning && isPodReady(pod) {
		return ""
	}
	if pod.Spec.NodeName == "" {
		return v1.StepAllocatingResources
	}
	for _, cs := range pod.Status.InitContainerStatuses {
		if w := cs.State.Waiting; w != nil {
			if isImagePullReason(w.Reason) || w.Reason == "PullImage" {
				return v1.StepPullingImage
			}
			if w.Reason == "ContainerCreating" || w.Reason == "PodInitializing" {
				return v1.StepMountingStorage
			}
		}
		if cs.State.Running != nil && !cs.Ready {
			return v1.StepStartingContainers
		}
	}
	for _, cs := range pod.Status.ContainerStatuses {
		if w := cs.State.Waiting; w != nil {
			if isImagePullReason(w.Reason) || w.Reason == "PullImage" {
				return v1.StepPullingImage
			}
			if w.Reason == "ContainerCreating" {
				return v1.StepMountingStorage
			}
			if w.Reason == "PodInitializing" {
				return v1.StepStartingContainers
			}
		}
	}
	return v1.StepStartingContainers
}

func startingStepRank(step string) int {
	switch step {
	case v1.StepAllocatingResources:
		return 1
	case v1.StepPullingImage:
		return 2
	case v1.StepMountingStorage:
		return 3
	case v1.StepStartingContainers:
		return 4
	default:
		return 0
	}
}

func mergeStartingStep(cur, next string) string {
	if cur == "" {
		return next
	}
	if next == "" {
		return cur
	}
	if startingStepRank(next) < startingStepRank(cur) {
		return next
	}
	return cur
}

func diagnosePodContainers(pod *corev1.Pod) (string, string) {
	for _, cs := range pod.Status.InitContainerStatuses {
		if w := cs.State.Waiting; w != nil {
			if isImagePullReason(w.Reason) {
				return DiagnosisCategoryImagePullFailure,
					fmt.Sprintf("Pod %s initContainer %s image pull failed (%s): %s", pod.Name, cs.Name, w.Reason, w.Message)
			}
			if w.Reason == "CreateContainerConfigError" || w.Reason == "CreateContainerError" {
				return DiagnosisCategoryInitContainerFailed,
					fmt.Sprintf("Pod %s initContainer %s failed to start (%s): %s", pod.Name, cs.Name, w.Reason, w.Message)
			}
			if w.Reason == "CrashLoopBackOff" {
				if lt := cs.LastTerminationState.Terminated; lt != nil {
					if lt.Reason == DiagnosisCategoryOOMKilled || lt.ExitCode == 137 {
						return DiagnosisCategoryOOMKilled,
							fmt.Sprintf("Pod %s initContainer %s OOMKilled (exit %d) and in CrashLoopBackOff",
								pod.Name, cs.Name, lt.ExitCode)
					}
					return DiagnosisCategoryInitContainerFailed,
						fmt.Sprintf("Pod %s initContainer %s CrashLoopBackOff (last exit %d, %s): %s",
							pod.Name, cs.Name, lt.ExitCode, lt.Reason, strings.TrimSpace(lt.Message))
				}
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
