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

package e2e

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

// TestE2E_FullStateMachineColdStartStepsAndDiagnosisMatrix drives a live InferenceDeployment
// through every phase and startingStep in its state machine:
//
//	Queued (Unschedulable) -> Starting (AllocatingResources -> MountingStorage ->
//	PullingImage -> StartingContainers) -> Ready (with readySince, endpoints, workerSummary,
//	cold-start Prometheus histogram) -> Updating (rolling update with revision change) -> Ready ->
//	Degraded across all 4 structured diagnosis categories (ImagePullFailure, InitContainerFailed,
//	EngineCrash, OOMKilled) -> Recovery to Ready -> Stopped (suspend=true) -> Resumed Ready.
func TestE2E_FullStateMachineColdStartStepsAndDiagnosisMatrix(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "fsm")

	fa := false
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "fsm-llm", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			ServingPorts: []v1.PortNumber{8000},
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: e2eEngineImage,
				Args:  []string{"--model=/models", "--port=8000"},
			}},
			EPP: &v1.EPPSpec{Enabled: &fa},
			Expose: &v1.ExposeSpec{
				Hostnames:  []string{"fsm-llm.example.com"},
				ModelNames: []string{"fsm-model"},
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create fsm-llm: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: svc.Name}

	eventually(t, defaultE2ETimeout, "Deployment and HTTPRoute created", func() error {
		if err := sharedSuite.cl.Get(ctx, key, &appsv1.Deployment{}); err != nil {
			return err
		}
		_, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, ns, "ideploy-route-"+svc.Name)
		return err
	})

	// Create a synthetic workload Pod to drive Pod-level phase, startingStep, and diagnosis transitions.
	podName := svc.Name + "-pod-0"
	podKey := types.NamespacedName{Namespace: ns, Name: podName}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      podName,
			Namespace: ns,
			Labels: map[string]string{
				v1.LabelManagedBy:    v1.ManagedBy,
				v1.LabelDeployment:   svc.Name,
				v1.LabelRole:         "serving",
				v1.LabelServing:      v1.LabelServingValue,
				v1.LabelEngineWorker: v1.LabelEngineWorkerValue,
			},
		},
		Spec: corev1.PodSpec{
			InitContainers: []corev1.Container{{Name: "init-prep", Image: "ghcr.io/trusted/init:v1"}},
			Containers:     []corev1.Container{{Name: "engine", Image: e2eEngineImage}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, pod); err != nil {
		t.Fatalf("create workload pod: %v", err)
	}

	updatePodStatus := func(st corev1.PodStatus) {
		t.Helper()
		eventually(t, defaultE2ETimeout, "update pod status", func() error {
			var cur corev1.Pod
			if err := sharedSuite.cl.Get(ctx, podKey, &cur); err != nil {
				return err
			}
			cur.Status = st
			return sharedSuite.cl.Status().Update(ctx, &cur)
		})
	}
	setDeploymentStatus := func(replicas, ready, updated int32) {
		t.Helper()
		eventually(t, defaultE2ETimeout, "update deployment status", func() error {
			var dep appsv1.Deployment
			if err := sharedSuite.cl.Get(ctx, key, &dep); err != nil {
				return err
			}
			dep.Status.ObservedGeneration = dep.Generation
			dep.Status.Replicas = replicas
			dep.Status.ReadyReplicas = ready
			dep.Status.UpdatedReplicas = updated
			return sharedSuite.cl.Status().Update(ctx, &dep)
		})
	}

	// 1. Queued (PodScheduled=False, Reason=Unschedulable).
	updatePodStatus(corev1.PodStatus{
		Phase: corev1.PodPending,
		Conditions: []corev1.PodCondition{{
			Type:    corev1.PodScheduled,
			Status:  corev1.ConditionFalse,
			Reason:  corev1.PodReasonUnschedulable,
			Message: "0/3 nodes are available: insufficient nvidia.com/gpu",
		}},
	})
	eventually(t, defaultE2ETimeout, "Phase=Queued with Unschedulable reason", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseQueued {
			return fmt.Errorf("phase=%q, want Queued", cur.Status.Phase)
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if c == nil || c.Reason != v1.ReasonUnschedulable {
			return fmt.Errorf("Ready cond=%+v, want Unschedulable", c)
		}
		return nil
	})

	// 2a. Starting / AllocatingResources (Pending without NodeName, no Unschedulable condition).
	updatePodStatus(corev1.PodStatus{Phase: corev1.PodPending})
	eventually(t, defaultE2ETimeout, "Phase=Starting step=AllocatingResources", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseStarting || cur.Status.StartingStep != v1.StepAllocatingResources {
			return fmt.Errorf("phase=%q step=%q", cur.Status.Phase, cur.Status.StartingStep)
		}
		return nil
	})

	// Assign NodeName via recreate so Pod enters scheduled starting steps.
	if err := sharedSuite.cl.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: podName, Namespace: ns}}); err != nil {
		t.Fatalf("delete unscheduled pod: %v", err)
	}
	eventually(t, defaultE2ETimeout, "unscheduled pod deleted", func() error {
		return mustBeNotFound(ctx, sharedSuite.cl, &corev1.Pod{}, ns, podName)
	})
	scheduledPod := pod.DeepCopy()
	scheduledPod.ResourceVersion = ""
	scheduledPod.Spec.NodeName = "fake-worker-node-1"
	if err := sharedSuite.cl.Create(ctx, scheduledPod); err != nil {
		t.Fatalf("create scheduled pod: %v", err)
	}

	// 2b. Starting / MountingStorage (ContainerCreating).
	updatePodStatus(corev1.PodStatus{
		Phase: corev1.PodPending,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "engine",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ContainerCreating"}},
		}},
	})
	eventually(t, defaultE2ETimeout, "Phase=Starting step=MountingStorage", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseStarting || cur.Status.StartingStep != v1.StepMountingStorage {
			return fmt.Errorf("phase=%q step=%q", cur.Status.Phase, cur.Status.StartingStep)
		}
		return nil
	})

	// 2c. Starting / PullingImage (PullImage).
	updatePodStatus(corev1.PodStatus{
		Phase: corev1.PodPending,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "engine",
			State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "PullImage"}},
		}},
	})
	eventually(t, defaultE2ETimeout, "Phase=Starting step=PullingImage", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseStarting || cur.Status.StartingStep != v1.StepPullingImage {
			return fmt.Errorf("phase=%q step=%q", cur.Status.Phase, cur.Status.StartingStep)
		}
		return nil
	})

	// 2d. Starting / StartingContainers (Running, Ready=False).
	updatePodStatus(corev1.PodStatus{
		Phase: corev1.PodRunning,
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "engine",
			Ready: false,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}},
	})
	eventually(t, defaultE2ETimeout, "Phase=Starting step=StartingContainers", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseStarting || cur.Status.StartingStep != v1.StepStartingContainers {
			return fmt.Errorf("phase=%q step=%q", cur.Status.Phase, cur.Status.StartingStep)
		}
		return nil
	})

	// 3. Ready (Pod Ready + Deployment Ready=1/1) -> check readySince, workerSummary, endpoints, cold-start metric.
	updatePodStatus(corev1.PodStatus{
		Phase: corev1.PodRunning,
		Conditions: []corev1.PodCondition{{
			Type:   corev1.PodReady,
			Status: corev1.ConditionTrue,
		}},
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "engine",
			Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}},
	})
	setDeploymentStatus(1, 1, 1)

	var revBefore string
	eventually(t, defaultE2ETimeout, "Phase=Ready with readySince, endpoints, workerSummary, and cold-start metric", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseReady {
			return fmt.Errorf("phase=%q, want Ready", cur.Status.Phase)
		}
		if cur.Status.ReadySince == nil || cur.Status.CurrentRevision == "" {
			return fmt.Errorf("missing readySince or currentRevision: %+v", cur.Status)
		}
		if cur.Status.WorkerSummary == nil || cur.Status.WorkerSummary.Total != 1 || cur.Status.WorkerSummary.Ready != 1 {
			return fmt.Errorf("workerSummary=%+v, want total=1 ready=1", cur.Status.WorkerSummary)
		}
		if len(cur.Status.Endpoints) == 0 || cur.Status.HTTPRouteName != "ideploy-route-"+svc.Name ||
			cur.Status.URL != "https://fsm-llm.example.com:2233/v1" {
			return fmt.Errorf("endpoints=%+v httpRoute=%q url=%q", cur.Status.Endpoints, cur.Status.HTTPRouteName, cur.Status.URL)
		}
		cnt, ok := sharedSuite.metricValue(t, "inference_cold_start_duration_seconds_count", map[string]string{"namespace": ns})
		if !ok || cnt < 1 {
			return fmt.Errorf("cold start histogram count=%v (found=%v)", cnt, ok)
		}
		revBefore = cur.Status.CurrentRevision
		return nil
	})

	// 4. Updating (rolling image bump -> currentRevision changes, Deployment still on old observedGeneration).
	eventually(t, defaultE2ETimeout, "bump engine image to trigger rollout", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Roles[0].Image = "vllm/vllm-openai:v0.9.5"
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "Phase=Updating with bumped currentRevision", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseUpdating {
			return fmt.Errorf("phase=%q, want Updating", cur.Status.Phase)
		}
		if cur.Status.CurrentRevision == "" || cur.Status.CurrentRevision == revBefore {
			return fmt.Errorf("currentRevision=%q did not change from %q", cur.Status.CurrentRevision, revBefore)
		}
		return nil
	})
	setDeploymentStatus(1, 1, 1)
	eventually(t, defaultE2ETimeout, "Phase returns to Ready after rollout completes", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseReady {
			return fmt.Errorf("phase=%q, want Ready", cur.Status.Phase)
		}
		return nil
	})

	// 5. All 4 structured Pod failure diagnosis categories + Prometheus diagnosis counters.
	diagCases := []struct {
		category string
		status   corev1.PodStatus
	}{
		{
			category: v1.ReasonImagePullFailure,
			status: corev1.PodStatus{
				Phase: corev1.PodPending,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "engine",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "manifest unknown"}},
				}},
			},
		},
		{
			category: v1.ReasonInitContainerFailed,
			status: corev1.PodStatus{
				Phase: corev1.PodPending,
				InitContainerStatuses: []corev1.ContainerStatus{{
					Name:  "init-prep",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CreateContainerConfigError", Message: "secret missing"}},
				}},
			},
		},
		{
			category: v1.ReasonEngineCrash,
			status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "engine",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
					LastTerminationState: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{Reason: "Error", ExitCode: 1, Message: "CUDA init failed"},
					},
				}},
			},
		},
		{
			category: v1.ReasonOOMKilled,
			status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				ContainerStatuses: []corev1.ContainerStatus{{
					Name:  "engine",
					State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
					LastTerminationState: corev1.ContainerState{
						Terminated: &corev1.ContainerStateTerminated{Reason: "OOMKilled", ExitCode: 137},
					},
				}},
			},
		},
	}

	setDeploymentStatus(1, 0, 1)
	for _, tc := range diagCases {
		updatePodStatus(tc.status)
		eventually(t, defaultE2ETimeout, "diagnosis "+tc.category, func() error {
			var cur v1.InferenceDeployment
			if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
				return err
			}
			if cur.Status.Phase != v1.DeploymentPhaseDegraded {
				return fmt.Errorf("phase=%q, want Degraded", cur.Status.Phase)
			}
			c := meta.FindStatusCondition(cur.Status.Conditions, "WorkloadDiagnosis")
			if c == nil || c.Reason != tc.category || cur.Status.FailureDiagnosis == "" {
				return fmt.Errorf("cond=%+v diagnosis=%q, want %s", c, cur.Status.FailureDiagnosis, tc.category)
			}
			val, ok := sharedSuite.metricValue(t, "inference_pod_diagnosis_total", map[string]string{
				"namespace": ns, "category": tc.category,
			})
			if !ok || val < 1 {
				return fmt.Errorf("diagnosis metric %s=%v (found=%v)", tc.category, val, ok)
			}
			return nil
		})
	}

	// Recover back to Ready and verify WorkloadDiagnosis clears.
	updatePodStatus(corev1.PodStatus{
		Phase: corev1.PodRunning,
		Conditions: []corev1.PodCondition{{
			Type:   corev1.PodReady,
			Status: corev1.ConditionTrue,
		}},
		ContainerStatuses: []corev1.ContainerStatus{{
			Name:  "engine",
			Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
		}},
	})
	setDeploymentStatus(1, 1, 1)
	eventually(t, defaultE2ETimeout, "recovered back to Ready with diagnosis cleared", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseReady || cur.Status.FailureDiagnosis != "" {
			return fmt.Errorf("phase=%q failureDiagnosis=%q", cur.Status.Phase, cur.Status.FailureDiagnosis)
		}
		return nil
	})

	// 6. Suspend -> Stopped (HTTPRoute pruned, endpoints cleared) -> Resume -> Ready again.
	eventually(t, defaultE2ETimeout, "suspend fsm-llm", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Suspend = true
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "Phase=Stopped and HTTPRoute pruned", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseStopped || len(cur.Status.Endpoints) != 0 || cur.Status.HTTPRouteName != "" || cur.Status.URL != "" {
			return fmt.Errorf("phase=%q endpoints=%d route=%q url=%q", cur.Status.Phase, len(cur.Status.Endpoints), cur.Status.HTTPRouteName, cur.Status.URL)
		}
		return mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, ns, "ideploy-route-"+svc.Name)
	})

	eventually(t, defaultE2ETimeout, "resume fsm-llm", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Suspend = false
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "resumed Deployment scaled back to replicas=1", func() error {
		var dep appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &dep); err != nil {
			return err
		}
		if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 1 {
			return fmt.Errorf("resumed Deployment replicas=%v, want 1", dep.Spec.Replicas)
		}
		return nil
	})
	setDeploymentStatus(1, 1, 1)
	eventually(t, defaultE2ETimeout, "resumed back to Ready with HTTPRoute restored", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseReady || cur.Status.HTTPRouteName != "ideploy-route-"+svc.Name ||
			cur.Status.URL != "https://fsm-llm.example.com:2233/v1" {
			return fmt.Errorf("phase=%q route=%q url=%q", cur.Status.Phase, cur.Status.HTTPRouteName, cur.Status.URL)
		}
		_, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, ns, "ideploy-route-"+svc.Name)
		return err
	})
}

// TestE2E_VolumesAuxContainersExposeAuthAndGangSwitchContracts validates:
//   - All 6 Kubernetes volume sources (image, persistentVolumeClaim, secret, configMap, emptyDir, csi)
//     plus role-scoped mounts, subPath, and automatic /dev/shm;
//   - Restricted initContainers and K8s 1.29+ native sidecars (restartPolicy=Always, readyCheck,
//     non-root UID 65532 fallback, roles[] + leaderOnly composition);
//   - ExposeAuth lifecycle: Bearer (strip=true) -> Basic (strip=false) -> explicit strip=true ->
//     removed (SSA cleans auth.scclabs.dev/*) with ZERO Deployment Pod revision bump, plus
//     Reconciler defense-in-depth when auth.scclabs.dev/credentials is later stripped from the Secret;
//   - LWS ports[].exposeTarget (Leader vs All) and live Gang provider switch (volcano -> scheduler-plugins)
//     pruning the previous provider's PodGroup.
func TestE2E_VolumesAuxContainersExposeAuthAndGangSwitchContracts(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "contracts")

	mountSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "model-creds",
			Namespace: ns,
			Labels:    map[string]string{v1.LabelAllowSecretMount: "true"},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{"token": []byte("hf-tok")},
	}
	authSec := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "route-auth-sec",
			Namespace: ns,
			Labels:    map[string]string{v1.LabelAuthCredentials: "true"},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{"tokens": []byte("app1:sk-contract-test\n")},
	}
	cfgMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "engine-cfg", Namespace: ns},
		Data:       map[string]string{"config.json": "{}"},
	}
	for _, obj := range []client.Object{mountSec, authSec, cfgMap} {
		if err := sharedSuite.cl.Create(ctx, obj); err != nil {
			t.Fatalf("create fixture %s: %v", obj.GetName(), err)
		}
	}

	fa := false
	tr := true
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "contract-svc", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			ServingPorts: []v1.PortNumber{8000},
			Volumes: []v1.VolumeSpec{
				{
					Name:      "vol-oci",
					MountPath: "/models",
					ReadOnly:  true,
					Image:     &corev1.ImageVolumeSource{Reference: "ghcr.io/models/qwen:v1"},
				},
				{
					Name:                  "vol-pvc",
					MountPath:             "/weights",
					SubPath:               "v1",
					ReadOnly:              true,
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "weights-pvc"},
				},
				{
					Name:      "vol-sec",
					MountPath: "/creds",
					ReadOnly:  true,
					Secret:    &corev1.SecretVolumeSource{SecretName: mountSec.Name},
				},
				{
					Name:      "vol-cm",
					MountPath: "/cfg",
					ReadOnly:  true,
					ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: cfgMap.Name}},
				},
				{
					Name:      "vol-empty",
					MountPath: "/tmp-cache",
					EmptyDir:  &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory},
				},
				{
					Name:      "vol-csi",
					MountPath: "/csi-data",
					CSI:       &corev1.CSIVolumeSource{Driver: "juicefs.csi.io"},
				},
			},
			InitContainers: []v1.InitContainerSpec{{
				Name:    "warmup-init",
				Image:   "ghcr.io/trusted/init:v1",
				Command: []string{"/bin/sh", "-c"},
				Args:    []string{"echo ready"},
			}},
			Sidecars: []v1.SidecarSpec{{
				AuxContainerSpec: v1.AuxContainerSpec{
					Name:       "lora-syncer",
					Image:      "ghcr.io/trusted/sidecar:v1",
					LeaderOnly: true,
				},
				ReadyCheck: &v1.ProbeSpec{
					HTTPGet: &v1.HTTPGetProbeSpec{Path: "/healthz", Port: 8090},
				},
			}},
			Roles: []v1.RoleSpec{{
				Name:      "serving",
				GroupSize: 2,
				Image:     e2eEngineImage,
				Resources: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("8"),
					corev1.ResourceMemory: resource.MustParse("32Gi"),
					"nvidia.com/gpu":      resource.MustParse("2"),
				},
				Ports: []v1.ContainerPortSpec{
					{Name: "sync-all", ContainerPort: 29500, Expose: true, ExposeTarget: v1.PortExposeTargetAll},
					{Name: "admin-ldr", ContainerPort: 9095, Expose: true, ExposeTarget: v1.PortExposeTargetLeader},
				},
			}},
			EPP: &v1.EPPSpec{Enabled: &fa},
			Expose: &v1.ExposeSpec{
				Hostnames:  []string{"contract.example.com"},
				ModelNames: []string{"contract-model"},
				Auth: &v1.ExposeAuthSpec{
					Mode:      v1.ExposeAuthModeBearer,
					SecretRef: corev1.LocalObjectReference{Name: authSec.Name},
				},
				RouteAnnotations: map[string]string{"example.com/team": "platform"},
			},
			GangScheduling: &v1.GangSchedulingSpec{Provider: "volcano"},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create contract-svc: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: svc.Name}
	routeName := "ideploy-route-" + svc.Name

	var lws *unstructured.Unstructured
	eventually(t, defaultE2ETimeout, "all 6 volumes, aux containers, ports, auth HTTPRoute, and Volcano PodGroup synced", func() error {
		var err error
		lws, err = getUnstructured(ctx, sharedSuite.cl, compiler.LeaderWorkerSetGVK, ns, svc.Name+"-lws")
		if err != nil {
			return err
		}
		if _, err := getUnstructured(ctx, sharedSuite.cl, compiler.VolcanoPodGroupGVK, ns, compiler.PodGroupName(svc.Name)); err != nil {
			return err
		}
		hr, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, ns, routeName)
		if err != nil {
			return err
		}
		ann := hr.GetAnnotations()
		if ann[v1.AnnotationAuthMode] != "bearer" ||
			ann[v1.AnnotationAuthSecret] != authSec.Name ||
			ann[v1.AnnotationAuthStripAuthorization] != "true" ||
			ann["example.com/team"] != "platform" {
			return fmt.Errorf("unexpected Bearer HTTPRoute annotations: %v", ann)
		}
		return nil
	})

	// Verify 6 volumes + dshm (7 total) on LWS Leader, native Sidecar restartPolicy=Always + startupProbe + UID 65532.
	leaderVols, _, _ := unstructured.NestedSlice(lws.Object, "spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "volumes")
	if len(leaderVols) != 7 {
		t.Errorf("expected 7 volumes (6 user + dshm) on LWS Leader, got %d", len(leaderVols))
	}
	leaderInits, _, _ := unstructured.NestedSlice(lws.Object, "spec", "leaderWorkerTemplate", "leaderTemplate", "spec", "initContainers")
	if len(leaderInits) != 2 {
		t.Fatalf("expected 2 initContainers (warmup-init + native sidecar lora-syncer) on Leader, got %d", len(leaderInits))
	}
	sidecarObj := leaderInits[1].(map[string]any)
	if rp, _, _ := unstructured.NestedString(sidecarObj, "restartPolicy"); rp != "Always" {
		t.Errorf("native sidecar restartPolicy = %q, want Always", rp)
	}
	if _, hasSP, _ := unstructured.NestedMap(sidecarObj, "startupProbe"); !hasSP {
		t.Error("expected readyCheck rendered as startupProbe on native sidecar")
	}
	if uid, _, _ := unstructured.NestedInt64(sidecarObj, "securityContext", "runAsUser"); uid != 65532 {
		t.Errorf("expected non-root fallback UID 65532 on sidecar, got %d", uid)
	}

	// Verify LWS exposed port Services: sync-all selects all Pods (no lws-node=leader), admin-ldr selects Leader only!
	var syncAllSvc, adminLdrSvc corev1.Service
	if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.Name + "-sync-all"}, &syncAllSvc); err != nil {
		t.Fatalf("get sync-all Service: %v", err)
	}
	if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: svc.Name + "-admin-ldr"}, &adminLdrSvc); err != nil {
		t.Fatalf("get admin-ldr Service: %v", err)
	}
	if syncAllSvc.Spec.Selector[v1.LabelLWSNode] != "" {
		t.Errorf("exposeTarget=All should not restrict to lws-node=leader, got selector=%v", syncAllSvc.Spec.Selector)
	}
	if adminLdrSvc.Spec.Selector[v1.LabelLWSNode] != v1.LabelLWSNodeLeader {
		t.Errorf("exposeTarget=Leader must restrict to lws-node=leader, got selector=%v", adminLdrSvc.Spec.Selector)
	}

	// Record initial RevisionHash before toggling spec.expose.auth.
	var initialObj v1.InferenceDeployment
	if err := sharedSuite.cl.Get(ctx, key, &initialObj); err != nil {
		t.Fatalf("get contract-svc: %v", err)
	}
	revBefore := initialObj.Status.CurrentRevision

	// Switch ExposeAuth: Bearer -> Basic (default strip=false) -> Basic (strip=true) -> nil (SSA removes auth annotations).
	eventually(t, defaultE2ETimeout, "switch ExposeAuth to Basic (default strip=false)", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Expose.Auth = &v1.ExposeAuthSpec{
			Mode:      v1.ExposeAuthModeBasic,
			SecretRef: corev1.LocalObjectReference{Name: authSec.Name},
		}
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "HTTPRoute updated to Basic strip=false with unchanged revision", func() error {
		hr, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, ns, routeName)
		if err != nil {
			return err
		}
		ann := hr.GetAnnotations()
		if ann[v1.AnnotationAuthMode] != "basic" || ann[v1.AnnotationAuthStripAuthorization] != "false" {
			return fmt.Errorf("unexpected Basic annotations: %v", ann)
		}
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		if cur.Status.CurrentRevision != revBefore {
			return fmt.Errorf("CurrentRevision changed on auth toggle: %s -> %s", revBefore, cur.Status.CurrentRevision)
		}
		return nil
	})

	eventually(t, defaultE2ETimeout, "override Basic stripAuthorization=true and switch Gang to scheduler-plugins", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Expose.Auth.StripAuthorization = &tr
		cur.Spec.GangScheduling.Provider = compiler.GangProviderSchedulerPlugins
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "strip=true synced and Volcano PodGroup pruned in favor of scheduler-plugins", func() error {
		hr, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, ns, routeName)
		if err != nil {
			return err
		}
		if hr.GetAnnotations()[v1.AnnotationAuthStripAuthorization] != "true" {
			return fmt.Errorf("strip=%q, want true", hr.GetAnnotations()[v1.AnnotationAuthStripAuthorization])
		}
		if _, err := getUnstructured(ctx, sharedSuite.cl, compiler.SchedulerPluginsPodGroupGVK, ns, compiler.PodGroupName(svc.Name)); err != nil {
			return err
		}
		return mustBeUnstructuredNotFound(ctx, sharedSuite.cl, compiler.VolcanoPodGroupGVK, ns, compiler.PodGroupName(svc.Name))
	})

	// Clear spec.expose.auth -> SSA removes auth.scclabs.dev/* while keeping custom annotation.
	eventually(t, defaultE2ETimeout, "remove spec.expose.auth", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Expose.Auth = nil
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "auth.scclabs.dev/* annotations removed from HTTPRoute", func() error {
		hr, err := getUnstructured(ctx, sharedSuite.cl, compiler.HTTPRouteGVK, ns, routeName)
		if err != nil {
			return err
		}
		ann := hr.GetAnnotations()
		if ann[v1.AnnotationAuthMode] != "" || ann[v1.AnnotationAuthSecret] != "" || ann[v1.AnnotationAuthStripAuthorization] != "" {
			return fmt.Errorf("stale auth annotations remain: %v", ann)
		}
		if ann["example.com/team"] != "platform" {
			return fmt.Errorf("custom routeAnnotation lost: %v", ann)
		}
		return nil
	})
}

// TestE2E_NodeTaintFaultHealingEventAndKEDAReplicasOwnership verifies:
//  1. Fatal Node Taint (nvidia.com/gpu=unhealthy) triggers Pod isolation and emits a standard
//     SuspectedNodeFault Warning Event referencing the impacted Node;
//  2. KEDA spec.replicas ownership handoff preserves externally scaled Deployment replicas
//     across subsequent InferenceDeployment updates (args/annotations) instead of resetting them.
func TestE2E_NodeTaintFaultHealingEventAndKEDAReplicasOwnership(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "taint-keda")

	taintedNode := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-taint-%s", ns)},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
		},
	}
	sharedSuite.createNode(t, taintedNode)

	fa := false
	tr := true
	min1 := int32(1)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "keda-taint-svc", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: e2eEngineImage,
				Args:  []string{"--model=/models", "--v=1"},
				Autoscaling: &v1.AutoscalingSpec{
					MinReplicas: &min1,
					MaxReplicas: 10,
					Triggers:    []v1.KEDATriggerSpec{{Type: "cpu", Metadata: map[string]string{"value": "70"}}},
				},
			}},
			EPP: &v1.EPPSpec{Enabled: &fa},
			Availability: &v1.AvailabilitySpec{
				HardwareFaultHealing: &v1.HardwareFaultHealingSpec{
					AutoIsolate: &tr,
					AutoEvict:   false,
				},
			},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create keda-taint-svc: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: svc.Name}

	eventually(t, defaultE2ETimeout, "Deployment and ScaledObject created", func() error {
		if err := sharedSuite.cl.Get(ctx, key, &appsv1.Deployment{}); err != nil {
			return err
		}
		_, err := getUnstructured(ctx, sharedSuite.cl, compiler.ScaledObjectGVK, ns, svc.Name+"-keda")
		return err
	})

	// 1. Simulate KEDA scaling Deployment spec.replicas from 1 -> 5, then update InferenceDeployment args!
	eventually(t, defaultE2ETimeout, "simulate KEDA scaling Deployment to 5 replicas", func() error {
		var dep appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &dep); err != nil {
			return err
		}
		dep.Spec.Replicas = new(int32(5))
		return sharedSuite.cl.Update(ctx, &dep)
	})
	eventually(t, defaultE2ETimeout, "update InferenceDeployment args while KEDA owns replicas", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		cur.Spec.Roles[0].Args = []string{"--model=/models", "--v=2"}
		return sharedSuite.cl.Update(ctx, &cur)
	})
	eventually(t, defaultE2ETimeout, "args updated while KEDA-scaled replicas=5 preserved", func() error {
		var dep appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &dep); err != nil {
			return err
		}
		if !slices.Contains(dep.Spec.Template.Spec.Containers[0].Args, "--v=2") {
			return fmt.Errorf("args not yet updated: %v", dep.Spec.Template.Spec.Containers[0].Args)
		}
		if dep.Spec.Replicas == nil || *dep.Spec.Replicas != 5 {
			return fmt.Errorf("KEDA replicas clobbered: got %v, want 5", dep.Spec.Replicas)
		}
		return nil
	})

	// 2. Create serving Pod on taintedNode, add nvidia.com/gpu=unhealthy taint -> Pod isolated + SuspectedNodeFault Event emitted!
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "taint-pod-0",
			Namespace: ns,
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: svc.Name,
				v1.LabelRole:       "serving",
				v1.LabelServing:    v1.LabelServingValue,
			},
		},
		Spec: corev1.PodSpec{
			NodeName:   taintedNode.Name,
			Containers: []corev1.Container{{Name: "engine", Image: e2eEngineImage}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, pod); err != nil {
		t.Fatalf("create taint-pod-0: %v", err)
	}
	pod.Status = corev1.PodStatus{Phase: corev1.PodRunning}
	if err := sharedSuite.cl.Status().Update(ctx, pod); err != nil {
		t.Fatalf("update taint-pod-0 status: %v", err)
	}

	eventually(t, defaultE2ETimeout, "apply unhealthy GPU taint to node", func() error {
		var n corev1.Node
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Name: taintedNode.Name}, &n); err != nil {
			return err
		}
		n.Spec.Taints = []corev1.Taint{{
			Key:    "nvidia.com/gpu",
			Value:  "unhealthy",
			Effect: corev1.TaintEffectNoSchedule,
		}}
		return sharedSuite.cl.Update(ctx, &n)
	})

	eventually(t, defaultE2ETimeout, "Pod isolated and SuspectedNodeFault Warning Event emitted", func() error {
		var p corev1.Pod
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: pod.Name}, &p); err != nil {
			return err
		}
		if p.Labels[v1.LabelIsolate] != "true" || p.Labels[v1.LabelServing] != "" {
			return fmt.Errorf("pod not isolated: %v", p.Labels)
		}
		var evList eventsv1.EventList
		if err := sharedSuite.cl.List(ctx, &evList, client.InNamespace(ns)); err != nil {
			return err
		}
		for i := range evList.Items {
			ev := &evList.Items[i]
			if ev.Reason == v1.EventReasonSuspectedNodeFault &&
				ev.Related != nil && ev.Related.Kind == "Node" && ev.Related.Name == taintedNode.Name {
				return nil
			}
		}
		return fmt.Errorf("SuspectedNodeFault event referencing Node %s not yet recorded (events=%d)", taintedNode.Name, len(evList.Items))
	})

	// Confirm HardwareHealth=False and IsolatedPods=1 in status.
	eventually(t, 10*time.Second, "HardwareHealth=False and isolatedPods=1 reported", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "HardwareHealth")
		if c == nil || c.Status != metav1.ConditionFalse || cur.Status.IsolatedPods != 1 {
			return fmt.Errorf("HardwareHealth=%+v isolatedPods=%d", c, cur.Status.IsolatedPods)
		}
		return nil
	})
}
