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
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// multiNodeService returns a MultiNode service whose PodSpec exercises every field
// the hand-picked podSpecToMap used to drop: GPU/RDMA resources, model and extra
// volumes, env, ports, nodeSelector, tolerations, imagePullSecrets and dnsPolicy.
func multiNodeService() *v1.InferenceDeployment {
	svc := baseService()
	as := svc.Spec.Roles[0].Autoscaling
	svc.Spec.Roles = []v1.RoleSpec{{
		Name:         roleServing,
		Kind:         v1.RoleKindServing,
		WorkloadMode: v1.RoleWorkloadMultiNode,
		Parallelism:  &v1.ParallelismSpec{TP: 4, PP: 2},
		ShmRatio:     "0.5",
		Resources: testResourceList(
			"cpu", "8",
			"memory", "32Gi",
			"nvidia.com/gpu", "8",
		),
		Ports:        []v1.ContainerPortSpec{{Name: "metrics", ContainerPort: 8080}},
		NodeSelector: map[string]string{"nvidia.com/gpu.product": "H800-80G"},
		Autoscaling:  as,
	}}
	svc.Spec.KVTransferBackend = "nixl-rdma"
	svc.Spec.Engine.Env = []corev1.EnvVar{{Name: "HF_HOME", Value: "/models/.hf"}}
	svc.Spec.Engine.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "registry-cred"}}
	svc.Spec.Volumes = []v1.InferVolume{{
		Name:                  "cache",
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "cache-pvc", ReadOnly: true},
		MountPath:             "/cache",
		ReadOnly:              true,
	}}
	svc.Spec.Scheduling = v1.InferSchedulingSpec{
		NodeSelector: map[string]string{"node-pool": "h800"},
		Tolerations: []corev1.Toleration{{
			Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule,
		}},
	}
	svc.Annotations = map[string]string{"kueue.x-k8s.io/queue-name": "infer-queue"}
	return svc
}

func multiNodeMount() ModelMountSpec {
	return ModelMountSpec{PVCName: "model-cache-pvc", SubPath: "sha256/abc", MountPath: "/models"}
}

// The LeaderWorkerSet templates must carry the whole PodSpec BuildWorkerPodTemplate
// produces. Issue #53: the hand-written map kept only name/image/args/probes and
// hostNetwork, so multi-node pods requested no GPU and mounted no model.
func TestRenderLeaderWorkerSetCarriesFullPodSpec(t *testing.T) {
	svc := multiNodeService()
	svc.Spec.Roles[0].Resources["rdma/hca"] = resource.MustParse("1")
	svc.Spec.Roles[0].RDMAMode = v1.RDMAModeHostNetwork
	lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())

	for _, template := range []string{"leaderTemplate", "workerTemplate"} {
		t.Run(template, func(t *testing.T) {
			podSpec := lwsPodSpec(t, lws, template)
			container := lwsContainers(t, lws, template)[0]

			if container["name"] != "engine" || container["image"] != svc.Spec.Engine.Image {
				t.Errorf("container = %v / %v, want engine / %s", container["name"], container["image"], svc.Spec.Engine.Image)
			}

			// GPU/RDMA/CPU/memory limits and requests.
			resources, ok := container["resources"].(map[string]any)
			if !ok {
				t.Fatalf("resources missing or malformed: %#v", container["resources"])
			}
			for _, section := range []string{"limits", "requests"} {
				got, ok := resources[section].(map[string]any)
				if !ok {
					t.Fatalf("resources.%s missing or malformed: %#v", section, resources[section])
				}
				for name, want := range map[string]string{
					"nvidia.com/gpu": "8",
					"rdma/hca":       "1",
					"cpu":            "8",
					"memory":         "32Gi",
				} {
					if got[name] != want {
						t.Errorf("resources.%s[%s] = %v, want %q", section, name, got[name], want)
					}
				}
			}

			// /dev/shm, model PVC and declared extra volumes.
			shm := itemNamed(t, container["volumeMounts"], DefaultShmVolumeName)
			if shm["mountPath"] != "/dev/shm" {
				t.Errorf("dshm mountPath = %v, want /dev/shm", shm["mountPath"])
			}
			model := itemNamed(t, container["volumeMounts"], DefaultModelVolumeName)
			if model["mountPath"] != "/models" || model["subPath"] != "sha256/abc" || model["readOnly"] != true {
				t.Errorf("model mount = %#v, want /models subPath sha256/abc readOnly", model)
			}
			cache := itemNamed(t, container["volumeMounts"], "cache")
			if cache["mountPath"] != "/cache" || cache["readOnly"] != true {
				t.Errorf("cache mount = %#v, want /cache readOnly", cache)
			}

			// env from spec, tenant cache salt and the KV transfer backend.
			for name, want := range map[string]string{
				"HF_HOME":                       "/models/.hf",
				"VLLM_CACHE_SALT":               "infer-shared",
				"INFERENCE_KV_TRANSFER_BACKEND": "nixl-rdma",
			} {
				env := itemNamed(t, container["env"], name)
				if env["value"] != want {
					t.Errorf("env %s = %v, want %q", name, env["value"], want)
				}
			}

			// Serving port and declared extra ports.
			http := itemNamed(t, container["ports"], "http")
			if http["containerPort"] != int64(DefaultServingPort) || http["protocol"] != "TCP" {
				t.Errorf("http port = %#v, want %d/TCP", http, DefaultServingPort)
			}
			metrics := itemNamed(t, container["ports"], "metrics")
			if metrics["containerPort"] != int64(8080) {
				t.Errorf("metrics port = %#v, want 8080", metrics)
			}

			// Scheduler and registry fields.
			wantSelector := map[string]any{"node-pool": "h800", "nvidia.com/gpu.product": "H800-80G"}
			if !reflect.DeepEqual(podSpec["nodeSelector"], wantSelector) {
				t.Errorf("nodeSelector = %#v, want %#v", podSpec["nodeSelector"], wantSelector)
			}
			tolerations, ok := podSpec["tolerations"].([]any)
			if !ok || len(tolerations) != 1 {
				t.Fatalf("tolerations = %#v, want one entry", podSpec["tolerations"])
			}
			if tol, _ := tolerations[0].(map[string]any); tol["key"] != "nvidia.com/gpu" {
				t.Errorf("tolerations[0] = %#v, want key nvidia.com/gpu", tolerations[0])
			}
			pullSecrets, ok := podSpec["imagePullSecrets"].([]any)
			if !ok || len(pullSecrets) != 1 {
				t.Fatalf("imagePullSecrets = %#v, want one entry", podSpec["imagePullSecrets"])
			}
			if secret, _ := pullSecrets[0].(map[string]any); secret["name"] != "registry-cred" {
				t.Errorf("imagePullSecrets[0] = %#v, want name registry-cred", pullSecrets[0])
			}
			if podSpec["hostNetwork"] != true || podSpec["dnsPolicy"] != "ClusterFirstWithHostNet" {
				t.Errorf("hostNetwork/dnsPolicy = %v/%v, want true/ClusterFirstWithHostNet", podSpec["hostNetwork"], podSpec["dnsPolicy"])
			}

			// Pod-level volumes backing those mounts.
			shmVolume := itemNamed(t, podSpec["volumes"], DefaultShmVolumeName)
			emptyDir, ok := shmVolume["emptyDir"].(map[string]any)
			if !ok || emptyDir["medium"] != "Memory" || emptyDir["sizeLimit"] != "16Gi" {
				t.Errorf("dshm volume = %#v, want emptyDir Memory 16Gi", shmVolume)
			}
			modelVolume := itemNamed(t, podSpec["volumes"], DefaultModelVolumeName)
			claim, ok := modelVolume["persistentVolumeClaim"].(map[string]any)
			if !ok || claim["claimName"] != "model-cache-pvc" || claim["readOnly"] != true {
				t.Errorf("model volume = %#v, want pvc model-cache-pvc readOnly", modelVolume)
			}
			cacheVolume := itemNamed(t, podSpec["volumes"], "cache")
			if claim, _ := cacheVolume["persistentVolumeClaim"].(map[string]any); claim["claimName"] != "cache-pvc" {
				t.Errorf("cache volume = %#v, want pvc cache-pvc", cacheVolume)
			}

			// Template metadata must keep labels/annotations; a null creationTimestamp
			// makes the server-side apply patch flap.
			meta := lwsTemplateMeta(t, lws, template)
			labels, _ := meta["labels"].(map[string]any)
			if labels[v1.LabelDeployment] != svc.Name || labels[v1.LabelManagedBy] != v1.ManagedBy {
				t.Errorf("labels = %#v, want service and managed-by labels", meta["labels"])
			}
			annotations, _ := meta["annotations"].(map[string]any)
			if annotations["kueue.x-k8s.io/queue-name"] != "infer-queue" {
				t.Errorf("annotations = %#v, want propagated kueue annotation", meta["annotations"])
			}
			if _, found := meta["creationTimestamp"]; found {
				t.Error("template metadata carries creationTimestamp, want it stripped")
			}
		})
	}
}

// The worker template runs only the Ray worker command (#74): no vLLM args, no
// engine probes, and it keeps the missing serving label. Every other container field
// must stay identical to the leader.
func TestRenderLeaderWorkerSetWorkerIsRayWorker(t *testing.T) {
	lws := mustRenderLeaderWorkerSet(t, multiNodeService(), multiNodeMount())
	leader := lwsContainers(t, lws, "leaderTemplate")[0]
	worker := lwsContainers(t, lws, "workerTemplate")[0]

	for _, key := range []string{"readinessProbe", "startupProbe"} {
		if _, ok := leader[key]; !ok {
			t.Errorf("leader container is missing %s", key)
		}
		if _, ok := worker[key]; ok {
			t.Errorf("worker container has %s, want none", key)
		}
	}

	if got := containerCommand(t, worker); !slices.Equal(got, []string{"/bin/sh", "-c"}) {
		t.Errorf("worker command = %v, want [/bin/sh -c]", got)
	}
	if args := containerArgs(t, worker); len(args) != 1 || !strings.HasPrefix(args[0], "ray start --address=$(LWS_LEADER_ADDRESS):") {
		t.Errorf("worker args = %v, want the Ray worker script only", args)
	}
	if strings.Contains(strings.ToLower(strings.Join(containerArgs(t, worker), " ")), "vllm") {
		t.Errorf("worker args %v must not start vLLM", containerArgs(t, worker))
	}

	// Compare every other container field. Command is /bin/sh -c on both sides; the
	// scripts themselves live in args and are covered by the MultiNode tests.
	wantWorker := maps.Clone(leader)
	delete(wantWorker, "readinessProbe")
	delete(wantWorker, "startupProbe")
	delete(wantWorker, "livenessProbe")
	delete(wantWorker, "args")
	gotWorker := maps.Clone(worker)
	delete(gotWorker, "args")
	if !reflect.DeepEqual(wantWorker, gotWorker) {
		t.Errorf("worker container = %#v, want leader minus probes and args", worker)
	}

	leaderSpec := lwsPodSpec(t, lws, "leaderTemplate")
	workerSpec := lwsPodSpec(t, lws, "workerTemplate")
	for key, want := range leaderSpec {
		if key == "containers" {
			continue
		}
		if !reflect.DeepEqual(want, workerSpec[key]) {
			t.Errorf("worker spec %q = %#v, want %#v", key, workerSpec[key], want)
		}
	}
	if len(workerSpec) != len(leaderSpec) {
		t.Errorf("worker spec has %d keys, leader has %d", len(workerSpec), len(leaderSpec))
	}
}

// containerArgs decodes an unstructured container's args into a string slice.
func containerArgs(t *testing.T, container map[string]any) []string {
	t.Helper()
	raw, ok := container["args"].([]any)
	if !ok {
		t.Fatalf("container args have unexpected shape: %T", container["args"])
	}
	out := make([]string, 0, len(raw))
	for _, a := range raw {
		s, ok := a.(string)
		if !ok {
			t.Fatalf("arg has unexpected shape: %T", a)
		}
		out = append(out, s)
	}
	return out
}

// A service without a model PVC must not render a model volume, and still keeps /dev/shm.
func TestRenderLeaderWorkerSetWithoutModelPVC(t *testing.T) {
	svc := multiNodeService()
	svc.Spec.Volumes = nil
	lws := mustRenderLeaderWorkerSet(t, svc, ModelMountSpec{})

	podSpec := lwsPodSpec(t, lws, "leaderTemplate")
	volumes, ok := podSpec["volumes"].([]any)
	if !ok || len(volumes) != 1 {
		t.Fatalf("volumes = %#v, want only dshm", podSpec["volumes"])
	}
	itemNamed(t, volumes, DefaultShmVolumeName)
}

func mustRenderLeaderWorkerSet(t *testing.T, svc *v1.InferenceDeployment, mount ModelMountSpec) *unstructured.Unstructured {
	t.Helper()
	return testCompileLWS(t, svc, mount)
}

func lwsTemplate(t *testing.T, lws *unstructured.Unstructured, template string) map[string]any {
	t.Helper()
	raw, found, err := unstructured.NestedFieldNoCopy(lws.Object, "spec", "leaderWorkerTemplate", template)
	if err != nil || !found {
		t.Fatalf("%s not found: found=%v err=%v", template, found, err)
	}
	out, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("%s has unexpected shape %T", template, raw)
	}
	return out
}

func lwsTemplateMeta(t *testing.T, lws *unstructured.Unstructured, template string) map[string]any {
	t.Helper()
	meta, ok := lwsTemplate(t, lws, template)[fieldMetadata].(map[string]any)
	if !ok {
		t.Fatalf("%s has no metadata", template)
	}
	return meta
}

func lwsPodSpec(t *testing.T, lws *unstructured.Unstructured, template string) map[string]any {
	t.Helper()
	spec, ok := lwsTemplate(t, lws, template)[fieldSpec].(map[string]any)
	if !ok {
		t.Fatalf("%s has no spec", template)
	}
	return spec
}

// status reports serving Pod counts, so MultiNode must multiply groups by the
// LeaderWorkerSet group size while the LWS spec keeps the group count (#64).
func TestComputeDesiredPodsCountsPods(t *testing.T) {
	minRep := int32(3)
	tests := []struct {
		name   string
		mutate func(*v1.InferenceDeployment)
		want   int32
	}{
		{
			name: "single node keeps replicas",
			mutate: func(svc *v1.InferenceDeployment) {
				svc.Spec.Roles[0].Autoscaling = nil
				svc.Spec.Roles[0].WorkloadMode = v1.RoleWorkloadSingleNode
				svc.Spec.Roles[0].Replicas = 2
			},
			want: 2,
		},
		{
			name: "single node honors autoscaling minimum",
			mutate: func(svc *v1.InferenceDeployment) {
				svc.Spec.Roles[0].WorkloadMode = v1.RoleWorkloadSingleNode
				svc.Spec.Roles[0].Replicas = 1
				svc.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{MinReplicas: &minRep, MaxReplicas: 6}
			},
			want: 3,
		},
		{
			name: "multi node multiplies groups by pipeline parallel size",
			mutate: func(svc *v1.InferenceDeployment) {
				svc.Spec.Roles[0].Autoscaling = nil
				svc.Spec.Roles[0].WorkloadMode = v1.RoleWorkloadMultiNode
				svc.Spec.Roles[0].Replicas = 2
				svc.Spec.Roles[0].Parallelism = &v1.ParallelismSpec{TP: 2, PP: 3}
			},
			want: 6,
		},
		{
			name: "multi node defaults to leader plus one worker",
			mutate: func(svc *v1.InferenceDeployment) {
				svc.Spec.Roles[0].Autoscaling = nil
				svc.Spec.Roles[0].WorkloadMode = v1.RoleWorkloadMultiNode
				svc.Spec.Roles[0].Replicas = 2
				svc.Spec.Roles[0].Parallelism = &v1.ParallelismSpec{TP: 2, PP: 0}
			},
			want: 4,
		},
		{
			name: "disaggregated sums both pools",
			mutate: func(svc *v1.InferenceDeployment) {
				svc.Spec.Roles = []v1.RoleSpec{
					{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 2},
					{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 3},
				}
			},
			want: 5,
		},
		{
			name: "suspended multi node has no pods",
			mutate: func(svc *v1.InferenceDeployment) {
				svc.Spec.Suspend = true
				svc.Spec.Roles[0].WorkloadMode = v1.RoleWorkloadMultiNode
				svc.Spec.Roles[0].Replicas = 2
				svc.Spec.Roles[0].Parallelism = &v1.ParallelismSpec{TP: 2, PP: 2}
			},
			want: 0,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc := baseService()
			tc.mutate(svc)
			if got := ComputeDesiredPodsFromPlans(BuildRolePlans(svc)); got != tc.want {
				t.Errorf("ComputeDesiredPodsFromPlans() = %d, want %d", got, tc.want)
			}
		})
	}
}

// The LWS spec.replicas stays in group units and its size must come from the same
// helper the Pod count uses, so the two units cannot drift apart.
func TestRenderLeaderWorkerSetKeepsGroupReplicas(t *testing.T) {
	for _, pp := range []int32{0, 2, 3} {
		svc := multiNodeService()
		svc.Spec.Roles[0].Autoscaling = nil
		svc.Spec.Roles[0].Replicas = 2
		svc.Spec.Roles[0].Parallelism.PP = pp
		plans := BuildRolePlans(svc)
		lws := mustRenderLeaderWorkerSet(t, svc, multiNodeMount())

		groups, found, err := unstructured.NestedInt64(lws.Object, "spec", "replicas")
		if err != nil || !found {
			t.Fatalf("spec.replicas not found: found=%v err=%v", found, err)
		}
		if want := int64(plans[0].DesiredReplicas); groups != want {
			t.Errorf("pp=%d: spec.replicas = %d, want group count %d", pp, groups, want)
		}
		size, found, err := unstructured.NestedInt64(lws.Object, "spec", "leaderWorkerTemplate", "size")
		if err != nil || !found {
			t.Fatalf("spec.leaderWorkerTemplate.size not found: found=%v err=%v", found, err)
		}
		if want := int64(plans[0].PodsPerReplica); size != want {
			t.Errorf("pp=%d: spec.leaderWorkerTemplate.size = %d, want %d", pp, size, want)
		}
		if got, want := ComputeDesiredPodsFromPlans(plans), groups*size; got != int32(want) {
			t.Errorf("pp=%d: ComputeDesiredPodsFromPlans() = %d, want groups*size = %d", pp, got, want)
		}
	}
}

// metering extracts parentRefs from app.kubernetes.io/name + component, so every
// workload Pod must carry them (#64); selectors stay on the inference.scclabs.dev pair.
func TestWorkloadLabelsCarryMeteringParentRefs(t *testing.T) {
	svc := baseService()
	for _, role := range []string{roleServing, "prefill", "decode", roleEPP} {
		labels := workloadLabels(svc, role)
		for key, want := range map[string]string{
			v1.LabelAppName:      svc.Name,
			v1.LabelAppComponent: role,
			v1.LabelDeployment:   svc.Name,
			v1.LabelRole:         role,
			v1.LabelManagedBy:    v1.ManagedBy,
			v1.LabelRevision:     RevisionHash(svc),
		} {
			if labels[key] != want {
				t.Errorf("role %s: labels[%s] = %q, want %q", role, key, labels[key], want)
			}
		}
		if labels["kueue.x-k8s.io/priority-class"] != svc.Labels["kueue.x-k8s.io/priority-class"] {
			t.Errorf("role %s: propagated kueue label was dropped: %#v", role, labels)
		}
		if role == roleEPP {
			if labels[v1.LabelFlavor] != "" || labels[v1.LabelQueueName] != "" {
				t.Errorf("role epp must not inherit GPU flavor or Kueue queue labels: %#v", labels)
			}
		}
	}

	dep := testCompileDeployments(t, svc, ModelMountSpec{}, RenderOptions{})[0]
	wantSelector := map[string]string{v1.LabelDeployment: svc.Name, v1.LabelRole: roleServing}
	if !reflect.DeepEqual(dep.Spec.Selector.MatchLabels, wantSelector) {
		t.Errorf("deployment selector = %#v, want %#v", dep.Spec.Selector.MatchLabels, wantSelector)
	}
	for key, want := range workloadLabels(svc, roleServing) {
		if dep.Spec.Template.Labels[key] != want {
			t.Errorf("pod labels[%s] = %q, want %q", key, dep.Spec.Template.Labels[key], want)
		}
	}
	if dep.Spec.Template.Labels[v1.LabelServing] != v1.LabelServingValue {
		t.Errorf("pod labels = %#v, want %s=%s", dep.Spec.Template.Labels, v1.LabelServing, v1.LabelServingValue)
	}
}

// itemNamed returns the list entry whose "name" field equals want.
func itemNamed(t *testing.T, raw any, want string) map[string]any {
	t.Helper()
	list, ok := raw.([]any)
	if !ok {
		t.Fatalf("expected a list, got %T (%#v)", raw, raw)
	}
	for _, item := range list {
		m, ok := item.(map[string]any)
		if ok && m["name"] == want {
			return m
		}
	}
	t.Fatalf("no entry named %q in %#v", want, list)
	return nil
}
