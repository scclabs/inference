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
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func flavorTestObject(spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "example.com/v1alpha1",
		"kind":       "InstanceType",
		"metadata":   map[string]any{"name": "h100-1x"},
		"spec":       spec,
	}}
}

// gpuToleration is the pool toleration used across the cases below.
var gpuToleration = corev1.Toleration{
	Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists, Effect: corev1.TaintEffectNoSchedule,
}

func TestParseInstanceType(t *testing.T) {
	tests := []struct {
		name string
		spec map[string]any
		want InstanceTypeShape
	}{
		{
			// The shape workspace 0.14.2 actually stores (issue #78).
			name: "workspace 0.14.2 shape",
			spec: map[string]any{
				"cpu":          "64",
				"memory":       "256Gi",
				"gpu":          int64(8),
				"gpuModel":     "rtx-4090",
				"nodeSelector": map[string]any{"nvidia.com/gpu.product": "NVIDIA-GeForce-RTX-4090"},
				"rdma": map[string]any{
					"mode":        "HostNetwork",
					"resources":   map[string]any{"rdma/hca": int64(1)},
					"annotations": map[string]any{"rdma.example.com/device": "mlx5_0"},
				},
				"tolerations": []any{map[string]any{
					"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule",
				}},
			},
			want: InstanceTypeShape{
				CPU:             "64",
				Memory:          "256Gi",
				GPUs:            8,
				GPUModel:        "rtx-4090",
				RDMA:            true,
				RDMAHCA:         1,
				RDMAMode:        "HostNetwork",
				RDMAAnnotations: map[string]string{"rdma.example.com/device": "mlx5_0"},
				NodeSelector:    map[string]string{"nvidia.com/gpu.product": "NVIDIA-GeForce-RTX-4090"},
				Tolerations:     []corev1.Toleration{gpuToleration},
			},
		},
		{
			name: "int cpu keeps its decimal form",
			spec: map[string]any{"cpu": int64(32)},
			want: InstanceTypeShape{CPU: "32"},
		},
		{
			name: "cpu quantity is inherited verbatim",
			spec: map[string]any{"cpu": "2250m"},
			want: InstanceTypeShape{CPU: "2250m"},
		},
		{
			name: "empty flavor constrains nothing",
			spec: map[string]any{},
			want: InstanceTypeShape{},
		},
		{
			name: "rdma object without resources is still enabled",
			spec: map[string]any{"rdma": map[string]any{"mode": "Multus"}},
			want: InstanceTypeShape{RDMA: true, RDMAMode: "Multus"},
		},
		{
			// A missing mode is the workspace schema default, HostNetwork.
			name: "rdma object without a mode defaults to HostNetwork",
			spec: map[string]any{"rdma": map[string]any{
				"resources": map[string]any{"rdma/hca": int64(1)},
			}},
			want: InstanceTypeShape{RDMA: true, RDMAHCA: 1, RDMAMode: "HostNetwork"},
		},
		{
			name: "rdma IB carries resources without annotations",
			spec: map[string]any{"rdma": map[string]any{
				"mode":      "IB",
				"resources": map[string]any{"rdma/hca": int64(2)},
			}},
			want: InstanceTypeShape{RDMA: true, RDMAHCA: 2, RDMAMode: "IB"},
		},
		{
			name: "rdma Multus carries annotations",
			spec: map[string]any{"rdma": map[string]any{
				"mode":        "Multus",
				"resources":   map[string]any{"rdma/hca": int64(1)},
				"annotations": map[string]any{"k8s.v1.cni.cncf.io/networks": "rdma-net"},
			}},
			want: InstanceTypeShape{
				RDMA: true, RDMAHCA: 1, RDMAMode: "Multus",
				RDMAAnnotations: map[string]string{"k8s.v1.cni.cncf.io/networks": "rdma-net"},
			},
		},
		{
			// workspace writes the documented spelling; accept any casing.
			name: "rdma mode is case insensitive",
			spec: map[string]any{"rdma": map[string]any{"mode": "multus"}},
			want: InstanceTypeShape{RDMA: true, RDMAMode: "Multus"},
		},
		{
			name: "rdma resources without rdma/hca keeps the default count",
			spec: map[string]any{"rdma": map[string]any{
				"resources": map[string]any{"other.example.com/hca": int64(2)},
			}},
			want: InstanceTypeShape{RDMA: true, RDMAMode: "HostNetwork"},
		},
		{
			name: "rdma/hca quantity string",
			spec: map[string]any{"rdma": map[string]any{
				"resources": map[string]any{"rdma/hca": "2"},
			}},
			want: InstanceTypeShape{RDMA: true, RDMAHCA: 2, RDMAMode: "HostNetwork"},
		},
		{
			name: "legacy gpuType and singular toleration are ignored under standard schema",
			spec: map[string]any{
				"gpuType": "h100",
				"toleration": map[string]any{
					"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule",
				},
			},
			want: InstanceTypeShape{},
		},
		{
			name: "gpuModel wins over legacy gpuType",
			spec: map[string]any{"gpuModel": "rtx-4090", "gpuType": "h100"},
			want: InstanceTypeShape{GPUModel: "rtx-4090"},
		},
		{
			name: "toleration list wins over the singular fallback",
			spec: map[string]any{
				"toleration": map[string]any{"key": "legacy", "operator": "Exists"},
				"tolerations": []any{
					map[string]any{"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"},
				},
			},
			want: InstanceTypeShape{Tolerations: []corev1.Toleration{gpuToleration}},
		},
		{
			name: "duplicate tolerations collapse",
			spec: map[string]any{"tolerations": []any{
				map[string]any{"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"},
				map[string]any{"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoSchedule"},
				map[string]any{"key": "scclabs.dev/bare-metal", "operator": "Exists"},
			}},
			want: InstanceTypeShape{Tolerations: []corev1.Toleration{
				gpuToleration,
				{Key: "scclabs.dev/bare-metal", Operator: corev1.TolerationOpExists},
			}},
		},
		{
			// An empty key tolerates every taint; never inherit that silently.
			name: "toleration without a key is dropped",
			spec: map[string]any{"tolerations": []any{
				map[string]any{"operator": "Exists"},
			}},
			want: InstanceTypeShape{},
		},
		{
			name: "zero cpu leaves the workers unconstrained",
			spec: map[string]any{"cpu": int64(0)},
			want: InstanceTypeShape{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			shape, err := ParseInstanceType(flavorTestObject(tt.spec))
			if err != nil {
				t.Fatalf("ParseInstanceType: %v", err)
			}
			if !reflect.DeepEqual(shape, tt.want) {
				t.Fatalf("shape = %+v, want %+v", shape, tt.want)
			}
		})
	}
}

func TestParseInstanceTypeRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name    string
		spec    map[string]any
		wantSub string
	}{
		{name: "memory", spec: map[string]any{"memory": "lots"}, wantSub: "spec.memory"},
		{name: "cpu string", spec: map[string]any{"cpu": "many"}, wantSub: "spec.cpu"},
		{name: "cpu type", spec: map[string]any{"cpu": true}, wantSub: "spec.cpu"},
		{name: "rdma type", spec: map[string]any{"rdma": "yes"}, wantSub: "spec.rdma"},
		{name: "rdma legacy bool rejected", spec: map[string]any{"rdma": true}, wantSub: "spec.rdma"},
		{name: "rdma/hca fractional", spec: map[string]any{"rdma": map[string]any{
			"resources": map[string]any{"rdma/hca": "1.5"},
		}}, wantSub: "rdma/hca"},
		{name: "rdma/hca negative", spec: map[string]any{"rdma": map[string]any{
			"resources": map[string]any{"rdma/hca": "-1"},
		}}, wantSub: "rdma/hca"},
		{name: "rdma mode", spec: map[string]any{"rdma": map[string]any{"mode": "Sriov"}},
			wantSub: "spec.rdma.mode"},
		{name: "rdma annotations", spec: map[string]any{"rdma": map[string]any{
			"annotations": map[string]any{"rdma.example.com/device": int64(1)},
		}}, wantSub: "spec.rdma.annotations"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseInstanceType(flavorTestObject(tt.spec))
			if err == nil {
				t.Fatalf("invalid %s accepted", tt.name)
			}
			if !strings.Contains(err.Error(), tt.wantSub) {
				t.Fatalf("error %q does not mention %q", err, tt.wantSub)
			}
		})
	}
	if _, err := ParseInstanceType(nil); err == nil {
		t.Fatal("nil object accepted")
	}
}

func TestParseInstanceTypeTolerationSeconds(t *testing.T) {
	tests := []struct {
		name              string
		toleration        map[string]any
		wantSeconds       *int64
		wantTolerationsIn int
	}{
		{
			// encoding/json decodes numbers as float64; the API server's
			// unstructured conversion yields int64. Both must carry through.
			name: "int64",
			toleration: map[string]any{
				"key": "node.kubernetes.io/unreachable", "operator": "Exists",
				"effect": "NoExecute", "tolerationSeconds": int64(30),
			},
			wantSeconds: new(int64(30)),
		},
		{
			name: "float64",
			toleration: map[string]any{
				"key": "node.kubernetes.io/unreachable", "operator": "Exists",
				"effect": "NoExecute", "tolerationSeconds": float64(60),
			},
			wantSeconds: new(int64(60)),
		},
		{
			name: "absent means tolerate forever",
			toleration: map[string]any{
				"key": "node.kubernetes.io/unreachable", "operator": "Exists",
				"effect": "NoExecute",
			},
		},
		{
			// A malformed value is ignored rather than guessed at.
			name: "non-integer is ignored",
			toleration: map[string]any{
				"key": "node.kubernetes.io/unreachable", "operator": "Exists",
				"effect": "NoExecute", "tolerationSeconds": "soon",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			shape, err := ParseInstanceType(flavorTestObject(map[string]any{
				"tolerations": []any{tt.toleration},
			}))
			if err != nil {
				t.Fatalf("ParseInstanceType: %v", err)
			}
			if len(shape.Tolerations) != 1 {
				t.Fatalf("tolerations = %+v, want one entry", shape.Tolerations)
			}
			got := shape.Tolerations[0].TolerationSeconds
			switch {
			case tt.wantSeconds == nil && got != nil:
				t.Fatalf("tolerationSeconds = %d, want unset", *got)
			case tt.wantSeconds != nil && (got == nil || *got != *tt.wantSeconds):
				t.Fatalf("tolerationSeconds = %v, want %d", got, *tt.wantSeconds)
			}
		})
	}
}

// Same key/operator/value/effect stay one toleration regardless of
// tolerationSeconds, matching how the API server deduplicates.
func TestParseInstanceTypeTolerationSecondsKeepsDedupe(t *testing.T) {
	shape, err := ParseInstanceType(flavorTestObject(map[string]any{
		"tolerations": []any{
			map[string]any{
				"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoExecute",
				"tolerationSeconds": int64(30),
			},
			map[string]any{
				"key": "nvidia.com/gpu", "operator": "Exists", "effect": "NoExecute",
				"tolerationSeconds": int64(60),
			},
		},
	}))
	if err != nil {
		t.Fatalf("ParseInstanceType: %v", err)
	}
	want := []corev1.Toleration{{
		Key: "nvidia.com/gpu", Operator: corev1.TolerationOpExists,
		Effect: corev1.TaintEffectNoExecute, TolerationSeconds: new(int64(30)),
	}}
	if !reflect.DeepEqual(shape.Tolerations, want) {
		t.Fatalf("tolerations = %+v, want %+v", shape.Tolerations, want)
	}
}

func TestApplyInstanceTypeShape(t *testing.T) {
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "llama", Namespace: "team-a"},
		Spec: v1.InferenceDeploymentSpec{
			Topology: v1.InferTopologySpec{
				ResourcesPerWorker: v1.WorkerResources{CPU: "4", Memory: "8Gi", GPUs: 0},
				PrefillPool:        &v1.InferDisaggRoleSpec{},
				DecodePool:         &v1.InferDisaggRoleSpec{ResourcesPerWorker: v1.WorkerResources{CPU: "64"}},
			},
			Scheduling: v1.InferSchedulingSpec{
				NodeSelector: map[string]string{"scclabs.dev/pool": "explicit", "zone": "z1"},
				Tolerations:  []corev1.Toleration{{Key: "maintenance", Operator: corev1.TolerationOpExists}},
			},
		},
	}
	changed := ApplyInstanceTypeShape(svc, InstanceTypeShape{
		CPU:          "64",
		Memory:       "256Gi",
		GPUs:         1,
		GPUModel:     "h100",
		RDMA:         true,
		RDMAHCA:      2,
		NodeSelector: map[string]string{"scclabs.dev/pool": "bare-metal", "gpu-class": "h100"},
		Tolerations:  []corev1.Toleration{{Key: "gpu", Operator: corev1.TolerationOpExists}},
	})
	if !changed {
		t.Fatal("shape application reported no change")
	}

	worker := svc.Spec.Topology.ResourcesPerWorker
	if worker.CPU != "64" || worker.Memory != "256Gi" || worker.GPUs != 1 {
		t.Fatalf("worker = %+v", worker)
	}
	// /dev/shm is the workload's own ratio; the flavor never overrides it.
	if worker.NetworkDevice == nil || worker.NetworkDevice.Count != 2 || worker.ShmRatio != "" {
		t.Fatalf("rdma/shm = %+v/%q, want count=2/\"\"", worker.NetworkDevice, worker.ShmRatio)
	}
	if got := svc.Spec.Topology.PrefillPool.ResourcesPerWorker; got.GPUs != 1 || got.CPU != "64" {
		t.Fatalf("prefill pool = %+v, want the flavor inherited", got)
	}
	if got := svc.Spec.Topology.DecodePool.ResourcesPerWorker; got.CPU != "64" || got.GPUs != 0 {
		t.Fatalf("decode pool = %+v, want the declared shape kept", got)
	}
	// Explicit scheduling entries win; flavor-only keys are added.
	if svc.Spec.Scheduling.NodeSelector["scclabs.dev/pool"] != "explicit" ||
		svc.Spec.Scheduling.NodeSelector["gpu-class"] != "h100" {
		t.Fatalf("nodeSelector = %v", svc.Spec.Scheduling.NodeSelector)
	}
	// Explicit tolerations stay first; the flavor's entry is appended.
	want := []corev1.Toleration{
		{Key: "maintenance", Operator: corev1.TolerationOpExists},
		{Key: "gpu", Operator: corev1.TolerationOpExists},
	}
	if !reflect.DeepEqual(svc.Spec.Scheduling.Tolerations, want) {
		t.Fatalf("tolerations = %+v, want %+v", svc.Spec.Scheduling.Tolerations, want)
	}
}

func TestApplyInstanceTypeShapeKeepsExplicitRDMA(t *testing.T) {
	svc := &v1.InferenceDeployment{}
	svc.Spec.Topology.ResourcesPerWorker.NetworkDevice = &v1.NetworkDeviceSpec{Count: 4}
	ApplyInstanceTypeShape(svc, InstanceTypeShape{RDMA: true, RDMAHCA: 1})
	if got := svc.Spec.Topology.ResourcesPerWorker.NetworkDevice.Count; got != 4 {
		t.Fatalf("networkDevice.count = %d, want the explicit 4 kept", got)
	}
}

func TestApplyInstanceTypeShapeCarriesRDMANetworking(t *testing.T) {
	// A pool that declared its own resource shape still gets the flavor's
	// pod networking: mode and annotations are service-wide, not per-pool.
	svc := &v1.InferenceDeployment{}
	svc.Spec.Topology.PrefillPool = &v1.InferDisaggRoleSpec{
		ResourcesPerWorker: v1.WorkerResources{
			GPUs: 8, CPU: "64", Memory: "128Gi",
			NetworkDevice: &v1.NetworkDeviceSpec{
				Annotations: map[string]string{"kueue.x-k8s.io/queue-name": "pool-queue"},
			},
		},
	}
	shape := InstanceTypeShape{
		RDMA: true, RDMAHCA: 1, RDMAMode: v1.RDMAModeMultus,
		RDMAAnnotations: map[string]string{
			"k8s.v1.cni.cncf.io/networks": "rdma-net",
			"kueue.x-k8s.io/queue-name":   "flavor-queue",
		},
	}
	if !ApplyInstanceTypeShape(svc, shape) {
		t.Fatal("shape application reported no change")
	}

	cases := []struct {
		name string
		res  v1.WorkerResources
		want map[string]string
	}{
		{
			// The worker declared no annotation, so the flavor's stands.
			name: "worker",
			res:  svc.Spec.Topology.ResourcesPerWorker,
			want: map[string]string{
				"k8s.v1.cni.cncf.io/networks": "rdma-net",
				"kueue.x-k8s.io/queue-name":   "flavor-queue",
			},
		},
		{
			// An explicit annotation wins over the flavor's.
			name: "prefill pool",
			res:  svc.Spec.Topology.PrefillPool.ResourcesPerWorker,
			want: map[string]string{
				"k8s.v1.cni.cncf.io/networks": "rdma-net",
				"kueue.x-k8s.io/queue-name":   "pool-queue",
			},
		},
	}
	for _, tt := range cases {
		if tt.res.NetworkDevice == nil || tt.res.NetworkDevice.Mode != v1.RDMAModeMultus {
			t.Errorf("%s networkDevice.mode = %+v, want Multus", tt.name, tt.res.NetworkDevice)
		}
		if tt.res.NetworkDevice == nil || !reflect.DeepEqual(tt.res.NetworkDevice.Annotations, tt.want) {
			t.Errorf("%s networkDevice.annotations = %+v, want %v", tt.name, tt.res.NetworkDevice, tt.want)
		}
		// The flavor fills worker resources only where the pool left them
		// undeclared; the declared shape stays.
		if tt.name == "prefill pool" && (tt.res.CPU != "64" || tt.res.GPUs != 8) {
			t.Errorf("%s shape = %+v, want the declared 64/8 kept", tt.name, tt.res)
		}
	}
	if ApplyInstanceTypeShape(svc, shape) {
		t.Fatal("second application reported a change")
	}
}

func TestApplyInstanceTypeShapeKeepsExplicitRDMAMode(t *testing.T) {
	svc := &v1.InferenceDeployment{}
	svc.Spec.Topology.ResourcesPerWorker.NetworkDevice = &v1.NetworkDeviceSpec{Mode: v1.RDMAModeHostNetwork}
	ApplyInstanceTypeShape(svc, InstanceTypeShape{RDMA: true, RDMAMode: v1.RDMAModeMultus})
	if got := svc.Spec.Topology.ResourcesPerWorker.NetworkDevice.Mode; got != v1.RDMAModeHostNetwork {
		t.Fatalf("networkDevice.mode = %q, want the explicit HostNetwork kept", got)
	}
}

func TestApplyInstanceTypeShapeDefaultsRDMAToOne(t *testing.T) {
	svc := &v1.InferenceDeployment{}
	ApplyInstanceTypeShape(svc, InstanceTypeShape{RDMA: true})
	if svc.Spec.Topology.ResourcesPerWorker.NetworkDevice == nil ||
		svc.Spec.Topology.ResourcesPerWorker.NetworkDevice.Count != 1 {
		t.Fatalf("networkDevice = %+v, want count=1 default", svc.Spec.Topology.ResourcesPerWorker.NetworkDevice)
	}
}

func TestApplyInstanceTypeShapeDedupesTolerations(t *testing.T) {
	svc := &v1.InferenceDeployment{}
	svc.Spec.Scheduling.Tolerations = []corev1.Toleration{
		{Key: "gpu", Operator: corev1.TolerationOpExists},
		{Key: "gpu", Operator: corev1.TolerationOpExists},
	}
	ApplyInstanceTypeShape(svc, InstanceTypeShape{Tolerations: []corev1.Toleration{
		{Key: "gpu", Operator: corev1.TolerationOpExists},
		{Key: "gpu", Operator: corev1.TolerationOpExists},
		{Key: "bare-metal", Operator: corev1.TolerationOpExists},
	}})
	want := []corev1.Toleration{
		{Key: "gpu", Operator: corev1.TolerationOpExists},
		{Key: "bare-metal", Operator: corev1.TolerationOpExists},
	}
	if !reflect.DeepEqual(svc.Spec.Scheduling.Tolerations, want) {
		t.Fatalf("tolerations = %+v, want %+v", svc.Spec.Scheduling.Tolerations, want)
	}
}

func TestApplyInstanceTypeShapeSkipsPoolsWithTheirOwnShape(t *testing.T) {
	svc := &v1.InferenceDeployment{
		Spec: v1.InferenceDeploymentSpec{
			Topology: v1.InferTopologySpec{
				// The API server stamps the CRD defaults onto a declared but
				// empty pool, so it must still count as undeclared.
				PrefillPool: &v1.InferDisaggRoleSpec{ResourcesPerWorker: defaultWorkerResources},
				DecodePool: &v1.InferDisaggRoleSpec{
					ResourcesPerWorker: v1.WorkerResources{CPU: "64", Memory: "128Gi", GPUs: 8},
				},
			},
		},
	}
	ApplyInstanceTypeShape(svc, InstanceTypeShape{CPU: "32", Memory: "256Gi", GPUs: 1, GPUModel: "h100"})

	if got := svc.Spec.Topology.PrefillPool.ResourcesPerWorker; got.CPU != "32" || got.Memory != "256Gi" || got.GPUs != 1 {
		t.Fatalf("prefill pool = %+v, want the flavor inherited", got)
	}
	if got := svc.Spec.Topology.DecodePool.ResourcesPerWorker; got.CPU != "64" || got.Memory != "128Gi" || got.GPUs != 8 {
		t.Fatalf("decode pool = %+v, want the declared shape kept", got)
	}
}

func TestApplyInstanceTypeShapeIsIdempotent(t *testing.T) {
	svc := &v1.InferenceDeployment{}
	shape := InstanceTypeShape{
		CPU: "8", Memory: "32Gi", GPUs: 1, GPUModel: "h100",
		NodeSelector: map[string]string{"pool": "a"},
		Tolerations: []corev1.Toleration{
			{Key: "gpu", Operator: corev1.TolerationOpExists},
			{Key: "bare-metal", Operator: corev1.TolerationOpExists},
		},
	}
	if !ApplyInstanceTypeShape(svc, shape) {
		t.Fatal("first application reported no change")
	}
	if ApplyInstanceTypeShape(svc, shape) {
		t.Fatal("second application reported a change")
	}
	if len(svc.Spec.Scheduling.Tolerations) != 2 {
		t.Fatalf("tolerations = %+v, want each flavor entry once", svc.Spec.Scheduling.Tolerations)
	}
}

func TestSchedulingSelector(t *testing.T) {
	tests := []struct {
		name     string
		explicit map[string]string
		gpuModel string
		acc      *v1.AcceleratorSpec
		want     map[string]string
	}{
		{
			name: "nothing to select on",
			want: nil,
		},
		{
			// The flavor's nodeSelector (already merged into spec.scheduling)
			// wins; a slug is never substituted for the product label.
			name:     "slug gpuModel from InstanceType adds no product label",
			explicit: map[string]string{"nvidia.com/gpu.product": "NVIDIA-GeForce-RTX-4090"},
			gpuModel: "rtx-4090",
			want:     map[string]string{"nvidia.com/gpu.product": "NVIDIA-GeForce-RTX-4090"},
		},
		{
			name:     "lowercase slug is not a label value",
			gpuModel: "h100",
			want:     nil,
		},
		{
			name:     "explicit product label wins over a derivable model",
			explicit: map[string]string{"zone": "z1", "nvidia.com/gpu.product": "explicit"},
			gpuModel: "NVIDIA-H100-80GB-HBM3",
			want:     map[string]string{"zone": "z1", "nvidia.com/gpu.product": "explicit"},
		},
		{
			name:     "product-shaped model from InstanceType is derived",
			gpuModel: "NVIDIA-H100-80GB-HBM3",
			want:     map[string]string{"nvidia.com/gpu.product": "NVIDIA-H100-80GB-HBM3"},
		},
		{
			name: "explicit AcceleratorSpec product label",
			acc: &v1.AcceleratorSpec{
				ResourceName:      "amd.com/gpu",
				Count:             1,
				ProductLabelKey:   "amd.com/gpu.product",
				ProductLabelValue: "MI300X",
			},
			want: map[string]string{"amd.com/gpu.product": "MI300X"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := &v1.InferenceDeployment{}
			svc.Spec.Scheduling.NodeSelector = tt.explicit
			if tt.acc != nil {
				svc.Spec.Topology.ResourcesPerWorker.Accelerator = tt.acc
			} else if tt.gpuModel != "" {
				ApplyInstanceTypeShape(svc, InstanceTypeShape{GPUs: 1, GPUModel: tt.gpuModel})
			}
			got := SchedulingSelector(svc, svc.Spec.Topology.ResourcesPerWorker)
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("selector = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestWorkerPodsCarryScheduling(t *testing.T) {
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "llama", Namespace: "team-a"},
		Spec: v1.InferenceDeploymentSpec{
			Engine: v1.InferEngineSpec{Image: "vllm/vllm-openai:latest"},
			Scheduling: v1.InferSchedulingSpec{
				NodeSelector: map[string]string{"pool": "a"},
				Tolerations:  []corev1.Toleration{{Key: "gpu", Operator: corev1.TolerationOpExists}},
			},
		},
	}
	svc.Spec.Topology.ResourcesPerWorker.Accelerator = &v1.AcceleratorSpec{
		ResourceName:      "nvidia.com/gpu",
		Count:             1,
		ProductLabelKey:   "nvidia.com/gpu.product",
		ProductLabelValue: "NVIDIA-H100-80GB-HBM3",
	}
	deps := RenderDeployments(svc, ModelMountSpec{}, RenderOptions{})
	if len(deps) == 0 {
		t.Fatal("no deployments rendered")
	}
	pod := deps[0].Spec.Template.Spec
	if pod.NodeSelector["pool"] != "a" ||
		pod.NodeSelector["nvidia.com/gpu.product"] != "NVIDIA-H100-80GB-HBM3" {
		t.Fatalf("nodeSelector = %v", pod.NodeSelector)
	}
	if len(pod.Tolerations) != 1 || pod.Tolerations[0].Key != "gpu" {
		t.Fatalf("tolerations = %+v", pod.Tolerations)
	}
}

// rdma-flavor workloads render their Pod networking by rdma.mode (#80): only
// HostNetwork shares the host namespace; Multus attaches a secondary CNI
// through annotations; IB only requests the extended resource.
func TestWorkerPodTemplateHonorsRDMAMode(t *testing.T) {
	const queueAnnotation = "kueue.x-k8s.io/queue-name"
	tests := []struct {
		name            string
		mode            string
		rdmaHCA         int32
		annotations     map[string]string
		wantHostNetwork bool
		wantDNSPolicy   corev1.DNSPolicy
		wantAnnotations map[string]string
		wantRDMA        bool
	}{
		{
			name:            "undeclared mode defaults securely to IB (no host networking)",
			rdmaHCA:         1,
			wantHostNetwork: false,
			wantDNSPolicy:   "",
			wantAnnotations: map[string]string{queueAnnotation: "infer-queue"},
			wantRDMA:        true,
		},
		{
			name:            "HostNetwork",
			mode:            v1.RDMAModeHostNetwork,
			rdmaHCA:         1,
			annotations:     map[string]string{"rdma.example.com/device": "mlx5_0"},
			wantHostNetwork: true,
			wantDNSPolicy:   corev1.DNSClusterFirstWithHostNet,
			// Host-network flavors do not attach a secondary CNI.
			wantAnnotations: map[string]string{queueAnnotation: "infer-queue"},
			wantRDMA:        true,
		},
		{
			name:        "Multus",
			mode:        v1.RDMAModeMultus,
			rdmaHCA:     1,
			annotations: map[string]string{"k8s.v1.cni.cncf.io/networks": "rdma-net"},
			wantAnnotations: map[string]string{
				"k8s.v1.cni.cncf.io/networks": "rdma-net",
				queueAnnotation:               "infer-queue",
			},
			wantRDMA: true,
		},
		{
			name:            "IB",
			mode:            v1.RDMAModeIB,
			rdmaHCA:         2,
			wantAnnotations: map[string]string{queueAnnotation: "infer-queue"},
			wantRDMA:        true,
		},
		{
			// Networking follows RDMA being requested at all: a mode without
			// resources leaves the Pod alone.
			name:            "mode without RDMA resources changes nothing",
			mode:            v1.RDMAModeMultus,
			annotations:     map[string]string{"k8s.v1.cni.cncf.io/networks": "rdma-net"},
			wantAnnotations: map[string]string{queueAnnotation: "infer-queue"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc := baseService()
			// A flavor annotation never beats the user's own Pod annotation.
			svc.Annotations = map[string]string{queueAnnotation: "infer-queue"}
			res := v1.WorkerResources{
				GPUs: 1, CPU: "8", Memory: "32Gi",
				NetworkDevice: &v1.NetworkDeviceSpec{
					ResourceName: "rdma/hca",
					Count:        tt.rdmaHCA,
					Mode:         tt.mode,
					Annotations:  tt.annotations,
				},
			}
			tmpl := BuildWorkerPodTemplate(svc, roleServing, 1, 1, res, ModelMountSpec{}, false, "")

			if tmpl.Spec.HostNetwork != tt.wantHostNetwork {
				t.Errorf("hostNetwork = %v, want %v", tmpl.Spec.HostNetwork, tt.wantHostNetwork)
			}
			if tmpl.Spec.DNSPolicy != tt.wantDNSPolicy {
				t.Errorf("dnsPolicy = %q, want %q", tmpl.Spec.DNSPolicy, tt.wantDNSPolicy)
			}
			if !reflect.DeepEqual(tmpl.Annotations, tt.wantAnnotations) {
				t.Errorf("annotations = %v, want %v", tmpl.Annotations, tt.wantAnnotations)
			}
			requests := tmpl.Spec.Containers[0].Resources.Requests
			_, gotRDMA := requests[corev1.ResourceName("rdma/hca")]
			if gotRDMA != tt.wantRDMA {
				t.Errorf("rdma/hca requested = %v, want %v", gotRDMA, tt.wantRDMA)
			}
		})
	}
}
