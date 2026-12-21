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
	"maps"
	"math"
	"reflect"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	apiresource "k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// InstanceTypeShape is the subset of a workspace InstanceType that an
// InferenceDeployment inherits. A zero field means the flavor does not constrain
// it.
type InstanceTypeShape struct {
	CPU             string
	Memory          string
	ShmRatio        string
	GPUs            int32
	GPUModel        string
	RDMA            bool
	RDMAHCA         int32
	RDMAMode        string
	RDMAAnnotations map[string]string

	// Generic vendor-neutral accelerator & network device overrides (used by ClusterInferenceFlavor).
	Accelerator   *v1.AcceleratorSpec
	NetworkDevice *v1.NetworkDeviceSpec

	NodeSelector map[string]string
	Tolerations  []corev1.Toleration
}

// ShapeFromClusterInferenceFlavor converts a built-in ClusterInferenceFlavor into
// an InstanceTypeShape for read-only in-memory expansion.
func ShapeFromClusterInferenceFlavor(f *v1.ClusterInferenceFlavor) (InstanceTypeShape, error) {
	if f == nil {
		return InstanceTypeShape{}, fmt.Errorf("ClusterInferenceFlavor is required")
	}
	shape := InstanceTypeShape{
		CPU:          strings.TrimSpace(f.Spec.CPU),
		Memory:       strings.TrimSpace(f.Spec.Memory),
		ShmRatio:     strings.TrimSpace(f.Spec.ShmRatio),
		NodeSelector: maps.Clone(f.Spec.NodeSelector),
		Tolerations:  dedupeTolerations(f.Spec.Tolerations),
	}
	if shape.CPU != "" {
		if q, err := apiresource.ParseQuantity(shape.CPU); err != nil || q.Sign() <= 0 {
			return InstanceTypeShape{}, fmt.Errorf("ClusterInferenceFlavor %s has invalid spec.cpu %q", f.Name, f.Spec.CPU)
		}
	}
	if shape.Memory != "" {
		if q, err := apiresource.ParseQuantity(shape.Memory); err != nil || q.Sign() <= 0 {
			return InstanceTypeShape{}, fmt.Errorf("ClusterInferenceFlavor %s has invalid spec.memory %q", f.Name, f.Spec.Memory)
		}
	}
	if f.Spec.Accelerator != nil {
		shape.Accelerator = f.Spec.Accelerator.DeepCopy()
		shape.GPUs = shape.Accelerator.Count
	}
	if f.Spec.NetworkDevice != nil {
		shape.NetworkDevice = f.Spec.NetworkDevice.DeepCopy()
		shape.RDMA = shape.NetworkDevice.Count > 0 || shape.NetworkDevice.Mode != ""
		shape.RDMAHCA = shape.NetworkDevice.Count
		shape.RDMAMode = shape.NetworkDevice.Mode
		shape.RDMAAnnotations = maps.Clone(shape.NetworkDevice.Annotations)
	}
	return shape, nil
}

// ParseInstanceType maps a workspace InstanceType object onto the shape an
// InferenceDeployment can apply using the single standard workspace schema
// (int-or-string cpu, gpuModel, rdma object, tolerations list).
func ParseInstanceType(obj *unstructured.Unstructured) (InstanceTypeShape, error) {
	if obj == nil {
		return InstanceTypeShape{}, fmt.Errorf("instanceType is required")
	}
	spec, _, _ := unstructured.NestedMap(obj.Object, "spec")
	name := obj.GetName()
	shape := InstanceTypeShape{}

	cpu, err := parseFlavorCPU(name, spec)
	if err != nil {
		return InstanceTypeShape{}, err
	}
	shape.CPU = cpu
	shape.Memory, _, _ = unstructured.NestedString(spec, "memory")
	if gpus, found, _ := unstructured.NestedInt64(spec, "gpu"); found {
		shape.GPUs = int32(gpus)
	}
	shape.GPUModel, _, _ = unstructured.NestedString(spec, "gpuModel")
	rdma, err := parseFlavorRDMA(name, spec)
	if err != nil {
		return InstanceTypeShape{}, err
	}
	shape.RDMA, shape.RDMAHCA = rdma.enabled, rdma.hca
	shape.RDMAMode, shape.RDMAAnnotations = rdma.mode, rdma.annotations
	if sel, _, _ := unstructured.NestedStringMap(spec, "nodeSelector"); len(sel) > 0 {
		shape.NodeSelector = sel
	}
	shape.Tolerations = parseFlavorTolerations(spec)
	if shape.Memory != "" {
		if _, err := apiresource.ParseQuantity(shape.Memory); err != nil {
			return InstanceTypeShape{}, fmt.Errorf(
				"InstanceType %s has invalid spec.memory %q: %w", name, shape.Memory, err)
		}
	}
	return shape, nil
}

func parseFlavorCPU(name string, spec map[string]any) (string, error) {
	raw, found, err := unstructured.NestedFieldNoCopy(spec, "cpu")
	if err != nil {
		return "", fmt.Errorf("InstanceType %s has invalid spec.cpu: %w", name, err)
	}
	if !found || raw == nil {
		return "", nil
	}
	switch v := raw.(type) {
	case int64:
		if v <= 0 {
			return "", nil
		}
		return strconv.FormatInt(v, 10), nil
	case float64:
		if v <= 0 {
			return "", nil
		}
		return strconv.FormatInt(int64(v), 10), nil
	case string:
		s := strings.TrimSpace(v)
		if s == "" {
			return "", nil
		}
		q, err := apiresource.ParseQuantity(s)
		if err != nil {
			return "", fmt.Errorf("InstanceType %s has invalid spec.cpu %q: %w", name, s, err)
		}
		if q.Sign() <= 0 {
			return "", nil
		}
		return s, nil
	default:
		return "", fmt.Errorf("InstanceType %s has invalid spec.cpu %v", name, raw)
	}
}

type flavorRDMA struct {
	enabled     bool
	hca         int32
	mode        string
	annotations map[string]string
}

// parseFlavorRDMA reads the standard spec.rdma object (mode, resources, annotations).
func parseFlavorRDMA(name string, spec map[string]any) (flavorRDMA, error) {
	raw, found, err := unstructured.NestedFieldNoCopy(spec, "rdma")
	if err != nil {
		return flavorRDMA{}, fmt.Errorf("InstanceType %s has invalid spec.rdma: %w", name, err)
	}
	if !found || raw == nil {
		return flavorRDMA{}, nil
	}
	v, ok := raw.(map[string]any)
	if !ok {
		return flavorRDMA{}, fmt.Errorf("InstanceType %s has invalid spec.rdma %v: expected object", name, raw)
	}
	mode, err := parseRDMAMode(name, v)
	if err != nil {
		return flavorRDMA{}, err
	}
	hca, err := parseRDMAHCA(name, v)
	if err != nil {
		return flavorRDMA{}, err
	}
	annotations, err := parseRDMAAnnotations(name, v)
	if err != nil {
		return flavorRDMA{}, err
	}
	return flavorRDMA{enabled: true, hca: hca, mode: mode, annotations: annotations}, nil
}

func parseRDMAMode(name string, rdma map[string]any) (string, error) {
	raw, _, err := unstructured.NestedString(rdma, "mode")
	if err != nil {
		return "", fmt.Errorf("InstanceType %s has invalid spec.rdma.mode: %w", name, err)
	}
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", strings.ToLower(v1.RDMAModeHostNetwork):
		return v1.RDMAModeHostNetwork, nil
	case strings.ToLower(v1.RDMAModeMultus):
		return v1.RDMAModeMultus, nil
	case strings.ToLower(v1.RDMAModeIB):
		return v1.RDMAModeIB, nil
	default:
		return "", fmt.Errorf(
			"InstanceType %s has invalid spec.rdma.mode %q: want %s, %s, or %s",
			name, raw, v1.RDMAModeHostNetwork, v1.RDMAModeMultus, v1.RDMAModeIB)
	}
}

func parseRDMAAnnotations(name string, rdma map[string]any) (map[string]string, error) {
	if _, found, _ := unstructured.NestedFieldNoCopy(rdma, "annotations"); !found {
		return nil, nil
	}
	annotations, found, err := unstructured.NestedStringMap(rdma, "annotations")
	if err != nil {
		return nil, fmt.Errorf("InstanceType %s has invalid spec.rdma.annotations: %w", name, err)
	}
	if !found || len(annotations) == 0 {
		return nil, nil
	}
	return annotations, nil
}

func parseRDMAHCA(name string, rdma map[string]any) (int32, error) {
	resources, ok := rdma["resources"].(map[string]any)
	if !ok {
		return 0, nil
	}
	raw, ok := resources["rdma/hca"]
	if !ok || raw == nil {
		return 0, nil
	}
	q, err := apiresource.ParseQuantity(fmt.Sprint(raw))
	if err != nil {
		return 0, fmt.Errorf(
			"InstanceType %s has invalid spec.rdma.resources[rdma/hca] %v: %w", name, raw, err)
	}
	n, ok := q.AsInt64()
	if !ok || n < 0 || n > math.MaxInt32 {
		return 0, fmt.Errorf(
			"InstanceType %s has invalid spec.rdma.resources[rdma/hca] %v: want a non-negative integer",
			name, raw)
	}
	return int32(n), nil
}

func parseFlavorTolerations(spec map[string]any) []corev1.Toleration {
	var out []corev1.Toleration
	if items, found, _ := unstructured.NestedSlice(spec, "tolerations"); found {
		for _, item := range items {
			raw, ok := item.(map[string]any)
			if !ok {
				continue
			}
			if tol := parseToleration(raw); tol != nil {
				out = append(out, *tol)
			}
		}
	}
	return dedupeTolerations(out)
}

func parseToleration(raw map[string]any) *corev1.Toleration {
	key, _ := raw["key"].(string)
	if strings.TrimSpace(key) == "" {
		return nil
	}
	tol := &corev1.Toleration{Key: key}
	if op, ok := raw["operator"].(string); ok {
		tol.Operator = corev1.TolerationOperator(op)
	}
	tol.Value, _ = raw["value"].(string)
	if effect, ok := raw["effect"].(string); ok {
		tol.Effect = corev1.TaintEffect(effect)
	}
	switch seconds := raw["tolerationSeconds"].(type) {
	case int64:
		tol.TolerationSeconds = &seconds
	case float64:
		if seconds == math.Trunc(seconds) {
			n := int64(seconds)
			tol.TolerationSeconds = &n
		}
	}
	return tol
}

func dedupeTolerations(in []corev1.Toleration) []corev1.Toleration {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.Toleration, 0, len(in))
	for i := range in {
		if !containsToleration(out, &in[i]) {
			out = append(out, in[i])
		}
	}
	return out
}

var defaultWorkerResources = v1.WorkerResources{GPUs: 1, CPU: "8", Memory: "32Gi"}

func inheritsFlavor(res v1.WorkerResources) bool {
	if res.ShmRatio == "0.5" {
		res.ShmRatio = ""
	}
	return reflect.DeepEqual(res, v1.WorkerResources{}) || reflect.DeepEqual(res, defaultWorkerResources)
}

// ApplyShapeToWorkerResources expands a resolved InstanceTypeShape into a single
// WorkerResources struct in memory, keeping explicit user overrides on conflict.
func ApplyShapeToWorkerResources(res *v1.WorkerResources, shape InstanceTypeShape) bool {
	if res == nil {
		return false
	}
	changed := false
	if shape.CPU != "" && res.CPU != shape.CPU {
		res.CPU = shape.CPU
		changed = true
	}
	if shape.Memory != "" && res.Memory != shape.Memory {
		res.Memory = shape.Memory
		changed = true
	}
	if shape.ShmRatio != "" && res.ShmRatio != shape.ShmRatio {
		res.ShmRatio = shape.ShmRatio
		changed = true
	}
	if shape.Accelerator != nil {
		if !reflect.DeepEqual(res.Accelerator, shape.Accelerator) {
			res.Accelerator = shape.Accelerator.DeepCopy()
			changed = true
		}
	} else {
		if res.GPUs != shape.GPUs {
			res.GPUs = shape.GPUs
			changed = true
		}
		if looksLikeGPUProductLabel(shape.GPUModel) {
			wantAcc := &v1.AcceleratorSpec{
				ResourceName:      string(gpuResourceKey),
				Count:             res.GPUs,
				ProductLabelKey:   gpuProductLabel,
				ProductLabelValue: shape.GPUModel,
			}
			if res.Accelerator == nil || !reflect.DeepEqual(res.Accelerator, wantAcc) {
				res.Accelerator = wantAcc
				changed = true
			}
		}
	}
	if shape.NetworkDevice != nil {
		if res.NetworkDevice == nil {
			res.NetworkDevice = shape.NetworkDevice.DeepCopy()
			changed = true
		} else {
			nd := res.NetworkDevice.DeepCopy()
			if nd.ResourceName == "" && shape.NetworkDevice.ResourceName != "" {
				nd.ResourceName = shape.NetworkDevice.ResourceName
			}
			if nd.Count == 0 && shape.NetworkDevice.Count > 0 {
				nd.Count = shape.NetworkDevice.Count
			}
			if nd.Mode == "" && shape.NetworkDevice.Mode != "" {
				nd.Mode = shape.NetworkDevice.Mode
			}
			nd.Annotations = mergeRDMAAnnotations(nd.Annotations, shape.NetworkDevice.Annotations)
			nd.EnvOverrides = mergeRDMAAnnotations(nd.EnvOverrides, shape.NetworkDevice.EnvOverrides)
			if !reflect.DeepEqual(res.NetworkDevice, nd) {
				res.NetworkDevice = nd
				changed = true
			}
		}
	} else if shape.RDMA && (res.NetworkDevice == nil || res.NetworkDevice.Count == 0) {
		if res.NetworkDevice == nil {
			res.NetworkDevice = &v1.NetworkDeviceSpec{ResourceName: string(rdmaResourceKey)}
		}
		res.NetworkDevice.Count = max(shape.RDMAHCA, 1)
		changed = true
	}
	if applyShapeRDMANetworking(res, shape) {
		changed = true
	}
	return changed
}

func applyShapeRDMANetworking(res *v1.WorkerResources, shape InstanceTypeShape) bool {
	if shape.RDMAMode == "" && len(shape.RDMAAnnotations) == 0 {
		return false
	}
	var nd *v1.NetworkDeviceSpec
	if res.NetworkDevice != nil {
		nd = res.NetworkDevice.DeepCopy()
	} else {
		nd = &v1.NetworkDeviceSpec{ResourceName: string(rdmaResourceKey)}
	}
	if shape.RDMAMode != "" && nd.Mode == "" {
		nd.Mode = shape.RDMAMode
	}
	nd.Annotations = mergeRDMAAnnotations(nd.Annotations, shape.RDMAAnnotations)
	if !reflect.DeepEqual(res.NetworkDevice, nd) {
		res.NetworkDevice = nd
		return true
	}
	return false
}

func hasExplicitRoleFlavor(pool *v1.InferDisaggRoleSpec) bool {
	return pool != nil && pool.FlavorRef != nil && strings.TrimSpace(pool.FlavorRef.Name) != ""
}

// ApplyInstanceTypeShape writes the flavor into svc's worker shape and
// scheduling in memory. The flavor wins for worker resources, explicit
// scheduling entries win over the flavor's, and extra entries from both are
// kept. Pools with their own role-level flavorRef are left untouched.
func ApplyInstanceTypeShape(svc *v1.InferenceDeployment, shape InstanceTypeShape) bool {
	changed := ApplyShapeToWorkerResources(&svc.Spec.Topology.ResourcesPerWorker, shape)
	if prefill := svc.Spec.Topology.PrefillPool; prefill != nil && !hasExplicitRoleFlavor(prefill) {
		if inheritsFlavor(prefill.ResourcesPerWorker) {
			if ApplyShapeToWorkerResources(&prefill.ResourcesPerWorker, shape) {
				changed = true
			}
		} else if applyShapeRDMANetworking(&prefill.ResourcesPerWorker, shape) {
			changed = true
		}
	}
	if decode := svc.Spec.Topology.DecodePool; decode != nil && !hasExplicitRoleFlavor(decode) {
		if inheritsFlavor(decode.ResourcesPerWorker) {
			if ApplyShapeToWorkerResources(&decode.ResourcesPerWorker, shape) {
				changed = true
			}
		} else if applyShapeRDMANetworking(&decode.ResourcesPerWorker, shape) {
			changed = true
		}
	}

	if len(shape.NodeSelector) > 0 {
		merged := make(map[string]string, len(shape.NodeSelector)+len(svc.Spec.Scheduling.NodeSelector))
		maps.Copy(merged, shape.NodeSelector)
		maps.Copy(merged, svc.Spec.Scheduling.NodeSelector)
		if !maps.Equal(merged, svc.Spec.Scheduling.NodeSelector) {
			svc.Spec.Scheduling.NodeSelector = merged
			changed = true
		}
	}
	merged := dedupeTolerations(svc.Spec.Scheduling.Tolerations)
	for i := range shape.Tolerations {
		if !containsToleration(merged, &shape.Tolerations[i]) {
			merged = append(merged, *shape.Tolerations[i].DeepCopy())
		}
	}
	if !tolerationsEqual(merged, svc.Spec.Scheduling.Tolerations) {
		svc.Spec.Scheduling.Tolerations = merged
		changed = true
	}
	return changed
}

func mergeRDMAAnnotations(existing, flavor map[string]string) map[string]string {
	if len(flavor) == 0 {
		return existing
	}
	merged := make(map[string]string, len(flavor)+len(existing))
	maps.Copy(merged, flavor)
	maps.Copy(merged, existing)
	return merged
}

func containsToleration(existing []corev1.Toleration, want *corev1.Toleration) bool {
	for i := range existing {
		got := &existing[i]
		gotOp, wantOp := got.Operator, want.Operator
		if gotOp == "" {
			gotOp = corev1.TolerationOpEqual
		}
		if wantOp == "" {
			wantOp = corev1.TolerationOpEqual
		}
		if got.Key == want.Key && gotOp == wantOp && got.Value == want.Value && got.Effect == want.Effect {
			return true
		}
	}
	return false
}

func tolerationsEqual(a, b []corev1.Toleration) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !reflect.DeepEqual(a[i], b[i]) {
			return false
		}
	}
	return true
}

// SchedulingSelector merges the explicit scheduling selector with the accelerator
// product label implied by the worker resources. Explicit entries win on conflict.
func SchedulingSelector(svc *v1.InferenceDeployment, res v1.WorkerResources) map[string]string {
	var out map[string]string
	if len(svc.Spec.Scheduling.NodeSelector) > 0 {
		out = maps.Clone(svc.Spec.Scheduling.NodeSelector)
	}
	if res.Accelerator != nil {
		key := strings.TrimSpace(res.Accelerator.ProductLabelKey)
		val := strings.TrimSpace(res.Accelerator.ProductLabelValue)
		if key != "" && val != "" {
			if out == nil {
				out = map[string]string{}
			}
			if _, explicit := out[key]; !explicit {
				out[key] = val
			}
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

const gpuProductLabel = "nvidia.com/gpu.product"

func looksLikeGPUProductLabel(model string) bool {
	if model == "" || strings.ContainsAny(model, " \t") {
		return false
	}
	return model != strings.ToLower(model)
}
