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
	"math"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// RoleResourceBill summarizes the resolved workload topology and per-role compute
// footprint of one RolePlan.
type RoleResourceBill struct {
	Role                 string              `json:"role"`
	EffectiveTopology    v1.TopologyMode     `json:"effectiveTopology"`
	WorkloadKind         string              `json:"workloadKind"`
	WorkloadName         string              `json:"workloadName"`
	FlavorName           string              `json:"flavorName,omitempty"`
	MinReplicas          int32               `json:"minReplicas"`
	DesiredReplicas      int32               `json:"desiredReplicas"`
	MaxReplicas          int32               `json:"maxReplicas"`
	PodsPerReplica       int32               `json:"podsPerReplica"`
	AcceleratorName      corev1.ResourceName `json:"acceleratorName,omitempty"`
	AcceleratorsPerPod   int32               `json:"acceleratorsPerPod"`
	NetworkDeviceName    corev1.ResourceName `json:"networkDeviceName,omitempty"`
	NetworkDevicesPerPod int32               `json:"networkDevicesPerPod"`
	CPUPerPod            resource.Quantity   `json:"cpuPerPod"`
	MemoryPerPod         resource.Quantity   `json:"memoryPerPod"`
}

// ServiceResourceBill summarizes the aggregate deterministic compute footprint of an
// InferenceDeployment across all roles without performing any Kubernetes I/O.
type ServiceResourceBill struct {
	EffectiveTopology     v1.TopologyMode               `json:"effectiveTopology"`
	Roles                 []RoleResourceBill            `json:"roles"`
	DesiredPods           int32                         `json:"desiredPods"`
	DesiredTotalPods      int32                         `json:"desiredTotalPods"`
	DesiredAccelerators   map[corev1.ResourceName]int64 `json:"desiredAccelerators,omitempty"`
	MaxAccelerators       map[corev1.ResourceName]int64 `json:"maxAccelerators,omitempty"`
	DesiredNetworkDevices map[corev1.ResourceName]int64 `json:"desiredNetworkDevices,omitempty"`
	DesiredCPU            resource.Quantity             `json:"desiredCpu"`
	DesiredMemory         resource.Quantity             `json:"desiredMemory"`
}

// CalculateResourceBill computes the deterministic Pod, accelerator, high-speed fabric,
// CPU, and memory footprint of dep (expanding any referenced flavors purely in memory
// without mutating dep). Upper-layer platforms call this pure function for quota preflight.
func CalculateResourceBill(
	dep *v1.InferenceDeployment,
	resolvedFlavors map[string]FlavorSpec,
) (ServiceResourceBill, error) {
	if dep == nil {
		return ServiceResourceBill{}, fmt.Errorf("InferenceDeployment is required")
	}
	if err := validateFlavorMapCoverage(dep, resolvedFlavors); err != nil {
		return ServiceResourceBill{}, err
	}
	plans := BuildRolePlansWithFlavors(dep, resolvedFlavors, false)
	effTopo := EffectiveTopology(dep.Spec.Topology)
	if len(plans) == 1 && plans[0].Role == roleServing {
		effTopo = plans[0].EffectiveTopology
	}
	out := ServiceResourceBill{
		EffectiveTopology:     effTopo,
		Roles:                 make([]RoleResourceBill, 0, len(plans)),
		DesiredAccelerators:   map[corev1.ResourceName]int64{},
		MaxAccelerators:       map[corev1.ResourceName]int64{},
		DesiredNetworkDevices: map[corev1.ResourceName]int64{},
	}
	var totalMilliCPU int64
	var totalMemBytes int64

	var desiredTotalPods64 int64
	var desiredEnginePods64 int64
	for _, rp := range plans {
		rb := buildRoleResourceBillForService(dep, rp)
		out.Roles = append(out.Roles, rb)

		desiredPods := int64(rp.DesiredReplicas) * int64(rp.PodsPerReplica)
		maxPods := int64(rp.MaxReplicas) * int64(rp.PodsPerReplica)
		desiredTotalPods64 += desiredPods
		if rp.IsEngineWorker {
			desiredEnginePods64 += desiredPods
		}
		totalMilliCPU += rb.CPUPerPod.MilliValue() * desiredPods
		totalMemBytes += rb.MemoryPerPod.Value() * desiredPods

		if rb.AcceleratorsPerPod > 0 && rb.AcceleratorName != "" {
			if desiredPods > 0 {
				out.DesiredAccelerators[rb.AcceleratorName] += int64(rb.AcceleratorsPerPod) * desiredPods
			}
			if maxPods > 0 {
				out.MaxAccelerators[rb.AcceleratorName] += int64(rb.AcceleratorsPerPod) * maxPods
			}
		}
		if rb.NetworkDevicesPerPod > 0 && rb.NetworkDeviceName != "" && desiredPods > 0 {
			out.DesiredNetworkDevices[rb.NetworkDeviceName] += int64(rb.NetworkDevicesPerPod) * desiredPods
		}
	}
	out.DesiredTotalPods = clampInt32(desiredTotalPods64)
	out.DesiredPods = clampInt32(desiredEnginePods64)

	out.DesiredCPU = *resource.NewMilliQuantity(totalMilliCPU, resource.DecimalSI)
	out.DesiredMemory = *resource.NewQuantity(totalMemBytes, resource.BinarySI)
	return out, nil
}

func clampInt32(v int64) int32 {
	if v > math.MaxInt32 {
		return math.MaxInt32
	}
	if v < 0 {
		return 0
	}
	return int32(v)
}

func buildRoleResourceBillForService(svc *v1.InferenceDeployment, rp RolePlan) RoleResourceBill {
	rb := buildRoleResourceBill(rp)
	if svc == nil || !rp.IsEngineWorker {
		return rb
	}
	// Account for auxiliary sidecar/initContainer CPU and Memory requests using
	// Kubernetes effective Pod sizing: max(engine + sum(sidecars), max(initContainers)).
	effectiveCPU := rb.CPUPerPod.MilliValue()
	effectiveMem := rb.MemoryPerPod.Value()
	for _, sc := range svc.Spec.Sidecars {
		if !sidecarMatchesRole(sc.TargetRoles, rp.Role, "") {
			continue
		}
		cCPU, cMem := containerComputeRequest(sc.Container.Resources)
		effectiveCPU += cCPU
		effectiveMem += cMem
	}
	for _, ic := range svc.Spec.InitContainers {
		cCPU, cMem := containerComputeRequest(ic.Resources)
		if cCPU > effectiveCPU {
			effectiveCPU = cCPU
		}
		if cMem > effectiveMem {
			effectiveMem = cMem
		}
	}
	rb.CPUPerPod = *resource.NewMilliQuantity(effectiveCPU, resource.DecimalSI)
	rb.MemoryPerPod = *resource.NewQuantity(effectiveMem, resource.BinarySI)
	return rb
}

func containerComputeRequest(res corev1.ResourceRequirements) (milliCPU, memBytes int64) {
	if q, ok := res.Requests[corev1.ResourceCPU]; ok && q.Sign() > 0 {
		milliCPU = q.MilliValue()
	} else if q, ok := res.Limits[corev1.ResourceCPU]; ok && q.Sign() > 0 {
		milliCPU = q.MilliValue()
	}
	if q, ok := res.Requests[corev1.ResourceMemory]; ok && q.Sign() > 0 {
		memBytes = q.Value()
	} else if q, ok := res.Limits[corev1.ResourceMemory]; ok && q.Sign() > 0 {
		memBytes = q.Value()
	}
	return milliCPU, memBytes
}

func buildRoleResourceBill(rp RolePlan) RoleResourceBill {
	rb := RoleResourceBill{
		Role:              rp.Role,
		EffectiveTopology: rp.EffectiveTopology,
		WorkloadKind:      rp.WorkloadKind,
		WorkloadName:      rp.WorkloadName,
		FlavorName:        rp.FlavorName,
		MinReplicas:       rp.MinReplicas,
		DesiredReplicas:   rp.DesiredReplicas,
		MaxReplicas:       rp.MaxReplicas,
		PodsPerReplica:    rp.PodsPerReplica,
	}
	if !rp.IsEngineWorker {
		cpuQty := resource.MustParse("250m")
		memQty := resource.MustParse("256Mi")
		if rp.RouterResources != nil {
			if c, ok := rp.RouterResources.Requests[corev1.ResourceCPU]; ok {
				cpuQty = c.DeepCopy()
			} else if c, ok := rp.RouterResources.Limits[corev1.ResourceCPU]; ok {
				cpuQty = c.DeepCopy()
			}
			if m, ok := rp.RouterResources.Requests[corev1.ResourceMemory]; ok {
				memQty = m.DeepCopy()
			} else if m, ok := rp.RouterResources.Limits[corev1.ResourceMemory]; ok {
				memQty = m.DeepCopy()
			}
		}
		rb.CPUPerPod = cpuQty
		rb.MemoryPerPod = memQty
		return rb
	}

	rb.CPUPerPod = parseQty(rp.Resources.CPU, "8")
	rb.MemoryPerPod = parseQty(rp.Resources.Memory, "32Gi")
	acc := ResolveAccelerator(rp.Resources)
	if acc.Count > 0 && acc.ResourceClaimTemplateName == "" {
		rb.AcceleratorName = acc.ResourceName
		rb.AcceleratorsPerPod = acc.Count
	}
	netDev := ResolveNetworkDevice(rp.Resources, rp.ForceRDMA, "")
	if netDev.Enabled {
		rb.NetworkDeviceName = netDev.ResourceName
		rb.NetworkDevicesPerPod = netDev.Count
	}
	return rb
}

func validateFlavorMapCoverage(dep *v1.InferenceDeployment, flavors map[string]FlavorSpec) error {
	check := func(fieldPath string, ref *v1.TypedObjectRef) error {
		if ref == nil || strings.TrimSpace(ref.Name) == "" {
			return nil
		}
		name := strings.TrimSpace(ref.Name)
		if _, ok := flavors[name]; !ok {
			return fmt.Errorf("%s references unknown flavor %q", fieldPath, name)
		}
		return nil
	}
	if err := check("spec.flavorRef", dep.Spec.FlavorRef); err != nil {
		return err
	}
	if p := dep.Spec.Topology.PrefillPool; p != nil {
		if err := check("spec.topology.prefillPool.flavorRef", p.FlavorRef); err != nil {
			return err
		}
	}
	if d := dep.Spec.Topology.DecodePool; d != nil {
		if err := check("spec.topology.decodePool.flavorRef", d.FlavorRef); err != nil {
			return err
		}
	}
	return nil
}
