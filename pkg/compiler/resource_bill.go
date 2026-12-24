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
	Kind                 v1.RoleKind         `json:"kind,omitempty"`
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
	effTopo := EffectiveTopologyFromPlans(dep, plans)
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
		if !auxMatchesRole(sc.Roles, sc.LeaderOnly, rp.Role, "") {
			continue
		}
		cCPU, cMem := resourceListCompute(sc.Resources)
		effectiveCPU += cCPU
		effectiveMem += cMem
	}
	for _, ic := range svc.Spec.InitContainers {
		if !auxMatchesRole(ic.Roles, ic.LeaderOnly, rp.Role, "") {
			continue
		}
		cCPU, cMem := resourceListCompute(ic.Resources)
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

func resourceListCompute(res corev1.ResourceList) (milliCPU, memBytes int64) {
	if q, ok := res[corev1.ResourceCPU]; ok && q.Sign() > 0 {
		milliCPU = q.MilliValue()
	}
	if q, ok := res[corev1.ResourceMemory]; ok && q.Sign() > 0 {
		memBytes = q.Value()
	}
	return milliCPU, memBytes
}

func buildRoleResourceBill(rp RolePlan) RoleResourceBill {
	rb := RoleResourceBill{
		Role:              rp.Role,
		Kind:              rp.Kind,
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
		if q, ok := rp.Resources[corev1.ResourceCPU]; ok && q.Sign() > 0 {
			cpuQty = q.DeepCopy()
		}
		if q, ok := rp.Resources[corev1.ResourceMemory]; ok && q.Sign() > 0 {
			memQty = q.DeepCopy()
		}
		rb.CPUPerPod = cpuQty
		rb.MemoryPerPod = memQty
		return rb
	}

	cpuQty := defaultCPUQty.DeepCopy()
	if q, ok := rp.Resources[corev1.ResourceCPU]; ok && q.Sign() > 0 {
		cpuQty = q.DeepCopy()
	}
	memQty := defaultMemQty.DeepCopy()
	if q, ok := rp.Resources[corev1.ResourceMemory]; ok && q.Sign() > 0 {
		memQty = q.DeepCopy()
	}
	rb.CPUPerPod = cpuQty
	rb.MemoryPerPod = memQty

	if rp.ResourceClaimTemplateName == "" {
		accName, accCount := PrimaryAccelerator(rp.Resources)
		if accCount > 0 && accName != "" {
			rb.AcceleratorName = accName
			rb.AcceleratorsPerPod = accCount
		}
	}
	netDev := ResolveRoleFabric(rp, "")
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
	for i, r := range dep.Spec.Roles {
		if err := check(fmt.Sprintf("spec.roles[%d].flavorRef", i), r.FlavorRef); err != nil {
			return err
		}
	}
	return nil
}
