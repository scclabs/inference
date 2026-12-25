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
	"math"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

type resolvedNetworkDevice struct {
	Enabled      bool
	ResourceName corev1.ResourceName
	Count        int32
	Mode         string
	EnvOverrides map[string]string
}

type effectivePodResources struct {
	CPUPerPod            resource.Quantity
	MemoryPerPod         resource.Quantity
	AcceleratorName      corev1.ResourceName
	AcceleratorsPerPod   int32
	NetworkDeviceName    corev1.ResourceName
	NetworkDevicesPerPod int32
}

// IsAcceleratorResourceName reports whether a Kubernetes resource name represents an AI accelerator.
func IsAcceleratorResourceName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" {
		return false
	}
	for _, prefix := range []string{
		"nvidia.com/", "amd.com/", "habana.ai/", "huawei.com/", "intel.com/gpu",
		"google.com/tpu", "aws.amazon.com/neuron", "cambricon.com/", "iluvatar.ai/", "metax-tech.com/",
	} {
		if strings.HasPrefix(lower, prefix) {
			return true
		}
	}
	return strings.HasSuffix(lower, "/gpu") || strings.HasSuffix(lower, "/npu") || strings.HasSuffix(lower, "/tpu")
}

func isFabricResourceName(name string) bool {
	lower := strings.ToLower(strings.TrimSpace(name))
	if lower == "" {
		return false
	}
	return strings.HasPrefix(lower, "rdma/") ||
		strings.HasPrefix(lower, "vpc.amazonaws.com/efa") ||
		strings.HasSuffix(lower, "/rdma") ||
		strings.HasSuffix(lower, "/hca") ||
		strings.HasSuffix(lower, "/efa") ||
		strings.HasSuffix(lower, "/roce")
}

// PrimaryAccelerator returns the deterministic primary accelerator resource name and integer count in res.
func PrimaryAccelerator(res corev1.ResourceList) (corev1.ResourceName, int32) {
	if len(res) == 0 {
		return "", 0
	}
	names := make([]string, 0, len(res))
	for k := range res {
		if IsAcceleratorResourceName(string(k)) {
			names = append(names, string(k))
		}
	}
	if len(names) == 0 {
		return "", 0
	}
	slices.Sort(names)
	var total int64
	primary := corev1.ResourceName(names[0])
	for _, n := range names {
		q := res[corev1.ResourceName(n)]
		if v := q.Value(); v > 0 {
			total += v
		}
	}
	return primary, clampInt32(total)
}

func primaryFabric(res corev1.ResourceList) (corev1.ResourceName, int32) {
	if len(res) == 0 {
		return "", 0
	}
	names := make([]string, 0, len(res))
	for k := range res {
		if isFabricResourceName(string(k)) {
			names = append(names, string(k))
		}
	}
	if len(names) == 0 {
		return "", 0
	}
	slices.Sort(names)
	primary := corev1.ResourceName(names[0])
	q := res[primary]
	return primary, clampInt32(max(q.Value(), 0))
}

func resolveRoleFabric(rp RolePlan, defaultRDMAMode string) resolvedNetworkDevice {
	resolveMode := func(raw string) string {
		m := strings.TrimSpace(raw)
		if m == "" {
			m = strings.TrimSpace(defaultRDMAMode)
		}
		if m == "" {
			m = v1.RDMAModeIB
		}
		return m
	}

	if rp.RDMAExplicit != nil && !*rp.RDMAExplicit {
		return resolvedNetworkDevice{Enabled: false, Mode: resolveMode(rp.RDMAMode)}
	}
	fabricName, fabricCount := primaryFabric(rp.Resources)
	_, accCount := PrimaryAccelerator(rp.Resources)
	explicitTrue := rp.RDMAExplicit != nil && *rp.RDMAExplicit
	enabled := fabricCount > 0 || explicitTrue || (rp.ForceRDMA && accCount >= 8)
	if !enabled {
		return resolvedNetworkDevice{Enabled: false, Mode: resolveMode(rp.RDMAMode)}
	}
	if fabricName == "" {
		fabricName = rdmaResourceKey
	}
	if fabricCount == 0 {
		fabricCount = 1
	}
	return resolvedNetworkDevice{
		Enabled:      true,
		ResourceName: fabricName,
		Count:        fabricCount,
		Mode:         resolveMode(rp.RDMAMode),
		EnvOverrides: rp.FlavorEnvOverrides,
	}
}

func buildWorkerResources(
	rp RolePlan,
	netDev resolvedNetworkDevice,
	opts RenderOptions,
) (corev1.ResourceRequirements, []corev1.PodResourceClaim, resource.Quantity, bool) {
	limits := corev1.ResourceList{}
	requests := corev1.ResourceList{}
	for k, q := range rp.Resources {
		if q.Sign() <= 0 {
			continue
		}
		if rp.ResourceClaimTemplateName != "" && IsAcceleratorResourceName(string(k)) {
			continue
		}
		limits[k] = q.DeepCopy()
		requests[k] = q.DeepCopy()
	}

	if !opts.OmitDefaultResources {
		if _, hasCPU := requests[corev1.ResourceCPU]; !hasCPU {
			q := parseQty(opts.DefaultWorkerCPU, "8")
			limits[corev1.ResourceCPU] = q.DeepCopy()
			requests[corev1.ResourceCPU] = q
		}
		if _, hasMem := requests[corev1.ResourceMemory]; !hasMem {
			q := parseQty(opts.DefaultWorkerMemory, "32Gi")
			limits[corev1.ResourceMemory] = q.DeepCopy()
			requests[corev1.ResourceMemory] = q
		}
	}

	if netDev.Enabled && netDev.ResourceName != "" && netDev.Count > 0 {
		if _, exists := requests[netDev.ResourceName]; !exists {
			netQty := *resource.NewQuantity(int64(netDev.Count), resource.DecimalSI)
			limits[netDev.ResourceName] = netQty
			requests[netDev.ResourceName] = netQty.DeepCopy()
		}
	}

	containerRes := corev1.ResourceRequirements{}
	if len(requests) > 0 {
		containerRes.Requests = requests
		containerRes.Limits = limits
	}

	var podResourceClaims []corev1.PodResourceClaim
	if rp.ResourceClaimTemplateName != "" {
		const claimName = "accelerator"
		tplName := rp.ResourceClaimTemplateName
		podResourceClaims = append(podResourceClaims, corev1.PodResourceClaim{
			Name:                      claimName,
			ResourceClaimTemplateName: &tplName,
		})
		containerRes.Claims = append(containerRes.Claims, corev1.ResourceClaim{Name: claimName})
	}

	memQty, hasMem := requests[corev1.ResourceMemory]
	return containerRes, podResourceClaims, memQty, hasMem
}

// roleEffectivePodResources calculates the effective per-Pod compute, accelerator,
// and fabric footprint of one role (accounting for Kubernetes sidecar/initContainer
// sizing rules) for PodGroup minResources reservation.
func roleEffectivePodResources(svc *v1.InferenceDeployment, rp RolePlan) effectivePodResources {
	var out effectivePodResources
	if !rp.IsEngineWorker {
		out.CPUPerPod = resource.MustParse("250m")
		out.MemoryPerPod = resource.MustParse("256Mi")
		if q, ok := rp.Resources[corev1.ResourceCPU]; ok && q.Sign() > 0 {
			out.CPUPerPod = q.DeepCopy()
		}
		if q, ok := rp.Resources[corev1.ResourceMemory]; ok && q.Sign() > 0 {
			out.MemoryPerPod = q.DeepCopy()
		}
		return out
	}

	out.CPUPerPod = defaultCPUQty.DeepCopy()
	if q, ok := rp.Resources[corev1.ResourceCPU]; ok && q.Sign() > 0 {
		out.CPUPerPod = q.DeepCopy()
	}
	out.MemoryPerPod = defaultMemQty.DeepCopy()
	if q, ok := rp.Resources[corev1.ResourceMemory]; ok && q.Sign() > 0 {
		out.MemoryPerPod = q.DeepCopy()
	}
	if rp.ResourceClaimTemplateName == "" {
		accName, accCount := PrimaryAccelerator(rp.Resources)
		if accCount > 0 && accName != "" {
			out.AcceleratorName = accName
			out.AcceleratorsPerPod = accCount
		}
	}
	netDev := resolveRoleFabric(rp, "")
	if netDev.Enabled {
		out.NetworkDeviceName = netDev.ResourceName
		out.NetworkDevicesPerPod = netDev.Count
	}

	if svc == nil {
		return out
	}
	effectiveCPU := out.CPUPerPod.MilliValue()
	effectiveMem := out.MemoryPerPod.Value()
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
	out.CPUPerPod = *resource.NewMilliQuantity(effectiveCPU, resource.DecimalSI)
	out.MemoryPerPod = *resource.NewQuantity(effectiveMem, resource.BinarySI)
	return out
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

func parseQty(raw, fallback string) resource.Quantity {
	s := strings.TrimSpace(raw)
	if s == "" {
		s = fallback
	}
	switch s {
	case "8":
		return defaultCPUQty.DeepCopy()
	case "32Gi":
		return defaultMemQty.DeepCopy()
	}
	q, err := resource.ParseQuantity(s)
	if err != nil {
		return resource.MustParse(fallback)
	}
	return q
}

func parseShmRatio(raw string) float64 {
	if strings.TrimSpace(raw) == "" {
		return 0.5
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || f <= 0 || f > 1 {
		return 0.5
	}
	return f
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
