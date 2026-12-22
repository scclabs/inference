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
	"strings"

	corev1 "k8s.io/api/core/v1"
	apiresource "k8s.io/apimachinery/pkg/api/resource"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// FlavorSpec is the pure, vendor-neutral hardware, accelerator, fabric, and placement
// template resolved from a ClusterInferenceFlavor (or an external spi.FlavorResolver).
// It is expanded strictly in memory onto RolePlans without mutating user CRD specs.
type FlavorSpec struct {
	CPU           string
	Memory        string
	ShmRatio      string
	Accelerator   *v1.AcceleratorSpec
	NetworkDevice *v1.NetworkDeviceSpec
	NodeSelector  map[string]string
	Tolerations   []corev1.Toleration
}

// FlavorFromClusterInferenceFlavor converts a built-in ClusterInferenceFlavor into
// a validated FlavorSpec for read-only in-memory expansion.
func FlavorFromClusterInferenceFlavor(f *v1.ClusterInferenceFlavor) (FlavorSpec, error) {
	if f == nil {
		return FlavorSpec{}, fmt.Errorf("ClusterInferenceFlavor is required")
	}
	spec := FlavorSpec{
		CPU:          strings.TrimSpace(f.Spec.CPU),
		Memory:       strings.TrimSpace(f.Spec.Memory),
		ShmRatio:     strings.TrimSpace(f.Spec.ShmRatio),
		NodeSelector: maps.Clone(f.Spec.NodeSelector),
		Tolerations:  dedupeTolerations(f.Spec.Tolerations),
	}
	if spec.CPU != "" {
		if q, err := apiresource.ParseQuantity(spec.CPU); err != nil || q.Sign() <= 0 {
			return FlavorSpec{}, fmt.Errorf("ClusterInferenceFlavor %s has invalid spec.cpu %q", f.Name, f.Spec.CPU)
		}
	}
	if spec.Memory != "" {
		if q, err := apiresource.ParseQuantity(spec.Memory); err != nil || q.Sign() <= 0 {
			return FlavorSpec{}, fmt.Errorf("ClusterInferenceFlavor %s has invalid spec.memory %q", f.Name, f.Spec.Memory)
		}
	}
	if spec.ShmRatio != "" {
		if err := validateShmRatio(spec.ShmRatio); err != nil {
			return FlavorSpec{}, fmt.Errorf("ClusterInferenceFlavor %s has invalid spec.shmRatio %q: %w",
				f.Name, f.Spec.ShmRatio, err)
		}
	}
	if f.Spec.Accelerator != nil {
		spec.Accelerator = f.Spec.Accelerator.DeepCopy()
	}
	if f.Spec.NetworkDevice != nil {
		spec.NetworkDevice = f.Spec.NetworkDevice.DeepCopy()
	}
	return spec, nil
}

// mergeWorkerResourcesWithFlavor combines a cluster FlavorSpec with per-role WorkerResources
// in memory without mutating either input. Flavor defines compute/accelerator/fabric baseline;
// explicit user overrides win on network annotations/envOverrides while preserving security invariants.
func mergeWorkerResourcesWithFlavor(base v1.WorkerResources, flavor *FlavorSpec) v1.WorkerResources {
	out := *base.DeepCopy()
	if flavor == nil {
		return out
	}
	if flavor.CPU != "" {
		out.CPU = flavor.CPU
	}
	if flavor.Memory != "" {
		out.Memory = flavor.Memory
	}
	if flavor.ShmRatio != "" {
		out.ShmRatio = flavor.ShmRatio
	}
	if flavor.Accelerator != nil {
		out.Accelerator = flavor.Accelerator.DeepCopy()
	}
	if flavor.NetworkDevice != nil {
		if out.NetworkDevice == nil {
			out.NetworkDevice = flavor.NetworkDevice.DeepCopy()
		} else {
			nd := out.NetworkDevice.DeepCopy()
			// Cluster flavor defines authoritative fabric resource, count, mode, and CNI annotations
			// so tenant specs cannot inflate fabric quotas or hijack flavor-curated Multus networks.
			if flavor.NetworkDevice.ResourceName != "" {
				nd.ResourceName = flavor.NetworkDevice.ResourceName
			}
			if flavor.NetworkDevice.Count > 0 {
				nd.Count = flavor.NetworkDevice.Count
			}
			if flavor.NetworkDevice.Mode != "" {
				nd.Mode = flavor.NetworkDevice.Mode
			}
			nd.Annotations = mergeStringMaps(nd.Annotations, flavor.NetworkDevice.Annotations)
			nd.EnvOverrides = mergeStringMaps(flavor.NetworkDevice.EnvOverrides, nd.EnvOverrides)
			out.NetworkDevice = nd
		}
	}
	return out
}

// mergeRoleNodeSelector applies precedence:
// user explicit spec.scheduling.nodeSelector > effective role/top flavor nodeSelector > accelerator product label.
func mergeRoleNodeSelector(
	userSelector map[string]string,
	flavor *FlavorSpec,
	res v1.WorkerResources,
) map[string]string {
	var out map[string]string
	if flavor != nil && len(flavor.NodeSelector) > 0 {
		out = maps.Clone(flavor.NodeSelector)
	}
	if len(userSelector) > 0 {
		if out == nil {
			out = make(map[string]string, len(userSelector))
		}
		maps.Copy(out, userSelector)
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

func mergeRoleTolerations(userTols []corev1.Toleration, flavor *FlavorSpec) []corev1.Toleration {
	merged := dedupeTolerations(userTols)
	if flavor != nil {
		for i := range flavor.Tolerations {
			if !containsToleration(merged, &flavor.Tolerations[i]) {
				merged = append(merged, *flavor.Tolerations[i].DeepCopy())
			}
		}
	}
	if len(merged) == 0 {
		return nil
	}
	return merged
}

func mergeStringMaps(base, override map[string]string) map[string]string {
	if len(base) == 0 {
		return maps.Clone(override)
	}
	if len(override) == 0 {
		return maps.Clone(base)
	}
	merged := make(map[string]string, len(base)+len(override))
	maps.Copy(merged, base)
	maps.Copy(merged, override)
	return merged
}

func dedupeTolerations(in []corev1.Toleration) []corev1.Toleration {
	if len(in) == 0 {
		return nil
	}
	out := make([]corev1.Toleration, 0, len(in))
	for i := range in {
		if !containsToleration(out, &in[i]) {
			out = append(out, *in[i].DeepCopy())
		}
	}
	return out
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
