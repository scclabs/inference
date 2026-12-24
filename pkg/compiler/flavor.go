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

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// FlavorSpec is the pure, vendor-neutral hardware, accelerator, fabric, and placement
// template resolved from a ClusterInferenceFlavor (or an external spi.FlavorResolver).
// It is expanded strictly in memory onto RolePlans without mutating user CRD specs.
type FlavorSpec struct {
	Resources                 corev1.ResourceList
	ResourceClaimTemplateName string
	ShmRatio                  string
	RDMAMode                  string
	PodAnnotations            map[string]string
	EnvOverrides              map[string]string
	NodeSelector              map[string]string
	Tolerations               []corev1.Toleration
	RuntimeClassName          string
}

// FlavorFromClusterInferenceFlavor converts a built-in ClusterInferenceFlavor into
// a validated FlavorSpec for read-only in-memory expansion.
func FlavorFromClusterInferenceFlavor(f *v1.ClusterInferenceFlavor) (FlavorSpec, error) {
	if f == nil {
		return FlavorSpec{}, fmt.Errorf("ClusterInferenceFlavor is required")
	}
	spec := FlavorSpec{
		ResourceClaimTemplateName: strings.TrimSpace(f.Spec.ResourceClaimTemplateName),
		ShmRatio:                  strings.TrimSpace(f.Spec.ShmRatio),
		RDMAMode:                  strings.TrimSpace(f.Spec.RDMAMode),
		PodAnnotations:            maps.Clone(f.Spec.PodAnnotations),
		EnvOverrides:              maps.Clone(f.Spec.EnvOverrides),
		NodeSelector:              maps.Clone(f.Spec.NodeSelector),
		Tolerations:               dedupeTolerations(f.Spec.Tolerations),
		RuntimeClassName:          strings.TrimSpace(f.Spec.RuntimeClassName),
	}
	if len(f.Spec.Resources) > 0 {
		spec.Resources = make(corev1.ResourceList, len(f.Spec.Resources))
		for k, q := range f.Spec.Resources {
			if strings.HasPrefix(strings.ToLower(string(k)), "hugepages-") {
				return FlavorSpec{}, fmt.Errorf("ClusterInferenceFlavor %s cannot request hugepages resource %q", f.Name, k)
			}
			if q.Sign() <= 0 {
				return FlavorSpec{}, fmt.Errorf("ClusterInferenceFlavor %s resource %q must be > 0", f.Name, k)
			}
			spec.Resources[k] = q.DeepCopy()
		}
	}
	if spec.ShmRatio != "" {
		if err := validateShmRatio(spec.ShmRatio); err != nil {
			return FlavorSpec{}, fmt.Errorf("ClusterInferenceFlavor %s has invalid spec.shmRatio %q: %w",
				f.Name, f.Spec.ShmRatio, err)
		}
	}
	if spec.RDMAMode != "" {
		switch spec.RDMAMode {
		case v1.RDMAModeIB, v1.RDMAModeMultus, v1.RDMAModeHostNetwork:
		default:
			return FlavorSpec{}, fmt.Errorf("ClusterInferenceFlavor %s has invalid spec.rdmaMode %q",
				f.Name, f.Spec.RDMAMode)
		}
	}
	return spec, nil
}

func mergeRoleResourcesWithFlavor(
	specRes corev1.ResourceList,
	roleRes corev1.ResourceList,
	flavor *FlavorSpec,
) corev1.ResourceList {
	out := make(corev1.ResourceList, len(specRes)+len(roleRes)+4)
	for k, q := range specRes {
		out[k] = q.DeepCopy()
	}
	for k, q := range roleRes {
		out[k] = q.DeepCopy()
	}
	if flavor != nil {
		// Prevent cross-key accelerator or fabric smuggling when a cluster-managed flavor
		// governs the device class (e.g. flavor declares nvidia.com/gpu while tenant adds amd.com/gpu).
		flavorAccName, _ := PrimaryAccelerator(flavor.Resources)
		if flavorAccName != "" || flavor.ResourceClaimTemplateName != "" {
			for k := range out {
				if IsAcceleratorResourceName(string(k)) {
					delete(out, k)
				}
			}
		}
		if flavorFabName, _ := PrimaryFabric(flavor.Resources); flavorFabName != "" {
			for k := range out {
				if IsFabricResourceName(string(k)) {
					delete(out, k)
				}
			}
		}
		for k, q := range flavor.Resources {
			out[k] = q.DeepCopy()
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// mergeRoleNodeSelector applies precedence:
// role explicit nodeSelector > spec.scheduling.nodeSelector > effective role/top flavor nodeSelector.
func mergeRoleNodeSelector(
	specSelector map[string]string,
	roleSelector map[string]string,
	flavor *FlavorSpec,
) map[string]string {
	var out map[string]string
	apply := func(m map[string]string) {
		if len(m) == 0 {
			return
		}
		if out == nil {
			out = make(map[string]string, len(m))
		}
		maps.Copy(out, m)
	}
	if flavor != nil {
		apply(flavor.NodeSelector)
	}
	apply(specSelector)
	apply(roleSelector)
	if len(out) == 0 {
		return nil
	}
	return out
}

func mergeRoleTolerations(
	specTols []corev1.Toleration,
	roleTols []corev1.Toleration,
	flavor *FlavorSpec,
) []corev1.Toleration {
	merged := dedupeTolerations(specTols)
	appendUnique := func(src []corev1.Toleration) {
		for i := range src {
			if !containsToleration(merged, &src[i]) {
				merged = append(merged, *src[i].DeepCopy())
			}
		}
	}
	appendUnique(roleTols)
	if flavor != nil {
		appendUnique(flavor.Tolerations)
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
