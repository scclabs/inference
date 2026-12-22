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
	"strconv"
	"strings"

	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// PDBName returns the deterministic PodDisruptionBudget name for a workload role.
func PDBName(svcName, role string) string {
	if role == "" || role == roleServing {
		return svcName + "-pdb"
	}
	return svcName + "-" + role + "-pdb"
}

// ValidatePDBSpec validates spec.availability.pdb bounds.
func ValidatePDBSpec(pdb *v1.InferPDBSpec) error {
	if pdb == nil || !pdb.Enabled {
		return nil
	}
	if pdb.MinAvailable != "" && pdb.MaxUnavailable != "" {
		return fmt.Errorf("spec.availability.pdb cannot set both minAvailable and maxUnavailable")
	}
	if pdb.MinAvailable != "" {
		if _, err := parseIntOrPercent(pdb.MinAvailable); err != nil {
			return fmt.Errorf("spec.availability.pdb.minAvailable: %w", err)
		}
	}
	if pdb.MaxUnavailable != "" {
		if _, err := parseIntOrPercent(pdb.MaxUnavailable); err != nil {
			return fmt.Errorf("spec.availability.pdb.maxUnavailable: %w", err)
		}
	}
	return nil
}

// RenderPodDisruptionBudgets compiles PodDisruptionBudgets for serving workloads when
// spec.availability.pdb.enabled is true and the service is not Stopped.
func RenderPodDisruptionBudgets(svc *v1.InferenceDeployment) []*policyv1.PodDisruptionBudget {
	if svc == nil || svc.Spec.DesiredState == v1.DesiredStateStopped {
		return nil
	}
	if svc.Spec.Availability == nil || svc.Spec.Availability.PDB == nil || !svc.Spec.Availability.PDB.Enabled {
		return nil
	}
	pdbCfg := svc.Spec.Availability.PDB
	minAvail, maxUnavail := resolvePDBBounds(pdbCfg)

	topo := EffectiveTopology(svc.Spec.Topology)
	if topo == v1.TopologyDisaggregated {
		var out []*policyv1.PodDisruptionBudget
		if svc.Spec.Topology.PrefillPool != nil {
			out = append(out, buildPDB(svc, rolePrefill, minAvail, maxUnavail))
		}
		if svc.Spec.Topology.DecodePool != nil {
			out = append(out, buildPDB(svc, roleDecode, minAvail, maxUnavail))
		}
		if IsDisaggregatedRouterEnabled(svc) {
			out = append(out, buildPDB(svc, rolePDRouter, minAvail, maxUnavail))
		}
		return out
	}

	return []*policyv1.PodDisruptionBudget{
		buildPDB(svc, roleServing, minAvail, maxUnavail),
	}
}

func buildPDB(
	svc *v1.InferenceDeployment,
	role string,
	minAvail, maxUnavail *intstr.IntOrString,
) *policyv1.PodDisruptionBudget {
	return &policyv1.PodDisruptionBudget{
		ObjectMeta: metav1.ObjectMeta{
			Name:      PDBName(svc.Name, role),
			Namespace: svc.Namespace,
			Labels:    WorkloadLabels(svc, role),
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable:   minAvail,
			MaxUnavailable: maxUnavail,
			Selector: &metav1.LabelSelector{
				MatchLabels: map[string]string{
					v1.LabelDeployment: svc.Name,
					v1.LabelRole:       role,
				},
			},
		},
	}
}

func resolvePDBBounds(pdb *v1.InferPDBSpec) (minAvail, maxUnavail *intstr.IntOrString) {
	if pdb.MinAvailable != "" {
		if v, err := parseIntOrPercent(pdb.MinAvailable); err == nil {
			return &v, nil
		}
	}
	if pdb.MaxUnavailable != "" {
		if v, err := parseIntOrPercent(pdb.MaxUnavailable); err == nil {
			return nil, &v
		}
	}
	def := intstr.FromInt32(1)
	return &def, nil
}

func parseIntOrPercent(raw string) (intstr.IntOrString, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return intstr.IntOrString{}, fmt.Errorf("value must not be empty")
	}
	if numStr, ok := strings.CutSuffix(s, "%"); ok {
		n, err := strconv.Atoi(numStr)
		if err != nil || n < 0 || n > 100 {
			return intstr.IntOrString{}, fmt.Errorf("invalid percentage %q (expected 0%%..100%%)", raw)
		}
		return intstr.FromString(s), nil
	}
	n, err := strconv.ParseInt(s, 10, 32)
	if err != nil || n < 0 {
		return intstr.IntOrString{}, fmt.Errorf("invalid non-negative 32-bit integer %q", raw)
	}
	return intstr.FromInt32(int32(n)), nil
}
