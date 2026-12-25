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
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func FuzzValidatorsNeverPanic(f *testing.F) {
	f.Add("qwen3", "serving", "vllm/vllm-openai:v0.9.2", "/models", "sub/dir", "--model=/models", int32(1), int32(8000))
	f.Add("bad", "epp", "img with space", "/etc/shadow", "../escape", "$(SECRET)", int32(4), int32(-1))

	f.Fuzz(func(_ *testing.T, name, roleName, img, mountPath, subPath, arg string, groupSize, port int32) {
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
			Spec: v1.InferenceDeploymentSpec{
				ServingPorts: []v1.PortNumber{v1.PortNumber(port)},
				Volumes: []v1.VolumeSpec{{
					Name:      "vol",
					MountPath: mountPath,
					SubPath:   subPath,
					EmptyDir:  &corev1.EmptyDirVolumeSource{},
				}},
				Roles: []v1.RoleSpec{{
					Name:      roleName,
					GroupSize: groupSize,
					Image:     img,
					Args:      []string{arg},
				}},
			},
		}
		_ = ValidateInferenceDeployment(svc)
	})
}

func FuzzSecurityValidators(f *testing.F) {
	f.Add("http://169.254.169.254/latest", "prometheus", "ghcr.io/org/img:v1", true)
	f.Add("http://prometheus.monitoring.svc:9090", "external", "ghcr.io/org-evil/img:v1", false)

	policy := SecurityPolicy{
		AllowedEngineImagePrefixes:  []string{"ghcr.io/org"},
		AllowedKEDATriggerTypes:     DefaultAllowedKEDATriggerTypes,
		DenyCustomPrometheusAddress: false,
		DenyTenantHostNetwork:       true,
		RequireNonRoot:              true,
	}

	f.Fuzz(func(_ *testing.T, urlStr, trigType, image string, hostNet bool) {
		_ = ValidateHTTPURLNoSSRF(urlStr)
		svc := &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: "fuzz", Namespace: "ns"},
			Spec: v1.InferenceDeploymentSpec{
				Roles: []v1.RoleSpec{{
					Name:        "serving",
					Image:       image,
					HostNetwork: hostNet,
					Autoscaling: &v1.AutoscalingSpec{
						MaxReplicas: 4,
						Triggers: []v1.KEDATriggerSpec{{
							Type:     trigType,
							Metadata: map[string]string{"serverAddress": urlStr, "query": "up", "threshold": "1"},
						}},
					},
				}},
			},
		}
		_ = ValidateInferenceDeploymentWithOptions(svc, policy)
	})
}
