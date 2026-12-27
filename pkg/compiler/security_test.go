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
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func validBaseDeployment() *v1.InferenceDeployment {
	return &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "sec-demo", Namespace: "tenant-a"},
		Spec: v1.InferenceDeploymentSpec{
			Roles: []v1.RoleSpec{{
				Name:  "serving",
				Image: "ghcr.io/trusted/vllm:v0.9.2",
			}},
		},
	}
}

func TestSecurityPolicyEnforcement(t *testing.T) {
	strictPolicy := SecurityPolicy{
		AllowedEngineImagePrefixes:  []string{"ghcr.io/trusted"},
		AllowedEPPImagePrefixes:     []string{"registry.k8s.io/gateway-api-inference-extension"},
		AllowedSidecarImagePrefixes: []string{"ghcr.io/sidecars"},
		AllowedKEDATriggerTypes:     DefaultAllowedKEDATriggerTypes,
		AllowedCSIDrivers:           []string{"juicefs.csi.io"},
		EnforceCSIDriverAllowlist:   true,
		DenyCustomPrometheusAddress: true,
		DenyTenantHostNetwork:       true,
		RequireNonRoot:              true,
	}

	if err := ValidateInferenceDeploymentWithOptions(validBaseDeployment(), strictPolicy); err != nil {
		t.Fatalf("valid deployment rejected: %v", err)
	}

	cases := []struct {
		name    string
		mutate  func(*v1.InferenceDeployment)
		wantErr string
	}{
		{
			name: "blocks prefix-boundary bypass on role image",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Image = "ghcr.io/trusted-evil/vllm:v1"
			},
			wantErr: "not in allowed engine image prefixes",
		},
		{
			name: "blocks untrusted OCI volume image",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{
					Name:      "model",
					MountPath: "/models",
					Image:     &corev1.ImageVolumeSource{Reference: "docker.io/evil/weights:v1"},
				}}
			},
			wantErr: "not in allowed engine image prefixes",
		},
		{
			name: "blocks disallowed KEDA trigger type SSRF bypass",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{
					MaxReplicas: 4,
					Triggers: []v1.KEDATriggerSpec{{
						Type:     "metrics-api",
						Metadata: map[string]string{"url": "http://169.254.169.254/latest/meta-data"},
					}},
				}
			},
			wantErr: "not in allowed KEDA trigger types",
		},
		{
			name: "blocks custom prometheus serverAddress when disabled",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{
					MaxReplicas: 4,
					Triggers: []v1.KEDATriggerSpec{{
						Type: "prometheus",
						Metadata: map[string]string{
							"serverAddress": "http://prom.other.svc:9090",
							"query":         "up",
							"threshold":     "1",
						},
					}},
				}
			},
			wantErr: "serverAddress override is disabled",
		},
		{
			name: "blocks case-variant prometheus ServerAddress bypass",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{
					MaxReplicas: 4,
					Triggers: []v1.KEDATriggerSpec{{
						Type: "prometheus",
						Metadata: map[string]string{
							"ServerAddress": "http://169.254.169.254/latest/meta-data",
							"query":         "up",
							"threshold":     "1",
						},
					}},
				}
			},
			wantErr: `canonical key name "serverAddress"`,
		},
		{
			name: "blocks uppercase Prometheus trigger type serverAddress bypass",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{
					MaxReplicas: 4,
					Triggers: []v1.KEDATriggerSpec{{
						Type: "Prometheus",
						Metadata: map[string]string{
							"serverAddress": "http://prom.other.svc:9090",
							"query":         "up",
							"threshold":     "1",
						},
					}},
				}
			},
			wantErr: "serverAddress override is disabled",
		},
		{
			name: "blocks gang PodGroup hijack via podLabels",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].PodLabels = map[string]string{
					SchedulerPluginsGroupLabel: "victim-pg",
				}
			},
			wantErr: "reserved gang scheduling label",
		},
		{
			name: "blocks gang PodGroup hijack via podAnnotations",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].PodAnnotations = map[string]string{
					VolcanoGroupAnnotation: "victim-pg",
				}
			},
			wantErr: "reserved gang scheduling annotation",
		},
		{
			name: "blocks tenant hostNetwork",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].HostNetwork = true
			},
			wantErr: "hostNetwork=true is forbidden",
		},
		{
			name: "blocks runAsUser=0 when RequireNonRoot",
			mutate: func(s *v1.InferenceDeployment) {
				zero := int64(0)
				s.Spec.SecurityContext = &v1.PodSecurityContextSpec{RunAsUser: &zero}
			},
			wantErr: "runAsUser=0 is forbidden",
		},
		{
			name: "blocks unapproved CSI driver",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{
					Name:      "data",
					MountPath: "/data",
					CSI:       &corev1.CSIVolumeSource{Driver: "evil.csi.io"},
				}}
			},
			wantErr: "not in allowed CSI drivers",
		},
		{
			name: "blocks gangScheduling with minReplicas=0",
			mutate: func(s *v1.InferenceDeployment) {
				zero := int32(0)
				s.Spec.GangScheduling = &v1.GangSchedulingSpec{Provider: "auto"}
				s.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{
					MinReplicas: &zero,
					MaxReplicas: 4,
					Triggers: []v1.KEDATriggerSpec{{
						Type:     "cpu",
						Metadata: map[string]string{"value": "80"},
					}},
				}
			},
			wantErr: "gangScheduling cannot be combined",
		},
		{
			name: "blocks volume mount traversal",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{
					Name:      "bad",
					MountPath: "/models/../etc",
					EmptyDir:  &corev1.EmptyDirVolumeSource{},
				}}
			},
			wantErr: "must not contain '.' or '..'",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := validBaseDeployment()
			tc.mutate(svc)
			err := ValidateInferenceDeploymentWithOptions(svc, strictPolicy)
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
			}
		})
	}

	t.Run("enforces AllowedCSIDrivers even when EnforceCSIDriverAllowlist is false", func(t *testing.T) {
		svc := validBaseDeployment()
		svc.Spec.Volumes = []v1.VolumeSpec{{
			Name:      "data",
			MountPath: "/data",
			CSI:       &corev1.CSIVolumeSource{Driver: "evil.csi.io"},
		}}
		err := ValidateInferenceDeploymentWithOptions(svc, SecurityPolicy{
			AllowedCSIDrivers: []string{"juicefs.csi.io"},
		})
		if err == nil || !strings.Contains(err.Error(), "not in allowed CSI drivers") {
			t.Fatalf("err = %v, want CSI driver allowlist rejection", err)
		}
	})
}

func TestValidateHTTPURLNoSSRF(t *testing.T) {
	badURLs := []string{
		"http://127.0.0.1:9090",
		"http://127.1:9090",
		"http://0x7f000001:9090",
		"http://169.254.169.254/latest/meta-data",
		"http://100.100.100.200/latest/meta-data",
		"http://[fd00:ec2::254]/latest",
		"http://metadata.google.internal",
		"http://user:pass@prom.monitoring.svc:9090",
		"file:///etc/passwd",
	}
	for _, u := range badURLs {
		if err := ValidateHTTPURLNoSSRF(u); err == nil {
			t.Errorf("expected SSRF URL %q to be rejected", u)
		}
	}
	if err := ValidateHTTPURLNoSSRF("http://prometheus-operated.monitoring.svc:9090"); err != nil {
		t.Fatalf("expected valid cluster DNS URL to pass, got: %v", err)
	}
}

func TestSecretNamesReferencedByService(t *testing.T) {
	svc := validBaseDeployment()
	svc.Spec.ImagePullSecrets = []corev1.LocalObjectReference{{Name: "pull-sec"}}
	svc.Spec.Volumes = []v1.VolumeSpec{{
		Name:      "tls",
		MountPath: "/certs",
		Secret:    &corev1.SecretVolumeSource{SecretName: "tls-sec"},
	}}
	svc.Spec.Roles[0].Env = []corev1.EnvVar{{
		Name: "API_KEY",
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: "env-sec"},
				Key:                  "k",
			},
		},
	}}
	got := SecretNamesReferencedByService(svc)
	want := []string{"pull-sec", "tls-sec", "env-sec"}
	if !slices.Equal(got, want) {
		t.Fatalf("SecretNamesReferencedByService = %v, want %v", got, want)
	}
}
