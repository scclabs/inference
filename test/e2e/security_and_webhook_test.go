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

package e2e

import (
	"context"
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// TestE2E_AdmissionCELAndWebhookRejections exercises every CEL XValidation rule and
// every live TLS ValidatingWebhook SecurityPolicy guardrail against the real
// kube-apiserver and external manager OS process.
func TestE2E_AdmissionCELAndWebhookRejections(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "sec-neg")

	unlabeledSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "unlabeled-sec", Namespace: ns}}
	if err := sharedSuite.cl.Create(ctx, unlabeledSecret); err != nil {
		t.Fatalf("create unlabeled secret: %v", err)
	}
	labeledSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "labeled-sec",
			Namespace: ns,
			Labels:    map[string]string{v1.LabelAllowSecretMount: "true"},
		},
	}
	if err := sharedSuite.cl.Create(ctx, labeledSecret); err != nil {
		t.Fatalf("create labeled secret: %v", err)
	}

	fa := false
	tr := true
	minZero := int32(0)

	base := func(name string) *v1.InferenceDeployment {
		return &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1.InferenceDeploymentSpec{
				Roles: []v1.RoleSpec{{
					Name:  "serving",
					Image: e2eEngineImage,
				}},
				EPP: &v1.EPPSpec{Enabled: &fa},
			},
		}
	}

	rejectCases := []struct {
		name   string
		mutate func(*v1.InferenceDeployment)
	}{
		{
			name: "CEL: PDB minAvailable and maxUnavailable mutually exclusive",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Availability = &v1.AvailabilitySpec{
					PDB: &v1.PDBSpec{
						MinAvailable:   "1",
						MaxUnavailable: "1",
					},
				}
			},
		},
		{
			name: "CEL: Volume with two sources rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{
					Name:                  "bad-vol",
					MountPath:             "/data",
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-1"},
					EmptyDir:              &corev1.EmptyDirVolumeSource{},
				}}
			},
		},
		{
			name: "CEL: Volume with zero sources rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{Name: "empty-vol", MountPath: "/data"}}
			},
		},
		{
			name: "CEL: Reserved volume name dshm rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{
					Name:      "dshm",
					MountPath: "/data",
					EmptyDir:  &corev1.EmptyDirVolumeSource{},
				}}
			},
		},
		{
			name: "CEL: Reserved volume name epp-config rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{
					Name:      "epp-config",
					MountPath: "/data",
					EmptyDir:  &corev1.EmptyDirVolumeSource{},
				}}
			},
		},
		{
			name: "CEL: Empty spec.roles rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles = nil
			},
		},
		{
			name: "CEL: Reserved role name epp rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles = []v1.RoleSpec{{Name: "epp", Image: e2eEngineImage}}
			},
		},
		{
			name: "CEL: Single-role ingress=false rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Ingress = &fa
			},
		},
		{
			name: "CEL: Multi-role without any ingress=true rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles = []v1.RoleSpec{
					{Name: "prefill", Image: e2eEngineImage, Ingress: &fa},
					{Name: "decode", Image: e2eEngineImage},
				}
			},
		},
		{
			name: "CEL: role.worker with groupSize=1 rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].GroupSize = 1
				s.Spec.Roles[0].Worker = &v1.WorkerExecSpec{Command: []string{"ray", "start"}}
			},
		},
		{
			name: "CEL: role.command and role.script mutually exclusive",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Command = []string{"/bin/sh"}
				s.Spec.Roles[0].Script = "echo conflict"
			},
		},
		{
			name: "CEL: gangScheduling combined with minReplicas=0 rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.GangScheduling = &v1.GangSchedulingSpec{Provider: "volcano"}
				s.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{
					MinReplicas: &minZero,
					MaxReplicas: 4,
					Triggers: []v1.KEDATriggerSpec{{
						Type:     "cpu",
						Metadata: map[string]string{"value": "80"},
					}},
				}
			},
		},
		{
			name: "CEL: Reserved role.podLabels inference prefix rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].PodLabels = map[string]string{v1.LabelServing: v1.LabelServingValue}
			},
		},
		{
			name: "CEL: Reserved role.podLabels kueue prefix rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].PodLabels = map[string]string{v1.LabelQueueName: "hijack"}
			},
		},
		{
			name: "CEL: volumes[].roles referencing undefined role rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{
					Name:      "scoped-vol",
					MountPath: "/data",
					Roles:     []string{"nonexistent-role"},
					EmptyDir:  &corev1.EmptyDirVolumeSource{},
				}}
			},
		},
		{
			name: "CEL: servingPorts exceeding 8 items rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ServingPorts = []v1.PortNumber{8000, 8001, 8002, 8003, 8004, 8005, 8006, 8007, 8008}
			},
		},
		{
			name: "SEC: tenant hostNetwork=true blocked",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].HostNetwork = true
			},
		},
		{
			name: "SEC: runAsUser=0 securityContext rejected by RequireNonRoot",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.SecurityContext = &v1.PodSecurityContextSpec{RunAsUser: new(int64(0))}
			},
		},
		{
			name: "SEC: runAsNonRoot=false securityContext rejected by RequireNonRoot",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.SecurityContext = &v1.PodSecurityContextSpec{RunAsNonRoot: new(false)}
			},
		},
		{
			name: "SEC: sidecar requesting GPU accelerator rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.SidecarSpec{{
					AuxContainerSpec: v1.AuxContainerSpec{
						Name:  "gpu-sidecar",
						Image: "ghcr.io/trusted/sidecar:v1",
						Resources: corev1.ResourceList{
							"nvidia.com/gpu": resource.MustParse("1"),
						},
					},
				}}
			},
		},
		{
			name: "SEC: initContainer requesting RDMA fabric device rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.InitContainers = []v1.AuxContainerSpec{{
					Name:  "rdma-init",
					Image: "ghcr.io/trusted/init:v1",
					Resources: corev1.ResourceList{
						"rdma/hca": resource.MustParse("1"),
					},
				}}
			},
		},
		{
			name: "SEC: untrusted engine image prefix boundary bypass (vllm-evil/) rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Image = "vllm-evil/malicious:v1"
			},
		},
		{
			name: "SEC: untrusted OCI ImageVolume reference rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{
					Name:      "evil-model",
					MountPath: "/models",
					Image:     &corev1.ImageVolumeSource{Reference: "docker.io/evil/weights:v1"},
				}}
			},
		},
		{
			name: "SEC: untrusted sidecar image rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.SidecarSpec{{
					AuxContainerSpec: v1.AuxContainerSpec{
						Name:  "evil-sidecar",
						Image: "docker.io/evil/sidecar:v1",
					},
				}}
			},
		},
		{
			name: "SEC: untrusted EPP image rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.EPP = &v1.EPPSpec{
					Enabled: &tr,
					Image:   "docker.io/evil/epp:v1",
				}
			},
		},
		{
			name: "SEC: unlabeled Secret mount rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{
					Name:      "sec-vol",
					MountPath: "/creds",
					Secret:    &corev1.SecretVolumeSource{SecretName: unlabeledSecret.Name},
				}}
			},
		},
		{
			name: "SEC: unapproved inline CSI driver rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{
					Name:      "csi-vol",
					MountPath: "/mnt/data",
					CSI:       &corev1.CSIVolumeSource{Driver: "evil.csi.example.com"},
				}}
			},
		},
		{
			name: "SEC: restricted system mountPath (/etc) rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.VolumeSpec{{
					Name:      "sys-vol",
					MountPath: "/etc/shadow-dir",
					EmptyDir:  &corev1.EmptyDirVolumeSource{},
				}}
			},
		},
		{
			name: "SEC: disallowed KEDA trigger type (SSRF protection) rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{
					MaxReplicas: 4,
					Triggers: []v1.KEDATriggerSpec{{
						Type:     "metrics-api",
						Metadata: map[string]string{"url": "http://169.254.169.254/latest/meta-data", "targetValue": "1"},
					}},
				}
			},
		},
		{
			name: "SEC: tenant custom Prometheus serverAddress rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{
					MaxReplicas: 4,
					Triggers: []v1.KEDATriggerSpec{{
						Type: "prometheus",
						Metadata: map[string]string{
							"serverAddress": "http://internal-admin.kube-system.svc:9090",
							"query":         "up",
							"threshold":     "1",
						},
					}},
				}
			},
		},
	}

	for idx, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			candidate := base(fmt.Sprintf("neg-%d", idx))
			tc.mutate(candidate)
			if err := sharedSuite.cl.Create(ctx, candidate); err == nil {
				_ = sharedSuite.cl.Delete(ctx, candidate)
				t.Fatalf("expected admission rejection for %q, but Create succeeded", tc.name)
			}
		})
	}

	// Positive verification: labeled Secret + approved CSI driver + allowed KEDA trigger succeeds!
	valid := base("valid-sec-pass")
	valid.Spec.Volumes = []v1.VolumeSpec{
		{
			Name:      "ok-secret",
			MountPath: "/creds",
			ReadOnly:  true,
			Secret:    &corev1.SecretVolumeSource{SecretName: labeledSecret.Name},
		},
		{
			Name:      "ok-csi",
			MountPath: "/cache",
			CSI:       &corev1.CSIVolumeSource{Driver: "juicefs.csi.io"},
		},
	}
	if err := sharedSuite.cl.Create(ctx, valid); err != nil {
		t.Fatalf("expected compliant deployment with labeled Secret & allowed CSI driver to pass admission, got: %v", err)
	}
}
