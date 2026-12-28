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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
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
	authSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gateway-auth-sec",
			Namespace: ns,
			Labels:    map[string]string{v1.LabelAuthCredentials: "true"},
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{"tokens": []byte("app1:sk-e2e-test-key\n")},
	}
	if err := sharedSuite.cl.Create(ctx, authSecret); err != nil {
		t.Fatalf("create auth secret: %v", err)
	}
	tlsAuthSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "tls-auth-sec",
			Namespace: ns,
			Labels:    map[string]string{v1.LabelAuthCredentials: "true"},
		},
		Type: corev1.SecretTypeTLS,
		Data: map[string][]byte{"tls.crt": []byte("cert"), "tls.key": []byte("key")},
	}
	if err := sharedSuite.cl.Create(ctx, tlsAuthSecret); err != nil {
		t.Fatalf("create tls auth secret: %v", err)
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
		{
			name: "CEL: expose.auth and conflicting auth.scclabs.dev/* routeAnnotations rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Expose = &v1.ExposeSpec{
					Hostnames: []string{"conflict.example.com"},
					Auth: &v1.ExposeAuthSpec{
						Mode:      v1.ExposeAuthModeBearer,
						SecretRef: corev1.LocalObjectReference{Name: authSecret.Name},
					},
					RouteAnnotations: map[string]string{
						v1.AnnotationAuthMode: "basic",
					},
				}
			},
		},
		{
			name: "SEC: expose.auth referencing unlabeled Secret rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Expose = &v1.ExposeSpec{
					Hostnames: []string{"unlabeled-auth.example.com"},
					Auth: &v1.ExposeAuthSpec{
						Mode:      v1.ExposeAuthModeBearer,
						SecretRef: corev1.LocalObjectReference{Name: unlabeledSecret.Name},
					},
				}
			},
		},
		{
			name: "SEC: expose.auth referencing non-Opaque Secret rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Expose = &v1.ExposeSpec{
					Hostnames: []string{"tls-auth.example.com"},
					Auth: &v1.ExposeAuthSpec{
						Mode:      v1.ExposeAuthModeBearer,
						SecretRef: corev1.LocalObjectReference{Name: tlsAuthSecret.Name},
					},
				}
			},
		},
		{
			name: "SEC: manual routeAnnotations auth.scclabs.dev/secret referencing unlabeled Secret rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Expose = &v1.ExposeSpec{
					Hostnames: []string{"manual-auth.example.com"},
					RouteAnnotations: map[string]string{
						v1.AnnotationAuthMode:   "bearer",
						v1.AnnotationAuthSecret: unlabeledSecret.Name,
					},
				}
			},
		},
		{
			name: "SEC: expose.auth referencing nonexistent Secret rejected under strict secret policy",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Expose = &v1.ExposeSpec{
					Hostnames: []string{"missing-auth.example.com"},
					Auth: &v1.ExposeAuthSpec{
						Mode:      v1.ExposeAuthModeBearer,
						SecretRef: corev1.LocalObjectReference{Name: "does-not-exist"},
					},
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

	// Positive verification: labeled Secret + approved CSI driver + labeled Opaque expose auth Secret succeeds!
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
	valid.Spec.Expose = &v1.ExposeSpec{
		Hostnames: []string{"valid-auth.example.com"},
		Auth: &v1.ExposeAuthSpec{
			Mode:      v1.ExposeAuthModeBearer,
			SecretRef: corev1.LocalObjectReference{Name: authSecret.Name},
		},
	}
	if err := sharedSuite.cl.Create(ctx, valid); err != nil {
		t.Fatalf("expected compliant deployment with labeled Secret, allowed CSI driver & expose.auth to pass admission, got: %v", err)
	}

	// Verify the live manager reconciles the HTTPRoute with auth.scclabs.dev/* annotations.
	eventually(t, defaultE2ETimeout, "HTTPRoute synced with auth.scclabs.dev/* annotations", func() error {
		hr := &unstructured.Unstructured{}
		hr.SetGroupVersionKind(compiler.HTTPRouteGVK)
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: "ideploy-route-valid-sec-pass"}, hr); err != nil {
			return err
		}
		ann := hr.GetAnnotations()
		if ann[v1.AnnotationAuthMode] != "bearer" ||
			ann[v1.AnnotationAuthSecret] != authSecret.Name ||
			ann[v1.AnnotationAuthStripAuthorization] != "true" {
			return fmt.Errorf("unexpected HTTPRoute auth annotations: %v", ann)
		}
		return nil
	})
}
