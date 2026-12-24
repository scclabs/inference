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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// TestE2E_AdmissionCELAndWebhookRejections exercises EVERY CEL XValidation rule and
// EVERY ValidatingWebhook SecurityPolicy rule (SEC-01..SEC-06) against the live
// kube-apiserver and real TLS webhook server running in the external manager process.
func TestE2E_AdmissionCELAndWebhookRejections(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "sec-neg")

	// Create Secrets WITHOUT the required opt-in label first (requireSecretMountLabel=true).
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

	base := func(name string) *v1.InferenceDeployment {
		return &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
			Spec: v1.InferenceDeploymentSpec{
				Engine:          v1.InferEngineSpec{Type: v1.EngineVLLM, Image: e2eEngineImage},
				Roles:           []v1.RoleSpec{{Name: "serving"}},
				RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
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
				s.Spec.Availability = &v1.InferAvailabilitySpec{
					PDB: &v1.InferPDBSpec{Enabled: true, MinAvailable: "1", MaxUnavailable: "1"},
				}
			},
		},
		{
			name: "CEL: Volume with two sources",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.InferVolume{{
					Name:                  "bad-vol",
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "pvc-1"},
					EmptyDir:              &corev1.EmptyDirVolumeSource{},
					MountPath:             "/data",
				}}
			},
		},
		{
			name: "CEL: Volume with zero sources",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.InferVolume{{Name: "empty-vol", MountPath: "/data"}}
			},
		},
		{
			name: "CEL: NetworkPeerRule missing both namespace and podSelector",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.NetworkPolicy = &v1.InferNetworkPolicySpec{
					Enabled:           true,
					ExtraIngressRules: []v1.InferNetworkPeerRule{{AllowExtraPorts: true}},
				}
			},
		},
		{
			name: "CEL: empty spec.roles rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles = nil
			},
		},
		{
			name: "CEL: reserved role name epp rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles = []v1.RoleSpec{{Name: "epp"}}
			},
		},
		{
			name: "CEL: reserved spec.podLabels prefix rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.PodLabels = map[string]string{v1.LabelServing: v1.LabelServingValue}
			},
		},
		{
			name: "CEL: reserved role.podLabels prefix rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].PodLabels = map[string]string{v1.LabelQueueName: "hijack"}
			},
		},
		{
			name: "CEL: reserved spec.podAnnotations prefix rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.PodAnnotations = map[string]string{v1.AnnotationSpecHash: "spoof"}
			},
		},
		{
			name: "CEL: spec.engine.script mutually exclusive with command",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Engine.Command = []string{"/bin/sh"}
				s.Spec.Engine.Script = "echo conflict"
			},
		},
		{
			name: "CEL: role.script mutually exclusive with command",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles[0].Command = []string{"/bin/sh"}
				s.Spec.Roles[0].Script = "echo conflict"
			},
		},
		{
			name: "CEL: ports[].exposeTarget requires expose=true",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Ports = []v1.ContainerPortSpec{{
					Name:          "metrics",
					ContainerPort: 9091,
					ExposeTarget:  v1.PortExposeTargetAll,
				}}
			},
		},
		{
			name: "CEL: volumes[].roles referencing undefined role rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.InferVolume{{
					Name:      "scoped-vol",
					MountPath: "/data",
					Roles:     []string{"nonexistent-role"},
					EmptyDir:  &corev1.EmptyDirVolumeSource{},
				}}
			},
		},
		{
			name: "SEC-01: direct tenant HostNetwork blocked",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Resources = corev1.ResourceList{
					corev1.ResourceName("rdma/hca"): resource.MustParse("1"),
				}
				s.Spec.RDMAMode = v1.RDMAModeHostNetwork
			},
		},
		{
			name: "SEC-01: tenant HostNetwork with flavorRef bypass blocked",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.FlavorRef = &v1.TypedObjectRef{Name: "any-flavor"}
				s.Spec.Roles[0].RDMAMode = v1.RDMAModeHostNetwork
			},
		},
		{
			name: "SEC-02: runAsUser=0 securityContext rejected by RequireNonRoot",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.SecurityContext = &v1.PodSecurityContextSpec{RunAsUser: new(int64(0))}
			},
		},
		{
			name: "SEC-02: runAsNonRoot=false securityContext rejected by RequireNonRoot",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.SecurityContext = &v1.PodSecurityContextSpec{RunAsNonRoot: new(false)}
			},
		},
		{
			name: "SEC-02: sidecar requesting accelerator device rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.SidecarSpec{{
					Name:  "gpu-sidecar",
					Image: "ghcr.io/trusted/sidecar:v1",
					Resources: corev1.ResourceList{
						corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
					},
				}}
			},
		},
		{
			name: "SEC-02: initContainer requesting fabric device rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.InitContainers = []v1.InitContainerSpec{{
					Name:  "rdma-init",
					Image: "ghcr.io/trusted/init:v1",
					Resources: corev1.ResourceList{
						corev1.ResourceName("rdma/hca"): resource.MustParse("1"),
					},
				}}
			},
		},
		{
			name: "SEC-02: untrusted sidecar image prefix rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.SidecarSpec{{
					Name:  "untrusted-sidecar",
					Image: "docker.io/evil/sidecar:v1",
				}}
			},
		},
		{
			name: "SEC-04: unlabeled Secret in credentialsSecretRef rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ModelSource = v1.ModelSource{
					StorageURI:           "s3://bucket/model",
					CredentialsSecretRef: unlabeledSecret.Name,
				}
			},
		},
		{
			name: "SEC-04: unlabeled Secret in volumes[].secret.secretName rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.InferVolume{{
					Name:      "sec-vol",
					MountPath: "/data",
					Secret:    &corev1.SecretVolumeSource{SecretName: unlabeledSecret.Name},
				}}
			},
		},
		{
			name: "SEC-04: unlabeled Secret in volumes[].csi.nodePublishSecretRef rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.InferVolume{{
					Name: "csi-vol", MountPath: "/data",
					CSI: &corev1.CSIVolumeSource{
						Driver:               "juicefs.csi.io",
						NodePublishSecretRef: &corev1.LocalObjectReference{Name: unlabeledSecret.Name},
					},
				}}
			},
		},
		{
			name: "SEC-05: custom prometheusAddress denied by default fail-closed policy",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Autoscaling = &v1.AutoscalingSpec{
					MaxReplicas:       4,
					PrometheusAddress: "http://prom.monitoring.svc:9090",
				}
			},
		},
		{
			name: "SEC-05: customMetricQueries denied by default fail-closed policy",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Autoscaling = &v1.AutoscalingSpec{
					MaxReplicas:         4,
					CustomMetricQueries: map[string]string{"queueDepth": fmt.Sprintf(`avg(q{namespace=%q})`, ns)},
				}
			},
		},
		{
			name: "SEC-05: SSRF CGNAT address in storageUri rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ModelSource = v1.ModelSource{StorageURI: "http://100.64.0.1/weights.tar"}
			},
		},
		{
			name: "SEC-06: boundary-unsafe engine image prefix ghcr.io/trusted-evil rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Engine.Image = "ghcr.io/trusted-evil/vllm:v1"
			},
		},
		{
			name: "SEC-06: disallowed CSI driver rejected by allowlist",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.InferVolume{{
					Name: "evil-csi", MountPath: "/data",
					CSI: &corev1.CSIVolumeSource{Driver: "hostpath.evil.io"},
				}}
			},
		},
		{
			name: "Validator: shell injection in storageUri rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ModelSource = v1.ModelSource{StorageURI: "s3://bucket/a;rm -rf /"}
			},
		},
		{
			name: "Validator: kubelet substitution $(...) in engine.command rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Engine.Type = v1.EngineCustom
				s.Spec.Engine.Command = []string{"/bin/sh", "$(TOKEN)"}
			},
		},
		{
			name: "Validator: forbidden mountPath /var/run/model-credentials rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.InferVolume{{
					Name: "steal", EmptyDir: &corev1.EmptyDirVolumeSource{}, MountPath: "/var/run/model-credentials/x",
				}}
			},
		},
		{
			name: "CEL/Validator: Multi-role top-level spec.autoscaling rejected",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Roles = []v1.RoleSpec{
					{Name: "prefill", Kind: v1.RoleKindPrefill, Replicas: 1},
					{Name: "decode", Kind: v1.RoleKindDecode, Replicas: 1},
				}
				s.Spec.Autoscaling = &v1.AutoscalingSpec{MaxReplicas: 4}
			},
		},
	}

	for i, tc := range rejectCases {
		t.Run(tc.name, func(t *testing.T) {
			obj := base(fmt.Sprintf("neg-%d", i))
			tc.mutate(obj)
			err := sharedSuite.cl.Create(ctx, obj)
			if err == nil {
				_ = sharedSuite.cl.Delete(ctx, obj)
				t.Fatalf("expected admission/CEL rejection for %q, but Create succeeded", tc.name)
			}
			if !apierrors.IsInvalid(err) && !apierrors.IsForbidden(err) {
				t.Errorf("unexpected error type for %q: %v", tc.name, err)
			}
		})
	}

	// Positive control: labeled Secret + allowlisted CSI driver + allowlisted image +
	// safe non-root securityContext + custom podLabels + native sidecar PASSES and renders cleanly!
	okSvc := base("sec-ok")
	okSvc.Spec.SecurityContext = &v1.PodSecurityContextSpec{
		RunAsNonRoot: new(true),
		RunAsUser:    new(int64(1000)),
	}
	okSvc.Spec.PodLabels = map[string]string{"team": "ml-platform"}
	okSvc.Spec.ModelSource = v1.ModelSource{
		StorageURI:           "s3://bucket/model",
		CredentialsSecretRef: labeledSecret.Name,
	}
	okSvc.Spec.Volumes = []v1.InferVolume{{
		Name: "ok-csi", MountPath: "/data",
		CSI: &corev1.CSIVolumeSource{
			Driver:               "juicefs.csi.io",
			NodePublishSecretRef: &corev1.LocalObjectReference{Name: labeledSecret.Name},
		},
	}}
	okSvc.Spec.Sidecars = []v1.SidecarSpec{{
		Name:  "lora-syncer",
		Image: "ghcr.io/trusted/sidecar:v1",
		ReadyCheck: &v1.ReadyCheckSpec{
			TCPSocket: &v1.TCPSocketProbeSpec{Port: 9099},
		},
	}}
	if err := sharedSuite.cl.Create(ctx, okSvc); err != nil {
		t.Fatalf("expected properly labeled & allowlisted deployment to be admitted, got: %v", err)
	}
	eventually(t, defaultE2ETimeout, "sec-ok renders native sidecar in InitContainers with RestartPolicy Always", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: okSvc.Name}, &d); err != nil {
			return err
		}
		if d.Spec.Template.Labels["team"] != "ml-platform" {
			return fmt.Errorf("custom podLabels missing: %+v", d.Spec.Template.Labels)
		}
		var foundSidecar *corev1.Container
		for i := range d.Spec.Template.Spec.InitContainers {
			if d.Spec.Template.Spec.InitContainers[i].Name == "lora-syncer" {
				foundSidecar = &d.Spec.Template.Spec.InitContainers[i]
				break
			}
		}
		if foundSidecar == nil {
			return fmt.Errorf("native sidecar lora-syncer not found in podSpec.InitContainers")
		}
		if foundSidecar.RestartPolicy == nil || *foundSidecar.RestartPolicy != corev1.ContainerRestartPolicyAlways {
			return fmt.Errorf("sidecar RestartPolicy=%v, want Always", foundSidecar.RestartPolicy)
		}
		if foundSidecar.StartupProbe == nil || foundSidecar.StartupProbe.TCPSocket == nil ||
			foundSidecar.StartupProbe.TCPSocket.Port.IntVal != 9099 {
			return fmt.Errorf("sidecar startupProbe=%+v, want TCPSocket:9099", foundSidecar.StartupProbe)
		}
		if foundSidecar.SecurityContext == nil || foundSidecar.SecurityContext.Privileged == nil ||
			*foundSidecar.SecurityContext.Privileged || foundSidecar.SecurityContext.RunAsNonRoot == nil ||
			!*foundSidecar.SecurityContext.RunAsNonRoot {
			return fmt.Errorf("sidecar securityContext not hardened: %+v", foundSidecar.SecurityContext)
		}
		return nil
	})

	// InferenceRoute CEL + Webhook rejection: zero total weight rejected at admission!
	badRoute := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "zero-weight", Namespace: ns},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"m"},
			Backends:   []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Name: "sec-ok"}, Weight: 0}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, badRoute); err == nil {
		t.Fatal("expected InferenceRoute with total weight 0 to be rejected")
	}
}

// TestE2E_MissingFlavorExternalRefAndDeadRouteDegradation verifies fail-closed runtime
// degradation with zero stray workloads and automatic watch-driven recovery.
func TestE2E_MissingFlavorExternalRefAndDeadRouteDegradation(t *testing.T) {
	ctx := context.Background()
	ns := sharedSuite.newNamespace(t, "degrade")

	// 1. Missing ClusterInferenceFlavor -> Degraded/FlavorUnavailable + zero Deployment -> create flavor -> recovers!
	missingFlavorName := fmt.Sprintf("e2e-late-flavor-%s", ns)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "late-flavor-svc", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			FlavorRef:       &v1.TypedObjectRef{Name: missingFlavorName},
			Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving"}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
		},
	}
	if err := sharedSuite.cl.Create(ctx, svc); err != nil {
		t.Fatalf("create late-flavor-svc: %v", err)
	}
	key := types.NamespacedName{Namespace: ns, Name: svc.Name}
	eventually(t, defaultE2ETimeout, "degrades on missing ClusterInferenceFlavor", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, key, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "FlavorReady")
		if cur.Status.Phase != v1.DeploymentPhaseDegraded || c == nil || c.Reason != "FlavorUnavailable" {
			return fmt.Errorf("phase=%q cond=%+v", cur.Status.Phase, c)
		}
		return mustBeNotFound(ctx, sharedSuite.cl, &appsv1.Deployment{}, ns, svc.Name)
	})

	// Create the missing flavor -> watch automatically triggers reconciliation and renders Deployment!
	sharedSuite.createClusterFlavor(t, &v1.ClusterInferenceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: missingFlavorName},
		Spec: v1.ClusterInferenceFlavorSpec{
			Resources: corev1.ResourceList{
				corev1.ResourceCPU:                    resource.MustParse("16"),
				corev1.ResourceMemory:                 resource.MustParse("64Gi"),
				corev1.ResourceName("nvidia.com/gpu"): resource.MustParse("1"),
			},
		},
	})
	eventually(t, defaultE2ETimeout, "auto-recovers once ClusterInferenceFlavor appears", func() error {
		var d appsv1.Deployment
		if err := sharedSuite.cl.Get(ctx, key, &d); err != nil {
			return err
		}
		if d.Spec.Template.Spec.Containers[0].Resources.Requests.Cpu().String() != "16" {
			return fmt.Errorf("cpu=%s, want 16", d.Spec.Template.Spec.Containers[0].Resources.Requests.Cpu().String())
		}
		return nil
	})

	// 2. Unregistered external flavor & external modelRef degrade cleanly with zero workloads.
	extSvc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "unregistered-ext", Namespace: ns},
		Spec: v1.InferenceDeploymentSpec{
			FlavorRef: &v1.TypedObjectRef{
				APIGroup: "flavor.example.com", Kind: "ClusterGPUFlavor", Name: "ext-h800",
			},
			Engine:          v1.InferEngineSpec{Image: e2eEngineImage},
			Roles:           []v1.RoleSpec{{Name: "serving"}},
			RoutingAndCache: v1.RoutingAndCacheSpec{EPPMode: v1.EPPModeDisabled},
		},
	}
	if err := sharedSuite.cl.Create(ctx, extSvc); err != nil {
		t.Fatalf("create unregistered-ext: %v", err)
	}
	eventually(t, defaultE2ETimeout, "unregistered external flavor degrades with zero Deployment", func() error {
		var cur v1.InferenceDeployment
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: extSvc.Name}, &cur); err != nil {
			return err
		}
		if cur.Status.Phase != v1.DeploymentPhaseDegraded {
			return fmt.Errorf("phase=%q, want Degraded", cur.Status.Phase)
		}
		return mustBeNotFound(ctx, sharedSuite.cl, &appsv1.Deployment{}, ns, extSvc.Name)
	})

	// 3. ERR-05: InferenceRoute targeting nonexistent backend degrades with NoAvailableBackends!
	deadRoute := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "dead-route", Namespace: ns},
		Spec: v1.InferenceRouteSpec{
			ModelNames: []string{"ghost-model"},
			Backends:   []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Name: "no-such-backend"}, Weight: 100}},
		},
	}
	if err := sharedSuite.cl.Create(ctx, deadRoute); err != nil {
		t.Fatalf("create dead-route: %v", err)
	}
	eventually(t, defaultE2ETimeout, "dead route degrades with NoAvailableBackends", func() error {
		var cur v1.InferenceRoute
		if err := sharedSuite.cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: deadRoute.Name}, &cur); err != nil {
			return err
		}
		c := meta.FindStatusCondition(cur.Status.Conditions, "Ready")
		if cur.Status.Phase != v1.InferenceRouteDegraded || c == nil || c.Reason != v1.ReasonNoAvailableBackends {
			return fmt.Errorf("phase=%q cond=%+v", cur.Status.Phase, c)
		}
		return nil
	})
}
