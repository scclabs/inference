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

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestMultiNodeRayCommandInjectionBlocked(t *testing.T) {
	t.Run("shell metacharacters are single-quoted in rayLeaderScript", func(t *testing.T) {
		svc := multiNodeVLLMService()
		svc.Spec.Engine.ExtraArgs = []string{
			"--enable-prefix-caching",
			"--foo; cat /etc/shadow",
			"--bar|id",
			"--baz`whoami`",
			"--qux='test'",
		}
		lws, err := RenderLeaderWorkerSet(svc, multiNodeMount(), RenderOptions{})
		if err != nil {
			t.Fatalf("RenderLeaderWorkerSet unexpected err: %v", err)
		}
		script := containerArgs(t, lwsContainers(t, lws, "leaderTemplate")[0])[0]
		for _, wantQuoted := range []string{
			`'--foo; cat /etc/shadow'`,
			`'--bar|id'`,
			"'--baz`whoami`'",
			`'--qux='\''test'\'''`,
		} {
			if !strings.Contains(script, wantQuoted) {
				t.Errorf("leader script missing shell-quoted arg %s:\n%s", wantQuoted, script)
			}
		}
		// JSON flag with quotes/braces is also safely single-quoted so /bin/sh preserves JSON.
		if !strings.Contains(script, `'--kv-events-config={"enable_kv_cache_events":true}'`) {
			t.Errorf("leader script did not single-quote JSON flag:\n%s", script)
		}
	})

	t.Run("kubelet substitution and newlines are rejected", func(t *testing.T) {
		for _, bad := range []string{"$(SECRET_TOKEN)", "foo\nrm -rf /", "bar\x00baz"} {
			svc := multiNodeVLLMService()
			svc.Spec.Engine.ExtraArgs = []string{bad}
			if _, err := RenderLeaderWorkerSet(svc, multiNodeMount(), RenderOptions{}); err == nil {
				t.Errorf("expected RenderLeaderWorkerSet to reject unsafe extraArg %q", bad)
			}
			if err := ValidateInferenceDeployment(svc); err == nil {
				t.Errorf("expected ValidateInferenceDeployment to reject unsafe extraArg %q", bad)
			}
		}
	})
}

func TestValidateInferenceDeploymentRejectsPathTraversalAndBadUtilization(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*v1.InferenceDeployment)
	}{
		{
			name: "modelSource.externalRef.version reserved current",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ModelSource.ExternalRef = &v1.ExternalModelRef{Name: "m", Version: "current"}
			},
		},
		{
			name: "modelSource.externalRef.version path traversal",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ModelSource.ExternalRef = &v1.ExternalModelRef{Name: "m", Version: "../v1"}
			},
		},
		{
			name: "modelSource.externalRef.version contains slash",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ModelSource.ExternalRef = &v1.ExternalModelRef{Name: "m", Version: "qwen/v1"}
			},
		},
		{
			name: "modelSource.subPath traversal",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ModelSource.SubPath = "../../etc/passwd"
			},
		},
		{
			name: "modelSource.subPath absolute",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ModelSource.SubPath = "/etc/passwd"
			},
		},
		{
			name: "modelSource.mountPath system dir",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ModelSource.MountPath = "/var/run/secrets/kubernetes.io/serviceaccount"
			},
		},
		{
			name: "modelSource.mountPath /etc",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ModelSource.MountPath = "/etc"
			},
		},
		{
			name: "modelSource.mountPath relative",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ModelSource.MountPath = "models/qwen"
			},
		},
		{
			name: "modelSource.mountPath control char",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.ModelSource.MountPath = "/models\nid"
			},
		},
		{
			name: "extra volume subPath traversal",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.InferVolume{{
					Name: "v", ClaimName: "c", MountPath: "/data", SubPath: "../escape",
				}}
			},
		},
		{
			name: "extra volume mountPath /etc",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.InferVolume{{
					Name: "v", ClaimName: "c", MountPath: "/etc",
				}}
			},
		},
		{
			name: "gpuMemoryUtilization injection",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Engine.GPUMemoryUtilization = "0.9; id"
			},
		},
		{
			name: "gpuMemoryUtilization out of range",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Engine.GPUMemoryUtilization = "1.5"
			},
		},
		{
			name: "gpuMemoryUtilization NaN",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Engine.GPUMemoryUtilization = "NaN"
			},
		},
		{
			name: "gpuMemoryUtilization +Inf",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Engine.GPUMemoryUtilization = "+Inf"
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := baseService()
			tc.mutate(svc)
			if err := ValidateInferenceDeployment(svc); err == nil {
				t.Fatalf("expected ValidateInferenceDeployment to reject %s", tc.name)
			}
		})
	}
}

func TestPodSecurityHardeningAndTokenIsolation(t *testing.T) {
	svc := baseService()
	svc.Spec.Engine.Env = []corev1.EnvVar{
		{Name: "VLLM_CACHE_SALT", Value: "spoofed-tenant"},
		{Name: "INFERENCE_KV_TRANSFER_BACKEND", Value: "spoofed"},
		{Name: "HF_HOME", Value: "/models/.hf"},
	}
	svc.Spec.Topology.KVTransferBackend = "nixl-rdma"

	dep := RenderDeployments(svc, ModelMountSpec{}, RenderOptions{})[0]
	podSpec := dep.Spec.Template.Spec
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
		t.Fatalf("worker pod must disable automountServiceAccountToken, got %v", podSpec.AutomountServiceAccountToken)
	}
	if podSpec.SecurityContext == nil || podSpec.SecurityContext.SeccompProfile == nil ||
		podSpec.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Fatalf("worker pod missing RuntimeDefault seccompProfile: %+v", podSpec.SecurityContext)
	}
	c := podSpec.Containers[0]
	if c.SecurityContext == nil || c.SecurityContext.AllowPrivilegeEscalation == nil ||
		*c.SecurityContext.AllowPrivilegeEscalation {
		t.Fatalf("worker container must set allowPrivilegeEscalation=false: %+v", c.SecurityContext)
	}
	if c.SecurityContext.Capabilities == nil || !slices.Contains(c.SecurityContext.Capabilities.Drop, "ALL") {
		t.Fatalf("worker container must drop ALL capabilities: %+v", c.SecurityContext.Capabilities)
	}

	// User-supplied VLLM_CACHE_SALT and INFERENCE_KV_TRANSFER_BACKEND must be stripped
	// when controlled by operator spec fields.
	saltCount, kvCount := 0, 0
	for _, ev := range c.Env {
		if ev.Name == "VLLM_CACHE_SALT" {
			saltCount++
			if ev.Value != "infer-shared" {
				t.Fatalf("VLLM_CACHE_SALT = %q, want operator-enforced 'infer-shared'", ev.Value)
			}
		}
		if ev.Name == "INFERENCE_KV_TRANSFER_BACKEND" {
			kvCount++
			if ev.Value != "nixl-rdma" {
				t.Fatalf("INFERENCE_KV_TRANSFER_BACKEND = %q, want operator-enforced 'nixl-rdma'", ev.Value)
			}
		}
	}
	if saltCount != 1 {
		t.Fatalf("expected exactly 1 VLLM_CACHE_SALT env entry, got %d", saltCount)
	}
	if kvCount != 1 {
		t.Fatalf("expected exactly 1 INFERENCE_KV_TRANSFER_BACKEND env entry, got %d", kvCount)
	}

	// EPP deployment must be non-root, read-only rootfs, drop ALL capabilities.
	eppDep := RenderEPPDeployment(svc)
	eppPod := eppDep.Spec.Template.Spec
	if eppPod.SecurityContext == nil || eppPod.SecurityContext.RunAsNonRoot == nil || !*eppPod.SecurityContext.RunAsNonRoot {
		t.Fatalf("EPP pod must set runAsNonRoot=true: %+v", eppPod.SecurityContext)
	}
	eppC := eppPod.Containers[0]
	if eppC.SecurityContext == nil || eppC.SecurityContext.ReadOnlyRootFilesystem == nil ||
		!*eppC.SecurityContext.ReadOnlyRootFilesystem ||
		eppC.SecurityContext.AllowPrivilegeEscalation == nil ||
		*eppC.SecurityContext.AllowPrivilegeEscalation {
		t.Fatalf("EPP container securityContext not hardened: %+v", eppC.SecurityContext)
	}
}
