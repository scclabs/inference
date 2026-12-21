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

package inferpack

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

func TestOCIImageVolumeMountsWithoutFetcher(t *testing.T) {
	svc := baseService()
	svc.Spec.ModelRef = v1.ModelRef{
		OCIImage:           "ghcr.io/models/qwen3-8b:fp8",
		OCIImagePullPolicy: corev1.PullIfNotPresent,
	}
	if err := ValidateInferenceService(svc); err != nil {
		t.Fatalf("ValidateInferenceService(ociImage): %v", err)
	}
	dep := RenderDeployments(svc, ModelMountSpec{
		OCIImage:           svc.Spec.ModelRef.OCIImage,
		OCIImagePullPolicy: svc.Spec.ModelRef.OCIImagePullPolicy,
		MountPath:          DefaultModelMountPath,
	}, RenderOptions{})[0]

	if len(dep.Spec.Template.Spec.InitContainers) != 0 {
		t.Fatalf("expected zero initContainers for OCIImage, got %d", len(dep.Spec.Template.Spec.InitContainers))
	}
	var found bool
	for _, vol := range dep.Spec.Template.Spec.Volumes {
		if vol.Name == DefaultModelVolumeName && vol.Image != nil {
			found = true
			if vol.Image.Reference != "ghcr.io/models/qwen3-8b:fp8" || vol.Image.PullPolicy != corev1.PullIfNotPresent {
				t.Errorf("unexpected ImageVolumeSource: %+v", vol.Image)
			}
		}
	}
	if !found {
		t.Fatalf("expected ImageVolumeSource %s in volumes: %+v", DefaultModelVolumeName, dep.Spec.Template.Spec.Volumes)
	}
}

func TestStorageInitializerNeutralContractAndCustomDefaultImage(t *testing.T) {
	svc := baseService()
	svc.Spec.ModelRef = v1.ModelRef{
		StorageURI:           "s3://bucket/qwen3-32b",
		CredentialsSecretRef: "s3-creds",
	}
	dep := RenderDeployments(svc, ModelMountSpec{MountPath: "/models"}, RenderOptions{
		DefaultStorageInitializerImage: "ghcr.io/kserve/storage-initializer:v0.14.0",
	})[0]
	if len(dep.Spec.Template.Spec.InitContainers) != 1 {
		t.Fatalf("expected 1 initContainer, got %d", len(dep.Spec.Template.Spec.InitContainers))
	}
	initC := dep.Spec.Template.Spec.InitContainers[0]
	if initC.Image != "ghcr.io/kserve/storage-initializer:v0.14.0" {
		t.Errorf("initContainer image = %q, want custom default", initC.Image)
	}
	envMap := map[string]string{}
	for _, e := range initC.Env {
		envMap[e.Name] = e.Value
	}
	if envMap["STORAGE_URI"] != "s3://bucket/qwen3-32b" ||
		envMap["MOUNT_PATH"] != "/models" ||
		envMap["CREDENTIALS_DIR"] != DefaultCredentialsMountPath {
		t.Errorf("unexpected storage-initializer env: %+v", envMap)
	}
}

func TestClusterInferenceFlavorShapeAndValidation(t *testing.T) {
	cif := &v1.ClusterInferenceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: "gpu-h200-4x"},
		Spec: v1.ClusterInferenceFlavorSpec{
			CPU:      "48",
			Memory:   "256Gi",
			ShmRatio: "0.25",
			Accelerator: &v1.AcceleratorSpec{
				ResourceName:      "amd.com/gpu",
				Count:             4,
				ProductLabelKey:   "amd.com/gpu.product",
				ProductLabelValue: "MI300X",
			},
			NetworkDevice: &v1.NetworkDeviceSpec{
				ResourceName: "vpc.amazonaws.com/efa",
				Count:        2,
				Mode:         v1.RDMAModeHostNetwork,
			},
		},
	}
	shape, err := ShapeFromClusterInferenceFlavor(cif)
	if err != nil {
		t.Fatalf("ShapeFromClusterInferenceFlavor: %v", err)
	}
	svc := baseService()
	svc.Spec.FlavorRef = &v1.TypedObjectRef{Name: cif.Name}
	ApplyInstanceTypeShape(svc, shape)

	if svc.Spec.Topology.ResourcesPerWorker.ShmRatio != "0.25" {
		t.Errorf("shmRatio = %q, want 0.25", svc.Spec.Topology.ResourcesPerWorker.ShmRatio)
	}
	// HostNetwork via FlavorRef must pass DenyTenantHostNetwork policy.
	if err := ValidateInferenceServiceWithPolicy(svc, SecurityPolicy{DenyTenantHostNetwork: true}); err != nil {
		t.Fatalf("FlavorRef with HostNetwork should satisfy DenyTenantHostNetwork: %v", err)
	}

	// Mutually exclusive FlavorRef + InstanceTypeRef must fail validation.
	both := baseService()
	both.Spec.FlavorRef = &v1.TypedObjectRef{Name: "a"}
	both.Spec.InstanceTypeRef = "b"
	if err := ValidateInferenceService(both); err == nil || !strings.Contains(err.Error(), "mutually exclusive") {
		t.Errorf("expected mutual exclusivity error, got %v", err)
	}
}

func TestNeutralDefaultsAndTenantCacheSaltFallback(t *testing.T) {
	svc := baseService()
	if got := TenantCacheSalt(svc, ""); got != svc.Namespace {
		t.Errorf("TenantCacheSalt(empty key) = %q, want %q", got, svc.Namespace)
	}
	svc.Labels["tenant.example.com/id"] = "team-a"
	if got := TenantCacheSalt(svc, "tenant.example.com/id"); got != "team-a" {
		t.Errorf("TenantCacheSalt(custom key) = %q, want team-a", got)
	}
	if DefaultSpotTolerationKey != "cloud.kubernetes.io/spot" {
		t.Errorf("DefaultSpotTolerationKey = %q, want cloud.kubernetes.io/spot", DefaultSpotTolerationKey)
	}
}
