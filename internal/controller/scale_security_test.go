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

package controller

import (
	"context"
	"fmt"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/metrics"
	"github.com/scclabs/inference/pkg/compiler"
)

func TestFingerprintCacheLifecycle(t *testing.T) {
	fc := NewFingerprintCache()
	uid := types.UID("uid-1")
	fp := computeDeploymentFingerprint(deploymentFingerprintInput{
		Generation:   1,
		ModelPVC:     "pvc",
		ModelSubPath: "sub",
		ModelDigest:  "sha256:abc",
		Flavor:       "h800",
		EPPMode:      string(v1.EPPModeDedicated),
	})
	if fc.Matches(uid, fp) {
		t.Fatalf("empty cache should not match")
	}
	fc.Set(uid, fp)
	if !fc.Matches(uid, fp) {
		t.Fatalf("expected cache hit")
	}
	fc.MarkDrift(uid)
	if fc.Matches(uid, fp) {
		t.Fatalf("drifted uid should not match fingerprint")
	}
	if !fc.ConsumeDrift(uid) {
		t.Fatalf("expected ConsumeDrift to return true once")
	}
	if fc.ConsumeDrift(uid) {
		t.Fatalf("expected second ConsumeDrift to return false")
	}
	fc.Set(uid, fp)
	fc.Invalidate(uid)
	if fc.Matches(uid, fp) {
		t.Fatalf("invalidated uid should not match")
	}
}

func TestHorizontalShardingUniformDistribution(t *testing.T) {
	const shards = 8
	counts := make([]int, shards)
	for i := range 8000 {
		ns := fmt.Sprintf("tenant-%d", i%40)
		name := fmt.Sprintf("isvc-%d", i)
		matched := 0
		for s := range shards {
			if OwnsShard(ns, name, s, shards) {
				counts[s]++
				matched++
			}
		}
		if matched != 1 {
			t.Fatalf("object %s/%s matched %d shards, want exactly 1", ns, name, matched)
		}
	}
	for s, c := range counts {
		if c < 800 || c > 1200 {
			t.Errorf("shard %d count = %d, expected near 1000", s, c)
		}
	}
}

func TestSecurityAllowlistsInValidator(t *testing.T) {
	v := &InferenceDeploymentValidator{
		SecurityPolicy: compiler.SecurityPolicy{
			AllowedFetcherImagePrefixes: []string{"ghcr.io/scclabs/"},
			AllowedEPPImagePrefixes:     []string{"registry.k8s.io/gateway-api-inference-extension/"},
			AllowedPrometheusHosts:      []string{"mrm-prom-server.mon.svc"},
		},
	}
	ctx := context.Background()

	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "sec", Namespace: "default"},
		Spec: v1.InferenceDeploymentSpec{
			ModelSource: v1.ModelSource{StorageURI: "s3://bucket/m", FetcherImage: "evil.io/steal:latest"},
			Engine:      v1.InferEngineSpec{Image: "vllm/vllm-openai:v0.9.2"},
			Roles:       []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
		},
	}
	if _, err := v.ValidateCreate(ctx, svc); err == nil {
		t.Errorf("expected untrusted fetcherImage to be rejected")
	}

	svc.Spec.ModelSource.FetcherImage = "ghcr.io/scclabs/model-fetcher:v0.1.0"
	svc.Spec.RoutingAndCache.EPPImage = "evil.io/epp:latest"
	if _, err := v.ValidateCreate(ctx, svc); err == nil {
		t.Errorf("expected untrusted eppImage to be rejected")
	}

	svc.Spec.RoutingAndCache.EPPImage = "registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0"
	svc.Spec.Autoscaling = &v1.AutoscalingSpec{
		MaxReplicas:       4,
		PrometheusAddress: "http://evil-prom.other.svc:9090",
	}
	if _, err := v.ValidateCreate(ctx, svc); err == nil {
		t.Errorf("expected non-allowlisted prometheus host to be rejected")
	}

	svc.Spec.Autoscaling.PrometheusAddress = "http://mrm-prom-server.mon.svc:80"
	if _, err := v.ValidateCreate(ctx, svc); err != nil {
		t.Errorf("expected allowlisted config to pass, got %v", err)
	}
}

func TestDeleteDeploymentMetricsDoesNotPanic(t *testing.T) {
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ai", Name: "ephemeral"},
		Status:     v1.InferenceDeploymentStatus{Phase: v1.DeploymentPhaseReady, ReadyReplicas: 2, DesiredReplicas: 2},
	}
	metrics.ObserveDeploymentStatus(svc)
	metrics.DeleteDeploymentMetrics("ai", "ephemeral")
}
