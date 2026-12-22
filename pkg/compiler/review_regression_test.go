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
	"math"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestReviewP0_FlavorNetworkDeviceQuotaEscalationAndSidecarSmuggling(t *testing.T) {
	// 1. Tenant networkDevice targeting nvidia.com/gpu or cpu must be rejected.
	for _, badRes := range []string{"nvidia.com/gpu", "cpu", "memory", "amd.com/gpu"} {
		svc := baseService()
		svc.Spec.Topology.ResourcesPerWorker.NetworkDevice = &v1.NetworkDeviceSpec{
			ResourceName: badRes, Count: 8, Mode: v1.RDMAModeIB,
		}
		if err := ValidateInferenceDeployment(svc); err == nil {
			t.Fatalf("expected networkDevice.resourceName=%q to be rejected", badRes)
		}
	}

	// 2. Flavor networkDevice must unconditionally take precedence over tenant values.
	flavor := &FlavorSpec{
		CPU: "16", Memory: "64Gi",
		Accelerator: &v1.AcceleratorSpec{ResourceName: "nvidia.com/gpu", Count: 1},
		NetworkDevice: &v1.NetworkDeviceSpec{
			ResourceName: "vpc.amazonaws.com/efa",
			Count:        1,
			Mode:         v1.RDMAModeMultus,
			Annotations:  map[string]string{"k8s.v1.cni.cncf.io/networks": "kube-system/trusted-efa"},
		},
	}
	tenantRes := v1.WorkerResources{
		NetworkDevice: &v1.NetworkDeviceSpec{
			ResourceName: "rdma/hca",
			Count:        8,
			Mode:         v1.RDMAModeIB,
			Annotations:  map[string]string{"k8s.v1.cni.cncf.io/networks": "evil/net"},
		},
	}
	merged := mergeWorkerResourcesWithFlavor(tenantRes, flavor)
	if merged.NetworkDevice.ResourceName != "vpc.amazonaws.com/efa" ||
		merged.NetworkDevice.Count != 1 ||
		merged.NetworkDevice.Mode != v1.RDMAModeMultus ||
		merged.NetworkDevice.Annotations["k8s.v1.cni.cncf.io/networks"] != "kube-system/trusted-efa" {
		t.Fatalf("flavor NetworkDevice did not override tenant values: %+v", merged.NetworkDevice)
	}

	// 3. Sidecar GPU smuggling rejected; legitimate sidecar CPU/Memory accounted in ResourceBill & Gang.
	smuggle := baseService()
	smuggle.Spec.Sidecars = []v1.InferSidecarSpec{{
		Container: corev1.Container{
			Name:  "gpu-thief",
			Image: "ghcr.io/trusted/sidecar:v1",
			Resources: corev1.ResourceRequirements{
				Limits: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("4")},
			},
		},
	}}
	if err := ValidateInferenceDeployment(smuggle); err == nil {
		t.Fatal("expected sidecar requesting nvidia.com/gpu to be rejected")
	}

	withSidecar := baseService()
	withSidecar.Spec.Topology.ResourcesPerWorker.CPU = "4"
	withSidecar.Spec.Topology.ResourcesPerWorker.Memory = "16Gi"
	withSidecar.Spec.Sidecars = []v1.InferSidecarSpec{{
		Container: corev1.Container{
			Name:  "metrics-agent",
			Image: "ghcr.io/trusted/agent:v1",
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2"),
					corev1.ResourceMemory: resource.MustParse("4Gi"),
				},
			},
		},
	}}
	bill, err := CalculateResourceBill(withSidecar, nil)
	if err != nil {
		t.Fatalf("CalculateResourceBill: %v", err)
	}
	if bill.DesiredCPU.Value() != 6 || bill.DesiredMemory.Value() != 20*(1<<30) {
		t.Fatalf("bill did not account for sidecar compute: cpu=%s mem=%s", bill.DesiredCPU.String(), bill.DesiredMemory.String())
	}
	gangRes := EffectiveGangMinResources(withSidecar)
	if cpu := gangRes[corev1.ResourceCPU]; cpu.Value() != 6 {
		t.Fatalf("gang minResources cpu=%s, want 6", cpu.String())
	}
}

func TestReviewP1_SSRFAndPromQLBypassHardening(t *testing.T) {
	badURLs := []string{
		"http://metadata.google.internal./computeMetadata/v1/",
		"http://localhost./api",
		"http://[::ffff:169.254.169.254%25lo]/",
		"http://[fd00:ec2::254%25eth0]/",
		"http://2852039166/latest/meta-data/",
		"http://0xa9fea9fe/latest/meta-data/",
		"http://0251.0376.0251.0376/",
		"http://127.1/",
		"http://[64:ff9b::169.254.169.254]/",
		"http://[2002:a9fe:a9fe::1]/",
	}
	for _, u := range badURLs {
		if err := ValidateHTTPURLNoSSRF(u); err == nil {
			t.Errorf("expected SSRF URL %q to be rejected", u)
		}
	}

	badQueries := []string{
		`sum(vllm:kv_cache_usage_perc) # namespace="tenant-a"`,
		`sum(vllm:kv_cache_usage_perc{service="victim"}) or sum(up{namespace="tenant-a"})`,
		`sum(vllm:kv_cache_usage_perc) or sum(up{namespace="tenant-a"})`,
		`vllm:kv_cache_usage_perc{"namespace"="victim-ns"} + 0 * up{namespace="tenant-a"}`,
		`sum(vllm:kv_cache_usage_perc{namespace="tenant-a"}) + sum(up)`,
	}
	for _, q := range badQueries {
		if err := ValidateCustomMetricQuery("tenant-a", q); err == nil {
			t.Errorf("expected PromQL bypass %q to be rejected", q)
		}
	}

	goodQueries := []string{
		`avg(vllm:kv_cache_usage_perc{namespace="tenant-a",service="qwen"}) * 100`,
		`sum by (service) (rate(vllm:request_queue_size{namespace="tenant-a"}[5m]))`,
	}
	for _, q := range goodQueries {
		if err := ValidateCustomMetricQuery("tenant-a", q); err != nil {
			t.Errorf("valid PromQL %q rejected: %v", q, err)
		}
	}
}

func TestReviewP1_AuxContainerSandboxAndMultusAnnotationHardening(t *testing.T) {
	// Arbitrary pod annotation via networkDevice.annotations rejected.
	svc := baseService()
	svc.Spec.Topology.ResourcesPerWorker.NetworkDevice = &v1.NetworkDeviceSpec{
		Count: 1, Mode: v1.RDMAModeMultus,
		Annotations: map[string]string{"vault.hashicorp.com/agent-inject": "true"},
	}
	if err := ValidateInferenceDeployment(svc); err == nil {
		t.Fatal("expected arbitrary networkDevice.annotations key to be rejected")
	}

	// Aux container sandbox & mount checks.
	auxCases := []struct {
		name   string
		mutate func(*v1.InferenceDeployment)
	}{
		{
			name: "runAsNonRoot=false",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.InferSidecarSpec{{Container: corev1.Container{
					Name: "s1", Image: "ghcr.io/trusted/s:v1",
					SecurityContext: &corev1.SecurityContext{RunAsNonRoot: new(false)},
				}}}
			},
		},
		{
			name: "runAsGroup=0",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.InferSidecarSpec{{Container: corev1.Container{
					Name: "s1", Image: "ghcr.io/trusted/s:v1",
					SecurityContext: &corev1.SecurityContext{RunAsGroup: new(int64(0))},
				}}}
			},
		},
		{
			name: "AppArmor Unconfined",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.InferSidecarSpec{{Container: corev1.Container{
					Name: "s1", Image: "ghcr.io/trusted/s:v1",
					SecurityContext: &corev1.SecurityContext{
						AppArmorProfile: &corev1.AppArmorProfile{Type: corev1.AppArmorProfileTypeUnconfined},
					},
				}}}
			},
		},
		{
			name: "hostPort",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.InferSidecarSpec{{Container: corev1.Container{
					Name: "s1", Image: "ghcr.io/trusted/s:v1",
					Ports: []corev1.ContainerPort{{ContainerPort: 9090, HostPort: 9090}},
				}}}
			},
		},
		{
			name: "mount model-credentials volume",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.InferSidecarSpec{{Container: corev1.Container{
					Name: "s1", Image: "ghcr.io/trusted/s:v1",
					VolumeMounts: []corev1.VolumeMount{{Name: DefaultCredentialsVolumeName, MountPath: "/creds"}},
				}}}
			},
		},
		{
			name: "writable model-weights mount",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.InferSidecarSpec{{Container: corev1.Container{
					Name: "s1", Image: "ghcr.io/trusted/s:v1",
					VolumeMounts: []corev1.VolumeMount{{Name: DefaultModelVolumeName, MountPath: "/models", ReadOnly: false}},
				}}}
			},
		},
		{
			name: "mount under /run",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.InitContainers = []corev1.Container{{
					Name: "i1", Image: "ghcr.io/trusted/i:v1",
					VolumeMounts: []corev1.VolumeMount{{Name: "tmp", MountPath: "/run/secrets/token"}},
				}}
			},
		},
		{
			name: "cross-list duplicate container name",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.InitContainers = []corev1.Container{{Name: "helper", Image: "ghcr.io/trusted/h:v1"}}
				s.Spec.Sidecars = []v1.InferSidecarSpec{{Container: corev1.Container{Name: "helper", Image: "ghcr.io/trusted/h:v1"}}}
			},
		},
	}
	for _, tc := range auxCases {
		t.Run(tc.name, func(t *testing.T) {
			s := baseService()
			tc.mutate(s)
			if err := ValidateInferenceDeployment(s); err == nil {
				t.Fatalf("expected %s to be rejected", tc.name)
			}
		})
	}

	// hardenAuxiliaryContainer enforces RunAsNonRoot=true.
	hardened := hardenAuxiliaryContainer(corev1.Container{Name: "ok", Image: "img"}, nil, false)
	if hardened.SecurityContext == nil || hardened.SecurityContext.RunAsNonRoot == nil || !*hardened.SecurityContext.RunAsNonRoot {
		t.Fatalf("expected hardened auxiliary container to enforce RunAsNonRoot=true: %+v", hardened.SecurityContext)
	}
}

func TestReviewP1_DisaggregatedLWSServicesKEDACronAndHTTPRouteChunking(t *testing.T) {
	// 1. Disaggregated MultiNode LWS pool Service selects leader pods only; KEDA KV query uses role service.
	disagg := baseService()
	disagg.Spec.Topology = v1.InferTopologySpec{
		Mode: v1.TopologyDisaggregated,
		PrefillPool: &v1.InferDisaggRoleSpec{
			Replicas:           1,
			TensorParallelSize: 4,
			ResourcesPerWorker: v1.WorkerResources{GPUs: new(int32(2))},
			Autoscaling: &v1.AutoscalingSpec{
				MinReplicas:                    new(int32(1)),
				MaxReplicas:                    4,
				ScaleUpKVCacheThresholdPercent: 70,
			},
		},
		DecodePool: &v1.InferDisaggRoleSpec{
			Replicas:           1,
			TensorParallelSize: 2,
			ResourcesPerWorker: v1.WorkerResources{GPUs: new(int32(2))},
		},
		DisaggregatedRouter: &v1.InferDisaggRouterSpec{Enabled: new(true), Replicas: 2},
	}
	disagg.Spec.Availability = &v1.InferAvailabilitySpec{
		PDB: &v1.InferPDBSpec{Enabled: true, MinAvailable: "1"},
	}
	plan, err := Compile(disagg, CompileInput{
		IncludeWorkloads: true,
		EnableLWS:        true,
		EnableKEDA:       true,
		EnableGateway:    true,
	})
	if err != nil {
		t.Fatalf("Compile disaggregated: %v", err)
	}
	var prefillSvc, decodeSvc *corev1.Service
	for _, s := range plan.Services {
		switch s.Name {
		case PrefillServiceName(disagg.Name):
			prefillSvc = s
		case DecodeServiceName(disagg.Name):
			decodeSvc = s
		}
	}
	if prefillSvc == nil || prefillSvc.Spec.Selector[v1.LabelLWSNode] != v1.LabelLWSNodeLeader {
		t.Fatalf("prefill LWS Service must restrict to leader pods: %+v", prefillSvc)
	}
	if decodeSvc == nil || decodeSvc.Spec.Selector[v1.LabelLWSNode] != "" {
		t.Fatalf("decode Deployment Service should not add LWS leader selector: %+v", decodeSvc)
	}
	if len(plan.ScaledObjects) != 1 {
		t.Fatalf("expected 1 prefill ScaledObject, got %d", len(plan.ScaledObjects))
	}
	triggers, _, _ := unstructured.NestedSlice(plan.ScaledObjects[0].Object, "spec", "triggers")
	metaMap := triggers[0].(map[string]any)["metadata"].(map[string]any)
	if !strings.Contains(metaMap["query"].(string), PrefillServiceName(disagg.Name)) {
		t.Fatalf("prefill KEDA KV query must target %s, got %q", PrefillServiceName(disagg.Name), metaMap["query"])
	}
	// PDBs include prefill, decode, and pd-router.
	if len(plan.PDBs) != 3 {
		t.Fatalf("expected 3 PDBs (prefill, decode, pd-router), got %d", len(plan.PDBs))
	}

	// 2. Scale-to-zero (HTTPScaledObject) suppresses conflicting roleServing ScaledObject.
	s2z := baseService()
	s2z.Spec.Autoscaling = &v1.AutoscalingSpec{
		MinReplicas:                new(int32(0)),
		MaxReplicas:                4,
		ScaleUpQueueDepthThreshold: 5,
	}
	s2zPlan, err := Compile(s2z, CompileInput{IncludeWorkloads: true, EnableKEDA: true, EnableGateway: true})
	if err != nil {
		t.Fatalf("Compile s2z: %v", err)
	}
	if s2zPlan.HTTPScaledObject == nil || len(s2zPlan.ScaledObjects) != 0 {
		t.Fatalf("expected HTTPScaledObject without conflicting ScaledObject, got http=%v scaled=%d",
			s2zPlan.HTTPScaledObject != nil, len(s2zPlan.ScaledObjects))
	}

	// 3. Cron StartHourUTC == EndHourUTC > 0 splits across midnight onto next day.
	cronTriggers := buildKEDACronTriggers(v1.InferCronSchedule{
		StartHourUTC: 8, EndHourUTC: 8, DaysOfWeek: []int32{1}, MinReplicas: new(int32(3)),
	}, 1)
	if len(cronTriggers) != 2 {
		t.Fatalf("expected 2 split cron triggers for 08:00..08:00 shifted 24h window, got %+v", cronTriggers)
	}
	t2Meta := cronTriggers[1].(map[string]any)["metadata"].(map[string]any)
	if t2Meta["end"] != "59 7 * * 2" {
		t.Fatalf("second split trigger end = %q, want '59 7 * * 2'", t2Meta["end"])
	}

	// 4. HTTPRoute timeout validation and > 8 modelNames rule chunking.
	badRoute := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "r-bad", Namespace: "ai"},
		Spec: v1.InferenceRouteSpec{
			ModelNames:                   []string{"m1"},
			Backends:                     []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Name: "d1"}, Weight: 100}},
			RequestTimeoutSeconds:        60,
			BackendRequestTimeoutSeconds: 120,
		},
	}
	if err := ValidateInferenceRoute(badRoute); err == nil {
		t.Fatal("expected backendRequestTimeoutSeconds > requestTimeoutSeconds to be rejected")
	}

	manyModels := make([]string, 10)
	for i := range manyModels {
		manyModels[i] = fmt.Sprintf("model-%d", i)
	}
	bigRoute := &v1.InferenceRoute{
		ObjectMeta: metav1.ObjectMeta{Name: "r-big", Namespace: "ai"},
		Spec: v1.InferenceRouteSpec{
			ModelNames: manyModels,
			Backends:   []v1.RouteBackend{{DeploymentRef: v1.ObjectRef{Name: "d1"}, Weight: 100}},
		},
	}
	hr := RenderHTTPRoute(bigRoute, HTTPRouteOptions{DefaultGatewayName: "gw"})
	rules, _, _ := unstructured.NestedSlice(hr.Object, "spec", "rules")
	if len(rules) != 2 {
		t.Fatalf("expected 10 modelNames chunked into 2 HTTPRoute rules (8+2), got %d", len(rules))
	}

	// 5. EvaluateLifecycle handles huge int64 TTL without nanosecond overflow.
	hugeTTL := int64(math.MaxInt64 - 1)
	now := time.Now().UTC()
	ready := metav1.NewTime(now.Add(-10 * time.Second))
	lcSvc := baseService()
	lcSvc.Spec.Lifecycle = &v1.InferLifecycleSpec{TTLSecondsAfterReady: &hugeTTL}
	lcSvc.Status.ReadySince = &ready
	if eval := EvaluateLifecycle(lcSvc, now); eval.ShouldStop {
		t.Fatalf("huge TTL overflowed and prematurely stopped deployment: %+v", eval)
	}

	// 6. UseExecPreStop renders Exec sleep handler for K8s 1.28-1.29 / legacy Pod webhooks (e.g. HAMi).
	execLC := buildGracefulShutdownLifecycle(baseService(), RenderOptions{UseExecPreStop: true})
	if execLC == nil || execLC.PreStop == nil || execLC.PreStop.Exec == nil ||
		strings.Join(execLC.PreStop.Exec.Command, " ") != "/bin/sh -c sleep 15" ||
		execLC.PreStop.Sleep != nil {
		t.Fatalf("UseExecPreStop rendered unexpected lifecycle: %+v", execLC)
	}
}
