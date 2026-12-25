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
	// 1. Hugepages and non-positive resource quantities must be rejected on roles.
	for _, tc := range []struct {
		name string
		res  corev1.ResourceList
	}{
		{"hugepages on role", testResourceList("hugepages-2Mi", "2Gi")},
		{"zero gpu", corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("0")}},
		{"negative cpu", corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("-1")}},
	} {
		svc := baseService()
		svc.Spec.Roles[0].Resources = tc.res
		if err := ValidateInferenceDeployment(svc); err == nil {
			t.Fatalf("expected %s to be rejected", tc.name)
		}
	}

	// 2. Flavor resources, rdmaMode, and podAnnotations take precedence over tenant values on matching keys.
	flavor := &FlavorSpec{
		Resources: testResourceList(
			"cpu", "16",
			"memory", "64Gi",
			"nvidia.com/gpu", "1",
			"rdma/hca", "1",
		),
		RDMAMode:       v1.RDMAModeMultus,
		PodAnnotations: map[string]string{"k8s.v1.cni.cncf.io/networks": "kube-system/trusted-efa"},
	}
	svcWithFlavor := baseService()
	svcWithFlavor.Spec.FlavorRef = &v1.TypedObjectRef{Name: "trusted-flavor"}
	svcWithFlavor.Spec.Roles[0].Resources = testResourceList("cpu", "64", "rdma/hca", "8")
	svcWithFlavor.Spec.Roles[0].RDMAMode = v1.RDMAModeIB
	svcWithFlavor.Spec.Roles[0].PodAnnotations = map[string]string{"k8s.v1.cni.cncf.io/networks": "evil/net"}
	plans := BuildRolePlansWithFlavors(svcWithFlavor, map[string]FlavorSpec{"trusted-flavor": *flavor}, false)
	if len(plans) != 1 {
		t.Fatalf("expected 1 role plan, got %d", len(plans))
	}
	rp := plans[0]
	if cpuQty := rp.Resources[corev1.ResourceCPU]; cpuQty.Value() != 16 {
		t.Fatalf("flavor CPU did not override tenant value: got %s, want 16", cpuQty.String())
	}
	if rdmaQty := rp.Resources[corev1.ResourceName("rdma/hca")]; rdmaQty.Value() != 1 {
		t.Fatalf("flavor rdma/hca did not override tenant value: got %s, want 1", rdmaQty.String())
	}
	if rp.RDMAMode != v1.RDMAModeMultus ||
		rp.PodAnnotations["k8s.v1.cni.cncf.io/networks"] != "kube-system/trusted-efa" {
		t.Fatalf("flavor RDMAMode/PodAnnotations did not override tenant values: mode=%q ann=%+v",
			rp.RDMAMode, rp.PodAnnotations)
	}

	// 3. Sidecar GPU/RDMA smuggling rejected; legitimate sidecar CPU/Memory accounted in Gang minResources.
	for _, badRes := range []string{"nvidia.com/gpu", "amd.com/gpu", "rdma/hca", "vpc.amazonaws.com/efa"} {
		smuggle := baseService()
		smuggle.Spec.Sidecars = []v1.SidecarSpec{{
			AuxContainerSpec: v1.AuxContainerSpec{
				Name:      "gpu-thief",
				Image:     "ghcr.io/trusted/sidecar:v1",
				Resources: testResourceList(badRes, "1"),
			},
		}}
		if err := ValidateInferenceDeployment(smuggle); err == nil {
			t.Fatalf("expected sidecar requesting %s to be rejected", badRes)
		}
	}

	withSidecar := baseService()
	withSidecar.Spec.Roles[0].Resources = testResourceList("cpu", "4", "memory", "16Gi", "nvidia.com/gpu", "2")
	withSidecar.Spec.Sidecars = []v1.SidecarSpec{{
		AuxContainerSpec: v1.AuxContainerSpec{
			Name:      "metrics-agent",
			Image:     "ghcr.io/trusted/agent:v1",
			Resources: testResourceList("cpu", "2", "memory", "4Gi"),
		},
	}}
	gangRes := effectiveGangMinResourcesFromPlans(withSidecar, BuildRolePlans(withSidecar))
	if cpu, mem := gangRes[corev1.ResourceCPU], gangRes[corev1.ResourceMemory]; cpu.Value() != 6 || mem.Value() != 20*(1<<30) {
		t.Fatalf("gang minResources did not account for sidecar compute: cpu=%s mem=%s", cpu.String(), mem.String())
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
		if err := validateCustomMetricQuery("tenant-a", q); err == nil {
			t.Errorf("expected PromQL bypass %q to be rejected", q)
		}
	}

	goodQueries := []string{
		`avg(vllm:kv_cache_usage_perc{namespace="tenant-a",service="qwen"}) * 100`,
		`sum by (service) (rate(vllm:request_queue_size{namespace="tenant-a"}[5m]))`,
	}
	for _, q := range goodQueries {
		if err := validateCustomMetricQuery("tenant-a", q); err != nil {
			t.Errorf("valid PromQL %q rejected: %v", q, err)
		}
	}
}

func TestReviewP1_AuxContainerSandboxAndMultusAnnotationHardening(t *testing.T) {
	// Reserved prefixes in podLabels and podAnnotations rejected on roles.
	for _, key := range []string{
		"kueue.x-k8s.io/queue-name",
		"inference.scclabs.dev/serving",
		"leaderworkerset.x-k8s.io/name",
	} {
		svc := baseService()
		svc.Spec.Roles[0].PodAnnotations = map[string]string{key: "spoof"}
		if err := ValidateInferenceDeployment(svc); err == nil {
			t.Fatalf("expected reserved role.podAnnotations[%q] to be rejected", key)
		}
		svc2 := baseService()
		svc2.Spec.Roles[0].PodLabels = map[string]string{key: "spoof"}
		if err := ValidateInferenceDeployment(svc2); err == nil {
			t.Fatalf("expected reserved role.podLabels[%q] to be rejected", key)
		}
	}

	// Aux container validation & volume mount sandbox checks.
	auxCases := []struct {
		name   string
		mutate func(*v1.InferenceDeployment)
	}{
		{
			name: "sidecar hugepages resource",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.SidecarSpec{{
					AuxContainerSpec: v1.AuxContainerSpec{
						Name: "s1", Image: "ghcr.io/trusted/s:v1",
						Resources: testResourceList("hugepages-2Mi", "2Gi"),
					},
				}}
			},
		},
		{
			name: "sidecar reserved name engine",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.SidecarSpec{{AuxContainerSpec: v1.AuxContainerSpec{Name: "engine", Image: "ghcr.io/trusted/s:v1"}}}
			},
		},
		{
			name: "initContainer reserved name model-fetcher",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.InitContainers = []v1.InitContainerSpec{{Name: "model-fetcher", Image: "ghcr.io/trusted/i:v1"}}
			},
		},
		{
			name: "sidecar leaderOnly and roles mutually exclusive",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.SidecarSpec{{
					AuxContainerSpec: v1.AuxContainerSpec{
						Name: "s1", Image: "ghcr.io/trusted/s:v1",
						LeaderOnly: true, Roles: []string{roleServing},
					},
				}}
			},
		},
		{
			name: "sidecar unknown role name",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.SidecarSpec{{
					AuxContainerSpec: v1.AuxContainerSpec{
						Name: "s1", Image: "ghcr.io/trusted/s:v1",
						Roles: []string{"nonexistent"},
					},
				}}
			},
		},
		{
			name: "volume with reserved name model-credentials",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.InferVolume{{
					Name: DefaultCredentialsVolumeName, MountPath: "/creds",
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				}}
			},
		},
		{
			name: "volume mounting under /run",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Volumes = []v1.InferVolume{{
					Name: "tmp", MountPath: "/run/secrets/token",
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				}}
			},
		},
		{
			name: "cross-list duplicate container name",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.InitContainers = []v1.InitContainerSpec{{Name: "helper", Image: "ghcr.io/trusted/h:v1"}}
				s.Spec.Sidecars = []v1.SidecarSpec{{AuxContainerSpec: v1.AuxContainerSpec{Name: "helper", Image: "ghcr.io/trusted/h:v1"}}}
			},
		},
		{
			name: "sidecar readyCheck with two handlers",
			mutate: func(s *v1.InferenceDeployment) {
				s.Spec.Sidecars = []v1.SidecarSpec{{
					AuxContainerSpec: v1.AuxContainerSpec{Name: "s1", Image: "ghcr.io/trusted/s:v1"},
					ReadyCheck: &v1.ReadyCheckSpec{
						TCPSocket: &v1.TCPSocketProbeSpec{Port: 9090},
						HTTPGet:   &v1.HTTPGetProbeSpec{Port: 9090},
					},
				}}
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

	// renderNativeSidecar enforces RunAsNonRoot=true, RestartPolicy=Always, and strips sensitive shared mounts.
	shared := sharedAuxiliaryVolumeMounts([]corev1.VolumeMount{
		{Name: DefaultShmVolumeName, MountPath: "/dev/shm"},
		{Name: DefaultCredentialsVolumeName, MountPath: DefaultCredentialsMountPath},
		{Name: DefaultModelVolumeName, MountPath: "/models", ReadOnly: false},
	})
	if len(shared) != 1 || shared[0].Name != DefaultModelVolumeName || !shared[0].ReadOnly {
		t.Fatalf("sharedAuxiliaryVolumeMounts = %+v, want only readOnly model-weights", shared)
	}
	rendered := renderNativeSidecar(&v1.SidecarSpec{AuxContainerSpec: v1.AuxContainerSpec{Name: "ok", Image: "img"}}, shared, nil)
	if rendered.SecurityContext == nil || rendered.SecurityContext.RunAsNonRoot == nil || !*rendered.SecurityContext.RunAsNonRoot {
		t.Fatalf("expected native sidecar to enforce RunAsNonRoot=true: %+v", rendered.SecurityContext)
	}
	if rendered.RestartPolicy == nil || *rendered.RestartPolicy != corev1.ContainerRestartPolicyAlways {
		t.Fatalf("expected native sidecar RestartPolicy=Always: %v", rendered.RestartPolicy)
	}
}

func TestReviewP1_DisaggregatedLWSServicesKEDACronAndHTTPRouteChunking(t *testing.T) {
	// 1. Disaggregated MultiNode LWS pool Service selects leader pods only; KEDA KV query uses role service.
	disagg := baseService()
	disagg.Spec.Roles = []v1.RoleSpec{
		{
			Name:        "prefill",
			Kind:        v1.RoleKindPrefill,
			Replicas:    1,
			Parallelism: &v1.ParallelismSpec{TP: 4},
			Resources:   testResourceList("nvidia.com/gpu", "2"),
			Autoscaling: &v1.AutoscalingSpec{
				MinReplicas:                    new(int32(1)),
				MaxReplicas:                    4,
				ScaleUpKVCacheThresholdPercent: 70,
			},
		},
		{
			Name:        "decode",
			Kind:        v1.RoleKindDecode,
			Replicas:    1,
			Parallelism: &v1.ParallelismSpec{TP: 2},
			Resources:   testResourceList("nvidia.com/gpu", "2"),
		},
		{
			Name:     "pd-router",
			Kind:     v1.RoleKindRouter,
			Replicas: 2,
		},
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
		case roleServiceName(disagg.Name, "prefill"):
			prefillSvc = s
		case roleServiceName(disagg.Name, "decode"):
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
	if !strings.Contains(metaMap["query"].(string), roleServiceName(disagg.Name, "prefill")) {
		t.Fatalf("prefill KEDA KV query must target %s, got %q", roleServiceName(disagg.Name, "prefill"), metaMap["query"])
	}
	// PDBs include prefill, decode, and pd-router.
	if len(plan.PDBs) != 3 {
		t.Fatalf("expected 3 PDBs (prefill, decode, pd-router), got %d", len(plan.PDBs))
	}

	// 2. Scale-to-zero (HTTPScaledObject) suppresses conflicting roleServing ScaledObject.
	s2z := baseService()
	s2z.Spec.Roles[0].Autoscaling = &v1.AutoscalingSpec{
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
