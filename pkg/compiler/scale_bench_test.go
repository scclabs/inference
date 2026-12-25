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
	"testing"

	corev1 "k8s.io/api/core/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func makeBenchServices(n int) []*v1.InferenceDeployment {
	svcs := make([]*v1.InferenceDeployment, n)
	for i := range n {
		svc := baseService()
		svc.Name = fmt.Sprintf("bench-svc-%d", i)
		svc.Namespace = fmt.Sprintf("ns-%d", i%50)
		svc.Spec.Engine.ExtraArgs = []string{"--enable-prefix-caching", "--max-num-seqs=128"}
		svcs[i] = svc
	}
	return svcs
}

func makeBenchMultiNodeServices(n int) []*v1.InferenceDeployment {
	svcs := make([]*v1.InferenceDeployment, n)
	for i := range n {
		svc := baseService()
		svc.Name = fmt.Sprintf("bench-mn-%d", i)
		svc.Namespace = fmt.Sprintf("ns-%d", i%50)
		svc.Spec.Roles[0].WorkloadMode = v1.RoleWorkloadMultiNode
		svc.Spec.Roles[0].Parallelism = &v1.ParallelismSpec{TP: 8, PP: 2}
		svc.Spec.Roles[0].Resources = testResourceList(
			"cpu", "64",
			"memory", "256Gi",
			"nvidia.com/gpu", "8",
			"rdma/hca", "1",
		)
		svc.Spec.Engine.Env = []corev1.EnvVar{{Name: "HF_HOME", Value: "/models/.hf"}}
		svcs[i] = svc
	}
	return svcs
}

func BenchmarkRenderFullServiceStack_100(b *testing.B) {
	benchmarkRenderFullServiceStack(b, 100)
}

func BenchmarkRenderFullServiceStack_10000(b *testing.B) {
	benchmarkRenderFullServiceStack(b, 10000)
}

func benchmarkRenderFullServiceStack(b *testing.B, n int) {
	svcs := makeBenchServices(n)
	in := CompileInput{
		ModelMount:       ModelMountSpec{PVCName: "model-cache-pvc", SubPath: "sha256/abc", MountPath: "/models"},
		DefaultEPPMode:   v1.EPPModeDedicated,
		PlanFingerprint:  "0123456789abcdef0123456789abcdef",
		IncludeWorkloads: true,
		EnableGateway:    true,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for _, svc := range svcs {
			plan, err := Compile(svc, in)
			if err != nil {
				b.Fatal(err)
			}
			_ = plan
		}
	}
}

func BenchmarkRenderLeaderWorkerSet_100(b *testing.B) {
	benchmarkRenderLeaderWorkerSet(b, 100)
}

func BenchmarkRenderLeaderWorkerSet_10000(b *testing.B) {
	benchmarkRenderLeaderWorkerSet(b, 10000)
}

func benchmarkRenderLeaderWorkerSet(b *testing.B, n int) {
	svcs := makeBenchMultiNodeServices(n)
	mount := ModelMountSpec{PVCName: "model-cache-pvc", SubPath: "sha256/abc", MountPath: "/models"}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		for _, svc := range svcs {
			plans := BuildRolePlans(svc)
			_, lwsList, err := renderWorkloadsFromPlans(svc, plans, mount, RevisionHash(svc), RenderOptions{}, true, false, nil)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := lwsList[0].MarshalApplyJSON(); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func BenchmarkWorkloadLabels(b *testing.B) {
	svc := baseService()
	svc.Spec.Engine.ExtraArgs = []string{"--enable-prefix-caching", "--max-num-seqs=128"}
	svc.Labels[v1.LabelQueueName] = "q1"
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_ = workloadLabels(svc, roleServing)
	}
}

func BenchmarkRevisionHash(b *testing.B) {
	svc := baseService()
	svc.Spec.Engine.ExtraArgs = []string{"--enable-prefix-caching", "--max-num-seqs=128"}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		_ = RevisionHash(svc)
	}
}
