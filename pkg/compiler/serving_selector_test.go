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
	"encoding/json"
	"testing"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// podTemplate is one rendered Pod template label set and whether user traffic should reach it.
type podTemplate struct {
	name       string
	labels     map[string]string
	servesUser bool
}

func selectorMatches(selector, labels map[string]string) bool {
	if len(selector) == 0 {
		return false
	}
	for k, v := range selector {
		if labels[k] != v {
			return false
		}
	}
	return true
}

// renderedPodTemplates collects every Pod template label set rendered for svc: Deployment
// templates (SingleNode, Disaggregated, Worker, Router), LeaderWorkerSet leader/worker
// templates (MultiNode), and the EPP Deployment template.
func renderedPodTemplates(t *testing.T, svc *v1.InferenceDeployment) []podTemplate {
	t.Helper()
	mount := ModelMountSpec{PVCName: "model-cache-pvc", MountPath: "/models"}
	plans := BuildRolePlans(svc)
	servesByWorkload := make(map[string]bool, len(plans))
	for _, rp := range plans {
		servesByWorkload[rp.WorkloadName] = rp.ServesTraffic
	}
	deps, lwsList, err := renderWorkloadsFromPlans(svc, plans, mount, RevisionHash(svc), RenderOptions{}, true, false, nil)
	if err != nil {
		t.Fatalf("renderWorkloadsFromPlans: %v", err)
	}
	var out []podTemplate
	for _, d := range deps {
		out = append(out, podTemplate{
			name:       "deployment/" + d.Name,
			labels:     d.Spec.Template.Labels,
			servesUser: servesByWorkload[d.Name],
		})
	}
	out = append(out, podTemplate{
		name:   "deployment/" + EPPName(svc.Name),
		labels: testRenderEPPDeployment(svc).Spec.Template.Labels,
	})
	for _, lws := range lwsList {
		u, err := lws.ToUnstructured()
		if err != nil {
			t.Fatalf("LeaderWorkerSet.ToUnstructured: %v", err)
		}
		for name, l := range lwsTemplateLabels(t, u) {
			out = append(out, podTemplate{
				name:       "lws/" + lws.Name + "/" + name,
				labels:     l,
				servesUser: servesByWorkload[lws.Name] && name == "leader",
			})
		}
	}
	return out
}

// lwsTemplateLabels reads the leader and worker template labels. The LWS object holds
// map[string]string values that are not map[string]any, so it round-trips through JSON
// the same way the API server would see it.
func lwsTemplateLabels(t *testing.T, lws *unstructured.Unstructured) map[string]map[string]string {
	t.Helper()
	raw, err := json.Marshal(lws.Object)
	if err != nil {
		t.Fatalf("marshal LeaderWorkerSet: %v", err)
	}
	var doc struct {
		Spec struct {
			LeaderWorkerTemplate struct {
				LeaderTemplate struct {
					Metadata struct {
						Labels map[string]string `json:"labels"`
					} `json:"metadata"`
				} `json:"leaderTemplate"`
				WorkerTemplate struct {
					Metadata struct {
						Labels map[string]string `json:"labels"`
					} `json:"metadata"`
				} `json:"workerTemplate"`
			} `json:"leaderWorkerTemplate"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("unmarshal LeaderWorkerSet: %v", err)
	}
	lwt := doc.Spec.LeaderWorkerTemplate
	return map[string]map[string]string{
		"leader": lwt.LeaderTemplate.Metadata.Labels,
		"worker": lwt.WorkerTemplate.Metadata.Labels,
	}
}

// TestUserServiceAndPoolSelectServingPods asserts, for SingleNode (with canary), MultiNode, and
// Disaggregated topologies, that the user-facing Service and InferencePool selectors match every
// rendered serving Pod template and neither the canary nor the EPP template.
func TestUserServiceAndPoolSelectServingPods(t *testing.T) {
	type tc struct {
		name   string
		mutate func(svc *v1.InferenceDeployment)
	}
	cases := []tc{
		{
			name: "SingleNode",
			mutate: func(svc *v1.InferenceDeployment) {
				svc.Spec.Roles[0].WorkloadMode = v1.RoleWorkloadSingleNode
				svc.Spec.Rollout = &v1.RolloutSpec{MaxSurge: 1}
			},
		},
		{
			name: "MultiNode",
			mutate: func(svc *v1.InferenceDeployment) {
				svc.Spec.Roles[0].WorkloadMode = v1.RoleWorkloadMultiNode
				svc.Spec.Roles[0].Parallelism = &v1.ParallelismSpec{TP: 4, PP: 2}
				svc.Spec.Roles[0].Resources["nvidia.com/gpu"] = resource.MustParse("4")
			},
		},
		{
			name: "Disaggregated without router (decode entry)",
			mutate: func(svc *v1.InferenceDeployment) {
				svc.Spec.Autoscaling = nil
				svc.Spec.Roles = []v1.RoleSpec{
					{
						Name:        "prefill",
						Kind:        v1.RoleKindPrefill,
						Replicas:    1,
						Parallelism: &v1.ParallelismSpec{TP: 2},
						Resources:   testResourceList("cpu", "16", "memory", "64Gi", "nvidia.com/gpu", "2"),
					},
					{
						Name:        "decode",
						Kind:        v1.RoleKindDecode,
						Replicas:    1,
						Parallelism: &v1.ParallelismSpec{TP: 2},
						Resources:   testResourceList("cpu", "16", "memory", "64Gi", "nvidia.com/gpu", "2"),
					},
				}
			},
		},
		{
			name: "Disaggregated with dedicated PD router",
			mutate: func(svc *v1.InferenceDeployment) {
				svc.Spec.Autoscaling = nil
				svc.Spec.Roles = []v1.RoleSpec{
					{
						Name:        "prefill",
						Kind:        v1.RoleKindPrefill,
						Replicas:    1,
						Parallelism: &v1.ParallelismSpec{TP: 2},
						Resources:   testResourceList("cpu", "16", "memory", "64Gi", "nvidia.com/gpu", "2"),
					},
					{
						Name:        "decode",
						Kind:        v1.RoleKindDecode,
						Replicas:    1,
						Parallelism: &v1.ParallelismSpec{TP: 2},
						Resources:   testResourceList("cpu", "16", "memory", "64Gi", "nvidia.com/gpu", "2"),
					},
					{
						Name:     "router",
						Kind:     v1.RoleKindRouter,
						Replicas: 1,
					},
				}
			},
		},
		{
			name: "Serving with auxiliary Worker role",
			mutate: func(svc *v1.InferenceDeployment) {
				svc.Spec.Autoscaling = nil
				svc.Spec.Roles = []v1.RoleSpec{
					{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1},
					{Name: "encoder", Kind: v1.RoleKindWorker, Replicas: 1},
				}
			},
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			svc := baseService()
			c.mutate(svc)

			serviceSel := testRenderServingService(svc).Spec.Selector
			poolSel, _, err := unstructured.NestedStringMap(testRenderInferencePool(svc, v1.EPPModeDedicated).Object, "spec", "selector", "matchLabels")
			if err != nil {
				t.Fatalf("InferencePool matchLabels: %v", err)
			}

			templates := renderedPodTemplates(t, svc)
			matchedService, matchedPool := 0, 0
			for _, pt := range templates {
				gotService := selectorMatches(serviceSel, pt.labels)
				gotPool := selectorMatches(poolSel, pt.labels)
				if pt.servesUser {
					if !gotService {
						t.Errorf("Service selector %v does not match %s labels %v", serviceSel, pt.name, pt.labels)
					}
					if !gotPool {
						t.Errorf("InferencePool selector %v does not match %s labels %v", poolSel, pt.name, pt.labels)
					}
				} else {
					if gotService {
						t.Errorf("Service selector %v must not match %s labels %v", serviceSel, pt.name, pt.labels)
					}
					if gotPool {
						t.Errorf("InferencePool selector %v must not match %s labels %v", poolSel, pt.name, pt.labels)
					}
				}
				if gotService {
					matchedService++
				}
				if gotPool {
					matchedPool++
				}
			}
			if matchedService == 0 || matchedPool == 0 {
				t.Fatalf("no rendered Pod template matched: service=%d pool=%d", matchedService, matchedPool)
			}
		})
	}
}
