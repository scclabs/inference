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
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// indexedCacheClient mirrors controller-runtime CacheReader.List by serving
// exact FieldSelector queries directly from client-go's O(1) tools/cache.Indexer
// (since fake.Client scans tracker.List in O(N) even when WithIndex is set).
type indexedCacheClient struct {
	client.Client
	indexers map[string]toolscache.Indexer
}

func newIndexedCacheClient(c client.Client, field string, objs []client.Object, extract client.IndexerFunc) client.Client {
	idx := toolscache.NewIndexer(toolscache.MetaNamespaceKeyFunc, toolscache.Indexers{
		field: func(obj any) ([]string, error) {
			return extract(obj.(client.Object)), nil
		},
	})
	for _, o := range objs {
		_ = idx.Add(o)
	}
	return &indexedCacheClient{
		Client:   c,
		indexers: map[string]toolscache.Indexer{field: idx},
	}
}

func (ic *indexedCacheClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	var lo client.ListOptions
	lo.ApplyOptions(opts)
	if lo.FieldSelector != nil {
		reqs := lo.FieldSelector.Requirements()
		if len(reqs) == 1 {
			if idx, ok := ic.indexers[reqs[0].Field]; ok {
				items, err := idx.ByIndex(reqs[0].Field, reqs[0].Value)
				if err != nil {
					return err
				}
				switch typed := list.(type) {
				case *v1.InferenceDeploymentList:
					typed.Items = make([]v1.InferenceDeployment, 0, len(items))
					for _, it := range items {
						typed.Items = append(typed.Items, *it.(*v1.InferenceDeployment))
					}
					return nil
				}
			}
		}
	}
	return ic.Client.List(ctx, list, opts...)
}

func benchScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(v1.AddToScheme(s))
	return s
}

func makeBenchInferenceDeployments(n int) []client.Object {
	objs := make([]client.Object, n)
	for i := range n {
		flavor := fmt.Sprintf("flavor-%d", i%100)
		if i < 5 {
			flavor = "flavor-target"
		}
		objs[i] = &v1.InferenceDeployment{
			ObjectMeta: metav1.ObjectMeta{
				Name:      fmt.Sprintf("svc-%d", i),
				Namespace: fmt.Sprintf("ns-%d", i%50),
			},
			Spec: v1.InferenceDeploymentSpec{
				FlavorRef: &v1.TypedObjectRef{Name: flavor},
				Engine:    v1.InferEngineSpec{Image: "vllm/vllm-openai:v0.9.2"},
				Roles:     []v1.RoleSpec{{Name: "serving", Kind: v1.RoleKindServing, Replicas: 1}},
			},
		}
	}
	return objs
}

func BenchmarkServicesForInstanceType_100(b *testing.B) {
	benchmarkServicesForInstanceType(b, 100)
}

func BenchmarkServicesForInstanceType_10000(b *testing.B) {
	benchmarkServicesForInstanceType(b, 10000)
}

func benchmarkServicesForInstanceType(b *testing.B, n int) {
	s := benchScheme()
	objs := makeBenchInferenceDeployments(n)
	fc := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(objs...).
		WithIndex(&v1.InferenceDeployment{}, flavorRefIndex, indexInferenceDeploymentFlavor).
		Build()
	c := newIndexedCacheClient(fc, flavorRefIndex, objs, indexInferenceDeploymentFlavor)
	r := &InferenceDeploymentReconciler{Client: c, Scheme: s}
	ctx := context.Background()
	flavor := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "flavor-target"}}

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		reqs := r.servicesForFlavor(ctx, flavor)
		if len(reqs) != 5 {
			b.Fatalf("got %d requests, want 5", len(reqs))
		}
	}
}

func BenchmarkEqualServiceStatus(b *testing.B) {
	now := metav1.NewTime(time.Unix(1700000000, 0))
	a := &v1.InferenceDeploymentStatus{
		Phase:              v1.DeploymentPhaseReady,
		ObservedGeneration: 12,
		ActiveModelDigest:  "sha256:abcdef",
		InferencePoolName:  "ipool-qwen3",
		EPPServiceEndpoint: "qwen3-epp.default.svc:9002",
		ReadyReplicas:      4,
		DesiredReplicas:    4,
		ReadySince:         &now,
		Conditions: []metav1.Condition{
			{Type: "CacheReady", Status: metav1.ConditionTrue, Reason: "ModelReady", LastTransitionTime: now},
			{Type: "InferencePoolReady", Status: metav1.ConditionTrue, Reason: "InferencePoolSynced", LastTransitionTime: now},
		},
	}
	c := a.DeepCopy()

	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if !equalServiceStatus(a, c) {
			b.Fatal("expected equal")
		}
	}
}

func BenchmarkCacheTransformPods_100(b *testing.B) {
	benchmarkCacheTransformPods(b, 100)
}

func BenchmarkCacheTransformPods_10000(b *testing.B) {
	benchmarkCacheTransformPods(b, 10000)
}

func makeHeavyPod(i int) *corev1.Pod {
	bigVal := strings.Repeat("x", 256)
	envs := make([]corev1.EnvVar, 20)
	for j := range envs {
		envs[j] = corev1.EnvVar{Name: fmt.Sprintf("ENV_%d", j), Value: bigVal}
	}
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      fmt.Sprintf("pod-%d", i),
			Namespace: fmt.Sprintf("ns-%d", i%50),
			Labels: map[string]string{
				v1.LabelManagedBy:  v1.ManagedBy,
				v1.LabelDeployment: fmt.Sprintf("svc-%d", i%100),
				v1.LabelRole:       "serving",
			},
			Annotations: map[string]string{
				"kubectl.kubernetes.io/last-applied-configuration": strings.Repeat("y", 2048),
			},
			ManagedFields: []metav1.ManagedFieldsEntry{
				{Manager: "kube-controller-manager", Operation: metav1.ManagedFieldsOperationUpdate},
				{Manager: "kubelet", Operation: metav1.ManagedFieldsOperationUpdate},
			},
		},
		Spec: corev1.PodSpec{
			NodeName: "gpu-node-01",
			Containers: []corev1.Container{{
				Name:  "engine",
				Image: "vllm/vllm-openai:v0.9.2",
				Args:  []string{"--model=/models", "--tensor-parallel-size=8"},
				Env:   envs,
			}},
		},
		Status: corev1.PodStatus{
			Phase:  corev1.PodRunning,
			PodIP:  "10.0.0.1",
			HostIP: "192.168.1.1",
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue, Message: bigVal},
			},
			ContainerStatuses: []corev1.ContainerStatus{
				{Name: "engine", Ready: true, ImageID: "docker-pullable://" + bigVal},
			},
		},
	}
}

func benchmarkCacheTransformPods(b *testing.B, n int) {
	opts := CacheOptions(CacheConfig{EnableNodeCache: true})
	transform := opts.DefaultTransform
	wantType := reflect.TypeFor[*corev1.Pod]()
	for obj, byObj := range opts.ByObject {
		if reflect.TypeOf(obj) == wantType && byObj.Transform != nil {
			transform = byObj.Transform
			break
		}
	}

	pods := make([]*corev1.Pod, n)
	var rawTotal, strippedTotal int64
	for i := range n {
		pods[i] = makeHeavyPod(i)
		rawBytes, _ := json.Marshal(pods[i])
		rawTotal += int64(len(rawBytes))
		if transform != nil {
			cp := pods[i].DeepCopy()
			out, _ := transform(cp)
			strippedBytes, _ := json.Marshal(out)
			strippedTotal += int64(len(strippedBytes))
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		retained := make([]*corev1.Pod, n)
		for i := range n {
			p := pods[i].DeepCopy()
			if transform != nil {
				out, err := transform(p)
				if err != nil {
					b.Fatal(err)
				}
				p = out.(*corev1.Pod)
			}
			retained[i] = p
		}
		_ = retained
	}
	b.StopTimer()
	if strippedTotal > 0 {
		b.ReportMetric(float64(rawTotal)/float64(n), "raw-B/pod")
		b.ReportMetric(float64(strippedTotal)/float64(n), "cached-B/pod")
	}
}
