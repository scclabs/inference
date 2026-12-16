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
	"reflect"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

// Only Pod events that reflect workload health, fault isolation, or disruption reach the queue.
var _ = Describe("Pod watch filtering", func() {
	podWith := func(service, role string, phase corev1.PodPhase) *corev1.Pod {
		labels := map[string]string{v1.LabelRole: role}
		if service != "" {
			labels[v1.LabelService] = service
		}
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod", Namespace: "default", Labels: labels},
			Status:     corev1.PodStatus{Phase: phase},
		}
	}

	Describe("predicate", func() {
		p := workloadPodPredicate(nil)

		It("admits workload-role Pods on create and delete", func() {
			for _, role := range []string{"serving", "canary", "prefill", "decode", "pd-router"} {
				pod := podWith("svc", role, corev1.PodPending)
				Expect(p.Create(event.CreateEvent{Object: pod})).To(BeTrue(), "create %s", role)
				Expect(p.Delete(event.DeleteEvent{Object: pod})).To(BeTrue(), "delete %s", role)
			}
		})

		It("drops EPP Pods", func() {
			pod := podWith("svc", "epp", corev1.PodRunning)
			Expect(p.Create(event.CreateEvent{Object: pod})).To(BeFalse())
			Expect(p.Delete(event.DeleteEvent{Object: pod})).To(BeFalse())
			Expect(p.Update(event.UpdateEvent{
				ObjectOld: podWith("svc", "epp", corev1.PodPending),
				ObjectNew: pod,
			})).To(BeFalse())
		})

		It("drops Pods without the service label", func() {
			pod := podWith("", "serving", corev1.PodRunning)
			Expect(p.Create(event.CreateEvent{Object: pod})).To(BeFalse())
			Expect(p.Delete(event.DeleteEvent{Object: pod})).To(BeFalse())
		})

		It("admits an update only when the phase changes", func() {
			Expect(p.Update(event.UpdateEvent{
				ObjectOld: podWith("svc", "serving", corev1.PodPending),
				ObjectNew: podWith("svc", "serving", corev1.PodRunning),
			})).To(BeTrue())

			oldPod := podWith("svc", "serving", corev1.PodRunning)
			newPod := oldPod.DeepCopy()
			newPod.Labels["example.com/label"] = "changed"
			newPod.Annotations = map[string]string{"example.com/annotation": "changed"}
			Expect(p.Update(event.UpdateEvent{ObjectOld: oldPod, ObjectNew: newPod})).To(BeFalse(),
				"label and annotation noise must not queue a reconcile")
		})
	})

	Describe("request mapping", func() {
		r := &InferenceServiceReconciler{}

		It("maps a Pod to the InferenceService named by its service label", func() {
			requests := r.servicesForPod(ctx, podWith("my-svc", "serving", corev1.PodRunning))
			Expect(requests).To(HaveLen(1))
			Expect(requests[0].Namespace).To(Equal("default"))
			Expect(requests[0].Name).To(Equal("my-svc"))
		})

		It("maps nothing for a Pod without the service label", func() {
			Expect(r.servicesForPod(ctx, podWith("", "serving", corev1.PodRunning))).To(BeEmpty())
		})
	})

	Describe("cache configuration", func() {
		It("limits managed workload informers by managed-by label and strips heavy fields", func() {
			opts := CacheOptions(CacheConfig{EnableNodeCache: true})
			Expect(opts.DefaultTransform).NotTo(BeNil())

			findByType := func(target client.Object) (cache.ByObject, bool) {
				wantType := reflect.TypeOf(target)
				for obj, cfg := range opts.ByObject {
					if reflect.TypeOf(obj) == wantType {
						return cfg, true
					}
				}
				return cache.ByObject{}, false
			}

			for _, key := range []client.Object{&corev1.Pod{}, &appsv1.Deployment{}, &corev1.Service{}, &corev1.ConfigMap{}} {
				matched, found := findByType(key)
				Expect(found).To(BeTrue(), "expected ByObject entry for %T", key)
				Expect(matched.Label).NotTo(BeNil())
				Expect(matched.Label.Matches(labels.Set{v1.LabelManagedBy: v1.ManagedBy})).To(BeTrue())
				Expect(matched.Label.Matches(labels.Set{v1.LabelManagedBy: "Helm"})).To(BeFalse())
				Expect(matched.Label.Matches(labels.Set{})).To(BeFalse())
				Expect(matched.Label.Matches(labels.Set{"app": "other"})).To(BeFalse())
				Expect(matched.Transform).NotTo(BeNil())
			}

			// Heavy Pod Spec containers are stripped while Phase, NodeName, ContainerStatuses, and Labels stay.
			podCfg, ok := findByType(&corev1.Pod{})
			Expect(ok).To(BeTrue())
			pod := makeHeavyPod(1)
			out, err := podCfg.Transform(pod)
			Expect(err).NotTo(HaveOccurred())
			stripped := out.(*corev1.Pod)
			Expect(stripped.Spec.Containers).To(BeEmpty())
			Expect(stripped.ManagedFields).To(BeEmpty())
			Expect(stripped.Status.Phase).To(Equal(corev1.PodRunning))
			Expect(stripped.Labels).To(HaveKeyWithValue(v1.LabelService, "svc-1"))
		})

		It("leaves CRD objects unfiltered by label selector", func() {
			opts := CacheOptions(CacheConfig{EnableNodeCache: true})
			for obj := range opts.ByObject {
				switch obj.(type) {
				case *v1.InferenceService, *v1.LoRABinding, *v1.ModelRoute, *v1.RolloutChannel:
					Fail("CRD objects must not be filtered by label selector in default CacheOptions")
				}
			}
			Expect(opts.ByObject).To(HaveLen(8), "Pod, Deployment, Service, ConfigMap, PDB, NetworkPolicy, EndpointSlice, and stripped Node are configured")
		})
	})
})
