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
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func testResourceList(kv ...string) corev1.ResourceList {
	out := make(corev1.ResourceList, len(kv)/2)
	for i := 0; i+1 < len(kv); i += 2 {
		out[corev1.ResourceName(kv[i])] = resource.MustParse(kv[i+1])
	}
	return out
}

func testCompileDeployments(t *testing.T, svc *v1.InferenceDeployment, mount ModelMountSpec, opts RenderOptions) []*appsv1.Deployment {
	t.Helper()
	plans := BuildRolePlans(svc)
	rev := RevisionHash(svc)
	deps, _, err := renderWorkloadsFromPlans(svc, plans, mount, rev, opts, true, false, nil)
	if err != nil {
		t.Fatalf("renderWorkloadsFromPlans: %v", err)
	}
	return deps
}

func testCompileLWS(t *testing.T, svc *v1.InferenceDeployment, mount ModelMountSpec) *unstructured.Unstructured {
	t.Helper()
	plans := BuildRolePlans(svc)
	rev := RevisionHash(svc)
	_, lwsList, err := renderWorkloadsFromPlans(svc, plans, mount, rev, RenderOptions{}, true, false, nil)
	if err != nil {
		t.Fatalf("renderWorkloadsFromPlans: %v", err)
	}
	if len(lwsList) == 0 {
		t.Fatalf("expected at least 1 LeaderWorkerSet for %s", svc.Name)
	}
	u, err := lwsList[0].ToUnstructured()
	if err != nil {
		t.Fatalf("LeaderWorkerSet.ToUnstructured: %v", err)
	}
	return u
}

func testRenderServingService(svc *v1.InferenceDeployment) *corev1.Service {
	return renderServingService(svc, BuildRolePlans(svc), RevisionHash(svc), RenderOptions{})
}

func testRenderInferencePool(svc *v1.InferenceDeployment, mode v1.EPPMode) *unstructured.Unstructured {
	return renderInferencePool(svc, BuildRolePlans(svc), mode)
}

func testRenderNetworkPolicy(svc *v1.InferenceDeployment) *networkingv1.NetworkPolicy {
	plans := BuildRolePlans(svc)
	return renderWorkerNetworkPolicy(svc, plans)
}

func testRenderEPPDeployment(svc *v1.InferenceDeployment) *appsv1.Deployment {
	return renderEPPDeployment(svc, RevisionHash(svc), RenderOptions{}, false)
}

func testRenderEPPRBAC(svc *v1.InferenceDeployment) (*corev1.ServiceAccount, *rbacv1.Role, *rbacv1.RoleBinding) {
	rev := RevisionHash(svc)
	return renderEPPServiceAccount(svc, rev, RenderOptions{}),
		renderEPPRole(svc, rev, RenderOptions{}),
		renderEPPRoleBinding(svc, rev, RenderOptions{})
}
