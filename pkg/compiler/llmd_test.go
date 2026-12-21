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
	"testing"

	rbacv1 "k8s.io/api/rbac/v1"
)

// TestEPPArgsMatchDefaultImageFlags pins the EPP container args to the flag
// names of the DefaultEPPImage (epp:v1.5.0) runner, cmd/epp/runner/runner.go,
// which parses with pflag. pflag rejects single-dash long names
// ("-pool-name: unknown shorthand flag 'p'"), so every long option uses "--".
// Any drift here yields CrashLoopBackOff (see issues #43 and #49).
func TestEPPArgsMatchDefaultImageFlags(t *testing.T) {
	svc := baseService()
	dep := RenderEPPDeployment(svc)
	if len(dep.Spec.Template.Spec.Containers) != 1 {
		t.Fatalf("containers = %d, want 1", len(dep.Spec.Template.Spec.Containers))
	}
	c := dep.Spec.Template.Spec.Containers[0]
	if want := "registry.k8s.io/gateway-api-inference-extension/epp:v1.5.0"; c.Image != want {
		t.Fatalf("image = %q, want %q", c.Image, want)
	}

	want := []string{
		"--pool-name=" + InferencePoolName(svc.Name),
		"--pool-namespace=" + svc.Namespace,
		"--pool-group=inference.networking.k8s.io",
		"--grpc-port=9002",
		"--grpc-health-port=9003",
		"--metrics-endpoint-auth=false",
		"--tracing=false",
	}
	if !slices.Equal(c.Args, want) {
		t.Fatalf("EPP args = %v, want %v", c.Args, want)
	}
	if got := dep.Spec.Template.Spec.ServiceAccountName; got != EPPName(svc.Name) {
		t.Fatalf("serviceAccountName = %q, want %q", got, EPPName(svc.Name))
	}
}

// TestEPPRBACIsNamespacedReadOnly checks that the EPP Role grants only read verbs in
// the InferenceDeployment namespace and that the RoleBinding targets the EPP ServiceAccount.
func TestEPPRBACIsNamespacedReadOnly(t *testing.T) {
	svc := baseService()
	sa := RenderEPPServiceAccount(svc)
	role := RenderEPPRole(svc)
	rb := RenderEPPRoleBinding(svc)

	if sa.Name != EPPName(svc.Name) || sa.Namespace != svc.Namespace {
		t.Fatalf("ServiceAccount = %s/%s", sa.Namespace, sa.Name)
	}
	if role.Namespace != svc.Namespace || rb.Namespace != svc.Namespace {
		t.Fatalf("Role/RoleBinding must be namespaced to %s", svc.Namespace)
	}
	for _, r := range role.Rules {
		for _, verb := range r.Verbs {
			if verb != "get" && verb != "list" && verb != "watch" {
				t.Errorf("Role rule %v grants non-read verb %q", r.Resources, verb)
			}
		}
	}
	wantPool := rbacv1.PolicyRule{APIGroups: []string{"inference.networking.k8s.io"}, Resources: []string{"inferencepools"}, Verbs: []string{"get", "list", "watch"}}
	if !containsRule(role.Rules, wantPool) {
		t.Errorf("Role lacks read access to inferencepools: %+v", role.Rules)
	}
	if len(rb.Subjects) != 1 || rb.Subjects[0].Kind != rbacv1.ServiceAccountKind || rb.Subjects[0].Name != sa.Name || rb.Subjects[0].Namespace != sa.Namespace {
		t.Errorf("RoleBinding subjects = %+v, want ServiceAccount %s", rb.Subjects, sa.Name)
	}
	if rb.RoleRef.Kind != "Role" || rb.RoleRef.Name != role.Name || rb.RoleRef.APIGroup != rbacv1.GroupName {
		t.Errorf("RoleBinding roleRef = %+v", rb.RoleRef)
	}
}

func containsRule(rules []rbacv1.PolicyRule, want rbacv1.PolicyRule) bool {
	for _, r := range rules {
		if slices.Equal(r.APIGroups, want.APIGroups) && slices.Equal(r.Resources, want.Resources) && slices.Equal(r.Verbs, want.Verbs) {
			return true
		}
	}
	return false
}
