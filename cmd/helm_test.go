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

package main

import (
	"bytes"
	"errors"
	"flag"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
)

type renderedHelmBundle struct {
	deployment  *appsv1.Deployment
	configMap   *corev1.ConfigMap
	clusterRole *rbacv1.ClusterRole
	roles       []*rbacv1.Role
}

func renderHelmChart(t *testing.T, extraArgs ...string) renderedHelmBundle {
	t.Helper()
	helmBin, err := exec.LookPath("helm")
	if err != nil {
		t.Skip("helm binary not installed in PATH")
	}

	chartDir := filepath.Join("..", "charts", "inference")
	args := append([]string{"template", "inference", chartDir, "--namespace", "inference-system"}, extraArgs...)
	out, err := exec.Command(helmBin, args...).CombinedOutput()
	if err != nil {
		t.Fatalf("helm %s failed: %v\n%s", strings.Join(args, " "), err, string(out))
	}

	var bundle renderedHelmBundle
	dec := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(out), 4096)
	for {
		u := &unstructured.Unstructured{}
		err := dec.Decode(&u.Object)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("decode helm YAML document: %v", err)
		}
		if len(u.Object) == 0 {
			continue
		}
		switch u.GetKind() {
		case "Deployment":
			var dep appsv1.Deployment
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &dep); err != nil {
				t.Fatalf("convert Deployment: %v", err)
			}
			bundle.deployment = &dep
		case "ConfigMap":
			var cm corev1.ConfigMap
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &cm); err != nil {
				t.Fatalf("convert ConfigMap: %v", err)
			}
			bundle.configMap = &cm
		case "ClusterRole":
			var cr rbacv1.ClusterRole
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &cr); err != nil {
				t.Fatalf("convert ClusterRole: %v", err)
			}
			bundle.clusterRole = &cr
		case "Role":
			var role rbacv1.Role
			if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, &role); err != nil {
				t.Fatalf("convert Role: %v", err)
			}
			bundle.roles = append(bundle.roles, &role)
		}
	}
	return bundle
}

func hasPolicyResource(rules []rbacv1.PolicyRule, apiGroup, resource string) bool {
	for _, r := range rules {
		if slices.Contains(r.APIGroups, apiGroup) && slices.Contains(r.Resources, resource) {
			return true
		}
	}
	return false
}

func parseRenderedConfigMap(t *testing.T, cm *corev1.ConfigMap) managerConfig {
	t.Helper()
	if cm == nil {
		t.Fatal("rendered ConfigMap is nil")
	}
	raw, ok := cm.Data["config.yaml"]
	if !ok {
		t.Fatal("rendered ConfigMap missing config.yaml key")
	}
	cfgPath := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatalf("write rendered config.yaml: %v", err)
	}
	fs := flag.NewFlagSet("helm-rendered", flag.ContinueOnError)
	cfg := defaultManagerConfig()
	var unused string
	bindFlags(fs, &cfg, &unused)
	loaded, err := loadConfigFileWithFlagOverrides(cfgPath, fs)
	if err != nil {
		t.Fatalf("strict parse of rendered config.yaml failed: %v\n%s", err, raw)
	}
	if err := validateManagerConfig(loaded); err != nil {
		t.Fatalf("validate rendered config.yaml failed: %v", err)
	}
	return loaded
}

func TestHelmChartEPPServiceAccountFlagAndRBACOmission(t *testing.T) {
	t.Run("default values keep EPP RBAC and omit --epp-service-account flag", func(t *testing.T) {
		bundle := renderHelmChart(t)
		if bundle.deployment == nil || bundle.clusterRole == nil {
			t.Fatalf("expected Deployment and ClusterRole, got dep=%v cr=%v", bundle.deployment, bundle.clusterRole)
		}
		for _, arg := range bundle.deployment.Spec.Template.Spec.Containers[0].Args {
			if strings.HasPrefix(arg, "--epp-service-account") {
				t.Fatalf("unexpected --epp-service-account flag in default Deployment args: %v",
					bundle.deployment.Spec.Template.Spec.Containers[0].Args)
			}
		}
		if !hasPolicyResource(bundle.clusterRole.Rules, "", "serviceaccounts") {
			t.Fatal("default ClusterRole missing core serviceaccounts rule")
		}
		if !hasPolicyResource(bundle.clusterRole.Rules, "rbac.authorization.k8s.io", "roles") ||
			!hasPolicyResource(bundle.clusterRole.Rules, "rbac.authorization.k8s.io", "rolebindings") {
			t.Fatal("default ClusterRole missing rbac.authorization.k8s.io roles/rolebindings rule")
		}
		cfg := parseRenderedConfigMap(t, bundle.configMap)
		if cfg.EPPServiceAccountName != "" {
			t.Fatalf("default config.yaml eppServiceAccountName = %q, want empty", cfg.EPPServiceAccountName)
		}
	})

	t.Run("epp.serviceAccountName passes CLI flag and omits EPP RBAC in ClusterRole", func(t *testing.T) {
		bundle := renderHelmChart(t, "--set", "epp.serviceAccountName=custom-epp-viewer")
		if bundle.deployment == nil || bundle.clusterRole == nil {
			t.Fatalf("expected Deployment and ClusterRole, got dep=%v cr=%v", bundle.deployment, bundle.clusterRole)
		}
		args := bundle.deployment.Spec.Template.Spec.Containers[0].Args
		if !slices.Contains(args, "--epp-service-account=custom-epp-viewer") {
			t.Fatalf("Deployment args %v missing --epp-service-account=custom-epp-viewer", args)
		}
		if hasPolicyResource(bundle.clusterRole.Rules, "", "serviceaccounts") {
			t.Fatal("ClusterRole still grants serviceaccounts when epp.serviceAccountName is set")
		}
		if hasPolicyResource(bundle.clusterRole.Rules, "rbac.authorization.k8s.io", "roles") ||
			hasPolicyResource(bundle.clusterRole.Rules, "rbac.authorization.k8s.io", "rolebindings") {
			t.Fatal("ClusterRole still grants roles/rolebindings when epp.serviceAccountName is set")
		}
		for _, want := range []struct{ group, res string }{
			{"apps", "deployments"},
			{"", "services"},
			{"inference.networking.k8s.io", "inferencepools"},
			{"inference.networking.x-k8s.io", "inferenceobjectives"},
			{"inference.networking.x-k8s.io", "inferencemodelrewrites"},
			{"gateway.networking.k8s.io", "httproutes"},
		} {
			if !hasPolicyResource(bundle.clusterRole.Rules, want.group, want.res) {
				t.Fatalf("ClusterRole missing required %s/%s rule when epp.serviceAccountName is set",
					want.group, want.res)
			}
		}
		cfg := parseRenderedConfigMap(t, bundle.configMap)
		if cfg.EPPServiceAccountName != "custom-epp-viewer" {
			t.Fatalf("config.yaml eppServiceAccountName = %q, want custom-epp-viewer", cfg.EPPServiceAccountName)
		}
	})

	t.Run("epp.serviceAccountName omits EPP RBAC in namespace-scoped Roles", func(t *testing.T) {
		bundle := renderHelmChart(t,
			"--set", "epp.serviceAccountName=custom-epp-viewer",
			"--set", "watchNamespaces={ns-a,ns-b}",
		)
		checked := 0
		for _, role := range bundle.roles {
			if role.Namespace != "ns-a" && role.Namespace != "ns-b" {
				continue
			}
			checked++
			if hasPolicyResource(role.Rules, "", "serviceaccounts") {
				t.Fatalf("Role %s/%s still grants serviceaccounts", role.Namespace, role.Name)
			}
			if hasPolicyResource(role.Rules, "rbac.authorization.k8s.io", "roles") ||
				hasPolicyResource(role.Rules, "rbac.authorization.k8s.io", "rolebindings") {
				t.Fatalf("Role %s/%s still grants roles/rolebindings", role.Namespace, role.Name)
			}
			if !hasPolicyResource(role.Rules, "", "services") ||
				!hasPolicyResource(role.Rules, "inference.networking.k8s.io", "inferencepools") {
				t.Fatalf("Role %s/%s missing services/inferencepools", role.Namespace, role.Name)
			}
		}
		if checked != 2 {
			t.Fatalf("expected 2 namespace-scoped manager Roles, checked %d", checked)
		}
	})
}
