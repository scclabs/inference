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
	"net"
	"net/url"
	"regexp"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const maxCustomMetricQueryLength = 1024

var promNamespaceMatcherRe = regexp.MustCompile(`\bnamespace\s*(=~|=)\s*"([^"]+)"`)

// SecurityPolicy enforces cluster-administrator security boundaries consistently
// across both admission webhooks and controller reconciliation (defense-in-depth).
type SecurityPolicy struct {
	AllowedFetcherImagePrefixes []string
	AllowedEPPImagePrefixes     []string
	AllowedSidecarImagePrefixes []string
	AllowedPrometheusHosts      []string
	// AllowedCSIDrivers restricts spec.volumes[].csi.driver when
	// EnforceCSIDriverAllowlist is true (empty list disables inline CSI).
	AllowedCSIDrivers         []string
	EnforceCSIDriverAllowlist bool
	// DenyCustomPrometheusAddress rejects any per-CR spec.autoscaling.prometheusAddress override.
	DenyCustomPrometheusAddress bool
	// DenyCustomMetricQueries rejects any per-CR spec.autoscaling.customMetricQueries override.
	DenyCustomMetricQueries bool
	// DenyTenantHostNetwork rejects explicit HostNetwork RDMA mode declared directly on
	// an InferenceDeployment (HostNetwork inherited from a cluster-scoped InstanceType is still allowed
	// when InstanceTypeRef is set and the user did not explicitly request HostNetwork).
	DenyTenantHostNetwork bool
	// RequireSecretMountLabel requires Secrets referenced by credentialsSecretRef or
	// volumes[].secretName to carry inference.scclabs.dev/allow-mount=true.
	RequireSecretMountLabel bool
}

// ValidateInferenceDeploymentWithPolicy runs core structural validation plus administrator
// SecurityPolicy checks. Both the ValidatingWebhook and InferenceDeploymentReconciler call
// this function so policy enforcement cannot be bypassed when webhooks are disabled.
func ValidateInferenceDeploymentWithPolicy(svc *v1.InferenceDeployment, policy SecurityPolicy) error {
	return ValidateInferenceDeploymentWithOptions(svc, policy, nil)
}

// ValidateInferenceDeploymentWithOptions validates structural, SecurityPolicy, and EngineProfile
// capability constraints consistently across webhooks and reconcilers.
func ValidateInferenceDeploymentWithOptions(
	svc *v1.InferenceDeployment,
	policy SecurityPolicy,
	reg *EngineProfileRegistry,
) error {
	if err := ValidateInferenceDeployment(svc); err != nil {
		return err
	}
	if err := ValidateEngineProfileCapabilities(svc, reg); err != nil {
		return err
	}
	if err := validateSecurityImages(svc, policy); err != nil {
		return err
	}
	if err := validateSecurityAutoscaling(svc, policy); err != nil {
		return err
	}
	if err := validateSecurityVolumes(svc, policy); err != nil {
		return err
	}
	return validateSecurityHostNetwork(svc, policy)
}

func validateSecurityImages(svc *v1.InferenceDeployment, policy SecurityPolicy) error {
	fetcherImg := strings.TrimSpace(svc.Spec.ModelSource.FetcherImage)
	if fetcherImg != "" && len(policy.AllowedFetcherImagePrefixes) > 0 {
		if !matchesAnyPrefix(fetcherImg, policy.AllowedFetcherImagePrefixes) {
			return fmt.Errorf("spec.modelSource.fetcherImage %q is not in allowed image prefixes", fetcherImg)
		}
	}
	if img := strings.TrimSpace(svc.Spec.RoutingAndCache.EPPImage); img != "" && len(policy.AllowedEPPImagePrefixes) > 0 {
		if !matchesAnyPrefix(img, policy.AllowedEPPImagePrefixes) {
			return fmt.Errorf("spec.routingAndCache.eppImage %q is not in allowed image prefixes", img)
		}
	}
	if len(policy.AllowedSidecarImagePrefixes) > 0 {
		for i, c := range svc.Spec.InitContainers {
			if img := strings.TrimSpace(c.Image); img != "" && !matchesAnyPrefix(img, policy.AllowedSidecarImagePrefixes) {
				return fmt.Errorf("spec.initContainers[%d].image %q is not in allowed sidecar image prefixes", i, img)
			}
		}
		for i, sc := range svc.Spec.Sidecars {
			img := strings.TrimSpace(sc.Container.Image)
			if img != "" && !matchesAnyPrefix(img, policy.AllowedSidecarImagePrefixes) {
				return fmt.Errorf("spec.sidecars[%d].container.image %q is not in allowed sidecar image prefixes", i, img)
			}
		}
	}
	return nil
}

func validateSecurityAutoscaling(svc *v1.InferenceDeployment, policy SecurityPolicy) error {
	specs := []struct {
		path string
		spec *v1.AutoscalingSpec
	}{
		{"spec.autoscaling", svc.Spec.Autoscaling},
	}
	if svc.Spec.Topology.PrefillPool != nil {
		specs = append(specs, struct {
			path string
			spec *v1.AutoscalingSpec
		}{"spec.topology.prefillPool.autoscaling", svc.Spec.Topology.PrefillPool.Autoscaling})
	}
	if svc.Spec.Topology.DecodePool != nil {
		specs = append(specs, struct {
			path string
			spec *v1.AutoscalingSpec
		}{"spec.topology.decodePool.autoscaling", svc.Spec.Topology.DecodePool.Autoscaling})
	}

	for _, item := range specs {
		as := item.spec
		if as == nil {
			continue
		}
		if addr := strings.TrimSpace(as.PrometheusAddress); addr != "" {
			if policy.DenyCustomPrometheusAddress {
				return fmt.Errorf("%s.prometheusAddress is disabled by cluster security policy", item.path)
			}
			if len(policy.AllowedPrometheusHosts) > 0 {
				u, err := url.Parse(addr)
				if err != nil || !matchesAnyExact(strings.ToLower(u.Hostname()), policy.AllowedPrometheusHosts) {
					return fmt.Errorf("%s.prometheusAddress %q host is not in allowed Prometheus hosts",
						item.path, as.PrometheusAddress)
				}
			}
		}
		if len(as.CustomMetricQueries) > 0 {
			if policy.DenyCustomMetricQueries {
				return fmt.Errorf("%s.customMetricQueries is disabled by cluster security policy", item.path)
			}
			for key, q := range as.CustomMetricQueries {
				if err := ValidateCustomMetricQuery(svc.Namespace, q); err != nil {
					return fmt.Errorf("%s.customMetricQueries[%q]: %w", item.path, key, err)
				}
			}
		}
	}
	return nil
}

func validateSecurityVolumes(svc *v1.InferenceDeployment, policy SecurityPolicy) error {
	if !policy.EnforceCSIDriverAllowlist {
		return nil
	}
	for i, vol := range svc.Spec.Volumes {
		if vol.CSI == nil {
			continue
		}
		driver := strings.TrimSpace(vol.CSI.Driver)
		if !slices.Contains(policy.AllowedCSIDrivers, driver) {
			return fmt.Errorf("spec.volumes[%d].csi.driver %q is not in allowed CSI drivers", i, driver)
		}
	}
	return nil
}

func validateSecurityHostNetwork(svc *v1.InferenceDeployment, policy SecurityPolicy) error {
	if !policy.DenyTenantHostNetwork {
		return nil
	}
	topHasFlavor := svc.Spec.FlavorRef != nil && strings.TrimSpace(svc.Spec.FlavorRef.Name) != ""
	checkRes := func(path string, hasFlavor bool, res v1.WorkerResources) error {
		if hasFlavor {
			return nil
		}
		if res.NetworkDevice != nil && strings.EqualFold(strings.TrimSpace(res.NetworkDevice.Mode), v1.RDMAModeHostNetwork) {
			return fmt.Errorf(
				"%s.networkDevice.mode=%s is forbidden by cluster security policy; use IB, Multus, or a cluster-scoped flavor",
				path, v1.RDMAModeHostNetwork)
		}
		return nil
	}
	err := checkRes(
		"spec.topology.resourcesPerWorker",
		topHasFlavor,
		svc.Spec.Topology.ResourcesPerWorker,
	)
	if err != nil {
		return err
	}
	if p := svc.Spec.Topology.PrefillPool; p != nil {
		pHasFlavor := topHasFlavor || hasExplicitRoleFlavor(p)
		if err := checkRes("spec.topology.prefillPool.resourcesPerWorker", pHasFlavor, p.ResourcesPerWorker); err != nil {
			return err
		}
	}
	if d := svc.Spec.Topology.DecodePool; d != nil {
		dHasFlavor := topHasFlavor || hasExplicitRoleFlavor(d)
		if err := checkRes("spec.topology.decodePool.resourcesPerWorker", dHasFlavor, d.ResourcesPerWorker); err != nil {
			return err
		}
	}
	return nil
}

// ValidateHTTPURLNoSSRF validates an HTTP/HTTPS URL against common SSRF vectors:
// embedded credentials, non-HTTP(S) schemes, loopback, unspecified, and link-local/cloud
// metadata addresses (including IPv4-mapped IPv6 forms).
func ValidateHTTPURLNoSSRF(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return fmt.Errorf("URL must not be empty")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return fmt.Errorf("invalid URL: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("scheme must be http or https, got %q", u.Scheme)
	}
	if u.User != nil {
		return fmt.Errorf("URL must not contain embedded credentials")
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if host == "" {
		return fmt.Errorf("host must not be empty")
	}
	if host == "localhost" || strings.HasSuffix(host, ".localhost") || host == "metadata.google.internal" {
		return fmt.Errorf("loopback or metadata host %q is forbidden", host)
	}
	if ip := net.ParseIP(host); ip != nil {
		if isForbiddenSSRFIP(ip) {
			return fmt.Errorf("non-routable or metadata IP %q is forbidden", host)
		}
	}
	return nil
}

func isForbiddenSSRFIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if v4 := ip.To4(); v4 != nil {
		ip = v4
	}
	return ip.IsLoopback() ||
		ip.IsUnspecified() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast()
}

// ValidateCustomMetricQuery checks a PromQL query string for safety and namespace isolation.
func ValidateCustomMetricQuery(namespace, query string) error {
	trimmed := strings.TrimSpace(query)
	if trimmed == "" {
		return nil
	}
	if len(trimmed) > maxCustomMetricQueryLength {
		return fmt.Errorf("query exceeds maximum length (%d bytes)", maxCustomMetricQueryLength)
	}
	if strings.ContainsAny(trimmed, "\x00\r\n") {
		return fmt.Errorf("query contains forbidden control characters")
	}
	if namespace != "" {
		matches := promNamespaceMatcherRe.FindAllStringSubmatch(trimmed, -1)
		for _, m := range matches {
			op, val := m[1], m[2]
			if op == "=~" || val != namespace {
				return fmt.Errorf("query cannot select metrics from namespace %q outside %q", val, namespace)
			}
		}
	}
	return nil
}

// SecretNamesReferencedByService returns all Secret names mounted or referenced into Pods by svc.
func SecretNamesReferencedByService(svc *v1.InferenceDeployment) []string {
	var out []string
	add := func(name string) {
		if name = strings.TrimSpace(name); name != "" && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	add(svc.Spec.ModelSource.CredentialsSecretRef)
	for _, vol := range svc.Spec.Volumes {
		add(vol.SecretName)
	}
	collectContainerSecrets := func(c corev1.Container) {
		for _, ef := range c.EnvFrom {
			if ef.SecretRef != nil {
				add(ef.SecretRef.Name)
			}
		}
		for _, ev := range c.Env {
			if ev.ValueFrom != nil && ev.ValueFrom.SecretKeyRef != nil {
				add(ev.ValueFrom.SecretKeyRef.Name)
			}
		}
	}
	for _, c := range svc.Spec.InitContainers {
		collectContainerSecrets(c)
	}
	for _, sc := range svc.Spec.Sidecars {
		collectContainerSecrets(sc.Container)
	}
	collectEnvSecrets := func(envs []corev1.EnvVar) {
		for _, ev := range envs {
			if ev.ValueFrom != nil && ev.ValueFrom.SecretKeyRef != nil {
				add(ev.ValueFrom.SecretKeyRef.Name)
			}
		}
	}
	collectEnvSecrets(svc.Spec.Engine.Env)
	if p := svc.Spec.Topology.PrefillPool; p != nil {
		collectEnvSecrets(p.Env)
	}
	if d := svc.Spec.Topology.DecodePool; d != nil {
		collectEnvSecrets(d.Env)
	}
	return out
}

func matchesAnyPrefix(val string, prefixes []string) bool {
	for _, p := range prefixes {
		if p = strings.TrimSpace(p); p != "" && strings.HasPrefix(val, p) {
			return true
		}
	}
	return false
}

func matchesAnyExact(val string, allowed []string) bool {
	for _, a := range allowed {
		if strings.EqualFold(strings.TrimSpace(a), val) {
			return true
		}
	}
	return false
}
