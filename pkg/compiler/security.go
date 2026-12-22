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

var (
	promNamespaceAnyOpRe   = regexp.MustCompile(`\b(?:exported_)?namespace\s*(=~|!=|!~|=)\s*"([^"]*)"`)
	promExactNamespaceRe   = regexp.MustCompile(`\bnamespace\s*=\s*"([^"]+)"`)
	cgnatCIDR              = mustParseCIDR("100.64.0.0/10") // Includes Alibaba Cloud metadata 100.100.100.200
	ipv6ULACIDR            = mustParseCIDR("fc00::/7")      // Includes AWS IPv6 metadata fd00:ec2::254
	forbiddenMetadataHosts = []string{
		"localhost",
		"metadata.google.internal",
		"metadata.goog",
		"instance-data",
		"metadata.azure.com",
	}
)

func mustParseCIDR(s string) *net.IPNet {
	_, ipNet, err := net.ParseCIDR(s)
	if err != nil {
		panic(err)
	}
	return ipNet
}

// SecurityPolicy enforces cluster-administrator security boundaries consistently
// across both admission webhooks and controller reconciliation (defense-in-depth).
type SecurityPolicy struct {
	AllowedEngineImagePrefixes  []string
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
	// DenyTenantHostNetwork rejects ANY explicit HostNetwork RDMA mode declared directly on
	// an InferenceDeployment (regardless of whether flavorRef is set). HostNetwork may only
	// be granted via read-only expansion of a cluster-scoped flavor AFTER policy validation.
	DenyTenantHostNetwork bool
	// RequireSecretMountLabel requires Secrets referenced by credentialsSecretRef,
	// volumes[].secretName, volumes[].csi.nodePublishSecretRef, or container env/envFrom
	// to carry inference.scclabs.dev/allow-mount=true.
	RequireSecretMountLabel bool
}

// ValidateInferenceDeploymentWithOptions validates structural, SecurityPolicy, and EngineProfile
// capability constraints consistently across webhooks and reconcilers. It MUST be invoked on
// the raw user InferenceDeployment BEFORE any cluster-scoped FlavorSpec is expanded.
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
	if err := validateSecurityAutoscaling(svc, policy, reg); err != nil {
		return err
	}
	if err := validateSecurityVolumes(svc, policy); err != nil {
		return err
	}
	return validateSecurityHostNetwork(svc, policy)
}

func validateSecurityImages(svc *v1.InferenceDeployment, policy SecurityPolicy) error {
	if len(policy.AllowedEngineImagePrefixes) > 0 {
		if img := strings.TrimSpace(svc.Spec.Engine.Image); img != "" &&
			!matchesAnyImagePrefix(img, policy.AllowedEngineImagePrefixes) {
			return fmt.Errorf("spec.engine.image %q is not in allowed engine image prefixes", img)
		}
		if r := svc.Spec.Topology.DisaggregatedRouter; r != nil {
			if img := strings.TrimSpace(r.Image); img != "" &&
				!matchesAnyImagePrefix(img, policy.AllowedEngineImagePrefixes) {
				return fmt.Errorf("spec.topology.disaggregatedRouter.image %q is not in allowed engine image prefixes", img)
			}
		}
		if img := strings.TrimSpace(svc.Spec.ModelSource.OCIImage); img != "" &&
			!matchesAnyImagePrefix(img, policy.AllowedEngineImagePrefixes) {
			return fmt.Errorf("spec.modelSource.ociImage %q is not in allowed engine image prefixes", img)
		}
	}
	fetcherImg := strings.TrimSpace(svc.Spec.ModelSource.FetcherImage)
	if fetcherImg != "" && len(policy.AllowedFetcherImagePrefixes) > 0 {
		if !matchesAnyImagePrefix(fetcherImg, policy.AllowedFetcherImagePrefixes) {
			return fmt.Errorf("spec.modelSource.fetcherImage %q is not in allowed image prefixes", fetcherImg)
		}
	}
	if img := strings.TrimSpace(svc.Spec.RoutingAndCache.EPPImage); img != "" && len(policy.AllowedEPPImagePrefixes) > 0 {
		if !matchesAnyImagePrefix(img, policy.AllowedEPPImagePrefixes) {
			return fmt.Errorf("spec.routingAndCache.eppImage %q is not in allowed image prefixes", img)
		}
	}
	if len(policy.AllowedSidecarImagePrefixes) > 0 {
		for i, c := range svc.Spec.InitContainers {
			if img := strings.TrimSpace(c.Image); img != "" && !matchesAnyImagePrefix(img, policy.AllowedSidecarImagePrefixes) {
				return fmt.Errorf("spec.initContainers[%d].image %q is not in allowed sidecar image prefixes", i, img)
			}
		}
		for i, sc := range svc.Spec.Sidecars {
			img := strings.TrimSpace(sc.Container.Image)
			if img != "" && !matchesAnyImagePrefix(img, policy.AllowedSidecarImagePrefixes) {
				return fmt.Errorf("spec.sidecars[%d].container.image %q is not in allowed sidecar image prefixes", i, img)
			}
		}
	}
	return nil
}

func validateSecurityAutoscaling(
	svc *v1.InferenceDeployment,
	policy SecurityPolicy,
	reg *EngineProfileRegistry,
) error {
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

	profile, hasProfile := resolveEngineProfile(svc, reg)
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
		if as.ScaleUpKVCacheThresholdPercent > 0 &&
			strings.TrimSpace(as.CustomMetricQueries["kvCache"]) == "" &&
			(!hasProfile || profile.DefaultKVCachePromQL == nil) {
			return fmt.Errorf(
				"%s.scaleUpKVCacheThresholdPercent requires customMetricQueries[\"kvCache\"] for engine %q",
				item.path, effectiveEngineType(svc))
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

// validateSecurityHostNetwork unconditionally forbids explicit HostNetwork requests on
// tenant InferenceDeployment specs when policy.DenyTenantHostNetwork is enabled.
// Cluster-scoped flavors are expanded only AFTER validation, so attaching a flavorRef
// can never be used to bypass this check.
func validateSecurityHostNetwork(svc *v1.InferenceDeployment, policy SecurityPolicy) error {
	if !policy.DenyTenantHostNetwork {
		return nil
	}
	checkRes := func(path string, res v1.WorkerResources) error {
		if res.NetworkDevice != nil && strings.EqualFold(strings.TrimSpace(res.NetworkDevice.Mode), v1.RDMAModeHostNetwork) {
			return fmt.Errorf(
				"%s.networkDevice.mode=%s is forbidden by cluster security policy; use IB, Multus, or a cluster-scoped flavor",
				path, v1.RDMAModeHostNetwork)
		}
		return nil
	}
	if err := checkRes("spec.topology.resourcesPerWorker", svc.Spec.Topology.ResourcesPerWorker); err != nil {
		return err
	}
	if p := svc.Spec.Topology.PrefillPool; p != nil {
		if err := checkRes("spec.topology.prefillPool.resourcesPerWorker", p.ResourcesPerWorker); err != nil {
			return err
		}
	}
	if d := svc.Spec.Topology.DecodePool; d != nil {
		if err := checkRes("spec.topology.decodePool.resourcesPerWorker", d.ResourcesPerWorker); err != nil {
			return err
		}
	}
	return nil
}

// ValidateHTTPURLNoSSRF validates an HTTP/HTTPS URL against common SSRF vectors:
// embedded credentials, non-HTTP(S) schemes, loopback, unspecified, CGNAT/ULA
// cloud metadata ranges, and link-local addresses (including IPv4-mapped IPv6 forms).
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
	if slices.Contains(forbiddenMetadataHosts, host) || strings.HasSuffix(host, ".localhost") {
		return fmt.Errorf("loopback or metadata host %q is forbidden", host)
	}
	if ip := net.ParseIP(host); ip != nil {
		if IsForbiddenSSRFIP(ip) {
			return fmt.Errorf("non-routable or metadata IP %q is forbidden", host)
		}
	}
	return nil
}

// IsForbiddenSSRFIP reports whether ip belongs to a loopback, unspecified, link-local,
// multicast, CGNAT (cloud metadata), or IPv6 ULA (cloud metadata) address range.
// Exported so HTTP clients can verify resolved IPs in DialContext against DNS rebinding.
func IsForbiddenSSRFIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if v4 := ip.To4(); v4 != nil {
		return v4.IsLoopback() ||
			v4.IsUnspecified() ||
			v4.IsLinkLocalUnicast() ||
			v4.IsLinkLocalMulticast() ||
			v4.IsMulticast() ||
			cgnatCIDR.Contains(v4)
	}
	return ip.IsLoopback() ||
		ip.IsUnspecified() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ipv6ULACIDR.Contains(ip)
}

// ValidateCustomMetricQuery checks a PromQL query string for safety and strict namespace
// isolation, blocking single-quote/backtick bypasses, negated matchers, exported_namespace,
// and queries that omit an explicit namespace="<namespace>" exact matcher.
func ValidateCustomMetricQuery(namespace, query string) error {
	trimmed := strings.TrimSpace(query)
	if trimmed == "" {
		return nil
	}
	if len(trimmed) > maxCustomMetricQueryLength {
		return fmt.Errorf("query exceeds maximum length (%d bytes)", maxCustomMetricQueryLength)
	}
	if strings.ContainsAny(trimmed, "\x00\r\n'`") {
		return fmt.Errorf("query contains forbidden control or quote characters")
	}
	if namespace != "" {
		if strings.Contains(trimmed, "exported_namespace") {
			return fmt.Errorf("query cannot reference exported_namespace")
		}
		matches := promNamespaceAnyOpRe.FindAllStringSubmatch(trimmed, -1)
		for _, m := range matches {
			op, val := m[1], m[2]
			if op != "=" || val != namespace {
				return fmt.Errorf("query cannot select metrics from namespace %q (op %s) outside %q",
					val, op, namespace)
			}
		}
		exactMatches := promExactNamespaceRe.FindAllStringSubmatch(trimmed, -1)
		if len(exactMatches) == 0 {
			return fmt.Errorf("query must include explicit namespace=%q matcher", namespace)
		}
	}
	return nil
}

// SecretNamesReferencedByService returns all Secret names mounted or referenced into Pods by svc,
// including credentialsSecretRef, volumes[].secretName, volumes[].csi.nodePublishSecretRef,
// and container env/envFrom secret references.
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
		if vol.CSI != nil && vol.CSI.NodePublishSecretRef != nil {
			add(vol.CSI.NodePublishSecretRef.Name)
		}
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

// matchesAnyImagePrefix enforces repository boundary matching so prefix "ghcr.io/org"
// matches "ghcr.io/org/img:v1" or "ghcr.io/org:v1", but NOT "ghcr.io/org-evil/img:v1".
func matchesAnyImagePrefix(val string, prefixes []string) bool {
	for _, p := range prefixes {
		p = strings.TrimSpace(p)
		if p == "" || !strings.HasPrefix(val, p) {
			continue
		}
		if len(val) == len(p) || strings.HasSuffix(p, "/") || strings.HasSuffix(p, ":") || strings.HasSuffix(p, "@") {
			return true
		}
		switch val[len(p)] {
		case '/', ':', '@':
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
