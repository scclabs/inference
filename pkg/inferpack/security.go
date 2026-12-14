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

package inferpack

import (
	"fmt"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strings"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

const maxCustomMetricQueryLength = 1024

var promNamespaceMatcherRe = regexp.MustCompile(`\bnamespace\s*(=~|=)\s*"([^"]+)"`)

// SecurityPolicy enforces cluster-administrator security boundaries consistently
// across both admission webhooks and controller reconciliation (defense-in-depth).
type SecurityPolicy struct {
	AllowedFetcherImagePrefixes []string
	AllowedEPPImagePrefixes     []string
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
	// an InferenceService (HostNetwork inherited from a cluster-scoped InstanceType is still allowed
	// when InstanceTypeRef is set and the user did not explicitly request HostNetwork).
	DenyTenantHostNetwork bool
	// RequireSecretMountLabel requires Secrets referenced by credentialsSecretRef or
	// volumes[].secretName to carry infer.scclabs.dev/allow-mount=true.
	RequireSecretMountLabel bool
}

// ValidateInferenceServiceWithPolicy runs core structural validation plus administrator
// SecurityPolicy checks. Both the ValidatingWebhook and InferenceServiceReconciler call
// this function so policy enforcement cannot be bypassed when webhooks are disabled.
func ValidateInferenceServiceWithPolicy(svc *v1.InferenceService, policy SecurityPolicy) error {
	if err := ValidateInferenceService(svc); err != nil {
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

func validateSecurityImages(svc *v1.InferenceService, policy SecurityPolicy) error {
	if img := strings.TrimSpace(svc.Spec.ModelRef.FetcherImage); img != "" && len(policy.AllowedFetcherImagePrefixes) > 0 {
		if !matchesAnyPrefix(img, policy.AllowedFetcherImagePrefixes) {
			return fmt.Errorf("spec.modelRef.fetcherImage %q is not in allowed image prefixes", img)
		}
	}
	if img := strings.TrimSpace(svc.Spec.RoutingAndCache.EPPImage); img != "" && len(policy.AllowedEPPImagePrefixes) > 0 {
		if !matchesAnyPrefix(img, policy.AllowedEPPImagePrefixes) {
			return fmt.Errorf("spec.routingAndCache.eppImage %q is not in allowed image prefixes", img)
		}
	}
	return nil
}

func validateSecurityAutoscaling(svc *v1.InferenceService, policy SecurityPolicy) error {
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

func validateSecurityVolumes(svc *v1.InferenceService, policy SecurityPolicy) error {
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

func validateSecurityHostNetwork(svc *v1.InferenceService, policy SecurityPolicy) error {
	if !policy.DenyTenantHostNetwork {
		return nil
	}
	// Cluster-scoped InstanceType flavors are managed by cluster administrators, so
	// HostNetwork inherited via instanceTypeRef is permitted. Direct tenant specs
	// requesting HostNetwork without instanceTypeRef are rejected to prevent CNI/NetworkPolicy bypass.
	if strings.TrimSpace(svc.Spec.InstanceTypeRef) != "" {
		return nil
	}
	checkRes := func(path string, res v1.WorkerResources) error {
		if strings.EqualFold(strings.TrimSpace(res.RDMAMode), v1.RDMAModeHostNetwork) {
			return fmt.Errorf(
				"%s.rdmaMode=%s is forbidden by cluster security policy; use IB, Multus, or a cluster-scoped instanceTypeRef",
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

// ValidateLoRABinding checks semantic validity of LoRABinding spec fields including
// optional native adapterSource (PVC / storageUri) without requiring ModelHub.
func ValidateLoRABinding(b *v1.LoRABinding) error {
	if strings.TrimSpace(b.Spec.ExposedModelName) == "" {
		return fmt.Errorf("spec.exposedModelName must not be empty")
	}
	if strings.TrimSpace(b.Spec.TargetBaseServiceRef.Name) == "" {
		return fmt.Errorf("spec.targetBaseServiceRef.name must not be empty")
	}
	hasArtifact := strings.TrimSpace(b.Spec.AdapterArtifactRef.Name) != ""
	hasSource := b.Spec.AdapterSource != nil &&
		(strings.TrimSpace(b.Spec.AdapterSource.PVCName) != "" || strings.TrimSpace(b.Spec.AdapterSource.StorageURI) != "")
	if !hasArtifact && !hasSource {
		return fmt.Errorf("either spec.adapterArtifactRef.name or spec.adapterSource (pvcName/storageUri) must be specified")
	}
	if src := b.Spec.AdapterSource; src != nil {
		if src.SubPath != "" {
			if err := validateVolumeSubPath(src.SubPath); err != nil {
				return fmt.Errorf("spec.adapterSource.subPath: %w", err)
			}
		}
		if src.StorageURI != "" {
			if err := validateStorageURI(src.StorageURI); err != nil {
				return fmt.Errorf("spec.adapterSource.storageUri: %w", err)
			}
		}
	}
	return nil
}

// SecretNamesReferencedByService returns all Secret names mounted into Pods by svc.
func SecretNamesReferencedByService(svc *v1.InferenceService) []string {
	var out []string
	if name := strings.TrimSpace(svc.Spec.ModelRef.CredentialsSecretRef); name != "" {
		out = append(out, name)
	}
	for _, vol := range svc.Spec.Volumes {
		if name := strings.TrimSpace(vol.SecretName); name != "" && !slices.Contains(out, name) {
			out = append(out, name)
		}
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
