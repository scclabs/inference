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
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const (
	// KEDATriggerTypePrometheus identifies the built-in KEDA Prometheus scaler.
	KEDATriggerTypePrometheus = "prometheus"
)

var (
	// DefaultAllowedKEDATriggerTypes lists the safe built-in KEDA scalers allowed out of the box.
	DefaultAllowedKEDATriggerTypes = []string{KEDATriggerTypePrometheus, "cron", "cpu", "memory"}

	cgnatCIDR              = mustParseCIDR("100.64.0.0/10")   // Includes Alibaba Cloud metadata 100.100.100.200
	ipv6ULACIDR            = mustParseCIDR("fc00::/7")        // Includes AWS IPv6 metadata fd00:ec2::254
	ipv4CompatCIDR         = mustParseCIDR("::/96")           // IPv4-compatible IPv6
	nat64WellKnownCIDR     = mustParseCIDR("64:ff9b::/96")    // RFC 6052 NAT64
	nat64LocalCIDR         = mustParseCIDR("64:ff9b:1::/48")  // RFC 8215 Local NAT64
	ipv4TranslatedCIDR     = mustParseCIDR("::ffff:0:0:0/96") // RFC 2765 SIIT
	sixToFourCIDR          = mustParseCIDR("2002::/16")       // RFC 3056 6to4
	teredoCIDR             = mustParseCIDR("2001::/32")       // RFC 4380 Teredo
	alibabaMetadataIP      = net.ParseIP("100.100.100.200").To4()
	awsIPv6MetadataIP      = net.ParseIP("fd00:ec2::254")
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
	AllowedEPPImagePrefixes     []string
	AllowedSidecarImagePrefixes []string
	// AllowedKEDATriggerTypes restricts autoscaling.triggers[].type when non-empty.
	AllowedKEDATriggerTypes []string
	// AllowedCSIDrivers restricts spec.volumes[].csi.driver when EnforceCSIDriverAllowlist is true.
	AllowedCSIDrivers         []string
	EnforceCSIDriverAllowlist bool
	// DenyCustomPrometheusAddress rejects any per-CR prometheus trigger metadata.serverAddress override.
	DenyCustomPrometheusAddress bool
	// DenyTenantHostNetwork rejects explicit spec.roles[].hostNetwork=true.
	DenyTenantHostNetwork bool
	// RequireSecretMountLabel requires Secrets referenced by imagePullSecrets, volumes[].secret,
	// volumes[].csi.nodePublishSecretRef, or container env/envFrom to carry inference.scclabs.dev/allow-mount=true.
	RequireSecretMountLabel bool
	// RequireNonRoot rejects spec.securityContext.runAsNonRoot=false or runAsUser=0.
	RequireNonRoot bool
}

// ValidateInferenceDeploymentWithOptions validates structural and SecurityPolicy constraints
// consistently across admission webhooks and reconcilers.
func ValidateInferenceDeploymentWithOptions(svc *v1.InferenceDeployment, policy SecurityPolicy) error {
	if err := ValidateInferenceDeployment(svc); err != nil {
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
	if err := validateSecurityContextPolicy(svc, policy); err != nil {
		return err
	}
	return validateSecurityHostNetwork(svc, policy)
}

func validateSecurityContextPolicy(svc *v1.InferenceDeployment, policy SecurityPolicy) error {
	if !policy.RequireNonRoot || svc.Spec.SecurityContext == nil {
		return nil
	}
	sc := svc.Spec.SecurityContext
	if sc.RunAsNonRoot != nil && !*sc.RunAsNonRoot {
		return fmt.Errorf("spec.securityContext.runAsNonRoot=false is forbidden by cluster security policy")
	}
	if sc.RunAsUser != nil && *sc.RunAsUser == 0 {
		return fmt.Errorf("spec.securityContext.runAsUser=0 is forbidden by cluster security policy")
	}
	return nil
}

func validateSecurityImages(svc *v1.InferenceDeployment, policy SecurityPolicy) error {
	if len(policy.AllowedEngineImagePrefixes) > 0 {
		for i, r := range svc.Spec.Roles {
			if img := strings.TrimSpace(r.Image); img != "" &&
				!matchesAnyImagePrefix(img, policy.AllowedEngineImagePrefixes) {
				return fmt.Errorf("spec.roles[%d].image %q is not in allowed engine image prefixes", i, img)
			}
		}
		for i, vol := range svc.Spec.Volumes {
			if vol.Image == nil {
				continue
			}
			if ref := strings.TrimSpace(vol.Image.Reference); ref != "" &&
				!matchesAnyImagePrefix(ref, policy.AllowedEngineImagePrefixes) {
				return fmt.Errorf("spec.volumes[%d].image.reference %q is not in allowed engine image prefixes", i, ref)
			}
		}
	}
	if svc.Spec.EPP != nil && len(policy.AllowedEPPImagePrefixes) > 0 {
		if img := strings.TrimSpace(svc.Spec.EPP.Image); img != "" &&
			!matchesAnyImagePrefix(img, policy.AllowedEPPImagePrefixes) {
			return fmt.Errorf("spec.epp.image %q is not in allowed EPP image prefixes", img)
		}
	}
	if len(policy.AllowedSidecarImagePrefixes) > 0 {
		for i, c := range svc.Spec.InitContainers {
			if img := strings.TrimSpace(c.Image); img != "" && !matchesAnyImagePrefix(img, policy.AllowedSidecarImagePrefixes) {
				return fmt.Errorf("spec.initContainers[%d].image %q is not in allowed sidecar image prefixes", i, img)
			}
		}
		for i, sc := range svc.Spec.Sidecars {
			if img := strings.TrimSpace(sc.Image); img != "" && !matchesAnyImagePrefix(img, policy.AllowedSidecarImagePrefixes) {
				return fmt.Errorf("spec.sidecars[%d].image %q is not in allowed sidecar image prefixes", i, img)
			}
		}
	}
	return nil
}

func validateSecurityAutoscaling(svc *v1.InferenceDeployment, policy SecurityPolicy) error {
	for i := range svc.Spec.Roles {
		as := svc.Spec.Roles[i].Autoscaling
		if as == nil {
			continue
		}
		for j, tr := range as.Triggers {
			tp := fmt.Sprintf("spec.roles[%d].autoscaling.triggers[%d]", i, j)
			if len(policy.AllowedKEDATriggerTypes) > 0 && !matchesAnyExact(tr.Type, policy.AllowedKEDATriggerTypes) {
				return fmt.Errorf("%s.type %q is not in allowed KEDA trigger types", tp, tr.Type)
			}
			if isPrometheusTriggerType(tr.Type) && policy.DenyCustomPrometheusAddress {
				for k, v := range tr.Metadata {
					if isPrometheusServerAddressKey(k) && strings.TrimSpace(v) != "" {
						return fmt.Errorf("%s.metadata.serverAddress override is disabled by cluster security policy", tp)
					}
				}
			}
		}
	}
	return nil
}

func validateSecurityVolumes(svc *v1.InferenceDeployment, policy SecurityPolicy) error {
	if !policy.EnforceCSIDriverAllowlist && len(policy.AllowedCSIDrivers) == 0 {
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
	for i, r := range svc.Spec.Roles {
		if r.HostNetwork {
			return fmt.Errorf("spec.roles[%d].hostNetwork=true is forbidden by cluster security policy", i)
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
	if u.Scheme != portNameHTTP && u.Scheme != "https" {
		return fmt.Errorf("scheme must be http or https, got %q", u.Scheme)
	}
	if u.User != nil {
		return fmt.Errorf("URL must not contain embedded credentials")
	}
	host := strings.TrimRight(strings.ToLower(strings.TrimSpace(u.Hostname())), ".")
	if host == "" {
		return fmt.Errorf("host must not be empty")
	}
	if slices.Contains(forbiddenMetadataHosts, host) || strings.HasSuffix(host, ".localhost") {
		return fmt.Errorf("loopback or metadata host %q is forbidden", host)
	}
	if strings.Contains(host, "%") {
		return fmt.Errorf("IPv6 zone identifier in host %q is forbidden", host)
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if addr.Zone() != "" {
			return fmt.Errorf("IPv6 zone identifier in host %q is forbidden", host)
		}
		if isForbiddenSSRFIP(addr.Unmap().AsSlice()) {
			return fmt.Errorf("non-routable or metadata IP %q is forbidden", host)
		}
		return nil
	}
	if isAmbiguousNumericIPv4Host(host) {
		return fmt.Errorf("non-canonical numeric IPv4 host %q is forbidden", host)
	}
	return nil
}

func isAmbiguousNumericIPv4Host(host string) bool {
	labels := strings.Split(host, ".")
	if len(labels) == 0 || len(labels) > 4 {
		return false
	}
	for _, lbl := range labels {
		if lbl == "" {
			return false
		}
		if _, err := strconv.ParseUint(lbl, 0, 64); err != nil {
			return false
		}
	}
	return true
}

func isForbiddenSSRFIP(ip net.IP) bool {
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
		ipv6ULACIDR.Contains(ip) ||
		ipv4CompatCIDR.Contains(ip) ||
		nat64WellKnownCIDR.Contains(ip) ||
		nat64LocalCIDR.Contains(ip) ||
		ipv4TranslatedCIDR.Contains(ip) ||
		sixToFourCIDR.Contains(ip) ||
		teredoCIDR.Contains(ip)
}

// IsForbiddenMetadataOrLoopbackIP blocks loopback, link-local (169.254.0.0/16),
// unspecified, multicast, and known cloud metadata IPs (100.100.100.200, fd00:ec2::254).
func IsForbiddenMetadataOrLoopbackIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if v4 := ip.To4(); v4 != nil {
		return v4.IsLoopback() ||
			v4.IsUnspecified() ||
			v4.IsLinkLocalUnicast() ||
			v4.IsLinkLocalMulticast() ||
			v4.IsMulticast() ||
			v4.Equal(alibabaMetadataIP)
	}
	return ip.IsLoopback() ||
		ip.IsUnspecified() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.Equal(awsIPv6MetadataIP)
}

// SecretNamesReferencedByService returns all Secret names mounted or referenced into Pods by svc.
func SecretNamesReferencedByService(svc *v1.InferenceDeployment) []string {
	if svc == nil {
		return nil
	}
	var out []string
	add := func(name string) {
		if name = strings.TrimSpace(name); name != "" && !slices.Contains(out, name) {
			out = append(out, name)
		}
	}
	for _, ips := range svc.Spec.ImagePullSecrets {
		add(ips.Name)
	}
	for _, vol := range svc.Spec.Volumes {
		if vol.Secret != nil {
			add(vol.Secret.SecretName)
		}
		if vol.CSI != nil && vol.CSI.NodePublishSecretRef != nil {
			add(vol.CSI.NodePublishSecretRef.Name)
		}
	}
	collectEnvAndFrom := func(envs []corev1.EnvVar, envFrom []corev1.EnvFromSource) {
		for _, ef := range envFrom {
			if ef.SecretRef != nil {
				add(ef.SecretRef.Name)
			}
		}
		for _, ev := range envs {
			if ev.ValueFrom != nil && ev.ValueFrom.SecretKeyRef != nil {
				add(ev.ValueFrom.SecretKeyRef.Name)
			}
		}
	}
	for i := range svc.Spec.Roles {
		collectEnvAndFrom(svc.Spec.Roles[i].Env, svc.Spec.Roles[i].EnvFrom)
	}
	for i := range svc.Spec.InitContainers {
		collectEnvAndFrom(svc.Spec.InitContainers[i].Env, svc.Spec.InitContainers[i].EnvFrom)
	}
	for i := range svc.Spec.Sidecars {
		collectEnvAndFrom(svc.Spec.Sidecars[i].Env, svc.Spec.Sidecars[i].EnvFrom)
	}
	if svc.Spec.EPP != nil {
		collectEnvAndFrom(svc.Spec.EPP.Env, nil)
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
