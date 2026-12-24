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
	"regexp"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const maxCustomMetricQueryLength = 1024

var (
	promNamespaceAnyOpRe   = regexp.MustCompile(`\b(?:exported_)?namespace\s*(=~|!=|!~|=)\s*"([^"]*)"`)
	promExactNamespaceRe   = regexp.MustCompile(`\bnamespace\s*=\s*"([^"]+)"`)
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
	// volumes[].secret.secretName, volumes[].csi.nodePublishSecretRef, or container env/envFrom
	// to carry inference.scclabs.dev/allow-mount=true.
	RequireSecretMountLabel bool
	// RequireNonRoot rejects spec.securityContext.runAsNonRoot=false or runAsUser=0.
	RequireNonRoot bool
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
		if img := strings.TrimSpace(svc.Spec.Engine.Image); img != "" &&
			!matchesAnyImagePrefix(img, policy.AllowedEngineImagePrefixes) {
			return fmt.Errorf("spec.engine.image %q is not in allowed engine image prefixes", img)
		}
		for i, r := range svc.Spec.Roles {
			if img := strings.TrimSpace(r.Image); img != "" &&
				!matchesAnyImagePrefix(img, policy.AllowedEngineImagePrefixes) {
				return fmt.Errorf("spec.roles[%d].image %q is not in allowed engine image prefixes", i, img)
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
			img := strings.TrimSpace(sc.Image)
			if img != "" && !matchesAnyImagePrefix(img, policy.AllowedSidecarImagePrefixes) {
				return fmt.Errorf("spec.sidecars[%d].image %q is not in allowed sidecar image prefixes", i, img)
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
	specs := make([]struct {
		path string
		spec *v1.AutoscalingSpec
	}, 0, 1+len(svc.Spec.Roles))
	specs = append(specs, struct {
		path string
		spec *v1.AutoscalingSpec
	}{"spec.autoscaling", svc.Spec.Autoscaling})
	for i := range svc.Spec.Roles {
		if svc.Spec.Roles[i].Autoscaling != nil {
			specs = append(specs, struct {
				path string
				spec *v1.AutoscalingSpec
			}{fmt.Sprintf("spec.roles[%d].autoscaling", i), svc.Spec.Roles[i].Autoscaling})
		}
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
	if strings.EqualFold(strings.TrimSpace(svc.Spec.RDMAMode), v1.RDMAModeHostNetwork) {
		return fmt.Errorf(
			"spec.rdmaMode=%s is forbidden by cluster security policy; use IB, Multus, or a cluster-scoped flavor",
			v1.RDMAModeHostNetwork)
	}
	for i, r := range svc.Spec.Roles {
		if strings.EqualFold(strings.TrimSpace(r.RDMAMode), v1.RDMAModeHostNetwork) {
			return fmt.Errorf(
				"spec.roles[%d].rdmaMode=%s is forbidden by cluster security policy; use IB, Multus, or a cluster-scoped flavor",
				i, v1.RDMAModeHostNetwork)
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
		if IsForbiddenSSRFIP(addr.Unmap().AsSlice()) {
			return fmt.Errorf("non-routable or metadata IP %q is forbidden", host)
		}
		return nil
	}
	if isAmbiguousNumericIPv4Host(host) {
		return fmt.Errorf("non-canonical numeric IPv4 host %q is forbidden", host)
	}
	return nil
}

// isAmbiguousNumericIPv4Host rejects decimal (2852039166), hex (0xa9fea9fe),
// octal (0251.0376.0251.0376), and short-form (127.1, 0) IPv4 literals that
// glibc/Python/curl resolve despite netip.ParseAddr rejecting them.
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

// IsForbiddenSSRFIP reports whether ip belongs to a loopback, unspecified, link-local,
// multicast, CGNAT (cloud metadata), IPv6 ULA (cloud metadata), or IPv6 transition/embedded
// address range. Used for untrusted tenant URLs (storageUri, per-CR prometheusAddress).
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
		ipv6ULACIDR.Contains(ip) ||
		ipv4CompatCIDR.Contains(ip) ||
		nat64WellKnownCIDR.Contains(ip) ||
		nat64LocalCIDR.Contains(ip) ||
		ipv4TranslatedCIDR.Contains(ip) ||
		sixToFourCIDR.Contains(ip) ||
		teredoCIDR.Contains(ip)
}

// IsForbiddenMetadataOrLoopbackIP blocks loopback, link-local (169.254.0.0/16),
// unspecified, multicast, and known cloud metadata IPs (100.100.100.200, fd00:ec2::254)
// while permitting cluster-internal CGNAT/IPv6-ULA Service ClusterIPs for admin-configured
// in-cluster backends such as --prometheus-address.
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

// ValidateCustomMetricQuery checks a PromQL query string for safety and strict namespace
// isolation, blocking comments, single-quote/backtick/UTF-8-quoted-label bypasses,
// negated matchers, exported_namespace, unscoped multi-selector expressions, and
// queries that omit an explicit namespace="<namespace>" exact matcher on every selector.
func ValidateCustomMetricQuery(namespace, query string) error {
	trimmed := strings.TrimSpace(query)
	if trimmed == "" {
		return nil
	}
	if len(trimmed) > maxCustomMetricQueryLength {
		return fmt.Errorf("query exceeds maximum length (%d bytes)", maxCustomMetricQueryLength)
	}
	if strings.ContainsAny(trimmed, "\x00\r\n'`#") {
		return fmt.Errorf("query contains forbidden control, comment, or quote characters")
	}
	if namespace != "" {
		if strings.Contains(trimmed, "exported_namespace") {
			return fmt.Errorf("query cannot reference exported_namespace")
		}
		if err := validatePromQLSelectorsScoped(trimmed, namespace); err != nil {
			return err
		}
	}
	return nil
}

// validatePromQLSelectorsScoped enforces that every `{...}` selector in a PromQL query
// contains an exact `namespace="<namespace>"` matcher (with no cross-namespace/negated
// or UTF-8 quoted `"namespace"` matchers) and rejects bare unscoped metric selectors
// combined via binary/set operators (e.g. `sum(metric) or sum(up{namespace="a"})`).
func validatePromQLSelectorsScoped(query, namespace string) error {
	// Reject Prometheus 3.0 UTF-8 quoted label names such as {"namespace"="other"}.
	if strings.Contains(query, `"namespace"`) || strings.Contains(query, `"exported_namespace"`) {
		return fmt.Errorf("query cannot use quoted namespace label matchers")
	}

	var selectors []string
	var outside strings.Builder
	inQuote := false
	escaped := false
	depth := 0
	selStart := -1
	for i := 0; i < len(query); i++ {
		ch := query[i]
		if inQuote {
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' {
				escaped = true
				continue
			}
			if ch == '"' {
				inQuote = false
			}
			continue
		}
		switch ch {
		case '"':
			inQuote = true
		case '{':
			if depth == 0 {
				selStart = i + 1
			}
			depth++
		case '}':
			if depth == 0 {
				return fmt.Errorf("query has unbalanced braces")
			}
			depth--
			if depth == 0 {
				selectors = append(selectors, query[selStart:i])
				outside.WriteByte(' ')
			}
		default:
			if depth == 0 {
				outside.WriteByte(ch)
			}
		}
	}
	if inQuote || depth != 0 {
		return fmt.Errorf("query has unterminated string or unbalanced braces")
	}
	if len(selectors) == 0 {
		return fmt.Errorf("query must include explicit namespace=%q matcher", namespace)
	}

	for _, sel := range selectors {
		matches := promNamespaceAnyOpRe.FindAllStringSubmatch(sel, -1)
		if len(matches) == 0 {
			return fmt.Errorf("every selector in query must include explicit namespace=%q matcher", namespace)
		}
		for _, m := range matches {
			op, val := m[1], m[2]
			if op != "=" || val != namespace {
				return fmt.Errorf("query cannot select metrics from namespace %q (op %s) outside %q",
					val, op, namespace)
			}
		}
		if len(promExactNamespaceRe.FindAllStringSubmatch(sel, -1)) == 0 {
			return fmt.Errorf("every selector in query must include explicit namespace=%q matcher", namespace)
		}
	}

	// Reject bare metric selectors (identifiers containing ':' like vllm:kv_cache_usage_perc
	// or standalone identifiers not followed by '(' or '{' and not PromQL keywords/modifiers).
	if err := rejectUnscopedBareMetrics(query); err != nil {
		return err
	}
	return nil
}

var promQLAllowedKeywords = map[string]struct{}{
	"and": {}, "or": {}, "unless": {},
	"by": {}, "without": {}, "on": {}, "ignoring": {},
	"group_left": {}, "group_right": {}, "bool": {},
	"offset": {}, "inf": {}, "nan": {},
	"sum": {}, "avg": {}, "min": {}, "max": {}, "count": {},
	"stddev": {}, "stdvar": {}, "topk": {}, "bottomk": {},
	"count_values": {}, "quantile": {}, "group": {}, "limitk": {}, "limit_ratio": {},
}

var promQLGroupingKeywords = map[string]struct{}{
	"by": {}, "without": {}, "on": {}, "ignoring": {}, "group_left": {}, "group_right": {},
}

func rejectUnscopedBareMetrics(query string) error {
	for i := 0; i < len(query); {
		ch := query[i]
		if ch == '"' {
			i = skipPromString(query, i)
			continue
		}
		if ch == '{' {
			i = skipPromBraces(query, i)
			continue
		}
		if ch == '[' {
			end := strings.IndexByte(query[i:], ']')
			if end < 0 {
				return fmt.Errorf("query has unbalanced range selector '['")
			}
			i += end + 1
			continue
		}
		if ch >= '0' && ch <= '9' {
			i = skipPromNumber(query, i)
			continue
		}
		if !isPromIdentStart(ch) {
			i++
			continue
		}
		next, err := validatePromIdentifier(query, i)
		if err != nil {
			return err
		}
		i = next
	}
	return nil
}

func skipPromString(q string, i int) int {
	for i++; i < len(q); i++ {
		if q[i] == '\\' && i+1 < len(q) {
			i++
			continue
		}
		if q[i] == '"' {
			return i + 1
		}
	}
	return i
}

func skipPromBraces(q string, i int) int {
	depth := 0
	for i < len(q) {
		switch q[i] {
		case '"':
			i = skipPromString(q, i)
		case '{':
			depth++
			i++
		case '}':
			depth--
			i++
			if depth == 0 {
				return i
			}
		default:
			i++
		}
	}
	return i
}

func skipPromNumber(q string, i int) int {
	for i++; i < len(q); i++ {
		c := q[i]
		isPart := (c >= '0' && c <= '9') || c == '.' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		if !isPart {
			return i
		}
	}
	return i
}

func validatePromIdentifier(q string, start int) (int, error) {
	i := start + 1
	for i < len(q) && isPromIdentPart(q[i]) {
		i++
	}
	ident := q[start:i]
	lower := strings.ToLower(ident)
	j := i
	for j < len(q) && (q[j] == ' ' || q[j] == '\t') {
		j++
	}
	if j < len(q) && (q[j] == '(' || q[j] == '{') {
		if _, isGroup := promQLGroupingKeywords[lower]; isGroup && q[j] == '(' {
			if end := strings.IndexByte(q[j:], ')'); end > 0 {
				return j + end + 1, nil
			}
		}
		return i, nil
	}
	if _, ok := promQLAllowedKeywords[lower]; ok {
		return i, nil
	}
	return i, fmt.Errorf("query contains unscoped metric selector %q without explicit namespace matcher", ident)
}

func isPromIdentStart(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '_' || ch == ':'
}

func isPromIdentPart(ch byte) bool {
	return isPromIdentStart(ch) || (ch >= '0' && ch <= '9')
}

// SecretNamesReferencedByService returns all Secret names mounted or referenced into Pods by svc,
// including credentialsSecretRef, volumes[].secret.secretName, volumes[].csi.nodePublishSecretRef,
// engine.imagePullSecrets, and container env/envFrom secret references.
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
	add(svc.Spec.ModelSource.CredentialsSecretRef)
	for _, ips := range svc.Spec.Engine.ImagePullSecrets {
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
	collectEnvAndFrom(svc.Spec.Engine.Env, svc.Spec.Engine.EnvFrom)
	for i := range svc.Spec.Roles {
		collectEnvAndFrom(svc.Spec.Roles[i].Env, svc.Spec.Roles[i].EnvFrom)
	}
	for i := range svc.Spec.InitContainers {
		collectEnvAndFrom(svc.Spec.InitContainers[i].Env, svc.Spec.InitContainers[i].EnvFrom)
	}
	for i := range svc.Spec.Sidecars {
		collectEnvAndFrom(svc.Spec.Sidecars[i].Env, svc.Spec.Sidecars[i].EnvFrom)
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
