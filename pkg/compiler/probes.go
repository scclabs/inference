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
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

const (
	// engineHealthPath is served by vLLM, SGLang, and custom HTTP servers by default.
	engineHealthPath = "/health"
	// tritonReadyPath and tritonLivePath are the standard Triton Inference Server health endpoints.
	tritonReadyPath = "/v2/health/ready"
	tritonLivePath  = "/v2/health/live"

	startupPeriodSeconds    = 10
	startupFailureThreshold = 200

	readinessPeriodSeconds    = 10
	readinessTimeoutSeconds   = 5
	readinessFailureThreshold = 3

	livenessPeriodSeconds    = 30
	livenessTimeoutSeconds   = 10
	livenessFailureThreshold = 6
)

// ValidateProbesSpec validates optional probe overrides.
func ValidateProbesSpec(probes *v1.InferProbesSpec) error {
	if probes == nil {
		return nil
	}
	for name, p := range map[string]*v1.InferProbeSpec{
		"startup":   probes.Startup,
		"readiness": probes.Readiness,
		"liveness":  probes.Liveness,
	} {
		if p == nil {
			continue
		}
		if p.Path != "" && (!strings.HasPrefix(p.Path, "/") || strings.ContainsAny(p.Path, "\x00\r\n ")) {
			return fmt.Errorf("spec.engine.probes.%s.path must be a valid HTTP path starting with '/', got %q", name, p.Path)
		}
		if p.InitialDelaySeconds < 0 || p.PeriodSeconds < 0 || p.TimeoutSeconds < 0 || p.FailureThreshold < 0 {
			return fmt.Errorf("spec.engine.probes.%s timing values must be non-negative", name)
		}
	}
	return nil
}

func engineHTTPProbesWithRegistry(
	svc *v1.InferenceDeployment,
	reg *EngineProfileRegistry,
) (readiness, startup, liveness *corev1.Probe) {
	port := EffectiveServingPort(svc)
	defaultReadyPath := engineHealthPath
	defaultLivePath := engineHealthPath
	if profile, ok := resolveEngineProfile(svc, reg); ok {
		if profile.DefaultReadinessPath != "" {
			defaultReadyPath = profile.DefaultReadinessPath
		}
		if profile.DefaultLivenessPath != "" {
			defaultLivePath = profile.DefaultLivenessPath
		}
	}

	var overrides *v1.InferProbesSpec
	if svc.Spec.Engine.Probes != nil {
		overrides = svc.Spec.Engine.Probes
	}

	readiness = buildHTTPProbe(
		port, defaultReadyPath,
		0, readinessPeriodSeconds, readinessTimeoutSeconds, readinessFailureThreshold,
		probeOverride(overrides, func(p *v1.InferProbesSpec) *v1.InferProbeSpec { return p.Readiness }),
		true,
	)
	startup = buildHTTPProbe(
		port, defaultReadyPath,
		0, startupPeriodSeconds, readinessTimeoutSeconds, startupFailureThreshold,
		probeOverride(overrides, func(p *v1.InferProbesSpec) *v1.InferProbeSpec { return p.Startup }),
		true,
	)
	liveness = buildHTTPProbe(
		port, defaultLivePath,
		0, livenessPeriodSeconds, livenessTimeoutSeconds, livenessFailureThreshold,
		probeOverride(overrides, func(p *v1.InferProbesSpec) *v1.InferProbeSpec { return p.Liveness }),
		true,
	)
	return readiness, startup, liveness
}

func probeOverride(
	probes *v1.InferProbesSpec,
	pick func(*v1.InferProbesSpec) *v1.InferProbeSpec,
) *v1.InferProbeSpec {
	if probes == nil {
		return nil
	}
	return pick(probes)
}

func buildHTTPProbe(
	port int32,
	defaultPath string,
	defaultDelay, defaultPeriod, defaultTimeout, defaultThreshold int32,
	override *v1.InferProbeSpec,
	defaultEnabled bool,
) *corev1.Probe {
	enabled := defaultEnabled
	path := defaultPath
	delay := defaultDelay
	period := defaultPeriod
	timeout := defaultTimeout
	threshold := defaultThreshold

	if override != nil {
		if override.Enabled != nil {
			enabled = *override.Enabled
		}
		if override.Path != "" {
			path = override.Path
		}
		if override.InitialDelaySeconds > 0 {
			delay = override.InitialDelaySeconds
		}
		if override.PeriodSeconds > 0 {
			period = override.PeriodSeconds
		}
		if override.TimeoutSeconds > 0 {
			timeout = override.TimeoutSeconds
		}
		if override.FailureThreshold > 0 {
			threshold = override.FailureThreshold
		}
	}
	if !enabled {
		return nil
	}
	return &corev1.Probe{
		ProbeHandler: corev1.ProbeHandler{
			HTTPGet: &corev1.HTTPGetAction{
				Path: path,
				Port: intstr.FromInt32(port),
			},
		},
		InitialDelaySeconds: delay,
		PeriodSeconds:       period,
		TimeoutSeconds:      timeout,
		FailureThreshold:    threshold,
	}
}

func buildReadyCheckProbe(rc *v1.ReadyCheckSpec) *corev1.Probe {
	if rc == nil {
		return nil
	}
	var handler corev1.ProbeHandler
	switch {
	case rc.TCPSocket != nil:
		handler.TCPSocket = &corev1.TCPSocketAction{Port: intstr.FromInt32(rc.TCPSocket.Port)}
	case rc.HTTPGet != nil:
		p := rc.HTTPGet.Path
		if p == "" {
			p = "/"
		}
		handler.HTTPGet = &corev1.HTTPGetAction{
			Path:   p,
			Port:   intstr.FromInt32(rc.HTTPGet.Port),
			Scheme: rc.HTTPGet.Scheme,
		}
	case rc.Exec != nil:
		handler.Exec = &corev1.ExecAction{Command: append([]string(nil), rc.Exec.Command...)}
	default:
		return nil
	}
	period := rc.PeriodSeconds
	if period <= 0 {
		period = 5
	}
	timeout := rc.TimeoutSeconds
	if timeout <= 0 {
		timeout = 5
	}
	threshold := rc.FailureThreshold
	if threshold <= 0 {
		threshold = 30
	}
	return &corev1.Probe{
		ProbeHandler:        handler,
		InitialDelaySeconds: rc.InitialDelaySeconds,
		PeriodSeconds:       period,
		TimeoutSeconds:      timeout,
		FailureThreshold:    threshold,
	}
}
