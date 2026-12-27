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
	defaultProbePeriodSeconds    = int64(10)
	defaultProbeTimeoutSeconds   = int64(1)
	defaultProbeFailureThreshold = int64(3)
)

// probeStartupBudgetSeconds returns the worst-case startup duration budget (in seconds)
// allowed by p, applying Kubernetes kubelet defaults for unset timing fields.
func probeStartupBudgetSeconds(p *corev1.Probe) int64 {
	if p == nil {
		return 0
	}
	initialDelay := max(int64(p.InitialDelaySeconds), 0)
	period := int64(p.PeriodSeconds)
	if period <= 0 {
		period = defaultProbePeriodSeconds
	}
	timeout := int64(p.TimeoutSeconds)
	if timeout <= 0 {
		timeout = defaultProbeTimeoutSeconds
	}
	failureThreshold := int64(p.FailureThreshold)
	if failureThreshold <= 0 {
		failureThreshold = defaultProbeFailureThreshold
	}
	return initialDelay + failureThreshold*max(period, timeout)
}

func buildProbe(p *v1.ProbeSpec) *corev1.Probe {
	if p == nil {
		return nil
	}
	var handler corev1.ProbeHandler
	switch {
	case p.HTTPGet != nil:
		path := p.HTTPGet.Path
		if path == "" {
			path = "/"
		}
		handler.HTTPGet = &corev1.HTTPGetAction{
			Path:   path,
			Port:   intstr.FromInt32(p.HTTPGet.Port),
			Scheme: p.HTTPGet.Scheme,
		}
	case p.TCPSocket != nil:
		handler.TCPSocket = &corev1.TCPSocketAction{
			Port: intstr.FromInt32(p.TCPSocket.Port),
		}
	case p.GRPC != nil:
		var svc *string
		if p.GRPC.Service != nil {
			s := *p.GRPC.Service
			svc = &s
		}
		handler.GRPC = &corev1.GRPCAction{
			Port:    p.GRPC.Port,
			Service: svc,
		}
	case p.Exec != nil:
		handler.Exec = &corev1.ExecAction{
			Command: append([]string(nil), p.Exec.Command...),
		}
	default:
		return nil
	}
	return &corev1.Probe{
		ProbeHandler:        handler,
		InitialDelaySeconds: p.InitialDelaySeconds,
		PeriodSeconds:       p.PeriodSeconds,
		TimeoutSeconds:      p.TimeoutSeconds,
		SuccessThreshold:    p.SuccessThreshold,
		FailureThreshold:    p.FailureThreshold,
	}
}

func validateProbeSpec(prefix string, p *v1.ProbeSpec, singleSuccess bool) error {
	if p == nil {
		return nil
	}
	count := 0
	if p.HTTPGet != nil {
		count++
		if p.HTTPGet.Port < 1 || p.HTTPGet.Port > 65535 {
			return fmt.Errorf("%s.httpGet.port must be in [1, 65535]", prefix)
		}
		if p.HTTPGet.Path != "" &&
			(!strings.HasPrefix(p.HTTPGet.Path, "/") || strings.ContainsAny(p.HTTPGet.Path, "\x00\r\n ")) {
			return fmt.Errorf("%s.httpGet.path %q must start with '/' and contain no whitespace", prefix, p.HTTPGet.Path)
		}
		if p.HTTPGet.Scheme != "" && p.HTTPGet.Scheme != corev1.URISchemeHTTP && p.HTTPGet.Scheme != corev1.URISchemeHTTPS {
			return fmt.Errorf("%s.httpGet.scheme %q must be HTTP or HTTPS", prefix, p.HTTPGet.Scheme)
		}
	}
	if p.TCPSocket != nil {
		count++
		if p.TCPSocket.Port < 1 || p.TCPSocket.Port > 65535 {
			return fmt.Errorf("%s.tcpSocket.port must be in [1, 65535]", prefix)
		}
	}
	if p.GRPC != nil {
		count++
		if p.GRPC.Port < 1 || p.GRPC.Port > 65535 {
			return fmt.Errorf("%s.grpc.port must be in [1, 65535]", prefix)
		}
		if p.GRPC.Service != nil && strings.ContainsAny(*p.GRPC.Service, "\x00\r\n") {
			return fmt.Errorf("%s.grpc.service contains control characters", prefix)
		}
	}
	if p.Exec != nil {
		count++
		if len(p.Exec.Command) == 0 {
			return fmt.Errorf("%s.exec.command must not be empty", prefix)
		}
		for i, c := range p.Exec.Command {
			if strings.ContainsAny(c, "\x00\r\n") {
				return fmt.Errorf("%s.exec.command[%d] contains control characters", prefix, i)
			}
		}
	}
	if count != 1 {
		return fmt.Errorf("%s must specify exactly one of httpGet, tcpSocket, grpc, or exec", prefix)
	}
	return validateProbeTiming(prefix, p, singleSuccess)
}

func validateProbeTiming(prefix string, p *v1.ProbeSpec, singleSuccess bool) error {
	if p.InitialDelaySeconds < 0 || p.PeriodSeconds < 0 || p.TimeoutSeconds < 0 ||
		p.SuccessThreshold < 0 || p.FailureThreshold < 0 {
		return fmt.Errorf("%s timing fields must be non-negative", prefix)
	}
	if singleSuccess && p.SuccessThreshold > 1 {
		return fmt.Errorf("%s.successThreshold must be 1", prefix)
	}
	return nil
}
