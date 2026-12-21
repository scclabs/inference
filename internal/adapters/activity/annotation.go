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

// Package activity provides built-in spi.ActivityProbe implementations for
// driving spec.lifecycle.idleStopSeconds from real request activity.
package activity

import (
	"context"
	"strings"
	"time"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

// AnnotationHeartbeatProbe reads the inference.scclabs.dev/last-active-at RFC3339
// annotation updated by an external gateway or activator without requiring
// Prometheus or direct /status writes.
type AnnotationHeartbeatProbe struct{}

// LastActiveTime implements spi.ActivityProbe.
func (AnnotationHeartbeatProbe) LastActiveTime(_ context.Context, svc *v1.InferenceDeployment) (*time.Time, error) {
	if svc == nil || len(svc.Annotations) == 0 {
		return nil, nil
	}
	raw := strings.TrimSpace(svc.Annotations[v1.AnnotationLastActiveAt])
	if raw == "" {
		return nil, nil
	}
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return &ts, nil
	}
	ts, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		return nil, err
	}
	return &ts, nil
}
