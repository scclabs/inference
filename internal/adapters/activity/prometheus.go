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

package activity

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/pkg/compiler"
)

const (
	// DefaultPrometheusActivityQueryTemplate checks recent request activity per service.
	DefaultPrometheusActivityQueryTemplate = `sum(increase(vllm:request_success_total{service="{{service}}",namespace="{{namespace}}"}[{{window}}]))`
	// DefaultPrometheusActivityWindow is the default lookback range for PrometheusActivityProbe.
	DefaultPrometheusActivityWindow = 5 * time.Minute
	maxPromResponseBytes            = 64 << 10
)

// PrometheusActivityProbe queries a Prometheus-compatible endpoint to determine
// whether an InferenceDeployment has handled recent traffic, falling back to
// AnnotationHeartbeatProbe when an annotation heartbeat is also present.
type PrometheusActivityProbe struct {
	ServerAddress string
	QueryTemplate string
	Window        time.Duration
	Client        *http.Client
	Now           func() time.Time
	// SkipSSRFCheck is intended for local httptest servers in unit tests only.
	SkipSSRFCheck bool
}

type promQueryResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Value []any `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

// LastActiveTime implements spi.ActivityProbe.
func (p *PrometheusActivityProbe) LastActiveTime(ctx context.Context, svc *v1.InferenceDeployment) (*time.Time, error) {
	if svc == nil {
		return nil, nil
	}
	annTS, _ := (AnnotationHeartbeatProbe{}).LastActiveTime(ctx, svc)

	addr := strings.TrimSpace(p.ServerAddress)
	if addr == "" {
		return annTS, nil
	}
	if !p.SkipSSRFCheck {
		if err := compiler.ValidateHTTPURLNoSSRF(addr); err != nil {
			return annTS, fmt.Errorf("invalid activity probe Prometheus address: %w", err)
		}
	}

	window := p.Window
	if window <= 0 {
		window = DefaultPrometheusActivityWindow
	}
	tmpl := strings.TrimSpace(p.QueryTemplate)
	if tmpl == "" {
		tmpl = DefaultPrometheusActivityQueryTemplate
	}
	query := strings.NewReplacer(
		"{{service}}", svc.Name,
		"{{namespace}}", svc.Namespace,
		"{{window}}", formatPromDuration(window),
	).Replace(tmpl)

	endpoint := strings.TrimRight(addr, "/") + "/api/v1/query?query=" + url.QueryEscape(query)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return annTS, err
	}
	httpClient := p.Client
	if httpClient == nil {
		httpClient = &http.Client{
			Timeout: 5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return annTS, fmt.Errorf("query Prometheus activity: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxPromResponseBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 300 {
		return annTS, fmt.Errorf("prometheus activity query returned HTTP %d", resp.StatusCode)
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxPromResponseBytes))
	if err != nil {
		return annTS, err
	}
	var parsed promQueryResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return annTS, fmt.Errorf("decode Prometheus activity response: %w", err)
	}
	if parsed.Status != "success" {
		return annTS, fmt.Errorf("prometheus activity query status %q", parsed.Status)
	}

	active := false
	for _, sample := range parsed.Data.Result {
		if len(sample.Value) < 2 {
			continue
		}
		valStr, ok := sample.Value[1].(string)
		if !ok {
			continue
		}
		if v, err := strconv.ParseFloat(valStr, 64); err == nil && v > 0 {
			active = true
			break
		}
	}
	if !active {
		return annTS, nil
	}
	now := time.Now().UTC()
	if p.Now != nil {
		now = p.Now().UTC()
	}
	if annTS != nil && annTS.After(now) {
		return annTS, nil
	}
	return &now, nil
}

func formatPromDuration(d time.Duration) string {
	secs := max(int64(d.Seconds()), 1)
	if secs%60 == 0 {
		return fmt.Sprintf("%dm", secs/60)
	}
	return fmt.Sprintf("%ds", secs)
}
