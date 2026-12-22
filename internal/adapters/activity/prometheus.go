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
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	v1 "github.com/scclabs/inference/api/v1alpha1"
	"github.com/scclabs/inference/internal/metrics"
	"github.com/scclabs/inference/pkg/compiler"
)

const (
	// DefaultPrometheusActivityWindow is the default lookback range for PrometheusActivityProbe.
	DefaultPrometheusActivityWindow = 5 * time.Minute
	// DefaultPrometheusPollInterval is how often the background batch aggregator refreshes snapshots.
	DefaultPrometheusPollInterval = 30 * time.Second
	maxPromBackoffInterval        = 5 * time.Minute
	maxPromResponseBytes          = 4 << 20 // 4 MiB for 100k+ batched vector samples
)

// PrometheusActivityProbe aggregates active traffic timestamps across all deployments
// via a single background batch PromQL vector query per registered EngineProfile,
// storing results in a lock-free atomic snapshot so Reconcile hot paths never block
// on synchronous HTTP I/O.
type PrometheusActivityProbe struct {
	ServerAddress  string
	QueryTemplate  string
	Window         time.Duration
	PollInterval   time.Duration
	EngineProfiles *compiler.EngineProfileRegistry
	Client         *http.Client
	Now            func() time.Time
	// SkipSSRFCheck is intended for local httptest servers in unit tests only.
	SkipSSRFCheck bool

	clientOnce sync.Once
	sharedHTTP *http.Client
	snapshot   atomic.Pointer[map[types.NamespacedName]time.Time]
}

type promVectorResponse struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
		} `json:"result"`
	} `json:"data"`
}

// Start implements controller-runtime manager.Runnable so the batch probe runs
// asynchronously in the background without ever blocking Reconcile worker goroutines.
func (p *PrometheusActivityProbe) Start(ctx context.Context) error {
	log := logf.FromContext(ctx).WithName("prometheus-activity-probe")
	interval := p.PollInterval
	if interval <= 0 {
		interval = DefaultPrometheusPollInterval
	}
	backoff := interval

	runOnce := func() {
		if err := p.SyncOnce(ctx); err != nil {
			metrics.ActivityProbeErrors.Inc()
			backoff = min(backoff*2, maxPromBackoffInterval)
			log.Info("Prometheus activity batch sync failed", "error", err.Error(), "nextRetry", backoff.String())
			return
		}
		backoff = interval
	}

	runOnce()
	timer := time.NewTimer(backoff)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
			runOnce()
			timer.Reset(backoff)
		}
	}
}

// SyncOnce executes one batched PromQL poll across all configured queries and atomically
// updates the lock-free activity timestamp snapshot.
func (p *PrometheusActivityProbe) SyncOnce(ctx context.Context) error {
	addr := strings.TrimSpace(p.ServerAddress)
	if addr == "" {
		return nil
	}
	if !p.SkipSSRFCheck {
		if err := compiler.ValidateHTTPURLNoSSRF(addr); err != nil {
			return fmt.Errorf("invalid activity probe Prometheus address: %w", err)
		}
	}
	window := p.Window
	if window <= 0 {
		window = DefaultPrometheusActivityWindow
	}
	winStr := formatPromDuration(window)
	queries := p.batchQueries(winStr)
	if len(queries) == 0 {
		return nil
	}

	now := time.Now().UTC()
	if p.Now != nil {
		now = p.Now().UTC()
	}

	next := make(map[types.NamespacedName]time.Time)
	if prev := p.snapshot.Load(); prev != nil {
		// Retain last observed activity beyond Window (at least 2h) so deployments with
		// idleStopSeconds > Window do not lose recent traffic timestamps between reconciles.
		retention := max(window, 2*time.Hour)
		cutoff := now.Add(-retention)
		for k, ts := range *prev {
			if ts.After(cutoff) {
				next[k] = ts
			}
		}
	}

	var firstErr error
	for _, query := range queries {
		keys, err := p.queryActiveVector(ctx, addr, query)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		for _, k := range keys {
			next[k] = now
		}
	}
	p.snapshot.Store(&next)
	return firstErr
}

// LastActiveTime implements spi.ActivityProbe in O(1) lock-free memory access (< 50ns),
// merging the background Prometheus snapshot with AnnotationHeartbeatProbe.
func (p *PrometheusActivityProbe) LastActiveTime(ctx context.Context, svc *v1.InferenceDeployment) (*time.Time, error) {
	if svc == nil {
		return nil, nil
	}
	annTS, _ := (AnnotationHeartbeatProbe{}).LastActiveTime(ctx, svc)
	snap := p.snapshot.Load()
	if snap == nil {
		return annTS, nil
	}
	promTS, ok := (*snap)[types.NamespacedName{Namespace: svc.Namespace, Name: svc.Name}]
	if !ok {
		return annTS, nil
	}
	if annTS != nil && annTS.After(promTS) {
		return annTS, nil
	}
	ts := promTS
	return &ts, nil
}

func (p *PrometheusActivityProbe) batchQueries(window string) []string {
	if tmpl := strings.TrimSpace(p.QueryTemplate); tmpl != "" {
		return []string{strings.ReplaceAll(tmpl, "{{window}}", window)}
	}
	return p.EngineProfiles.ActivityBatchQueries(window)
}

func (p *PrometheusActivityProbe) httpClient() *http.Client {
	if p.Client != nil {
		return p.Client
	}
	p.clientOnce.Do(func() {
		dialer := &net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}
		transport := &http.Transport{
			MaxIdleConns:        16,
			MaxIdleConnsPerHost: 16,
			IdleConnTimeout:     90 * time.Second,
			DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
				if p.SkipSSRFCheck {
					return dialer.DialContext(ctx, network, address)
				}
				host, port, err := net.SplitHostPort(address)
				if err != nil {
					return nil, err
				}
				ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
				if err != nil {
					return nil, err
				}
				for _, ipAddr := range ips {
					if compiler.IsForbiddenMetadataOrLoopbackIP(ipAddr.IP) {
						return nil, fmt.Errorf("resolved IP %s for host %q is forbidden by SSRF policy", ipAddr.IP, host)
					}
				}
				if len(ips) == 0 {
					return nil, fmt.Errorf("no IP addresses resolved for host %q", host)
				}
				var lastErr error
				for _, ipAddr := range ips {
					conn, dialErr := dialer.DialContext(ctx, network, net.JoinHostPort(ipAddr.IP.String(), port))
					if dialErr == nil {
						return conn, nil
					}
					lastErr = dialErr
				}
				return nil, lastErr
			},
		}
		p.sharedHTTP = &http.Client{
			Timeout:   5 * time.Second,
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	})
	return p.sharedHTTP
}

func (p *PrometheusActivityProbe) queryActiveVector(
	ctx context.Context,
	addr, query string,
) ([]types.NamespacedName, error) {
	endpoint := strings.TrimRight(addr, "/") + "/api/v1/query?query=" + url.QueryEscape(query)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, err
	}
	resp, err := p.httpClient().Do(req)
	if err != nil {
		return nil, fmt.Errorf("query Prometheus activity: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 300 {
		return nil, fmt.Errorf("prometheus activity query returned HTTP %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxPromResponseBytes))
	if err != nil {
		return nil, err
	}
	var parsed promVectorResponse
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil, fmt.Errorf("decode Prometheus activity response: %w", err)
	}
	if parsed.Status != "success" {
		return nil, fmt.Errorf("prometheus activity query status %q", parsed.Status)
	}

	out := make([]types.NamespacedName, 0, len(parsed.Data.Result))
	for _, sample := range parsed.Data.Result {
		if len(sample.Value) < 2 {
			continue
		}
		valStr, ok := sample.Value[1].(string)
		if !ok {
			continue
		}
		v, err := strconv.ParseFloat(valStr, 64)
		if err != nil || v <= 0 {
			continue
		}
		ns := sample.Metric["namespace"]
		name := sample.Metric["service"]
		if name == "" {
			name = sample.Metric["deployment"]
		}
		if ns != "" && name != "" {
			out = append(out, types.NamespacedName{Namespace: ns, Name: name})
		}
	}
	return out, nil
}

func formatPromDuration(d time.Duration) string {
	secs := max(int64(d.Seconds()), 1)
	if secs%60 == 0 {
		return fmt.Sprintf("%dm", secs/60)
	}
	return fmt.Sprintf("%ds", secs)
}
