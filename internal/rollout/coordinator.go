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

package rollout

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

const (
	// DefaultMaxBroadcastConcurrency caps concurrent per-Pod rollout HTTP requests
	// so large rollout pools do not exhaust file descriptors or goroutines.
	DefaultMaxBroadcastConcurrency = 32
	maxResponseBodyBytes           = 64 << 10
)

// SyncRequest describes one synchronized weight update barrier across all Ready
// Pod endpoints of an RLRollout pool.
type SyncRequest struct {
	Namespace                string
	RolloutServiceName       string
	EngineEndpoints          []string
	Protocol                 string
	SleepLevel               int32
	TargetPolicyVersion      string
	CheckpointPath           string
	Rendezvous               *v1.RolloutRendezvousSpec
	DrainTimeout             time.Duration
	AbortInFlightOnTimeout   bool
	FlushEPPAndEngineKVCache bool
}

// Coordinator drives the control-plane steps of an RL rollout weight sync barrier.
type Coordinator interface {
	Drain(ctx context.Context, req SyncRequest) error
	SyncWeights(ctx context.Context, req SyncRequest) error
	FlushCache(ctx context.Context, req SyncRequest) error
}

// NoopCoordinator succeeds immediately for every phase; used when direct HTTP
// engine control is disabled or in unit/envtest runs without live engine pods.
type NoopCoordinator struct{}

func (NoopCoordinator) Drain(context.Context, SyncRequest) error       { return nil }
func (NoopCoordinator) SyncWeights(context.Context, SyncRequest) error { return nil }
func (NoopCoordinator) FlushCache(context.Context, SyncRequest) error  { return nil }

// HTTPCoordinator broadcasts vLLM/SGLang control calls (/sleep, /update_weights,
// /reset_prefix_cache, /wake_up) concurrently to every Ready Pod endpoint in the
// rollout pool with pooled keep-alive HTTP connections, bounded concurrency, optional
// TLS/mTLS + bearer token authentication, and SSRF redirect blocking.
type HTTPCoordinator struct {
	Client          *http.Client
	BearerToken     string
	BearerTokenFile string
	TLSCAFile       string
	TLSClientCert   string
	TLSClientKey    string
	MaxConcurrency  int

	clientOnce    sync.Once
	defaultClient *http.Client
}

func (c *HTTPCoordinator) httpClient() *http.Client {
	if c.Client != nil {
		return c.Client
	}
	c.clientOnce.Do(func() {
		transport := &http.Transport{
			MaxIdleConns:          128,
			MaxIdleConnsPerHost:   64,
			IdleConnTimeout:       30 * time.Second,
			TLSHandshakeTimeout:   5 * time.Second,
			ResponseHeaderTimeout: 10 * time.Second,
		}
		if tlsCfg, err := c.buildTLSConfig(); err == nil && tlsCfg != nil {
			transport.TLSClientConfig = tlsCfg
		}
		c.defaultClient = &http.Client{
			Timeout:   15 * time.Second,
			Transport: transport,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	})
	return c.defaultClient
}

func (c *HTTPCoordinator) buildTLSConfig() (*tls.Config, error) {
	if c.TLSCAFile == "" && c.TLSClientCert == "" {
		return nil, nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if c.TLSCAFile != "" {
		pemBytes, err := os.ReadFile(c.TLSCAFile)
		if err != nil {
			return nil, fmt.Errorf("read rollout TLS CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("parse rollout TLS CA file %s", c.TLSCAFile)
		}
		cfg.RootCAs = pool
	}
	if c.TLSClientCert != "" && c.TLSClientKey != "" {
		cert, err := tls.LoadX509KeyPair(c.TLSClientCert, c.TLSClientKey)
		if err != nil {
			return nil, fmt.Errorf("load rollout mTLS client keypair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func (c *HTTPCoordinator) resolveBearerToken() string {
	if c.BearerToken != "" {
		return c.BearerToken
	}
	if c.BearerTokenFile == "" {
		return ""
	}
	raw, err := os.ReadFile(c.BearerTokenFile)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(raw))
}

func (c *HTTPCoordinator) Drain(ctx context.Context, req SyncRequest) error {
	if len(req.EngineEndpoints) == 0 {
		return nil
	}
	level := req.SleepLevel
	if level != 1 && level != 2 {
		level = 1
	}
	payload := map[string]any{
		"level":                 level,
		"drain_timeout_seconds": int(req.DrainTimeout.Seconds()),
		"abort_in_flight":       req.AbortInFlightOnTimeout,
		"target_policy_version": req.TargetPolicyVersion,
	}
	return c.broadcastJSON(ctx, req.EngineEndpoints, "/sleep", payload)
}

func (c *HTTPCoordinator) SyncWeights(ctx context.Context, req SyncRequest) error {
	if len(req.EngineEndpoints) == 0 {
		return nil
	}
	payload := map[string]any{
		"protocol":       req.Protocol,
		"policy_version": req.TargetPolicyVersion,
	}
	if req.CheckpointPath != "" {
		payload["checkpoint_path"] = req.CheckpointPath
	}
	if req.Rendezvous != nil {
		rdzv := map[string]any{}
		if req.Rendezvous.MasterAddr != "" {
			rdzv["master_addr"] = req.Rendezvous.MasterAddr
		}
		port := req.Rendezvous.MasterPort
		if port == 0 {
			port = 29500
		}
		rdzv["master_port"] = port
		if req.Rendezvous.WorldSize > 0 {
			rdzv["world_size"] = req.Rendezvous.WorldSize
		}
		if req.Rendezvous.GroupName != "" {
			rdzv["group_name"] = req.Rendezvous.GroupName
		}
		payload["rendezvous"] = rdzv
	}
	return c.broadcastJSON(ctx, req.EngineEndpoints, "/update_weights", payload)
}

func (c *HTTPCoordinator) FlushCache(ctx context.Context, req SyncRequest) error {
	if len(req.EngineEndpoints) == 0 {
		return nil
	}
	if req.FlushEPPAndEngineKVCache {
		if err := c.broadcastJSON(ctx, req.EngineEndpoints, "/reset_prefix_cache", map[string]any{}); err != nil {
			return err
		}
	}
	return c.broadcastJSON(ctx, req.EngineEndpoints, "/wake_up", map[string]any{})
}

func (c *HTTPCoordinator) broadcastJSON(ctx context.Context, endpoints []string, path string, body any) error {
	raw, err := json.Marshal(body)
	if err != nil {
		return err
	}
	limit := c.MaxConcurrency
	if limit <= 0 {
		limit = DefaultMaxBroadcastConcurrency
	}
	sem := make(chan struct{}, limit)
	token := c.resolveBearerToken()
	errs := make([]string, len(endpoints))
	var wg sync.WaitGroup
	for i, ep := range endpoints {
		ep = strings.TrimRight(strings.TrimSpace(ep), "/")
		if ep == "" {
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(idx int, target string) {
			defer wg.Done()
			defer func() { <-sem }()
			if callErr := c.postRaw(ctx, target+path, raw, token); callErr != nil {
				errs[idx] = callErr.Error()
			}
		}(i, ep)
	}
	wg.Wait()

	var failed []string
	for _, msg := range errs {
		if msg != "" {
			failed = append(failed, msg)
		}
	}
	if len(failed) > 0 {
		return fmt.Errorf("rollout broadcast %s failed on %d/%d endpoints: %s",
			path, len(failed), len(endpoints), strings.Join(failed, "; "))
	}
	return nil
}

func (c *HTTPCoordinator) postRaw(ctx context.Context, url string, raw []byte, token string) error {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if token != "" {
		httpReq.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := c.httpClient().Do(httpReq)
	if err != nil {
		return fmt.Errorf("POST %s: %w", url, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxResponseBodyBytes))
		_ = resp.Body.Close()
	}()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("POST %s returned HTTP %d", url, resp.StatusCode)
	}
	return nil
}
