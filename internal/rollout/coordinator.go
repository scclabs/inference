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
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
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
// rollout pool so multi-replica pools synchronize atomically. Redirects are disabled
// to prevent SSRF redirection attacks and each step uses a bounded timeout.
type HTTPCoordinator struct {
	Client      *http.Client
	BearerToken string
}

func (c *HTTPCoordinator) httpClient() *http.Client {
	if c.Client != nil {
		return c.Client
	}
	return &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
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
	errs := make([]string, len(endpoints))
	var wg sync.WaitGroup
	for i, ep := range endpoints {
		ep = strings.TrimRight(strings.TrimSpace(ep), "/")
		if ep == "" {
			continue
		}
		wg.Add(1)
		go func(idx int, target string) {
			defer wg.Done()
			if callErr := c.postRaw(ctx, target+path, raw); callErr != nil {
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

func (c *HTTPCoordinator) postRaw(ctx context.Context, url string, raw []byte) error {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	if c.BearerToken != "" {
		httpReq.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	resp, err := c.httpClient().Do(httpReq)
	if err != nil {
		return fmt.Errorf("POST %s: %w", url, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("POST %s returned HTTP %d", url, resp.StatusCode)
	}
	return nil
}
