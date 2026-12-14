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
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	v1 "github.com/scclabs/infersvc/api/v1alpha1"
)

func TestHTTPCoordinatorBroadcastsAllEndpoints(t *testing.T) {
	type callRecord struct {
		path string
		body map[string]any
	}
	const numPods = 3
	records := make([][]callRecord, numPods)
	var mu sync.Mutex
	servers := make([]*httptest.Server, numPods)
	endpoints := make([]string, numPods)

	for i := range numPods {
		idx := i
		servers[i] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			records[idx] = append(records[idx], callRecord{path: r.URL.Path, body: body})
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		}))
		t.Cleanup(servers[i].Close)
		endpoints[i] = servers[i].URL
	}

	coord := &HTTPCoordinator{}
	req := SyncRequest{
		Namespace:           "rl",
		RolloutServiceName:  "qwen-rollout",
		EngineEndpoints:     endpoints,
		Protocol:            "nccl-rdma",
		SleepLevel:          2,
		TargetPolicyVersion: "step-1200",
		CheckpointPath:      "/checkpoints/step-1200",
		Rendezvous: &v1.RolloutRendezvousSpec{
			MasterAddr: "trainer-0.rl.svc",
			MasterPort: 29500,
			WorldSize:  8,
			GroupName:  "grpo-sync",
		},
		DrainTimeout:             15 * time.Second,
		AbortInFlightOnTimeout:   true,
		FlushEPPAndEngineKVCache: true,
	}

	ctx := context.Background()
	if err := coord.Drain(ctx, req); err != nil {
		t.Fatalf("Drain failed: %v", err)
	}
	if err := coord.SyncWeights(ctx, req); err != nil {
		t.Fatalf("SyncWeights failed: %v", err)
	}
	if err := coord.FlushCache(ctx, req); err != nil {
		t.Fatalf("FlushCache failed: %v", err)
	}

	for i := range numPods {
		if len(records[i]) != 4 {
			t.Fatalf("pod %d received %d calls, want 4 (/sleep, /update_weights, /reset_prefix_cache, /wake_up)", i, len(records[i]))
		}
		if records[i][0].path != "/sleep" || records[i][0].body["level"] != float64(2) {
			t.Errorf("pod %d sleep call = %+v, want level=2", i, records[i][0])
		}
		if records[i][1].path != "/update_weights" || records[i][1].body["checkpoint_path"] != "/checkpoints/step-1200" {
			t.Errorf("pod %d update_weights call = %+v", i, records[i][1])
		}
		rdzv, _ := records[i][1].body["rendezvous"].(map[string]any)
		if rdzv["master_addr"] != "trainer-0.rl.svc" || rdzv["master_port"] != float64(29500) {
			t.Errorf("pod %d rendezvous = %+v", i, rdzv)
		}
		if records[i][2].path != "/reset_prefix_cache" || records[i][3].path != "/wake_up" {
			t.Errorf("pod %d flush/wake calls = %+v", i, records[i][2:])
		}
	}
}

func TestHTTPCoordinatorFailsBarrierIfAnyPodFails(t *testing.T) {
	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer okSrv.Close()
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer badSrv.Close()

	coord := &HTTPCoordinator{}
	err := coord.Drain(context.Background(), SyncRequest{
		EngineEndpoints: []string{okSrv.URL, badSrv.URL},
		SleepLevel:      1,
	})
	if err == nil || !strings.Contains(err.Error(), "1/2 endpoints") {
		t.Fatalf("expected partial failure error naming 1/2 endpoints, got: %v", err)
	}
}
