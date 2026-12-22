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
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	v1 "github.com/scclabs/inference/api/v1alpha1"
)

func TestAnnotationHeartbeatProbe(t *testing.T) {
	probe := AnnotationHeartbeatProbe{}
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen", Namespace: "ai"},
	}

	if ts, err := probe.LastActiveTime(context.Background(), svc); err != nil || ts != nil {
		t.Fatalf("empty annotations = (%v, %v), want (nil, nil)", ts, err)
	}

	want := time.Date(2026, 12, 20, 12, 34, 56, 0, time.UTC)
	svc.Annotations = map[string]string{v1.AnnotationLastActiveAt: want.Format(time.RFC3339)}
	ts, err := probe.LastActiveTime(context.Background(), svc)
	if err != nil || ts == nil || !ts.Equal(want) {
		t.Fatalf("valid annotation = (%v, %v), want %v", ts, err, want)
	}

	svc.Annotations[v1.AnnotationLastActiveAt] = "not-a-timestamp"
	if _, err := probe.LastActiveTime(context.Background(), svc); err == nil {
		t.Fatal("expected parse error for malformed timestamp annotation")
	}
}

func TestPrometheusActivityProbeBatchSyncAndLockFreeRead(t *testing.T) {
	var queries []string
	var hits atomic.Int32
	var resultVal string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		queries = append(queries, r.URL.Query().Get("query"))
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"namespace":"ai","service":"qwen"},"value":[1700000000,"` + resultVal + `"]}]}}`))
	}))
	defer srv.Close()

	now := time.Date(2026, 12, 20, 13, 0, 0, 0, time.UTC)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen", Namespace: "ai"},
	}

	// SSRF protection blocks loopback when SkipSSRFCheck is false.
	strictProbe := &PrometheusActivityProbe{ServerAddress: srv.URL}
	if err := strictProbe.SyncOnce(context.Background()); err == nil {
		t.Fatal("expected SSRF check to block loopback Prometheus address")
	}

	probe := &PrometheusActivityProbe{
		ServerAddress: srv.URL,
		Client:        srv.Client(),
		Now:           func() time.Time { return now },
		SkipSSRFCheck: true,
	}

	// Zero traffic yields nil timestamp.
	resultVal = "0"
	if err := probe.SyncOnce(context.Background()); err != nil {
		t.Fatalf("SyncOnce(0): %v", err)
	}
	if len(queries) == 0 || !strings.Contains(queries[0], "sum by (namespace, service)") {
		t.Fatalf("expected batched PromQL aggregation query, got: %v", queries)
	}
	if ts, err := probe.LastActiveTime(context.Background(), svc); err != nil || ts != nil {
		t.Fatalf("zero activity = (%v, %v), want (nil, nil)", ts, err)
	}

	// Active traffic populates snapshot; repeated LastActiveTime calls trigger zero HTTP requests.
	resultVal = "12.5"
	if err := probe.SyncOnce(context.Background()); err != nil {
		t.Fatalf("SyncOnce(12.5): %v", err)
	}
	hitsBeforeRead := hits.Load()
	ts, err := probe.LastActiveTime(context.Background(), svc)
	if err != nil || ts == nil || !ts.Equal(now) {
		t.Fatalf("active lookup = (%v, %v), want %v", ts, err, now)
	}
	if hits.Load() != hitsBeforeRead {
		t.Fatalf("LastActiveTime must be lock-free in-memory lookup with zero HTTP calls")
	}

	// Newer annotation heartbeat overrides older snapshot timestamp.
	newer := now.Add(2 * time.Minute)
	svc.Annotations = map[string]string{v1.AnnotationLastActiveAt: newer.Format(time.RFC3339)}
	ts, err = probe.LastActiveTime(context.Background(), svc)
	if err != nil || ts == nil || !ts.Equal(newer) {
		t.Fatalf("annotation override = (%v, %v), want %v", ts, err, newer)
	}
}
