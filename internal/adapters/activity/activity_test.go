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

func TestPrometheusActivityProbe(t *testing.T) {
	var lastQuery string
	var resultVal string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastQuery = r.URL.Query().Get("query")
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"value":[1700000000,"` + resultVal + `"]}]}}`))
	}))
	defer srv.Close()

	now := time.Date(2026, 12, 20, 13, 0, 0, 0, time.UTC)
	svc := &v1.InferenceDeployment{
		ObjectMeta: metav1.ObjectMeta{Name: "qwen", Namespace: "ai"},
	}

	// SSRF protection blocks loopback when SkipSSRFCheck is false.
	strictProbe := &PrometheusActivityProbe{ServerAddress: srv.URL}
	if _, err := strictProbe.LastActiveTime(context.Background(), svc); err == nil {
		t.Fatal("expected SSRF check to block loopback Prometheus address")
	}

	probe := &PrometheusActivityProbe{
		ServerAddress: srv.URL,
		Client:        srv.Client(),
		Now:           func() time.Time { return now },
		SkipSSRFCheck: true,
	}

	resultVal = "0"
	if ts, err := probe.LastActiveTime(context.Background(), svc); err != nil || ts != nil {
		t.Fatalf("zero activity = (%v, %v), want (nil, nil)", ts, err)
	}
	if !strings.Contains(lastQuery, `service="qwen"`) || !strings.Contains(lastQuery, `namespace="ai"`) {
		t.Fatalf("unexpected PromQL query: %q", lastQuery)
	}

	resultVal = "12.5"
	ts, err := probe.LastActiveTime(context.Background(), svc)
	if err != nil || ts == nil || !ts.Equal(now) {
		t.Fatalf("active query = (%v, %v), want %v", ts, err, now)
	}
}
