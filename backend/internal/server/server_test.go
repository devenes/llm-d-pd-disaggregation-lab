package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/config"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/events"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/telemetry"
)

func TestServerSimulatedInferTopologyAndBenchmark(t *testing.T) {
	cfg := config.Default()
	cfg.MockMode = true
	hub := events.NewHub(50, true)
	tracer, err := telemetry.NewTracerManager(context.Background(), cfg)
	if err != nil {
		t.Fatalf("failed creating tracer: %v", err)
	}
	metrics := telemetry.NewMetricsCollector(cfg)
	srv := New(cfg, nil, hub, tracer, metrics)

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Check /healthz and /readyz
	for _, path := range []string{"/healthz", "/readyz", "/api/topology", "/api/metrics", "/api/config"} {
		resp, err := http.Get(ts.URL + path)
		if err != nil {
			t.Fatalf("GET %s failed: %v", path, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 OK from %s, got %d", path, resp.StatusCode)
		}
	}

	// 2. Reject client-supplied upstream_url (SSRF protection)
	ssrfBody := `{"prompt":"hello","upstream_url":"http://169.254.169.254"}`
	ssrfResp, err := http.Post(ts.URL+"/api/infer", "application/json", strings.NewReader(ssrfBody))
	if err != nil {
		t.Fatalf("POST /api/infer failed: %v", err)
	}
	ssrfResp.Body.Close()
	if ssrfResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 Bad Request for SSRF attempt, got %d", ssrfResp.StatusCode)
	}

	// 3. Streaming inference request in simulated mode
	inferBody := `{"prompt":"Explain P/D disaggregation","max_tokens":8,"stream":true}`
	inferResp, err := http.Post(ts.URL+"/api/infer/stream", "application/json", strings.NewReader(inferBody))
	if err != nil {
		t.Fatalf("POST /api/infer/stream failed: %v", err)
	}
	reqID := inferResp.Header.Get("X-Request-Id")
	_, _ = io.ReadAll(inferResp.Body)
	inferResp.Body.Close()
	if inferResp.StatusCode != http.StatusOK || reqID == "" {
		t.Fatalf("expected 200 OK with X-Request-Id, got status=%d reqID=%q", inferResp.StatusCode, reqID)
	}

	// 4. Inspect stored RequestRecord and verify simulated provenance is never marked as live observed
	recResp, err := http.Get(ts.URL + "/api/requests/" + reqID)
	if err != nil {
		t.Fatalf("GET /api/requests/%s failed: %v", reqID, err)
	}
	defer recResp.Body.Close()
	var rec events.RequestRecord
	if err := json.NewDecoder(recResp.Body).Decode(&rec); err != nil {
		t.Fatalf("decode RequestRecord failed: %v", err)
	}
	if !rec.MockMode || rec.PrefillNodeName == "" || rec.DecodeNodeName == "" || rec.PrefillNodeName == rec.DecodeNodeName {
		t.Fatalf("expected distinct simulated prefill and decode nodes on record: %+v", rec)
	}
	for _, ev := range rec.Events {
		if ev.ObservationKind != events.ObservationSimulated {
			t.Fatalf("expected all simulated events to have ObservationSimulated, got %s on %s", ev.ObservationKind, ev.EventType)
		}
	}

	// 5. Run benchmark via POST /api/benchmarks/run
	benchPayload := []byte(`{"prompt_profile":"short","output_profile":"short","warmup_requests":0,"measured_requests":2,"concurrency":1}`)
	benchResp, err := http.Post(ts.URL+"/api/benchmarks/run", "application/json", bytes.NewReader(benchPayload))
	if err != nil {
		t.Fatalf("POST /api/benchmarks/run failed: %v", err)
	}
	defer benchResp.Body.Close()
	if benchResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /api/benchmarks/run, got %d", benchResp.StatusCode)
	}
}
