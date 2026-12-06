package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/benchmark"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/config"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/events"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/telemetry"
)

func newTestSimulatedServer(t *testing.T) (*Server, *httptest.Server) {
	t.Helper()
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
	t.Cleanup(ts.Close)
	return srv, ts
}

func TestServerSimulatedInferTopologyAndBenchmark(t *testing.T) {
	_, ts := newTestSimulatedServer(t)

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

	// 4. Inspect stored RequestRecord and verify simulated provenance and chronological offsets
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
	var prefillDoneMs, decodeStartMs, firstTokMs *float64
	for _, ev := range rec.Events {
		if ev.ObservationKind != events.ObservationSimulated {
			t.Fatalf("expected all simulated events to have ObservationSimulated, got %s on %s", ev.ObservationKind, ev.EventType)
		}
		switch ev.EventType {
		case events.EventPrefillCompleted:
			prefillDoneMs = ev.ElapsedMs
		case events.EventDecodeStarted:
			decodeStartMs = ev.ElapsedMs
		case events.EventModelFirstToken:
			firstTokMs = ev.ElapsedMs
		}
	}
	if prefillDoneMs == nil || decodeStartMs == nil || firstTokMs == nil {
		t.Fatalf("expected prefill.completed, decode.started, and model.first_token offsets to be present")
	}
	if !(*prefillDoneMs < *decodeStartMs && *decodeStartMs < *firstTokMs) {
		t.Fatalf("expected chronological simulated offsets prefill.completed (%.2f) < decode.started (%.2f) < first_token (%.2f)",
			*prefillDoneMs, *decodeStartMs, *firstTokMs)
	}

	// 5. Run benchmark via POST /api/benchmarks/run
	benchPayload := []byte(`{"name":"Smoke Bench","prompt_profile":"short","output_profile":"short","warmup_requests":0,"measured_requests":2,"concurrency":1}`)
	benchResp, err := http.Post(ts.URL+"/api/benchmarks/run", "application/json", bytes.NewReader(benchPayload))
	if err != nil {
		t.Fatalf("POST /api/benchmarks/run failed: %v", err)
	}
	defer benchResp.Body.Close()
	if benchResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /api/benchmarks/run, got %d", benchResp.StatusCode)
	}
	var report benchmark.BenchmarkReport
	if err := json.NewDecoder(benchResp.Body).Decode(&report); err != nil {
		t.Fatalf("decode BenchmarkReport failed: %v", err)
	}
	if report.Name != "Smoke Bench" {
		t.Fatalf("expected benchmark Name %q, got %q", "Smoke Bench", report.Name)
	}
	if report.VerifiedSeparateNodes == nil || !*report.VerifiedSeparateNodes {
		t.Fatalf("expected VerifiedSeparateNodes=true in simulated mode, got %v", report.VerifiedSeparateNodes)
	}
	if len(report.Samples) != 2 || report.Samples[0].PrefillNodeName == "" || report.Samples[0].DecodeNodeName == "" {
		t.Fatalf("expected benchmark samples to carry pod/node placement, got %+v", report.Samples)
	}
}

func TestServerRequestIDValidationAndCollision(t *testing.T) {
	_, ts := newTestSimulatedServer(t)

	send := func(customID string) (string, int) {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/api/infer", strings.NewReader(`{"prompt":"hello","max_tokens":4,"stream":false}`))
		req.Header.Set("Content-Type", "application/json")
		if customID != "" {
			req.Header.Set("X-Request-Id", customID)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST /api/infer failed: %v", err)
		}
		defer resp.Body.Close()
		_, _ = io.ReadAll(resp.Body)
		return resp.Header.Get("X-Request-Id"), resp.StatusCode
	}

	// Invalid X-Request-Id must be replaced by a safe generated ID.
	invalidGot, status := send("../bad id with spaces!")
	if status != http.StatusOK || !strings.HasPrefix(invalidGot, "req_") {
		t.Fatalf("expected invalid X-Request-Id to be replaced with generated req_ ID, got status=%d id=%q", status, invalidGot)
	}

	// Valid X-Request-Id is accepted once; colliding reuse gets a fresh unique ID.
	firstGot, status := send("custom-req-01")
	if status != http.StatusOK || firstGot != "custom-req-01" {
		t.Fatalf("expected valid X-Request-Id to be accepted, got status=%d id=%q", status, firstGot)
	}
	secondGot, status := send("custom-req-01")
	if status != http.StatusOK || secondGot == "custom-req-01" || !strings.HasPrefix(secondGot, "req_") {
		t.Fatalf("expected colliding X-Request-Id to get a fresh ID, got status=%d id=%q", status, secondGot)
	}
}

func TestServerBenchmarkValidationAndRingBufferEviction(t *testing.T) {
	srv, ts := newTestSimulatedServer(t)

	// Disallowed model must be rejected.
	badModelResp, err := http.Post(ts.URL+"/api/benchmarks/run", "application/json",
		strings.NewReader(`{"model":"evil/untrusted-model","measured_requests":1}`))
	if err != nil {
		t.Fatalf("POST /api/benchmarks/run failed: %v", err)
	}
	badModelResp.Body.Close()
	if badModelResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for disallowed benchmark model, got %d", badModelResp.StatusCode)
	}

	// Excessive max_tokens must be rejected.
	badTokResp, err := http.Post(ts.URL+"/api/benchmarks/run", "application/json",
		strings.NewReader(`{"max_tokens":999999,"measured_requests":1}`))
	if err != nil {
		t.Fatalf("POST /api/benchmarks/run failed: %v", err)
	}
	badTokResp.Body.Close()
	if badTokResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for excessive benchmark max_tokens, got %d", badTokResp.StatusCode)
	}

	// Seed 25 historical runs (newest at index 0 = run_24, oldest at index 24 = run_0) and ensure oldest is evicted.
	srv.benchMu.Lock()
	srv.benchRuns = make([]*benchmark.BenchmarkReport, 25)
	for i := 0; i < 25; i++ {
		srv.benchRuns[i] = &benchmark.BenchmarkReport{RunID: fmt.Sprintf("run_%d", 24-i)}
	}
	srv.benchMu.Unlock()

	okResp, err := http.Post(ts.URL+"/api/benchmarks/run", "application/json",
		strings.NewReader(`{"name":"Latest Run","warmup_requests":0,"measured_requests":1,"concurrency":1}`))
	if err != nil {
		t.Fatalf("POST /api/benchmarks/run failed: %v", err)
	}
	okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", okResp.StatusCode)
	}

	srv.benchMu.RLock()
	defer srv.benchMu.RUnlock()
	if len(srv.benchRuns) != 25 {
		t.Fatalf("expected 25 retained benchmark runs, got %d", len(srv.benchRuns))
	}
	if srv.benchRuns[0].Name != "Latest Run" {
		t.Fatalf("expected newest run at index 0, got %+v", srv.benchRuns[0])
	}
	if srv.benchRuns[1].RunID != "run_24" {
		t.Fatalf("expected previous newest run (run_24) at index 1, got %q", srv.benchRuns[1].RunID)
	}
	if srv.benchRuns[24].RunID != "run_1" {
		t.Fatalf("expected oldest run (run_0) to be evicted leaving run_1 at index 24, got %q", srv.benchRuns[24].RunID)
	}
}

func TestServerSimulatedNonStreamingSpansAndStreamingCancellation(t *testing.T) {
	srv, ts := newTestSimulatedServer(t)

	// 1. Non-streaming simulated request must populate spans with valid parent hierarchy.
	resp, err := http.Post(ts.URL+"/api/infer", "application/json", strings.NewReader(`{"prompt":"Non-streaming trace test","max_tokens":4,"stream":false}`))
	if err != nil {
		t.Fatalf("POST /api/infer failed: %v", err)
	}
	reqID := resp.Header.Get("X-Request-Id")
	_, _ = io.ReadAll(resp.Body)
	resp.Body.Close()

	rec, ok := srv.hub.GetRequest(reqID)
	if !ok {
		t.Fatalf("expected request record %q", reqID)
	}
	if rec.Trace.Status != "enriched" || len(rec.Trace.Spans) == 0 {
		t.Fatalf("expected enriched simulated trace spans in non-streaming mode, got %+v", rec.Trace)
	}
	foundDecodeSpan := false
	for _, sp := range rec.Trace.Spans {
		if sp.SpanID == "sim_span_decode" {
			foundDecodeSpan = true
			if sp.ParentSpanID != "sim_span_epp" {
				t.Fatalf("expected sim_span_decode ParentSpanID=sim_span_epp, got %q", sp.ParentSpanID)
			}
			if sp.DurationNs <= 0 || sp.EndTime == "" {
				t.Fatalf("expected positive DurationNs and non-empty EndTime on sim_span_decode, got %+v", sp)
			}
		}
	}
	if !foundDecodeSpan {
		t.Fatalf("expected sim_span_decode in simulated spans")
	}

	// 2. Mid-stream client cancellation must record cancelled status and decrement in-flight gauge.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cancelReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/api/infer/stream",
		strings.NewReader(`{"prompt":"Cancel stream mid-flight","max_tokens":18,"stream":true}`))
	cancelReq.Header.Set("Content-Type", "application/json")
	cancelReq.Header.Set("X-Request-Id", "req_sim_cancel_test")

	cancelResp, err := http.DefaultClient.Do(cancelReq)
	if err != nil {
		t.Fatalf("POST /api/infer/stream for cancel test failed: %v", err)
	}
	// Read the first SSE line to ensure streaming is actively in-flight, then cancel immediately.
	buf := make([]byte, 64)
	_, _ = cancelResp.Body.Read(buf)
	cancel()
	cancelResp.Body.Close()

	// Wait for the server handler goroutine to record cancellation and update Prometheus metrics.
	deadline := time.Now().Add(2 * time.Second)
	var (
		cancelRec *events.RequestRecord
		promText  string
	)
	for time.Now().Before(deadline) {
		r, exists := srv.hub.GetRequest("req_sim_cancel_test")
		promText = srv.metrics.RenderPrometheus()
		if exists && r.Status == "cancelled" &&
			strings.Contains(promText, "observer_requests_in_flight 0") &&
			strings.Contains(promText, `observer_requests_total{status="cancelled"} 1`) {
			cancelRec = r
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if cancelRec == nil || cancelRec.Status != "cancelled" {
		t.Fatalf("expected simulated streaming cancellation to mark status=cancelled, got rec=%+v\nmetrics:\n%s", cancelRec, promText)
	}
	if !strings.Contains(promText, "observer_requests_in_flight 0") || !strings.Contains(promText, `observer_requests_total{status="cancelled"} 1`) {
		t.Fatalf("expected in-flight gauge=0 and cancelled counter=1 after cancellation, got:\n%s", promText)
	}
}
