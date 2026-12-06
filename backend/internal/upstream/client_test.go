package upstream

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/config"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/events"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/k8s"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/telemetry"
)

func TestClientStreamingCancellationAndSpanCorrelation(t *testing.T) {
	// 1. Mock upstream vLLM / EPP router that emits an initial empty role chunk followed by content tokens
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("x-went-into-resp-headers", "true")
		w.Header().Set("x-gateway-destination-endpoint", "10.24.0.12:8000")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)

		// Initial empty role chunk (must NOT be counted as first token)
		_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n")
		if flusher != nil {
			flusher.Flush()
		}
		time.Sleep(15 * time.Millisecond)

		for _, tok := range []string{"Prefill ", "then ", "Decode"} {
			_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%q}}]}\n\n", tok)
			if flusher != nil {
				flusher.Flush()
			}
			time.Sleep(5 * time.Millisecond)
		}
		_, _ = fmt.Fprintf(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":24,\"completion_tokens\":3}}\n\n")
		_, _ = fmt.Fprintf(w, "data: [DONE]\n\n")
	}))
	defer upstreamSrv.Close()

	cfg := config.Default()
	cfg.MockMode = false
	cfg.UpstreamURL = upstreamSrv.URL
	cfg.AllowedUpstreamHosts = []string{"127.0.0.1", "localhost"}

	hub := events.NewHub(20, true)
	metrics := telemetry.NewMetricsCollector(cfg)
	inspector := k8s.NewInspector(cfg)
	client := NewClient(cfg, hub, nil, metrics, inspector)

	startTime := time.Now().UTC()
	hub.CreateRequest("req_live_1", "trace_live_1", cfg.DefaultModel, cfg.RouterMode, "standard-traffic", true, false, "", map[string]any{}, startTime)
	recW := httptest.NewRecorder()

	client.Forward(context.Background(), "req_live_1", startTime, InferRequest{
		Model:     cfg.DefaultModel,
		Messages:  []ChatMessage{{Role: "user", Content: "Hello P/D"}},
		MaxTokens: 16,
		Stream:    true,
	}, recW, true)

	rec, ok := hub.GetRequest("req_live_1")
	if !ok || rec.Status != "completed" {
		t.Fatalf("expected request to complete, got: %+v", rec)
	}
	if rec.Timings.PromptTokens != 24 || rec.Timings.CompletionTokens != 3 {
		t.Fatalf("expected 24 prompt tokens and 3 completion tokens, got %d / %d", rec.Timings.PromptTokens, rec.Timings.CompletionTokens)
	}
	if rec.Timings.TTFTMs.ObservationKind != events.ObservationMeasured || rec.Timings.TTFTMs.Value == nil {
		t.Fatalf("expected measured TTFT, got %+v", rec.Timings.TTFTMs)
	}

	// 2. Correlate Jaeger P/D spans into the request
	spans := []events.SpanNode{
		{
			SpanID:        "sp_epp",
			TraceID:       "trace_live_1",
			OperationName: "llm_d.epp",
			ServiceName:   "llm-d-epp",
			Component:     "epp",
			Role:          "router",
			Attributes: map[string]any{
				"llm_d.epp.pd.disaggregation_used": true,
				"llm_d.epp.pd.prefill_pod_address": "10.24.0.11",
				"llm_d.epp.pd.prefill_pod_port":    "8000",
			},
		},
		{
			SpanID:        "sp_prefill",
			ParentSpanID:  "sp_epp",
			TraceID:       "trace_live_1",
			OperationName: "prefill",
			ServiceName:   "llm-d-disagg-sidecar",
			Component:     "prefill-worker",
			Role:          "prefill",
			DurationMs:    22.4,
			Attributes: map[string]any{
				"llm_d.pd_proxy.prefill_target":      "10.24.0.11:8000",
				"llm_d.pd_proxy.prefill.duration_ms": 22.4,
			},
		},
		{
			SpanID:        "sp_decode",
			ParentSpanID:  "sp_epp",
			TraceID:       "trace_live_1",
			OperationName: "decode",
			ServiceName:   "llm-d-disagg-sidecar",
			Component:     "decode-worker",
			Role:          "decode",
			DurationMs:    48.1,
			Attributes: map[string]any{
				"llm_d.pd_proxy.decode.duration_ms":      48.1,
				"llm_d.pd_proxy.coordinator_overhead_ms": 1.8,
			},
		},
	}

	client.CorrelateSpansIntoRequest(context.Background(), "req_live_1", "trace_live_1", spans)
	enriched, _ := hub.GetRequest("req_live_1")
	if enriched.DisaggregationUsed == nil || !*enriched.DisaggregationUsed {
		t.Fatalf("expected DisaggregationUsed=true after span correlation")
	}
	if enriched.PrefillEndpoint != "10.24.0.11:8000" {
		t.Fatalf("expected prefill endpoint 10.24.0.11:8000, got %s", enriched.PrefillEndpoint)
	}
	if enriched.Timings.PrefillDurationMs.Value == nil || *enriched.Timings.PrefillDurationMs.Value != 22.4 {
		t.Fatalf("expected prefill duration 22.4ms, got %+v", enriched.Timings.PrefillDurationMs)
	}
	if enriched.Timings.DecodeDurationMs.Value == nil || *enriched.Timings.DecodeDurationMs.Value != 48.1 {
		t.Fatalf("expected decode duration 48.1ms, got %+v", enriched.Timings.DecodeDurationMs)
	}

	// 3. Test request cancellation handling
	cancelCtx, cancel := context.WithCancel(context.Background())
	cancel()
	hub.CreateRequest("req_cancel_1", "trace_cancel_1", cfg.DefaultModel, cfg.RouterMode, "standard-traffic", true, false, "", map[string]any{}, startTime)
	client.Forward(cancelCtx, "req_cancel_1", startTime, InferRequest{
		Model:    cfg.DefaultModel,
		Messages: []ChatMessage{{Role: "user", Content: "Cancel me"}},
		Stream:   true,
	}, httptest.NewRecorder(), true)

	cancelledRec, _ := hub.GetRequest("req_cancel_1")
	if cancelledRec.Status != "cancelled" {
		t.Fatalf("expected cancelled request status, got %s", cancelledRec.Status)
	}
}

func TestClientMidStreamDisconnectMarksRequestFailed(t *testing.T) {
	upstreamSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Content-Length", "4096")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"Partial \"}}]}\n\n")
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
			}
		}
	}))
	defer upstreamSrv.Close()

	cfg := config.Default()
	cfg.MockMode = false
	cfg.UpstreamURL = upstreamSrv.URL
	cfg.AllowedUpstreamHosts = []string{"127.0.0.1", "localhost"}

	hub := events.NewHub(20, true)
	metrics := telemetry.NewMetricsCollector(cfg)
	inspector := k8s.NewInspector(cfg)
	client := NewClient(cfg, hub, nil, metrics, inspector)

	startTime := time.Now().UTC()
	hub.CreateRequest("req_broken_1", "trace_broken_1", cfg.DefaultModel, cfg.RouterMode, "standard-traffic", true, false, "", map[string]any{}, startTime)
	recW := httptest.NewRecorder()

	client.Forward(context.Background(), "req_broken_1", startTime, InferRequest{
		Model:     cfg.DefaultModel,
		Messages:  []ChatMessage{{Role: "user", Content: "Stream interrupt test"}},
		MaxTokens: 16,
		Stream:    true,
	}, recW, true)

	rec, ok := hub.GetRequest("req_broken_1")
	if !ok {
		t.Fatalf("expected request record to exist")
	}
	if rec.Status != "failed" {
		t.Fatalf("expected status=failed on interrupted SSE stream, got %q", rec.Status)
	}
	if rec.HTTPStatus != http.StatusBadGateway {
		t.Fatalf("expected HTTPStatus=502 on interrupted SSE stream, got %d", rec.HTTPStatus)
	}
	if rec.ErrorMessage == "" {
		t.Fatalf("expected non-empty error message on interrupted SSE stream")
	}
}
