package mock

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/config"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/events"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/redact"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/telemetry"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/upstream"
)

// Simulator provides a clearly labeled local educational simulation mode when OBSERVER_MOCK_MODE=true.
// Every event, span, and metric produced by Simulator is stamped with ObservationKind="simulated".
type Simulator struct {
	cfg     config.Config
	hub     *events.Hub
	metrics *telemetry.MetricsCollector
}

// NewSimulator creates a new local P/D disaggregation Simulator.
func NewSimulator(cfg config.Config, hub *events.Hub, metrics *telemetry.MetricsCollector) *Simulator {
	return &Simulator{
		cfg:     cfg,
		hub:     hub,
		metrics: metrics,
	}
}

// Execute runs a simulated P/D disaggregation lifecycle in local demo mode.
func (s *Simulator) Execute(ctx context.Context, reqID, traceID string, startTime time.Time, inferReq upstream.InferRequest, w http.ResponseWriter, stream bool) {
	scenario := strings.ToLower(strings.TrimSpace(inferReq.Scenario))
	if scenario == "" {
		scenario = "success"
	}

	if scenario == "missing_metrics" {
		s.metrics.SetForceMissing(true)
	} else {
		s.metrics.SetForceMissing(false)
	}

	w.Header().Set("X-Simulated-Mode", "true")
	w.Header().Set("X-Request-Id", reqID)
	w.Header().Set("X-Trace-Id", traceID)

	prefillPod := "qwen25-pd-disagg-prefill-sim-0"
	prefillNode := "gke-llm-d-pd-lab-prefill-pool-sim01"
	decodePod := "qwen25-pd-disagg-decode-sim-0"
	decodeNode := "gke-llm-d-pd-lab-decode-pool-sim02"

	fwdNs := int64(2_500_000)
	s.hub.EmitWithMeta(reqID, events.EventGatewayForwarded, "simulator", "gateway-proxy",
		"[SIMULATED] Forwarded request to Envoy/EPP router in local demo mode",
		events.ObservationSimulated, &fwdNs, map[string]any{"simulated": true, "scenario": scenario},
		events.EmitMeta{Role: "gateway"})

	if scenario == "saturated" {
		rejNs := int64(6_000_000)
		s.hub.EmitWithMeta(reqID, events.EventQueueObserved, "simulator", "epp",
			"[SIMULATED] EPP rejected request due to simulated saturation (HTTP 429)",
			events.ObservationSimulated, &rejNs, map[string]any{"http_status": 429, "simulated": true},
			events.EmitMeta{Role: "router", Status: "error"})
		s.hub.EmitWithMeta(reqID, events.EventRequestFailed, "simulator", "gateway-proxy",
			"[SIMULATED] Upstream returned HTTP 429: saturation threshold exceeded",
			events.ObservationSimulated, &rejNs, map[string]any{"http_status": 429, "failure_scope": "rejected_prerouting"},
			events.EmitMeta{Role: "gateway", Status: "error"})
		now := time.Now().UTC()
		s.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
			rec.Status = "failed"
			rec.HTTPStatus = http.StatusTooManyRequests
			rec.FailureScope = "rejected_prerouting"
			rec.ErrorMessage = "[SIMULATED] HTTP 429: saturation threshold exceeded"
			rec.CompletedAt = &now
		})
		s.metrics.RecordFailure(false)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": "[SIMULATED] HTTP 429: saturation threshold exceeded",
				"type":    "simulated_saturation",
			},
		})
		return
	}

	routeNs := int64(4_200_000)
	s.hub.EmitWithMeta(reqID, events.EventRoutingStarted, "simulator", "epp",
		"[SIMULATED] EPP disagg-profile-handler evaluated prefill and decode scheduling profiles",
		events.ObservationSimulated, &routeNs, map[string]any{"simulated": true},
		events.EmitMeta{Role: "router"})

	s.hub.EmitWithMeta(reqID, events.EventEndpointSelected, "simulator", "epp",
		fmt.Sprintf("[SIMULATED] EPP selected Decode pod %s (10.24.0.12:8000) and Prefill pod %s (10.24.0.11:8000)", decodePod, prefillPod),
		events.ObservationSimulated, &routeNs, map[string]any{
			"selected_endpoint":   decodePod + " (10.24.0.12:8000)",
			"prefill_endpoint":    prefillPod + " (10.24.0.11:8000)",
			"disaggregation_used": true,
			"simulated":           true,
		}, events.EmitMeta{Role: "decode", PodName: decodePod, NodeName: decodeNode})

	disaggEarly := true
	s.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
		rec.DisaggregationUsed = &disaggEarly
		rec.SelectedEndpoint = decodePod + " (10.24.0.12:8000)"
		rec.PrefillEndpoint = prefillPod + " (10.24.0.11:8000)"
		rec.PrefillPodName = prefillPod
		rec.PrefillNodeName = prefillNode
		rec.DecodeEndpoint = "10.24.0.12:8000"
		rec.DecodePodName = decodePod
		rec.DecodeNodeName = decodeNode
	})

	prefillStartMs := 4.0
	prefillEndMs := 14.0
	s.hub.EmitWithMeta(reqID, events.EventPrefillStarted, "simulator", "prefill-worker",
		fmt.Sprintf("[SIMULATED] Decode sidecar dispatched remote prefill request to %s (%s)", prefillPod, prefillNode),
		events.ObservationSimulated, nil, map[string]any{
			"prefill_pod_name":  prefillPod,
			"prefill_node_name": prefillNode,
			"simulated":         true,
		}, events.EmitMeta{
			Role:              "prefill",
			PodName:           prefillPod,
			NodeName:          prefillNode,
			SpanID:            "sim_span_prefill",
			TimestampOverride: startTime.Add(4 * time.Millisecond).Format(time.RFC3339Nano),
			ElapsedOverrideMs: &prefillStartMs,
		})

	prefillDurNs := int64(10_000_000)
	s.hub.EmitWithMeta(reqID, events.EventPrefillCompleted, "simulator", "prefill-worker",
		fmt.Sprintf("[SIMULATED] Remote prefill completed on %s (%s) with max_tokens=1 and do_remote_decode=true", prefillPod, prefillNode),
		events.ObservationSimulated, &prefillDurNs, map[string]any{
			"prefill_pod_name":    prefillPod,
			"prefill_node_name":   prefillNode,
			"prefill_duration_ms": 10.0,
			"simulated":           true,
		}, events.EmitMeta{
			Role:                "prefill",
			PodName:             prefillPod,
			NodeName:            prefillNode,
			SpanID:              "sim_span_prefill",
			TimestampOverride:   startTime.Add(14 * time.Millisecond).Format(time.RFC3339Nano),
			ElapsedOverrideMs:   &prefillEndMs,
			SpanStartOverrideMs: &prefillStartMs,
		})

	s.hub.EmitWithMeta(reqID, events.EventNIXLTransferWindow, "simulator", "nixl-transfer",
		"[SIMULATED] NIXL UCX DRAM-to-DRAM KV-cache pull completed (+1 transfer, +32768 bytes)",
		events.ObservationSimulated, nil, map[string]any{
			"transfer_count_delta":      1,
			"bytes_transferred_delta":   32768,
			"xfer_time_seconds_delta":   0.0042,
			"measurement_scope":         "prometheus_scrape_window_aggregate",
			"per_request_transfer_span": "unavailable",
			"simulated":                 true,
		}, events.EmitMeta{Role: "transfer", OmitElapsedOffset: true})

	decodeStartMs := 15.0
	s.hub.EmitWithMeta(reqID, events.EventDecodeStarted, "simulator", "decode-worker",
		fmt.Sprintf("[SIMULATED] Decode sidecar initiated decode execution on %s after prefill completion", decodePod),
		events.ObservationSimulated, nil, map[string]any{
			"decode_pod_name":         decodePod,
			"decode_node_name":        decodeNode,
			"decode_span_duration_ms": 42.0,
			"simulated":               true,
		}, events.EmitMeta{
			Role:              "decode",
			PodName:           decodePod,
			NodeName:          decodeNode,
			SpanID:            "sim_span_decode",
			TimestampOverride: startTime.Add(15 * time.Millisecond).Format(time.RFC3339Nano),
			ElapsedOverrideMs: &decodeStartMs,
		})

	promptTokens := redact.EstimateTokens(inferReq.ExtractPromptText())
	tokens := []string{
		"[SIMULATED] ", "Prefill ", "executed ", "on ", "prefill-pool ", "node, ",
		"KV-cache ", "transferred ", "via ", "NIXL ", "UCX, ", "and ", "Decode ",
		"streamed ", "tokens ", "from ", "decode-pool ", "node.",
	}
	if inferReq.MaxTokens > 0 && inferReq.MaxTokens < len(tokens) {
		tokens = tokens[:inferReq.MaxTokens]
	}

	headersDur := 16 * time.Millisecond
	headersElapsedMs := 16.0
	s.hub.EmitWithMeta(reqID, events.EventModelRequestStarted, "simulator", "decode-sidecar",
		"[SIMULATED] Upstream HTTP 200 response headers received from Decode routing sidecar",
		events.ObservationSimulated, nil, map[string]any{"simulated": true, "headers_latency_ms": headersElapsedMs},
		events.EmitMeta{
			Role:              "decode",
			PodName:           decodePod,
			NodeName:          decodeNode,
			TimestampOverride: startTime.Add(headersDur).Format(time.RFC3339Nano),
			ElapsedOverrideMs: &headersElapsedMs,
		})

	buildSimSpans := func(completedAt time.Time, totalNs int64, decodeDurMs float64) []events.SpanNode {
		decodeDurNs := int64(math.Round(decodeDurMs * 1e6))
		decodeStartTime := startTime.Add(15 * time.Millisecond)
		return []events.SpanNode{
			{
				SpanID:          "sim_span_root",
				TraceID:         traceID,
				OperationName:   "observer.infer",
				ServiceName:     "pd-observer-api",
				Component:       "observer-api",
				Role:            "client",
				StartTime:       startTime.Format(time.RFC3339Nano),
				EndTime:         completedAt.Format(time.RFC3339Nano),
				DurationNs:      totalNs,
				DurationMs:      math.Round((float64(totalNs)/1e6)*100) / 100,
				ObservationKind: events.ObservationSimulated,
				Status:          "ok",
				Attributes:      map[string]any{"simulated": true, "llm_d.request_id": reqID},
			},
			{
				SpanID:          "sim_span_epp",
				ParentSpanID:    "sim_span_root",
				TraceID:         traceID,
				OperationName:   "request_orchestration",
				ServiceName:     "llm-d-router/epp",
				Component:       "epp",
				Role:            "router",
				PodName:         "llm-d-router-epp-sim",
				NodeName:        "gke-llm-d-pd-lab-system-pool-sim00",
				StartTime:       startTime.Add(1 * time.Millisecond).Format(time.RFC3339Nano),
				EndTime:         startTime.Add(3500 * time.Microsecond).Format(time.RFC3339Nano),
				DurationNs:      2_500_000,
				DurationMs:      2.5,
				ObservationKind: events.ObservationSimulated,
				Status:          "ok",
				Attributes: map[string]any{
					"llm_d.epp.pd.disaggregation_used": true,
					"llm_d.epp.pd.prefill_pod_address": "10.24.0.11",
					"llm_d.epp.pd.prefill_pod_port":    "8000",
					"simulated":                        true,
				},
			},
			{
				SpanID:          "sim_span_epp_prefill_prof",
				ParentSpanID:    "sim_span_epp",
				TraceID:         traceID,
				OperationName:   "run_scheduler_profile",
				ServiceName:     "llm-d-router/epp",
				Component:       "epp",
				Role:            "router",
				PodName:         "llm-d-router-epp-sim",
				NodeName:        "gke-llm-d-pd-lab-system-pool-sim00",
				StartTime:       startTime.Add(1200 * time.Microsecond).Format(time.RFC3339Nano),
				EndTime:         startTime.Add(2200 * time.Microsecond).Format(time.RFC3339Nano),
				DurationNs:      1_000_000,
				DurationMs:      1.0,
				ObservationKind: events.ObservationSimulated,
				Status:          "ok",
				Attributes: map[string]any{
					"llm_d.epp.scheduling.profile.name": "prefill",
					"simulated":                         true,
				},
			},
			{
				SpanID:          "sim_span_epp_prefill_pick",
				ParentSpanID:    "sim_span_epp_prefill_prof",
				TraceID:         traceID,
				OperationName:   "pick_endpoints",
				ServiceName:     "llm-d-router/epp",
				Component:       "epp",
				Role:            "router",
				PodName:         "llm-d-router-epp-sim",
				NodeName:        "gke-llm-d-pd-lab-system-pool-sim00",
				StartTime:       startTime.Add(1800 * time.Microsecond).Format(time.RFC3339Nano),
				EndTime:         startTime.Add(2100 * time.Microsecond).Format(time.RFC3339Nano),
				DurationNs:      300_000,
				DurationMs:      0.3,
				ObservationKind: events.ObservationSimulated,
				Status:          "ok",
				Attributes: map[string]any{
					"llm_d.epp.picker.top_endpoints": "[\"llm-d-pd-lab/qwen25-pd-disagg-prefill-sim-0\"]",
					"simulated":                      true,
				},
			},
			{
				SpanID:          "sim_span_epp_decode_prof",
				ParentSpanID:    "sim_span_epp",
				TraceID:         traceID,
				OperationName:   "run_scheduler_profile",
				ServiceName:     "llm-d-router/epp",
				Component:       "epp",
				Role:            "router",
				PodName:         "llm-d-router-epp-sim",
				NodeName:        "gke-llm-d-pd-lab-system-pool-sim00",
				StartTime:       startTime.Add(2300 * time.Microsecond).Format(time.RFC3339Nano),
				EndTime:         startTime.Add(3400 * time.Microsecond).Format(time.RFC3339Nano),
				DurationNs:      1_100_000,
				DurationMs:      1.1,
				ObservationKind: events.ObservationSimulated,
				Status:          "ok",
				Attributes: map[string]any{
					"llm_d.epp.scheduling.profile.name": "decode",
					"simulated":                         true,
				},
			},
			{
				SpanID:          "sim_span_epp_decode_pick",
				ParentSpanID:    "sim_span_epp_decode_prof",
				TraceID:         traceID,
				OperationName:   "pick_endpoints",
				ServiceName:     "llm-d-router/epp",
				Component:       "epp",
				Role:            "router",
				PodName:         "llm-d-router-epp-sim",
				NodeName:        "gke-llm-d-pd-lab-system-pool-sim00",
				StartTime:       startTime.Add(2900 * time.Microsecond).Format(time.RFC3339Nano),
				EndTime:         startTime.Add(3300 * time.Microsecond).Format(time.RFC3339Nano),
				DurationNs:      400_000,
				DurationMs:      0.4,
				ObservationKind: events.ObservationSimulated,
				Status:          "ok",
				Attributes: map[string]any{
					"llm_d.epp.picker.top_endpoints": "[\"llm-d-pd-lab/qwen25-pd-disagg-decode-sim-0\"]",
					"simulated":                      true,
				},
			},
			{
				SpanID:          "sim_span_prefill",
				ParentSpanID:    "sim_span_epp",
				TraceID:         traceID,
				OperationName:   "prefill",
				ServiceName:     "llm-d-disagg-sidecar",
				Component:       "prefill-worker",
				Role:            "prefill",
				PodName:         prefillPod,
				NodeName:        prefillNode,
				StartTime:       startTime.Add(4 * time.Millisecond).Format(time.RFC3339Nano),
				EndTime:         startTime.Add(14 * time.Millisecond).Format(time.RFC3339Nano),
				DurationNs:      10_000_000,
				DurationMs:      10.0,
				ObservationKind: events.ObservationSimulated,
				Status:          "ok",
				Attributes: map[string]any{
					"llm_d.pd_proxy.prefill_target":      "10.24.0.11:8000",
					"llm_d.pd_proxy.prefill.duration_ms": 10.0,
					"llm_d.pd_proxy.connector":           "nixlv2",
					"simulated":                          true,
				},
			},
			{
				SpanID:          "sim_span_decode",
				ParentSpanID:    "sim_span_epp",
				TraceID:         traceID,
				OperationName:   "decode",
				ServiceName:     "llm-d-disagg-sidecar",
				Component:       "decode-worker",
				Role:            "decode",
				PodName:         decodePod,
				NodeName:        decodeNode,
				StartTime:       decodeStartTime.Format(time.RFC3339Nano),
				EndTime:         decodeStartTime.Add(time.Duration(decodeDurNs)).Format(time.RFC3339Nano),
				DurationNs:      decodeDurNs,
				DurationMs:      decodeDurMs,
				ObservationKind: events.ObservationSimulated,
				Status:          "ok",
				Attributes: map[string]any{
					"llm_d.pd_proxy.decode.duration_ms":      decodeDurMs,
					"llm_d.pd_proxy.coordinator_overhead_ms": 1.4,
					"llm_d.pd_proxy.connector":               "nixlv2",
					"llm_d.pd_proxy.decode.target":           "localhost:8200",
					"simulated":                              true,
				},
			},
		}
	}

	if !stream {
		fullText := strings.Join(tokens, "")
		totalDur := 95 * time.Millisecond
		totalNs := totalDur.Nanoseconds()
		now := startTime.Add(totalDur).UTC()
		prefillMs := 10.0
		decodeMs := 78.0
		coordMs := 1.4
		disagg := true
		simSpans := buildSimSpans(now, totalNs, decodeMs)
		s.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
			rec.Status = "completed"
			rec.HTTPStatus = http.StatusOK
			rec.DisaggregationUsed = &disagg
			rec.SelectedEndpoint = decodePod + " (10.24.0.12:8000)"
			rec.PrefillEndpoint = prefillPod + " (10.24.0.11:8000)"
			rec.PrefillPodName = prefillPod
			rec.PrefillNodeName = prefillNode
			rec.DecodeEndpoint = "10.24.0.12:8000"
			rec.DecodePodName = decodePod
			rec.DecodeNodeName = decodeNode
			rec.CompletedAt = &now
			rec.NIXLWindow = &events.NIXLWindowDelta{
				ObservationKind:         events.ObservationSimulated,
				Source:                  "simulated-nixl-metrics",
				TransportBackend:        "[SIMULATED] UCX TCP over Pod network",
				KVConnector:             "NixlConnector (nixlv2)",
				CapturedBeforeAt:        startTime.Format(time.RFC3339Nano),
				CapturedAfterAt:         now.Format(time.RFC3339Nano),
				TransferCountDelta:      1,
				BytesTransferredDelta:   float64(promptTokens * 2048),
				XferTimeSecondsDelta:    0.0042,
				PostTimeSecondsDelta:    0.0008,
				ExternalPrefixHitsDelta: float64(promptTokens),
				EvidenceObserved:        true,
				Explanation:             "[SIMULATED] Synthetic NIXL KV-cache transfer delta in local demo mode.",
			}
			events.FinalizeTimings(rec, &headersDur, nil, &totalDur, nil, promptTokens, len(tokens), &prefillMs)
			rec.Timings.DecodeDurationMs.Value = &decodeMs
			rec.Timings.DecodeDurationMs.ObservationKind = events.ObservationSimulated
			rec.Timings.CoordinatorOverheadMs.Value = &coordMs
			rec.Timings.CoordinatorOverheadMs.ObservationKind = events.ObservationSimulated
			rec.Trace.Status = "enriched"
			rec.Trace.ObservationKind = events.ObservationSimulated
			rec.Trace.EnrichedAt = now.Format(time.RFC3339Nano)
			rec.Trace.Spans = simSpans
		})
		s.hub.EmitWithMeta(reqID, events.EventRequestCompleted, "simulator", "observer-api",
			"[SIMULATED] Non-streaming P/D inference completed",
			events.ObservationSimulated, nil, map[string]any{"simulated": true, "total_duration_ms": float64(totalNs) / 1e6},
			events.EmitMeta{Role: "client"})
		s.hub.EmitWithMeta(reqID, events.EventTraceEnriched, "simulator", "otel-collector",
			fmt.Sprintf("[SIMULATED] Correlated %d simulated OpenTelemetry spans in local demo mode", len(simSpans)),
			events.ObservationSimulated, nil, map[string]any{"span_count": len(simSpans), "simulated": true},
			events.EmitMeta{Role: "telemetry"})
		if rec, ok := s.hub.GetRequest(reqID); ok {
			s.metrics.RecordCompletion("completed", nil, nil, rec.Timings.TotalDurationMs.Value, rec.Timings.EndToEndTokensPerSec.Value, promptTokens, len(tokens))
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":      reqID,
			"object":  "chat.completion",
			"model":   inferReq.Model,
			"choices": []map[string]any{{"index": 0, "message": map[string]any{"role": "assistant", "content": fullText}, "finish_reason": "stop"}},
			"usage":   map[string]any{"prompt_tokens": promptTokens, "completion_tokens": len(tokens), "total_tokens": promptTokens + len(tokens)},
		})
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)

	var itlSamples []float64
	var ttftDur *time.Duration
	lastTok := time.Now()
	emittedTokens := 0

	for i, tok := range tokens {
		delay := 6 * time.Millisecond
		if i == 0 {
			// Ensure first token arrives chronologically after simulated prefill (14ms), decode dispatch (15ms), and headers (16ms).
			delay = 18 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			cancelDur := time.Since(startTime)
			cancelNs := cancelDur.Nanoseconds()
			cancelAt := time.Now().UTC()
			var (
				ttftVal    *float64
				meanItlVal *float64
				totalVal   *float64
			)
			s.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
				rec.HTTPStatus = 499
				rec.CompletedAt = &cancelAt
				events.FinalizeTimings(rec, &headersDur, ttftDur, &cancelDur, itlSamples, promptTokens, emittedTokens, nil)
				ttftVal = rec.Timings.TTFTMs.Value
				meanItlVal = rec.Timings.MeanITLMs.Value
				totalVal = rec.Timings.TotalDurationMs.Value
			})
			s.metrics.RecordCompletion("cancelled", ttftVal, meanItlVal, totalVal, nil, promptTokens, emittedTokens)
			s.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
				rec.Status = "cancelled"
			})
			cancelMs := math.Round(float64(cancelNs)/1e4) / 100
			s.hub.EmitWithMeta(reqID, events.EventRequestCancelled, "simulator", "observer-api",
				"[SIMULATED] Client cancelled in-flight inference request",
				events.ObservationSimulated, nil, map[string]any{
					"tokens_before_cancel": emittedTokens,
					"total_duration_ms":    float64(cancelNs) / 1e6,
					"simulated":            true,
				}, events.EmitMeta{
					Role:              "client",
					Status:            "cancelled",
					TimestampOverride: cancelAt.Format(time.RFC3339Nano),
					ElapsedOverrideMs: &cancelMs,
				})
			return
		case <-time.After(delay):
		}
		now := time.Now()
		emittedTokens++
		if i == 0 {
			d := now.Sub(startTime)
			ttftDur = &d
			ns := d.Nanoseconds()
			lastTok = now
			s.hub.EmitWithMeta(reqID, events.EventModelFirstToken, "simulator", "decode-worker",
				fmt.Sprintf("[SIMULATED] First token arrived from %s", decodePod),
				events.ObservationSimulated, &ns, map[string]any{"token_index": 1, "simulated": true},
				events.EmitMeta{Role: "decode", PodName: decodePod, NodeName: decodeNode})
		} else {
			itl := now.Sub(lastTok)
			lastTok = now
			itlMs := math.Round((float64(itl.Nanoseconds())/1e6)*100) / 100
			itlSamples = append(itlSamples, itlMs)
			ns := itl.Nanoseconds()
			s.hub.EmitWithMeta(reqID, events.EventModelToken, "simulator", "decode-worker",
				fmt.Sprintf("[SIMULATED] Token #%d streamed", i+1),
				events.ObservationSimulated, &ns, map[string]any{"token_index": i + 1, "itl_ms": itlMs, "simulated": true},
				events.EmitMeta{Role: "decode", PodName: decodePod, NodeName: decodeNode})
		}

		chunk, _ := json.Marshal(map[string]any{
			"id":      reqID,
			"object":  "chat.completion.chunk",
			"model":   inferReq.Model,
			"choices": []map[string]any{{"index": 0, "delta": map[string]any{"content": tok}}},
		})
		_, _ = fmt.Fprintf(w, "data: %s\n\n", string(chunk))
		if flusher != nil {
			flusher.Flush()
		}
	}

	_, _ = fmt.Fprintf(w, "data: [DONE]\n\n")
	if flusher != nil {
		flusher.Flush()
	}

	totalDur := time.Since(startTime)
	totalNs := totalDur.Nanoseconds()
	now := time.Now().UTC()
	prefillMs := 10.0
	decodeMs := math.Max(1.0, math.Round((float64(totalNs)/1e6-decodeStartMs)*100)/100)
	coordMs := 1.4
	disagg := true
	simSpans := buildSimSpans(now, totalNs, decodeMs)

	s.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
		rec.Status = "completed"
		rec.HTTPStatus = http.StatusOK
		rec.DisaggregationUsed = &disagg
		rec.SelectedEndpoint = decodePod + " (10.24.0.12:8000)"
		rec.PrefillEndpoint = prefillPod + " (10.24.0.11:8000)"
		rec.PrefillPodName = prefillPod
		rec.PrefillNodeName = prefillNode
		rec.DecodeEndpoint = "10.24.0.12:8000"
		rec.DecodePodName = decodePod
		rec.DecodeNodeName = decodeNode
		rec.CompletedAt = &now
		rec.NIXLWindow = &events.NIXLWindowDelta{
			ObservationKind:         events.ObservationSimulated,
			Source:                  "simulated-nixl-metrics",
			TransportBackend:        "[SIMULATED] UCX TCP over Pod network",
			KVConnector:             "NixlConnector (nixlv2)",
			CapturedBeforeAt:        startTime.Format(time.RFC3339Nano),
			CapturedAfterAt:         now.Format(time.RFC3339Nano),
			TransferCountDelta:      1,
			BytesTransferredDelta:   32768,
			XferTimeSecondsDelta:    0.0042,
			PostTimeSecondsDelta:    0.0008,
			ExternalPrefixHitsDelta: float64(promptTokens),
			EvidenceObserved:        true,
			Explanation:             "[SIMULATED] Synthetic NIXL KV-cache transfer delta in local demo mode.",
		}
		events.FinalizeTimings(rec, &headersDur, ttftDur, &totalDur, itlSamples, promptTokens, len(tokens), &prefillMs)
		rec.Timings.DecodeDurationMs.Value = &decodeMs
		rec.Timings.DecodeDurationMs.ObservationKind = events.ObservationSimulated
		rec.Timings.CoordinatorOverheadMs.Value = &coordMs
		rec.Timings.CoordinatorOverheadMs.ObservationKind = events.ObservationSimulated
		rec.Trace.Status = "enriched"
		rec.Trace.ObservationKind = events.ObservationSimulated
		rec.Trace.EnrichedAt = now.Format(time.RFC3339Nano)
		rec.Trace.Spans = simSpans
	})

	s.hub.EmitWithMeta(reqID, events.EventModelStreamCompleted, "simulator", "decode-worker",
		"[SIMULATED] Received [DONE] sentinel from Decode worker",
		events.ObservationSimulated, nil, map[string]any{"completion_tokens": len(tokens), "simulated": true},
		events.EmitMeta{Role: "decode", PodName: decodePod, NodeName: decodeNode})

	s.hub.EmitWithMeta(reqID, events.EventRequestCompleted, "simulator", "observer-api",
		fmt.Sprintf("[SIMULATED] Streaming P/D inference completed (%d tokens)", len(tokens)),
		events.ObservationSimulated, nil, map[string]any{"simulated": true, "total_duration_ms": float64(totalNs) / 1e6},
		events.EmitMeta{Role: "client"})

	s.hub.EmitWithMeta(reqID, events.EventTraceEnriched, "simulator", "otel-collector",
		fmt.Sprintf("[SIMULATED] Correlated %d simulated OpenTelemetry spans in local demo mode", len(simSpans)),
		events.ObservationSimulated, nil, map[string]any{"span_count": len(simSpans), "simulated": true},
		events.EmitMeta{Role: "telemetry"})

	if rec, ok := s.hub.GetRequest(reqID); ok {
		s.metrics.RecordCompletion("completed", rec.Timings.TTFTMs.Value, rec.Timings.MeanITLMs.Value, rec.Timings.TotalDurationMs.Value, rec.Timings.DecodeTokensPerSec.Value, promptTokens, len(tokens))
	}
}
