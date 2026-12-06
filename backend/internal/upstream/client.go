package upstream

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/config"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/events"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/k8s"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/redact"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// ChatMessage represents an OpenAI-compatible chat message.
type ChatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// InferRequest represents the incoming inference request from the browser or benchmark client.
type InferRequest struct {
	Model        string        `json:"model"`
	Messages     []ChatMessage `json:"messages"`
	Prompt       string        `json:"prompt,omitempty"`
	Temperature  *float64      `json:"temperature,omitempty"`
	MaxTokens    int           `json:"max_tokens,omitempty"`
	Stream       bool          `json:"stream"`
	RouterMode   string        `json:"router_mode,omitempty"`
	PriorityBand string        `json:"priority_band,omitempty"`
	FairnessID   string        `json:"fairness_id,omitempty"`
	Scenario     string        `json:"scenario,omitempty"`     // Only honored when server is in MockMode
	UpstreamURL  string        `json:"upstream_url,omitempty"` // Explicitly rejected if non-empty to prevent SSRF
}

// ExtractPromptText combines message contents or prompt field for token estimation and redaction summary.
func (r InferRequest) ExtractPromptText() string {
	if len(r.Messages) > 0 {
		parts := make([]string, 0, len(r.Messages))
		for _, m := range r.Messages {
			if strings.TrimSpace(m.Content) != "" {
				parts = append(parts, m.Content)
			}
		}
		return strings.Join(parts, "\n")
	}
	return r.Prompt
}

// Client forwards real OpenAI-compatible requests to the allowlisted llm-d P/D router upstream.
type Client struct {
	cfg        config.Config
	httpClient *http.Client
	hub        *events.Hub
	tracer     *telemetry.TracerManager
	metrics    *telemetry.MetricsCollector
	inspector  *k8s.Inspector
}

// NewClient constructs a real upstream client with streaming support and Kubernetes Pod/Node correlation.
func NewClient(cfg config.Config, hub *events.Hub, tracer *telemetry.TracerManager, metrics *telemetry.MetricsCollector, inspector *k8s.Inspector) *Client {
	return &Client{
		cfg: cfg,
		httpClient: &http.Client{
			Transport: &http.Transport{
				MaxIdleConns:          100,
				IdleConnTimeout:       90 * time.Second,
				ResponseHeaderTimeout: cfg.RequestTimeout,
			},
		},
		hub:       hub,
		tracer:    tracer,
		metrics:   metrics,
		inspector: inspector,
	}
}

// Forward executes an OpenAI chat completion call against the configured llm-d upstream and streams or writes the response.
func (c *Client) Forward(ctx context.Context, reqID string, startTime time.Time, inferReq InferRequest, w http.ResponseWriter, streamToClient bool) {
	if err := c.cfg.ValidateUpstreamURL(c.cfg.UpstreamURL); err != nil {
		c.failRequest(reqID, startTime, http.StatusBadGateway, "upstream URL failed allowlist validation: "+err.Error(), false, "", "", "", w, streamToClient)
		return
	}

	// Capture NIXL Prometheus metrics before sending the request so we can compute the scrape-window delta afterward.
	beforeNIXL := c.metrics.CaptureNIXLSnapshot(ctx)

	upstreamPayload := map[string]any{
		"model":    inferReq.Model,
		"messages": inferReq.Messages,
		"stream":   inferReq.Stream,
	}
	if inferReq.Stream {
		upstreamPayload["stream_options"] = map[string]any{
			"include_usage": true,
		}
	}
	if inferReq.MaxTokens > 0 {
		upstreamPayload["max_tokens"] = inferReq.MaxTokens
	}
	if inferReq.Temperature != nil {
		upstreamPayload["temperature"] = *inferReq.Temperature
	}

	bodyBytes, err := json.Marshal(upstreamPayload)
	if err != nil {
		c.failRequest(reqID, startTime, http.StatusInternalServerError, "failed to encode upstream request", false, "", "", "", w, streamToClient)
		return
	}

	targetEndpoint := strings.TrimRight(c.cfg.UpstreamURL, "/") + "/v1/chat/completions"
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, targetEndpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		c.failRequest(reqID, startTime, http.StatusInternalServerError, "failed to create upstream request", false, "", "", "", w, streamToClient)
		return
	}

	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("X-Request-Id", reqID)
	if inferReq.Stream {
		httpReq.Header.Set("Accept", "text/event-stream")
	}
	if inferReq.PriorityBand != "" {
		httpReq.Header.Set("x-llm-d-inference-objective", inferReq.PriorityBand)
	}
	if inferReq.FairnessID != "" {
		httpReq.Header.Set("x-llm-d-inference-fairness-id", inferReq.FairnessID)
	}
	if c.tracer != nil {
		c.tracer.InjectHeaders(ctx, httpReq.Header)
	}

	forwardDurNs := time.Since(startTime).Nanoseconds()
	c.hub.EmitWithMeta(reqID, events.EventGatewayForwarded, "pd-observer-api", "gateway-proxy",
		"Forwarded OpenAI chat completion request to llm-d Envoy/EPP P/D router",
		events.ObservationObserved, &forwardDurNs, map[string]any{
			"upstream_endpoint": targetEndpoint,
			"stream":            inferReq.Stream,
			"router_mode":       inferReq.RouterMode,
			"traceparent_sent":  httpReq.Header.Get("traceparent") != "",
		}, events.EmitMeta{Role: "gateway"})

	resp, err := c.httpClient.Do(httpReq)
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
			c.cancelRequest(reqID, startTime, 0, 0, nil)
			return
		}
		c.failRequest(reqID, startTime, http.StatusBadGateway, fmt.Sprintf("upstream connection error: %v", err), false, "", "", "", w, streamToClient)
		return
	}
	defer resp.Body.Close()

	headersDur := time.Since(startTime)
	headersDurNs := headersDur.Nanoseconds()

	droppedReason := resp.Header.Get("x-llm-d-request-dropped-reason")
	eppRespMarker := resp.Header.Get("x-went-into-resp-headers")
	rawSelectedEndpoint := strings.TrimSpace(resp.Header.Get("x-gateway-destination-endpoint"))
	var decodePodName, decodeNodeName, selectedEndpoint string
	if c.inspector != nil {
		decodePodName, decodeNodeName, _, selectedEndpoint = c.inspector.ResolveEndpoint(ctx, rawSelectedEndpoint)
		if decodePodName == "" && (eppRespMarker == "true" || resp.StatusCode < 400) {
			top := c.inspector.GetTopology(ctx)
			if top.Placement.DecodePod != "" {
				decodePodName = top.Placement.DecodePod
				decodeNodeName = top.Placement.DecodeNode
				if selectedEndpoint == "" {
					if top.Placement.DecodePodIP != "" {
						selectedEndpoint = fmt.Sprintf("%s (%s:8000)", top.Placement.DecodePod, top.Placement.DecodePodIP)
					} else {
						selectedEndpoint = top.Placement.DecodePod
					}
				}
			}
		}
	} else {
		selectedEndpoint = rawSelectedEndpoint
	}
	routedToUpstream := eppRespMarker == "true" || rawSelectedEndpoint != ""

	if selectedEndpoint != "" {
		if span := trace.SpanFromContext(ctx); span != nil && span.IsRecording() {
			attrs := []attribute.KeyValue{
				attribute.String("llm_d.selected_endpoint", selectedEndpoint),
			}
			if rawSelectedEndpoint != "" {
				attrs = append(attrs, attribute.String("x-gateway-destination-endpoint", rawSelectedEndpoint))
			}
			if decodePodName != "" {
				attrs = append(attrs, attribute.String("llm_d.decode_pod_name", decodePodName))
			}
			if decodeNodeName != "" {
				attrs = append(attrs, attribute.String("llm_d.decode_node_name", decodeNodeName))
			}
			span.SetAttributes(attrs...)
		}
		c.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
			rec.SelectedEndpoint = selectedEndpoint
			rec.DecodeEndpoint = rawSelectedEndpoint
			rec.DecodePodName = decodePodName
			rec.DecodeNodeName = decodeNodeName
		})
	}

	if droppedReason != "" || resp.StatusCode == http.StatusTooManyRequests {
		c.hub.EmitWithMeta(reqID, events.EventQueueObserved, "llm-d-router-epp", "epp",
			fmt.Sprintf("EPP admission rejected request (HTTP %d, reason=%s)", resp.StatusCode, nonEmpty(droppedReason, "rate_limited")),
			events.ObservationObserved, &headersDurNs, map[string]any{
				"http_status":    resp.StatusCode,
				"dropped_reason": droppedReason,
			}, events.EmitMeta{Role: "router"})
	}

	if eppRespMarker != "" || selectedEndpoint != "" {
		c.hub.EmitWithMeta(reqID, events.EventRoutingStarted, "llm-d-router-epp", "epp",
			"EPP external processor evaluated request under disagg-profile-handler (prefill + decode profiles)",
			events.ObservationObserved, nil, map[string]any{
				"x_went_into_resp_headers": eppRespMarker,
			}, events.EmitMeta{Role: "router"})
	}

	if selectedEndpoint != "" {
		c.hub.EmitWithMeta(reqID, events.EventEndpointSelected, "llm-d-router-epp", "epp",
			fmt.Sprintf("EPP selected Decode routing sidecar endpoint %s", selectedEndpoint),
			events.ObservationObserved, nil, map[string]any{
				"selected_endpoint":              selectedEndpoint,
				"x_gateway_destination_endpoint": rawSelectedEndpoint,
				"decode_pod_name":                decodePodName,
				"decode_node_name":               decodeNodeName,
			}, events.EmitMeta{
				Role:     "decode",
				PodName:  decodePodName,
				NodeName: decodeNodeName,
			})
	} else if eppRespMarker == "true" {
		c.hub.EmitWithMeta(reqID, events.EventEndpointSelected, "llm-d-router-epp", "epp",
			"EPP ext_proc routed request through InferencePool (x-went-into-resp-headers=true)",
			events.ObservationObserved, nil, map[string]any{
				"x_went_into_resp_headers": eppRespMarker,
			}, events.EmitMeta{Role: "router"})
	}

	if resp.StatusCode >= 400 {
		errBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		msg := fmt.Sprintf("upstream returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(errBody)))
		c.failRequest(reqID, startTime, resp.StatusCode, msg, routedToUpstream, selectedEndpoint, decodePodName, decodeNodeName, w, streamToClient)
		return
	}

	c.hub.EmitWithMeta(reqID, events.EventModelRequestStarted, "llm-d-disagg-sidecar", "decode-sidecar",
		fmt.Sprintf("Upstream HTTP %d response headers received from Decode routing sidecar", resp.StatusCode),
		events.ObservationMeasured, nil, map[string]any{
			"http_status":        resp.StatusCode,
			"content_type":       resp.Header.Get("Content-Type"),
			"selected_endpoint":  selectedEndpoint,
			"headers_latency_ms": float64(headersDur.Nanoseconds()) / 1e6,
		}, events.EmitMeta{
			Role:     "decode",
			PodName:  decodePodName,
			NodeName: decodeNodeName,
		})

	promptTokens := redact.EstimateTokens(inferReq.ExtractPromptText())

	if inferReq.Stream {
		c.handleStreamingResponse(ctx, reqID, startTime, headersDur, selectedEndpoint, decodePodName, decodeNodeName, promptTokens, beforeNIXL, resp, w, streamToClient)
	} else {
		c.handleNonStreamingResponse(ctx, reqID, startTime, headersDur, selectedEndpoint, decodePodName, decodeNodeName, promptTokens, beforeNIXL, resp, w)
	}
}

func (c *Client) handleStreamingResponse(ctx context.Context, reqID string, startTime time.Time, headersDur time.Duration, selectedEndpoint, decodePodName, decodeNodeName string, promptTokens int, beforeNIXL telemetry.NIXLRawSnapshot, resp *http.Response, w http.ResponseWriter, streamToClient bool) {
	var flusher http.Flusher
	if streamToClient && w != nil {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		w.Header().Set("X-Accel-Buffering", "no")
		w.Header().Set("X-Request-Id", reqID)
		w.WriteHeader(http.StatusOK)
		flusher, _ = w.(http.Flusher)
		if flusher != nil {
			flusher.Flush()
		}
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 512*1024)

	var (
		ttftDur                *time.Duration
		lastTokenTime          time.Time
		itlSamplesMs           []float64
		completionTokens       int
		promptTokensSource     = "observer_char_estimate"
		completionTokensSource = "sse_chunk_count"
	)

	for scanner.Scan() {
		if ctx.Err() != nil {
			c.cancelRequest(reqID, startTime, promptTokens, completionTokens, ttftDur)
			return
		}
		line := scanner.Text()
		if streamToClient && w != nil {
			_, _ = fmt.Fprintf(w, "%s\n", line)
			if flusher != nil {
				flusher.Flush()
			}
		}

		trimmed := strings.TrimSpace(line)
		if !strings.HasPrefix(trimmed, "data:") {
			continue
		}
		payload := strings.TrimSpace(strings.TrimPrefix(trimmed, "data:"))
		if payload == "[DONE]" {
			var streamPhaseNs *int64
			var streamStartMs *float64
			if ttftDur != nil {
				phaseDur := time.Since(startTime) - *ttftDur
				if phaseDur < 0 {
					phaseDur = 0
				}
				ns := phaseDur.Nanoseconds()
				streamPhaseNs = &ns
				startMs := math.Round(float64(ttftDur.Nanoseconds())/1e4) / 100
				streamStartMs = &startMs
			}
			c.hub.EmitWithMeta(reqID, events.EventModelStreamCompleted, "decode-vllm", "decode-worker",
				"Received [DONE] sentinel from Decode worker SSE token stream",
				events.ObservationObserved, streamPhaseNs, map[string]any{
					"completion_tokens":        completionTokens,
					"prompt_tokens":            promptTokens,
					"prompt_tokens_source":     promptTokensSource,
					"completion_tokens_source": completionTokensSource,
				}, events.EmitMeta{
					Role:                "decode",
					PodName:             decodePodName,
					NodeName:            decodeNodeName,
					SpanStartOverrideMs: streamStartMs,
				})
			break
		}

		var chunk struct {
			Choices []struct {
				Delta struct {
					Role    string `json:"role"`
					Content string `json:"content"`
				} `json:"delta"`
				FinishReason *string `json:"finish_reason"`
			} `json:"choices"`
			Usage *struct {
				PromptTokens     int `json:"prompt_tokens"`
				CompletionTokens int `json:"completion_tokens"`
			} `json:"usage"`
		}
		if err := json.Unmarshal([]byte(payload), &chunk); err != nil {
			continue
		}
		if chunk.Usage != nil {
			if chunk.Usage.PromptTokens > 0 {
				promptTokens = chunk.Usage.PromptTokens
				promptTokensSource = "vllm_usage"
			}
			if chunk.Usage.CompletionTokens > 0 {
				completionTokens = chunk.Usage.CompletionTokens
				completionTokensSource = "vllm_usage"
			}
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		deltaContent := chunk.Choices[0].Delta.Content
		if deltaContent == "" {
			continue
		}

		now := time.Now()
		completionTokens++
		if ttftDur == nil {
			d := now.Sub(startTime)
			ttftDur = &d
			ttftNs := d.Nanoseconds()
			lastTokenTime = now
			c.hub.EmitWithMeta(reqID, events.EventModelFirstToken, "pd-observer-api", "decode-worker",
				fmt.Sprintf("First non-empty generated token arrived from Decode worker (True TTFT %.2f ms)", float64(ttftNs)/1e6),
				events.ObservationMeasured, &ttftNs, map[string]any{
					"ttft_ms":            float64(ttftNs) / 1e6,
					"headers_to_ttft_ms": float64((d - headersDur).Nanoseconds()) / 1e6,
					"token_index":        1,
				}, events.EmitMeta{
					Role:     "decode",
					PodName:  decodePodName,
					NodeName: decodeNodeName,
				})
		} else {
			itl := now.Sub(lastTokenTime)
			lastTokenTime = now
			itlMs := float64(itl.Nanoseconds()) / 1e6
			itlSamplesMs = append(itlSamplesMs, itlMs)
			itlNs := itl.Nanoseconds()
			c.hub.EmitWithMeta(reqID, events.EventModelToken, "pd-observer-api", "decode-worker",
				fmt.Sprintf("Streamed token #%d from Decode worker (ITL %.2f ms)", completionTokens, itlMs),
				events.ObservationMeasured, &itlNs, map[string]any{
					"token_index": completionTokens,
					"itl_ms":      itlMs,
				}, events.EmitMeta{
					Role:     "decode",
					PodName:  decodePodName,
					NodeName: decodeNodeName,
				})
		}
	}

	if err := scanner.Err(); err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			c.cancelRequest(reqID, startTime, promptTokens, completionTokens, ttftDur)
			return
		}
		errMsg := fmt.Sprintf("upstream SSE stream interrupted: %v", err)
		statusCode := http.StatusBadGateway
		if errors.Is(ctx.Err(), context.DeadlineExceeded) {
			statusCode = http.StatusGatewayTimeout
		}
		// Headers were already sent when streamToClient is true, so pass nil ResponseWriter to avoid duplicate WriteHeader calls.
		c.failRequest(reqID, startTime, statusCode, errMsg, true, selectedEndpoint, decodePodName, decodeNodeName, nil, false)
		return
	}

	if span := trace.SpanFromContext(ctx); span != nil && span.IsRecording() {
		span.SetAttributes(
			attribute.Int("gen_ai.usage.input_tokens", promptTokens),
			attribute.Int("gen_ai.usage.output_tokens", completionTokens),
			attribute.String("llm_d.prompt_tokens_source", promptTokensSource),
		)
	}

	totalDur := time.Since(startTime)
	totalNs := totalDur.Nanoseconds()
	completedAt := time.Now().UTC()
	nixlDelta := c.metrics.ComputeNIXLWindowDelta(context.Background(), beforeNIXL)

	c.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
		rec.Status = "completed"
		rec.HTTPStatus = http.StatusOK
		if selectedEndpoint != "" {
			rec.SelectedEndpoint = selectedEndpoint
		}
		rec.CompletedAt = &completedAt
		rec.NIXLWindow = nixlDelta
		events.FinalizeTimings(rec, &headersDur, ttftDur, &totalDur, itlSamplesMs, promptTokens, completionTokens, nil)
		rec.Timings.PromptTokensSource = promptTokensSource
		rec.Timings.CompletionTokensSource = completionTokensSource
	})

	if nixlDelta != nil && nixlDelta.EvidenceObserved {
		c.hub.EmitWithMeta(reqID, events.EventNIXLTransferWindow, nixlDelta.Source, "nixl-transfer",
			fmt.Sprintf("Observed NIXL KV-cache transfer window delta (+%.0f transfers, +%.0f bytes over UCX)", nixlDelta.TransferCountDelta, nixlDelta.BytesTransferredDelta),
			nixlDelta.ObservationKind, nil, map[string]any{
				"transfer_count_delta":       nixlDelta.TransferCountDelta,
				"bytes_transferred_delta":    nixlDelta.BytesTransferredDelta,
				"xfer_time_seconds_delta":    nixlDelta.XferTimeSecondsDelta,
				"post_time_seconds_delta":    nixlDelta.PostTimeSecondsDelta,
				"external_prefix_hits_delta": nixlDelta.ExternalPrefixHitsDelta,
				"transport_backend":          nixlDelta.TransportBackend,
				"kv_connector":               nixlDelta.KVConnector,
				"measurement_scope":          "prometheus_scrape_window_aggregate",
				"captured_before_at":         nixlDelta.CapturedBeforeAt,
				"captured_after_at":          nixlDelta.CapturedAfterAt,
				"per_request_transfer_span":  "unavailable",
			}, events.EmitMeta{
				Role:              "transfer",
				OmitElapsedOffset: true,
			})
	}

	totalMs := math.Round(float64(totalNs)/1e4) / 100
	c.hub.EmitWithMeta(reqID, events.EventRequestCompleted, "pd-observer-api", "observer-api",
		fmt.Sprintf("Streaming P/D inference completed (%d tokens in %.2f ms)", completionTokens, float64(totalNs)/1e6),
		events.ObservationMeasured, nil, map[string]any{
			"prompt_tokens":            promptTokens,
			"prompt_tokens_source":     promptTokensSource,
			"completion_tokens":        completionTokens,
			"completion_tokens_source": completionTokensSource,
			"selected_endpoint":        selectedEndpoint,
			"total_duration_ms":        float64(totalNs) / 1e6,
		}, events.EmitMeta{
			Role:              "client",
			TimestampOverride: completedAt.Format(time.RFC3339Nano),
			ElapsedOverrideMs: &totalMs,
		})

	if rec, ok := c.hub.GetRequest(reqID); ok {
		c.metrics.RecordCompletion("completed", rec.Timings.TTFTMs.Value, rec.Timings.MeanITLMs.Value, rec.Timings.TotalDurationMs.Value, rec.Timings.DecodeTokensPerSec.Value, promptTokens, completionTokens)
		go c.enrichTraceAsync(rec.RequestID, rec.TraceID)
	}
}

func (c *Client) handleNonStreamingResponse(ctx context.Context, reqID string, startTime time.Time, headersDur time.Duration, selectedEndpoint, decodePodName, decodeNodeName string, promptTokens int, beforeNIXL telemetry.NIXLRawSnapshot, resp *http.Response, w http.ResponseWriter) {
	bodyBytes, err := io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			c.cancelRequest(reqID, startTime, promptTokens, 0, nil)
			return
		}
		c.failRequest(reqID, startTime, http.StatusBadGateway, "failed reading upstream response body", true, selectedEndpoint, decodePodName, decodeNodeName, w, false)
		return
	}

	var parsed struct {
		Usage *struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	_ = json.Unmarshal(bodyBytes, &parsed)
	completionTokens := 0
	promptTokensSource := "observer_char_estimate"
	completionTokensSource := "observer_char_estimate"
	if parsed.Usage != nil {
		if parsed.Usage.PromptTokens > 0 {
			promptTokens = parsed.Usage.PromptTokens
			promptTokensSource = "vllm_usage"
		}
		completionTokens = parsed.Usage.CompletionTokens
		completionTokensSource = "vllm_usage"
	} else if len(parsed.Choices) > 0 {
		completionTokens = redact.EstimateTokens(parsed.Choices[0].Message.Content)
	}

	if span := trace.SpanFromContext(ctx); span != nil && span.IsRecording() {
		span.SetAttributes(
			attribute.Int("gen_ai.usage.input_tokens", promptTokens),
			attribute.Int("gen_ai.usage.output_tokens", completionTokens),
			attribute.String("llm_d.prompt_tokens_source", promptTokensSource),
		)
	}

	totalDur := time.Since(startTime)
	totalNs := totalDur.Nanoseconds()
	completedAt := time.Now().UTC()
	nixlDelta := c.metrics.ComputeNIXLWindowDelta(context.Background(), beforeNIXL)

	c.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
		rec.Status = "completed"
		rec.HTTPStatus = http.StatusOK
		if selectedEndpoint != "" {
			rec.SelectedEndpoint = selectedEndpoint
		}
		rec.CompletedAt = &completedAt
		rec.NIXLWindow = nixlDelta
		events.FinalizeTimings(rec, &headersDur, nil, &totalDur, nil, promptTokens, completionTokens, nil)
		rec.Timings.PromptTokensSource = promptTokensSource
		rec.Timings.CompletionTokensSource = completionTokensSource
	})

	if nixlDelta != nil && nixlDelta.EvidenceObserved {
		c.hub.EmitWithMeta(reqID, events.EventNIXLTransferWindow, nixlDelta.Source, "nixl-transfer",
			fmt.Sprintf("Observed NIXL KV-cache transfer window delta (+%.0f transfers, +%.0f bytes over UCX)", nixlDelta.TransferCountDelta, nixlDelta.BytesTransferredDelta),
			nixlDelta.ObservationKind, nil, map[string]any{
				"transfer_count_delta":      nixlDelta.TransferCountDelta,
				"bytes_transferred_delta":   nixlDelta.BytesTransferredDelta,
				"xfer_time_seconds_delta":   nixlDelta.XferTimeSecondsDelta,
				"post_time_seconds_delta":   nixlDelta.PostTimeSecondsDelta,
				"measurement_scope":         "prometheus_scrape_window_aggregate",
				"captured_before_at":        nixlDelta.CapturedBeforeAt,
				"captured_after_at":         nixlDelta.CapturedAfterAt,
				"per_request_transfer_span": "unavailable",
			}, events.EmitMeta{
				Role:              "transfer",
				OmitElapsedOffset: true,
			})
	}

	totalMs := math.Round(float64(totalNs)/1e4) / 100
	c.hub.EmitWithMeta(reqID, events.EventRequestCompleted, "pd-observer-api", "observer-api",
		fmt.Sprintf("Non-streaming P/D inference completed (%d tokens in %.2f ms)", completionTokens, float64(totalNs)/1e6),
		events.ObservationMeasured, nil, map[string]any{
			"prompt_tokens":            promptTokens,
			"prompt_tokens_source":     promptTokensSource,
			"completion_tokens":        completionTokens,
			"completion_tokens_source": completionTokensSource,
			"selected_endpoint":        selectedEndpoint,
			"total_duration_ms":        float64(totalNs) / 1e6,
		}, events.EmitMeta{
			Role:              "client",
			TimestampOverride: completedAt.Format(time.RFC3339Nano),
			ElapsedOverrideMs: &totalMs,
		})

	if rec, ok := c.hub.GetRequest(reqID); ok {
		c.metrics.RecordCompletion("completed", nil, nil, rec.Timings.TotalDurationMs.Value, rec.Timings.EndToEndTokensPerSec.Value, promptTokens, completionTokens)
		go c.enrichTraceAsync(rec.RequestID, rec.TraceID)
	}

	if w != nil {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Request-Id", reqID)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(bodyBytes)
	}
}

func hasServiceSpan(spans []events.SpanNode, substr string) bool {
	for _, sp := range spans {
		if strings.Contains(strings.ToLower(sp.ServiceName), substr) || strings.Contains(strings.ToLower(sp.Component), substr) {
			return true
		}
	}
	return false
}

func (c *Client) enrichTraceAsync(reqID, traceID string) {
	if c.tracer == nil || traceID == "" {
		return
	}
	_ = c.tracer.ForceFlush(context.Background())

	var (
		spans   []events.SpanNode
		lastErr error
	)
	backoff := []time.Duration{
		200 * time.Millisecond,
		450 * time.Millisecond,
		800 * time.Millisecond,
		1300 * time.Millisecond,
		2000 * time.Millisecond,
	}
	for i, wait := range backoff {
		time.Sleep(wait)
		s, err := c.tracer.FetchJaegerTrace(context.Background(), traceID)
		if err == nil && len(s) > 0 {
			spans = s
			lastErr = nil
			hasEPP := hasServiceSpan(s, "epp")
			hasSidecar := hasServiceSpan(s, "sidecar") || hasServiceSpan(s, "disagg")
			if (!hasEPP || !hasSidecar) && i < len(backoff)-1 {
				// Correlate partial spans immediately so UI updates quickly, then continue polling for remaining service spans.
				c.CorrelateSpansIntoRequest(context.Background(), reqID, traceID, s)
				continue
			}
			break
		}
		lastErr = err
	}

	if len(spans) == 0 {
		errMsg := "no trace spans returned from Jaeger"
		if lastErr != nil {
			errMsg = lastErr.Error()
		}
		c.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
			rec.Trace.Status = "unavailable"
			rec.Trace.ObservationKind = events.ObservationUnavailable
			rec.Trace.ErrorMessage = errMsg
		})
		return
	}

	c.CorrelateSpansIntoRequest(context.Background(), reqID, traceID, spans)
}

// CorrelateSpansIntoRequest extracts P/D disaggregation attributes, prefill/decode endpoints, and timings from Jaeger spans.
func (c *Client) CorrelateSpansIntoRequest(ctx context.Context, reqID, traceID string, spans []events.SpanNode) {
	rawDecodeEP := ExtractEndpointFromSpans(spans)
	disaggUsed, rawPrefillEP := ExtractPDInfoFromSpans(spans)
	prefillDurMs, decodeDurMs, coordOverheadMs, prefillSpanID, decodeSpanID := ExtractSidecarTimingsFromSpans(spans)
	candidateEndpoints := ExtractCandidateEndpointsFromSpans(spans)
	eppTokCount, eppTokBackend := ExtractEPPTokenInfoFromSpans(spans)

	var prefillPodName, prefillNodeName, prefillDisplay string
	var decodePodName, decodeNodeName, decodeDisplay string
	if c.inspector != nil {
		if rawPrefillEP != "" {
			prefillPodName, prefillNodeName, _, prefillDisplay = c.inspector.ResolveEndpoint(ctx, rawPrefillEP)
		}
		if rawDecodeEP != "" {
			decodePodName, decodeNodeName, _, decodeDisplay = c.inspector.ResolveEndpoint(ctx, rawDecodeEP)
		}
		if prefillPodName == "" || decodePodName == "" {
			top := c.inspector.GetTopology(ctx)
			if prefillPodName == "" && disaggUsed != nil && *disaggUsed && top.Placement.PrefillPod != "" {
				prefillPodName = top.Placement.PrefillPod
				prefillNodeName = top.Placement.PrefillNode
				if prefillDisplay == "" {
					if top.Placement.PrefillPodIP != "" {
						prefillDisplay = fmt.Sprintf("%s (%s:8000)", top.Placement.PrefillPod, top.Placement.PrefillPodIP)
					} else {
						prefillDisplay = top.Placement.PrefillPod
					}
				}
			}
			if decodePodName == "" && top.Placement.DecodePod != "" {
				decodePodName = top.Placement.DecodePod
				decodeNodeName = top.Placement.DecodeNode
				if decodeDisplay == "" {
					if top.Placement.DecodePodIP != "" {
						decodeDisplay = fmt.Sprintf("%s (%s:8000)", top.Placement.DecodePod, top.Placement.DecodePodIP)
					} else {
						decodeDisplay = top.Placement.DecodePod
					}
				}
			}
		}
	} else {
		prefillDisplay = rawPrefillEP
		decodeDisplay = rawDecodeEP
	}

	// Enrich SpanNodes with resolved PodName and NodeName
	for i := range spans {
		switch spans[i].Role {
		case "prefill":
			if spans[i].PodName == "" {
				spans[i].PodName = prefillPodName
			}
			if spans[i].NodeName == "" {
				spans[i].NodeName = prefillNodeName
			}
		case "decode", "decode-sidecar":
			if spans[i].PodName == "" {
				spans[i].PodName = decodePodName
			}
			if spans[i].NodeName == "" {
				spans[i].NodeName = decodeNodeName
			}
		}
	}

	nowStr := time.Now().UTC().Format(time.RFC3339Nano)
	var (
		finalSelected             string
		alreadyHasPrefillStartEvt bool
		alreadyHasPrefillDoneEvt  bool
		alreadyHasDecodeEvt       bool
		alreadyHasTraceEvt        bool
		reqCreatedAt              time.Time
	)
	c.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
		reqCreatedAt = rec.CreatedAt
		for i := range rec.Events {
			ev := &rec.Events[i]
			switch ev.EventType {
			case events.EventPrefillStarted:
				alreadyHasPrefillStartEvt = true
			case events.EventPrefillCompleted:
				alreadyHasPrefillDoneEvt = true
			case events.EventDecodeStarted:
				alreadyHasDecodeEvt = true
			case events.EventTraceEnriched:
				alreadyHasTraceEvt = true
				ev.Message = fmt.Sprintf("Correlated %d distributed OpenTelemetry trace spans across Observer, EPP, and Disagg Sidecar", len(spans))
				if ev.Attributes == nil {
					ev.Attributes = map[string]any{}
				}
				ev.Attributes["span_count"] = len(spans)
			}
		}
		rec.Trace.Status = "enriched"
		rec.Trace.ObservationKind = events.ObservationObserved
		rec.Trace.EnrichedAt = nowStr
		rec.Trace.ErrorMessage = ""
		rec.Trace.Spans = spans
		if disaggUsed != nil {
			rec.DisaggregationUsed = disaggUsed
		}
		if rawPrefillEP != "" {
			rec.PrefillEndpoint = prefillDisplay
		}
		if prefillPodName != "" {
			rec.PrefillPodName = prefillPodName
			rec.PrefillNodeName = prefillNodeName
		}
		if rec.SelectedEndpoint == "" && decodeDisplay != "" {
			rec.SelectedEndpoint = decodeDisplay
		}
		if rec.DecodePodName == "" && decodePodName != "" {
			rec.DecodePodName = decodePodName
			rec.DecodeNodeName = decodeNodeName
		}
		if len(candidateEndpoints) > 0 {
			rec.CandidateEndpoints = candidateEndpoints
		}
		if eppTokCount != nil {
			rec.Timings.EPPTokenCount = eppTokCount
		}
		if eppTokBackend != "" {
			rec.Timings.EPPTokenBackend = eppTokBackend
		}
		if prefillDurMs != nil {
			v := math.Round(*prefillDurMs*100) / 100
			rec.Timings.PrefillDurationMs.Value = &v
			rec.Timings.PrefillDurationMs.ObservationKind = events.ObservationObserved
		}
		if decodeDurMs != nil {
			v := math.Round(*decodeDurMs*100) / 100
			rec.Timings.DecodeDurationMs.Value = &v
			rec.Timings.DecodeDurationMs.ObservationKind = events.ObservationObserved
		}
		if coordOverheadMs != nil {
			v := math.Round(*coordOverheadMs*100) / 100
			rec.Timings.CoordinatorOverheadMs.Value = &v
			rec.Timings.CoordinatorOverheadMs.ObservationKind = events.ObservationObserved
		}
		finalSelected = rec.SelectedEndpoint
	})

	spanBounds := func(spanID string) (startStr, endStr string, startMs, endMs *float64) {
		if spanID == "" {
			return "", "", nil, nil
		}
		for _, sp := range spans {
			if sp.SpanID == spanID {
				startStr = sp.StartTime
				endStr = sp.EndTime
				if !reqCreatedAt.IsZero() && sp.StartTime != "" {
					if t, err := time.Parse(time.RFC3339Nano, sp.StartTime); err == nil {
						s := math.Round(math.Max(0, t.Sub(reqCreatedAt).Seconds()*1000)*100) / 100
						startMs = &s
						if sp.DurationMs > 0 {
							e := math.Round((s+sp.DurationMs)*100) / 100
							endMs = &e
						}
					}
				}
				if endMs == nil && !reqCreatedAt.IsZero() && sp.EndTime != "" {
					if t, err := time.Parse(time.RFC3339Nano, sp.EndTime); err == nil {
						e := math.Round(math.Max(0, t.Sub(reqCreatedAt).Seconds()*1000)*100) / 100
						endMs = &e
					}
				}
				return
			}
		}
		return "", "", nil, nil
	}

	if prefillDurMs != nil {
		pStartStr, pEndStr, pStartMs, pEndMs := spanBounds(prefillSpanID)
		roundedPrefillMs := math.Round(*prefillDurMs*100) / 100
		if !alreadyHasPrefillStartEvt {
			c.hub.EmitWithMeta(reqID, events.EventPrefillStarted, "llm-d-disagg-sidecar", "prefill-worker",
				fmt.Sprintf("Decode sidecar dispatched remote prefill request to %s", nonEmpty(prefillPodName, rawPrefillEP)),
				events.ObservationObserved, nil, map[string]any{
					"prefill_endpoint":  rawPrefillEP,
					"prefill_pod_name":  prefillPodName,
					"prefill_node_name": prefillNodeName,
				}, events.EmitMeta{
					Role:              "prefill",
					PodName:           prefillPodName,
					NodeName:          prefillNodeName,
					SpanID:            prefillSpanID,
					TimestampOverride: pStartStr,
					ElapsedOverrideMs: pStartMs,
				})
		}
		if !alreadyHasPrefillDoneEvt {
			durNs := int64(math.Round(roundedPrefillMs * 1e6))
			c.hub.EmitWithMeta(reqID, events.EventPrefillCompleted, "llm-d-disagg-sidecar", "prefill-worker",
				fmt.Sprintf("Remote prefill completed on %s and KV-cache produced (%.2f ms)", nonEmpty(prefillPodName, rawPrefillEP), roundedPrefillMs),
				events.ObservationObserved, &durNs, map[string]any{
					"prefill_endpoint":    rawPrefillEP,
					"prefill_pod_name":    prefillPodName,
					"prefill_node_name":   prefillNodeName,
					"prefill_duration_ms": roundedPrefillMs,
					"span_start_ms":       pStartMs,
					"span_end_ms":         pEndMs,
				}, events.EmitMeta{
					Role:                "prefill",
					PodName:             prefillPodName,
					NodeName:            prefillNodeName,
					SpanID:              prefillSpanID,
					TimestampOverride:   pEndStr,
					ElapsedOverrideMs:   pEndMs,
					SpanStartOverrideMs: pStartMs,
				})
		}
	}

	if decodeDurMs != nil && !alreadyHasDecodeEvt {
		dStartStr, _, dStartMs, _ := spanBounds(decodeSpanID)
		roundedDecodeMs := math.Round(*decodeDurMs*100) / 100
		c.hub.EmitWithMeta(reqID, events.EventDecodeStarted, "llm-d-disagg-sidecar", "decode-worker",
			fmt.Sprintf("Decode sidecar initiated decode execution on %s after prefill completion", nonEmpty(decodePodName, finalSelected)),
			events.ObservationObserved, nil, map[string]any{
				"decode_endpoint":         finalSelected,
				"decode_pod_name":         decodePodName,
				"decode_node_name":        decodeNodeName,
				"decode_span_duration_ms": roundedDecodeMs,
			}, events.EmitMeta{
				Role:              "decode",
				PodName:           decodePodName,
				NodeName:          decodeNodeName,
				SpanID:            decodeSpanID,
				TimestampOverride: dStartStr,
				ElapsedOverrideMs: dStartMs,
			})
	}

	if !alreadyHasTraceEvt {
		c.hub.EmitWithMeta(reqID, events.EventTraceEnriched, "jaeger-query", "otel-collector",
			fmt.Sprintf("Correlated %d distributed OpenTelemetry trace spans across Observer, EPP, and Disagg Sidecar", len(spans)),
			events.ObservationObserved, nil, map[string]any{
				"span_count":          len(spans),
				"trace_id":            traceID,
				"disaggregation_used": disaggUsed,
				"prefill_endpoint":    rawPrefillEP,
				"prefill_pod_name":    prefillPodName,
				"prefill_node_name":   prefillNodeName,
				"decode_endpoint":     finalSelected,
				"decode_pod_name":     decodePodName,
				"decode_node_name":    decodeNodeName,
				"candidate_endpoints": candidateEndpoints,
			}, events.EmitMeta{Role: "telemetry"})
	}
}

// ExtractPDInfoFromSpans extracts llm_d.epp.pd.disaggregation_used and the prefill pod host:port from EPP or sidecar spans.
func ExtractPDInfoFromSpans(spans []events.SpanNode) (*bool, string) {
	var disaggUsed *bool
	var prefillHost, prefillPort, prefillTarget string

	for _, sp := range spans {
		if v, ok := sp.Attributes["llm_d.epp.pd.disaggregation_used"]; ok {
			switch b := v.(type) {
			case bool:
				val := b
				disaggUsed = &val
			case string:
				if parsed, err := strconv.ParseBool(b); err == nil {
					disaggUsed = &parsed
				}
			}
		}
		if v, ok := sp.Attributes["llm_d.epp.pd.prefill_pod_address"]; ok {
			if s, isStr := v.(string); isStr && strings.TrimSpace(s) != "" {
				prefillHost = strings.TrimSpace(s)
			}
		}
		if v, ok := sp.Attributes["llm_d.epp.pd.prefill_pod_port"]; ok {
			switch p := v.(type) {
			case string:
				prefillPort = strings.TrimSpace(p)
			case float64:
				prefillPort = fmt.Sprintf("%.0f", p)
			case int:
				prefillPort = strconv.Itoa(p)
			}
		}
		if v, ok := sp.Attributes["llm_d.pd_proxy.prefill_target"]; ok {
			if s, isStr := v.(string); isStr && strings.TrimSpace(s) != "" {
				prefillTarget = strings.TrimSpace(s)
			}
		}
	}

	if prefillHost != "" {
		if prefillPort != "" && !strings.Contains(prefillHost, ":") {
			return disaggUsed, prefillHost + ":" + prefillPort
		}
		return disaggUsed, prefillHost
	}
	if prefillTarget != "" {
		t := true
		if disaggUsed == nil {
			disaggUsed = &t
		}
		return disaggUsed, prefillTarget
	}
	return disaggUsed, ""
}

// ExtractSidecarTimingsFromSpans extracts prefill duration, decode duration, and coordinator overhead from llm-d-disagg-sidecar spans.
func ExtractSidecarTimingsFromSpans(spans []events.SpanNode) (prefillMs, decodeMs, coordMs *float64, prefillSpanID, decodeSpanID string) {
	for _, sp := range spans {
		lowerOp := strings.ToLower(sp.OperationName)
		if lowerOp == "prefill" {
			prefillSpanID = sp.SpanID
			if sp.DurationMs > 0 {
				val := sp.DurationMs
				prefillMs = &val
			} else if v := floatAttr(sp.Attributes, "llm_d.pd_proxy.prefill.duration_ms"); v != nil {
				prefillMs = v
			}
		} else if lowerOp == "decode" {
			decodeSpanID = sp.SpanID
			if sp.DurationMs > 0 {
				val := sp.DurationMs
				decodeMs = &val
			} else if v := floatAttr(sp.Attributes, "llm_d.pd_proxy.decode.duration_ms"); v != nil {
				decodeMs = v
			}
		}
		if v := floatAttr(sp.Attributes, "llm_d.pd_proxy.coordinator_overhead_ms"); v != nil {
			coordMs = v
		}
	}
	return
}

func floatAttr(attrs map[string]any, key string) *float64 {
	v, ok := attrs[key]
	if !ok {
		return nil
	}
	switch val := v.(type) {
	case float64:
		f := val
		return &f
	case int:
		f := float64(val)
		return &f
	case int64:
		f := float64(val)
		return &f
	case string:
		if parsed, err := strconv.ParseFloat(strings.TrimSpace(val), 64); err == nil {
			return &parsed
		}
	}
	return nil
}

// ExtractEndpointFromSpans inspects spans for an explicit selected endpoint attribute or decode picker top_endpoints.
func ExtractEndpointFromSpans(spans []events.SpanNode) string {
	keys := []string{"llm_d.selected_endpoint", "selected_endpoint", "x-gateway-destination-endpoint", "x_gateway_destination_endpoint", "target_pod", "endpoint"}
	for _, sp := range spans {
		for _, k := range keys {
			if v, ok := sp.Attributes[k]; ok {
				if s, isStr := v.(string); isStr && strings.TrimSpace(s) != "" {
					return strings.TrimSpace(s)
				}
			}
		}
	}
	for _, sp := range spans {
		if v, ok := sp.Attributes["llm_d.epp.picker.top_endpoints"]; ok {
			if s, isStr := v.(string); isStr && strings.Contains(s, "decode") {
				var list []string
				if err := json.Unmarshal([]byte(s), &list); err == nil && len(list) > 0 {
					return list[0]
				}
				return strings.TrimSpace(s)
			}
		}
	}
	return ""
}

// ExtractCandidateEndpointsFromSpans extracts EPP candidate rankings from llm_d.epp.picker.top_endpoints.
func ExtractCandidateEndpointsFromSpans(spans []events.SpanNode) []string {
	for _, sp := range spans {
		if v, ok := sp.Attributes["llm_d.epp.picker.top_endpoints"]; ok {
			if s, isStr := v.(string); isStr && strings.TrimSpace(s) != "" {
				var list []string
				if err := json.Unmarshal([]byte(s), &list); err == nil && len(list) > 0 {
					return list
				}
				return []string{strings.TrimSpace(s)}
			}
		}
	}
	return nil
}

// ExtractEPPTokenInfoFromSpans extracts llm_d.epp.token_producer.token_count and backend from EPP's tokenize span.
func ExtractEPPTokenInfoFromSpans(spans []events.SpanNode) (*int, string) {
	var (
		tokCount *int
		backend  string
	)
	for _, sp := range spans {
		if v, ok := sp.Attributes["llm_d.epp.token_producer.backend"]; ok {
			if s, isStr := v.(string); isStr && strings.TrimSpace(s) != "" {
				backend = strings.TrimSpace(s)
			}
		}
		if v, ok := sp.Attributes["llm_d.epp.token_producer.token_count"]; ok {
			switch val := v.(type) {
			case float64:
				iv := int(val)
				tokCount = &iv
			case int:
				iv := val
				tokCount = &iv
			case int64:
				iv := int(val)
				tokCount = &iv
			case string:
				if parsed, err := strconv.Atoi(strings.TrimSpace(val)); err == nil {
					tokCount = &parsed
				}
			}
		}
	}
	return tokCount, backend
}

func (c *Client) cancelRequest(reqID string, startTime time.Time, promptTokens, completionTokens int, ttftDur *time.Duration) {
	totalDur := time.Since(startTime)
	totalNs := totalDur.Nanoseconds()
	now := time.Now().UTC()

	c.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
		rec.Status = "cancelled"
		rec.HTTPStatus = 499
		rec.CompletedAt = &now
		events.FinalizeTimings(rec, nil, ttftDur, &totalDur, nil, promptTokens, completionTokens, nil)
	})
	totalMs := math.Round(float64(totalNs)/1e4) / 100
	c.hub.EmitWithMeta(reqID, events.EventRequestCancelled, "pd-observer-api", "observer-api",
		"Client cancelled in-flight inference request; upstream context aborted",
		events.ObservationObserved, nil, map[string]any{
			"tokens_before_cancel": completionTokens,
			"total_duration_ms":    float64(totalNs) / 1e6,
		}, events.EmitMeta{
			Role:              "client",
			Status:            "cancelled",
			TimestampOverride: now.Format(time.RFC3339Nano),
			ElapsedOverrideMs: &totalMs,
		})
	if rec, ok := c.hub.GetRequest(reqID); ok {
		c.metrics.RecordCompletion("cancelled", rec.Timings.TTFTMs.Value, nil, rec.Timings.TotalDurationMs.Value, nil, promptTokens, completionTokens)
	}
}

func (c *Client) failRequest(reqID string, startTime time.Time, statusCode int, errMsg string, routedToUpstream bool, selectedEndpoint, decodePodName, decodeNodeName string, w http.ResponseWriter, streamToClient bool) {
	totalDur := time.Since(startTime)
	totalNs := totalDur.Nanoseconds()
	now := time.Now().UTC()
	cleanMsg := redact.ScrubString(errMsg)

	failureScope := "rejected_prerouting"
	if routedToUpstream {
		failureScope = "routed_upstream_error"
	}

	c.hub.UpdateRequest(reqID, func(rec *events.RequestRecord) {
		rec.Status = "failed"
		rec.HTTPStatus = statusCode
		rec.FailureScope = failureScope
		if selectedEndpoint != "" {
			rec.SelectedEndpoint = selectedEndpoint
		}
		if decodePodName != "" {
			rec.DecodePodName = decodePodName
			rec.DecodeNodeName = decodeNodeName
		}
		rec.ErrorMessage = cleanMsg
		rec.CompletedAt = &now
		events.FinalizeTimings(rec, nil, nil, &totalDur, nil, 0, 0, nil)
	})

	totalMs := math.Round(float64(totalNs)/1e4) / 100
	c.hub.EmitWithMeta(reqID, events.EventRequestFailed, "pd-observer-api", "gateway-proxy",
		cleanMsg,
		events.ObservationObserved, nil, map[string]any{
			"http_status":       statusCode,
			"failure_scope":     failureScope,
			"selected_endpoint": selectedEndpoint,
			"total_duration_ms": float64(totalNs) / 1e6,
		}, events.EmitMeta{
			Role:              "gateway",
			PodName:           decodePodName,
			NodeName:          decodeNodeName,
			Status:            "error",
			TimestampOverride: now.Format(time.RFC3339Nano),
			ElapsedOverrideMs: &totalMs,
		})
	c.metrics.RecordFailure(routedToUpstream)

	if w != nil {
		if streamToClient {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(statusCode)
			errPayload, _ := json.Marshal(map[string]any{
				"error": map[string]any{
					"message":    cleanMsg,
					"type":       "upstream_error",
					"request_id": reqID,
				},
			})
			_, _ = fmt.Fprintf(w, "data: %s\n\n", string(errPayload))
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(statusCode)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message":    cleanMsg,
				"type":       "upstream_error",
				"request_id": reqID,
			},
		})
	}
}

func nonEmpty(val, fallback string) string {
	if strings.TrimSpace(val) != "" {
		return val
	}
	return fallback
}
