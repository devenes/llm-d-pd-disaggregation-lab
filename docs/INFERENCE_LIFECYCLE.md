# Disaggregated Inference Lifecycle (`llm-d` Prefill/Decode Separation)

This document explains the end-to-end request lifecycle for a single disaggregated inference request in `llm-d-pd-disaggregation-lab`, how each stage is timed and traced, and how telemetry provenance is classified.

---

## 1. End-to-End Request Flow

```mermaid
sequenceDiagram
    autonumber
    participant Client as Client / Benchmark Runner
    participant Obs as Observer API (pd-observer-api:8080)
    participant Envoy as Envoy Proxy (llm-d-router-epp:80)
    participant EPP as Endpoint Picker (llm-d-epp:9002)
    participant Sidecar as Decode Sidecar (llm-d-disagg-sidecar:8000)
    participant Prefill as Prefill vLLM (prefill-pool:8000)
    participant NIXL as NIXL / UCX Side Channel (:5600)
    participant Decode as Decode vLLM (decode-pool:8200)

    Client->>Obs: POST /api/infer/stream (SSE)
    Note over Obs: Assign X-Request-Id & W3C traceparent<br/>Emit: request.accepted (observed)
    Obs->>Envoy: POST /v1/chat/completions (stream=true)
    Envoy->>EPP: gRPC ext_proc (Evaluate P/D profiles)
    Note over EPP: disagg-profile-handler + always-disagg-pd-decider<br/>1. Select prefill pod (prefill-pool)<br/>2. Select decode pod (decode-pool)<br/>Set x-prefiller-host-port=<prefill-ip>:8000
    EPP-->>Envoy: Target = <decode-ip>:8000 + headers
    Envoy->>Sidecar: Forward request + x-prefiller-host-port
    Sidecar->>Prefill: Stage 1: POST /v1/chat/completions (max_tokens=1, do_remote_decode=true)
    Note over Prefill: Compute prompt KV cache in parallel<br/>Register KV blocks with NixlConnector (kv_producer)
    Prefill-->>Sidecar: 200 OK + kv_transfer_params (remote_host, remote_port=5600, block_ids)
    Sidecar->>Decode: Stage 2: POST /v1/chat/completions + kv_transfer_params
    Decode->>NIXL: Pull KV blocks via UCX (tcp,sm,self) from Prefill :5600
    NIXL-->>Decode: KV blocks populated in Decode KV cache (kv_consumer)
    Decode-->>Sidecar: First generated token SSE chunk
    Sidecar-->>Envoy: SSE chunk + x-prefiller-host-port / x-decoder-host-port
    Envoy-->>Obs: HTTP 200 response headers + first SSE token
    Note over Obs: Emit: endpoint.selected (observed)<br/>Emit: model.first_token (measured TTFT)
    Obs-->>Client: Stream tokens + lifecycle events
    loop Autoregressive Decode
        Decode-->>Obs: Subsequent token SSE chunks (measured ITL_i)
        Obs-->>Client: SSE token chunk
    end
    Note over Obs: Scrape before/after NIXL Prometheus counters<br/>Emit: nixl.transfer.window (aggregate)<br/>Emit: request.completed (measured)<br/>Correlate Jaeger OTel spans: trace.enriched (observed)
```

---

## 2. Lifecycle Event Schema (`SchemaVersion = "1"`) & Chronological Normalization

Every request tracked by `pd-observer-api` normalizes all OpenTelemetry spans and lifecycle events against the single canonical request start timestamp (`t0 = rec.CreatedAt`) via `NormalizeRequestTimeline` (`backend/internal/events/hub.go`). Each `EventEnvelope` separates its **event occurrence offset** (`elapsed_ms`) from any correlated **span start offset** (`span_start_ms`) and **span duration** (`duration_ms`):

| Backend `event_type` | Frontend `LifecycleEventType` | Component | Provenance | Timing & Duration Semantics |
| :--- | :--- | :--- | :--- | :--- |
| `request.accepted` | `request_received` | `observer-api` | `observed` | Milestone at `+0.00 ms` (`duration_ms: null`). Request validated; `request_id` and W3C `traceparent` assigned. |
| `gateway.forwarded` | `gateway_forwarded` | `gateway-proxy` | `observed` | Dispatched to `llm-d` Envoy/EPP router (`span_start_ms: 0`, `duration_ms`: gateway handoff window). |
| `routing.started` | `routing_started` | `epp` | `observed` | Synchronized to EPP `request_orchestration` OTel span (`elapsed_ms = span_start_ms`, `duration_ms = span.duration_ms`). |
| `endpoint.selected` | `endpoint_selected` | `epp` | `observed` | Synchronized to EPP `run_scheduler_profile` / `prepare_disaggregation` spans; resolves Decode and Prefill Pod/Node names. |
| `prefill.started` | `prefill_started` | `prefill-worker` | `observed` | Milestone (`duration_ms: null`) at the exact start offset of the `llm-d-disagg-sidecar` `prefill` OTel span. |
| `prefill.completed` | `prefill_completed` | `prefill-worker` | `observed` | Emitted at `prefillSpan.start_offset_ms + prefillSpan.duration_ms` with `span_start_ms = prefillSpan.start_offset_ms` and `duration_ms = prefillSpan.duration_ms`. |
| `nixl.transfer.window` | `kv_transfer_observed` | `nixl-transfer` | `aggregate` | **`elapsed_ms: null`**, **`duration_ms: null`**. Spliced architecturally between `prefill.completed` and `decode.started`; records before/after Prometheus scrape capture window (`captured_before_at -> captured_after_at`). |
| `decode.started` | `decode_started` | `decode-worker` | `observed` | Milestone (`duration_ms: null`) at the exact start offset of the `llm-d-disagg-sidecar` `decode` OTel span. |
| `model.request.started` | `response_headers_received` | `decode-sidecar` | `measured` | Milestone (`duration_ms: null`) when HTTP 200 streaming headers arrive at `pd-observer-api`. |
| `model.first_token` | `first_token_emitted` | `decode-worker` | `measured` | Emitted at `TTFT` (`elapsed_ms = ttft_ms`), with `span_start_ms = decode_start_ms` and `duration_ms = ttft_ms - decode_start_ms` (pre-first-token decode duration). |
| `model.token` | `decode_token` | `decode-worker` | `measured` | Subsequent streamed token chunk received (`duration_ms = ITL_i`). Grouped into a collapsible per-token inspector in the UI. |
| `model.stream.completed` | `decode_completed` | `decode-worker` | `observed` / `measured` | Emitted at stream end (`[DONE]`), with `span_start_ms = ttft_ms` and `duration_ms = stream_end_ms - ttft_ms` (post-TTFT token streaming window). |
| `request.completed` | `request_completed` | `observer-api` | `measured` | **Milestone** (`duration_ms: null`) at `total_duration_ms`. Total E2E duration is kept in the request summary rather than duplicated as completion duration. |
| `trace.enriched` | `trace_enriched` | `otel-collector` | `observed` | Post-completion milestone (`duration_ms: null`) when Jaeger OpenTelemetry spans (`pd-observer-api`, `llm-d-router/epp`, `llm-d-disagg-sidecar`) are correlated. |

---

## 3. Latency & Throughput Definitions

- **Time To First Token (`TTFT`)** (`measured`):
  $$\text{TTFT} = t_{\text{first\_token}} - t_{\text{request\_start}}$$
  Includes Gateway/EPP scheduling, Decode sidecar remote prefill call (`max_tokens=1`), NIXL KV-cache pull from Prefill to Decode, and the first decode step.
- **Inter-Token Latency (`ITL`)** (`measured` per token, `derived` mean/p95):
  $$\text{ITL}_i = t_{\text{token}_i} - t_{\text{token}_{i-1}} \quad (i \ge 2)$$
  Reflects pure Decode worker execution on the `decode-pool` node.
- **Time Per Output Token (`TPOT`)** (`derived`):
  $$\text{TPOT} = \frac{t_{\text{completed}} - t_{\text{first\_token}}}{N_{\text{completion\_tokens}} - 1}$$
- **Decode Throughput (`decode_tokens_per_sec`)** (`derived`):
  $$\text{TPS}_{\text{decode}} = \frac{N_{\text{completion\_tokens}} - 1}{t_{\text{completed}} - t_{\text{first\_token}}}$$

---

## 4. Telemetry Provenance Classification Contract

To prevent misleading claims, every metric and lifecycle stage carries one of six explicit `ObservationKind` labels:

1. `observed`: Directly extracted from Kubernetes API objects, HTTP response headers (`x-prefiller-host-port`), or Jaeger OpenTelemetry spans.
2. `measured`: Directly timed by the Observer API monotonic clock during the HTTP/SSE stream (`ttft_ms`, `total_duration_ms`, `itl_samples_ms`).
3. `derived`: Mathematically computed from two or more measured values (`mean_itl_ms`, `p95_itl_ms`, `decode_tokens_per_sec`).
4. `aggregate`: Scraped from worker-wide Prometheus counters or histograms (`vllm:nixl_xfer_time_seconds_count`, `vllm:nixl_bytes_transferred_sum`).
5. `unavailable`: Not exposed as an isolated per-request measurement by the upstream component (for example, vLLM does not emit a per-request OpenTelemetry span for individual NIXL UCX socket transfers, so `nixl_transfer_stage_ms` on a single request is marked `unavailable` while `nixl_window` provides the `aggregate` scrape delta).
6. `simulated`: Generated by `OBSERVER_MOCK_MODE=true` for offline local UI development and testing.
