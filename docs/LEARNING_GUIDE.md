# Guided Learning Lab: Understanding `llm-d` P/D Disaggregation

Welcome to the hands-on curriculum for `llm-d-pd-disaggregation-lab`. Follow these five interactive exercises in the web UI (`http://localhost:5173`) to build deep intuition for disaggregated LLM inference.

---

## Exercise 1: Verify Physical Node Separation (Screen A: P/D Topology)

1. Open the **P/D Topology** tab.
2. Locate the green **Physical Node Separation Verified** banner at the top of the screen.
3. Click **Prefill Worker** and **Decode Worker** in the inspector bar above the topology graph:
   - Confirm that `qwen25-pd-disagg-prefill-0-*` is scheduled on `gke-llm-d-pd-lab-prefill-pool-*` (`role=prefill`).
   - Confirm that `qwen25-pd-disagg-decode-0-*` is scheduled on `gke-llm-d-pd-lab-decode-pool-*` (`role=decode`).
   - Confirm that the Decode Pod runs two containers: `routing-proxy` (`llm-d-disagg-sidecar` on `:8000`) and `vllm` (`:8200`).

---

## Exercise 2: Inspect the NIXL KV-Cache Data Plane (Screen A: NIXL Inspector)

1. Click **Inspect NIXL KV Transfer Connection** (or click the cyan `4. NIXL KV-Cache Transfer` edge on the graph).
2. Observe the live Prometheus metrics scraped from the workers:
   - `vllm:nixl_xfer_time_seconds_count`: Number of completed KV-cache transfers.
   - `vllm:nixl_bytes_transferred_sum`: Cumulative KV-cache bytes moved from Prefill to Decode.
   - `vllm:nixl_num_failed_transfers_total`: Must be `0`.
3. Read the **Telemetry Provenance Contract** box and notice why the Prometheus metrics carry an `aggregate` badge while isolated per-request RDMA/UCX sub-spans carry an `unavailable` badge.

---

## Exercise 3: Trace a Live Disaggregated Request (Screen A -> Screen B)

1. In the **Live Disaggregated Inference Playground** on Screen A, choose **Short Prompt (~35 tokens)** and click **Send Disaggregated Request**.
2. Watch the tokens stream in real time and observe the instant **TTFT**, **Mean ITL**, **E2E Latency**, and **NIXL KV Xfer** cards.
3. Switch to the **Request Timeline** tab (Screen B) and click your request:
   - Inspect the **11-Stage P/D Inference Lifecycle Overview** (`request_received` $\rightarrow$ `gateway_forwarded` $\rightarrow$ `epp_routing_profile` $\rightarrow$ `decode_endpoint_selected` $\rightarrow$ `prefill_endpoint_selected` $\rightarrow$ `prefill_execution` $\rightarrow$ `kv_cache_transfer` $\rightarrow$ `decode_kv_access` $\rightarrow$ `decode_execution_start` $\rightarrow$ `token_streaming` $\rightarrow$ `request_completion`), and click any stage card to inspect its source, Pod/Node placement, and linked spans.
   - Inspect **Stage 7: KV-Cache Transfer Detail (`NIXL over UCX`)**, noting why its lifecycle position is `Inferred (Post-Prefill -> Pre-Decode; no request-relative +ms)` with `Per-Request Transfer Span: UNAVAILABLE` and `Window Scope: AGGREGATE` (`captured_before_at -> captured_after_at`).
   - Inspect the **Chronological P/D Lifecycle Waterfall** (distinguishing event occurrence offsets `@ +elapsed_ms` from correlated span execution windows `span: +start -> +end (dur)`, and rendering `request_completed` as a `Milestone`).
   - Inspect the **Distributed OpenTelemetry Trace Spans** hierarchy across `pd-observer-api`, `llm-d-router/epp` (with collapsible filter/scorer sub-spans), and `llm-d-disagg-sidecar` (`prefill` and `decode` spans).
   - Inspect **Stages 8–10: Decode Execution & Token Streaming**, including the **Inter-Token Arrival Distribution** chart and collapsible per-token SSE event inspector.

---

## Exercise 4: Compare Short vs. Long Prompts (Screen C: Experiments)

1. Switch to the **Experiments** tab (Screen C).
2. Run a benchmark with **Prompt Length Regime = Short (~35 tokens)** (`Repetitions = 3`).
3. Run a second benchmark with **Prompt Length Regime = Long (~380 tokens)** (`Repetitions = 3`).
4. Compare the results:
   - Notice how **TTFT** and **NIXL KV Delta (`KiB`)** increase with prompt length (because more prompt tokens produce more KV-cache blocks to compute on Prefill and transfer over NIXL).
   - Notice how **Mean ITL** remains stable during Decode because prompt prefill is isolated on `prefill-pool`.

---

## Exercise 5: Review the 7 Architecture Modules (Screen D: Learning Lab)

Switch to the **Learning Lab** tab (Screen D) and step through the 7 interactive reference modules covering Prefill vs. Decode, `DisaggregatedSet` vs. `LeaderWorkerSet`, EPP & Sidecar coordination, and NIXL KV-cache transfer trade-offs.
