# NIXL and KV-Cache Transfer Architecture

This document details how Key-Value (KV) attention caches are transferred between the **Prefill** worker (`prefill-pool`) and the **Decode** worker (`decode-pool`) using vLLM's `NixlConnector` (`nixlv2`) and OpenUCX.

---

## 1. Why KV-Cache Transfer Is Required in P/D Disaggregation

During the **Prefill** phase of a Transformer model (`Qwen/Qwen2.5-0.5B-Instruct`), vLLM computes the Key ($K$) and Value ($V$) projection tensors for every layer and every input prompt token. Without KV-cache transfer, a separate Decode worker would have to recompute the entire prompt prefill from scratch, defeating disaggregation.

With **vLLM NIXL Integration** (`NixlConnector`):
1. The **Prefill worker** (`kv_role: kv_producer`) computes the paged KV cache blocks for the prompt (`max_tokens=1`) and keeps them pinned in its KV buffer memory while returning `kv_transfer_params` to the `llm-d-disagg-sidecar`.
2. The `llm-d-disagg-sidecar` forwards the original request plus `kv_transfer_params` to the **Decode worker** (`kv_role: kv_consumer`).
3. The **Decode worker** connects to the Prefill worker's `VLLM_NIXL_SIDE_CHANNEL_PORT` (`5600`) to exchange NIXL memory descriptors and pulls the KV blocks directly over OpenUCX before generating token #2..$N$.

---

## 2. Exact vLLM & Sidecar Configuration Used in This Lab

### 2.1 Prefill Worker (`role=prefill`, port `8000`)

```bash
vllm serve Qwen/Qwen2.5-0.5B-Instruct \
  --host=0.0.0.0 \
  --port=8000 \
  --enable-scale-out \
  --enable-prefix-caching \
  --disable-hybrid-kv-cache-manager \
  --max_model_len=2048 \
  --max-num-seqs=8 \
  --block-size=64 \
  --kv-transfer-config '{"kv_connector":"NixlConnector","kv_role":"kv_producer","kv_buffer_device":"cpu","kv_connector_extra_config":{"backends":["UCX"]}}'
```

Key environment variables on Prefill:
- `VLLM_NIXL_SIDE_CHANNEL_HOST=$(POD_IP)`
- `VLLM_NIXL_SIDE_CHANNEL_PORT=5600`
- `UCX_TLS=tcp,sm,self`
- `UCX_SOCKADDR_TLS_PRIORITY=sockcm`
- `UCX_NET_DEVICES=all`

### 2.2 Decode Worker (`role=decode`, Sidecar `:8000` -> vLLM `:8200`)

**InitContainer (`restartPolicy: Always`): `routing-proxy` (`ghcr.io/llm-d/llm-d-router-disagg-sidecar:v1.0.0`)**
```bash
/app/pd-sidecar \
  --port=8000 \
  --model-server-port=8200 \
  --kv-connector=nixlv2 \
  --secure-serving=false \
  --tracing=true \
  --metrics-port=9091 \
  --zap-log-level=debug
```

**Main Container: `vllm` (`us-west4-docker.pkg.dev/your-gcp-project-id/llm-d-pd-lab/vllm-cpu-nixl:v0.31.0-nixl1.5.1`)**
```bash
vllm serve Qwen/Qwen2.5-0.5B-Instruct \
  --host=0.0.0.0 \
  --port=8200 \
  --enable-scale-out \
  --enable-prefix-caching \
  --disable-hybrid-kv-cache-manager \
  --max_model_len=2048 \
  --max-num-seqs=8 \
  --block-size=64 \
  --kv-transfer-config '{"kv_connector":"NixlConnector","kv_role":"kv_consumer","kv_buffer_device":"cpu","kv_connector_extra_config":{"backends":["UCX"]}}'
```

---

## 3. Transport Mode: UCX TCP vs. GPUDirect RDMA

- **Current Lab Transport (`cpu-amx-nixl-tcp`)**:
  - Uses **NIXL `1.5.1` with the OpenUCX backend over TCP sockets (`UCX_TLS=tcp,sm,self`)** moving paged KV blocks between DRAM buffers across two separate GKE `c3-standard-22` (Intel Sapphire Rapids AMX) nodes (`prefill-pool` and `decode-pool`).
  - Why: The GCP project (`your-gcp-project-id`) has `GPUS_ALL_REGIONS = 0` quota, preventing GPU node provisioning. Rather than substituting a fake simulator, this lab runs the **real upstream `vLLM` + `NixlConnector` + `UCX` C++ data plane** on separate physical GKE nodes using `kv_buffer_device: "cpu"`.
  - **Honest Labeling**: This is explicitly labeled throughout the UI, APIs, and artifacts as **TCP development/test transport (non-RDMA)**. It validates the complete control plane (`DisaggregatedSet`, `LeaderWorkerSet`, `llm-d-epp`, `llm-d-disagg-sidecar`) and real NIXL KV-cache block transfer semantics without claiming InfiniBand/RoCE GPUDirect RDMA bandwidth.

---

## 4. Verifying KV-Cache Transfer via Prometheus Metrics

vLLM instruments `NixlConnector` with the following Prometheus histograms and counters (scraped from `qwen25-pd-decode-metrics:8200/metrics` and `qwen25-pd-prefill-metrics:8000/metrics`):

| Metric Name | Type | Meaning |
| :--- | :--- | :--- |
| `vllm:nixl_xfer_time_seconds_count` | Histogram Count | Total number of completed NIXL KV-cache transfers pulled by Decode. |
| `vllm:nixl_xfer_time_seconds_sum` | Histogram Sum | Cumulative wall-clock time spent in NIXL KV-cache data transfer (seconds). |
| `vllm:nixl_post_time_seconds_count` | Histogram Count | Number of NIXL transfer descriptors posted to the UCX backend. |
| `vllm:nixl_post_time_seconds_sum` | Histogram Sum | Cumulative latency of posting NIXL transfer descriptors (seconds). |
| `vllm:nixl_bytes_transferred_sum` | Histogram Sum | Total bytes of KV-cache blocks transferred from Prefill to Decode. |
| `vllm:nixl_bytes_transferred_count` | Histogram Count | Total transfer operations recorded in the byte histogram. |
| `vllm:nixl_num_failed_transfers_total` | Counter | Failed NIXL transfers (must remain `0` in healthy operation). |
| `vllm:nixl_num_kv_expired_reqs_total` | Counter | Prefill KV blocks that expired before Decode pulled them. |
| `vllm:external_prefix_cache_hits_total` | Counter | Tokens satisfied on Decode via external NIXL KV-connector blocks rather than local recomputation. |

### Before/After Scrape Window Proof (`nixl_window`) & Stage 7 Timeline Representation

For every inference request and benchmark run, `pd-observer-api` scrapes the Prefill and Decode `/metrics` endpoints immediately before (`captured_before_at`) and after (`captured_after_at`) execution and computes `NIXLWindowDelta` (`transfer_count_delta`, `bytes_transferred_delta`, `xfer_time_seconds_delta`), proving that real KV-cache transfer occurred on the cluster during that window.

Because upstream `vLLM` instruments `NixlConnector` via worker-level Prometheus counters and histograms rather than per-request OpenTelemetry spans:
- **No Fabricated Request-Relative Offset or Span Duration**: Stage 7 (`kv_cache_transfer`) and the `nixl.transfer.window` (`kv_transfer_observed`) event explicitly set `start_offset_ms: null`, `elapsed_ms: null`, and `duration_ms: null`.
- **Explicit Measurement Scope & Capture Window**: The Request Timeline displays `position_basis: "inferred_between_prefill_and_decode"` (`Inferred Position (Post-Prefill)`), `measurement_scope: "prometheus_scrape_window_aggregate"`, and the exact scrape capture timestamps (`captured_before_at -> captured_after_at`) separately from the request's `+ms` timeline offsets.
- **Per-Request Transfer Span Status**: `transfer_evidence.per_request_transfer_span` is always marked **`unavailable`** (`ObservationBadge` = `unavailable`), while the scrape-window metrics carry `ObservationBadge` = `aggregate`.
