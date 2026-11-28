<div align="center">

# `llm-d-pd-disaggregation-lab`

**End-to-End Prefill/Decode (P/D) Disaggregation, `DisaggregatedSet`, `LeaderWorkerSet` & vLLM NIXL KV-Cache Transfer Observatory on GKE**

[![Kubernetes](https://img.shields.io/badge/GKE-1.36.4--gke.2046003-326CE5?logo=kubernetes&logoColor=white)](https://cloud.google.com/kubernetes-engine)
[![DisaggregatedSet](https://img.shields.io/badge/DisaggregatedSet-v1-8B5CF6?logo=kubernetes&logoColor=white)](./docs/DISAGGREGATEDSET_AND_LWS.md)
[![LeaderWorkerSet](https://img.shields.io/badge/LeaderWorkerSet_(LWS)-v1.0.0-6366F1?logo=kubernetes&logoColor=white)](https://github.com/kubernetes-sigs/lws)
[![Gateway API Inference Extension](https://img.shields.io/badge/InferencePool-v1.6.2-0EA5E9?logo=kubernetes&logoColor=white)](https://gateway-api-inference-extension.sigs.k8s.io/)
[![llm-d Router & EPP](https://img.shields.io/badge/llm--d_EPP_%26_Sidecar-v1.0.0_(nixlv2)-10B981)](https://github.com/llm-d/llm-d)
[![vLLM + NIXL](https://img.shields.io/badge/vLLM_v0.31.0-NIXL_1.5.1_(UCX)-06B6D4)](./docs/NIXL_AND_KV_TRANSFER.md)
[![Model](https://img.shields.io/badge/Model-Qwen2.5--0.5B--Instruct-F59E0B)](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct)
[![Go Backend](https://img.shields.io/badge/Backend-Go_1.24-00ADD8?logo=go&logoColor=white)](./backend)
[![React Frontend](https://img.shields.io/badge/Frontend-React_19_%2B_TypeScript-61DAFB?logo=react&logoColor=black)](./frontend)
[![Observability](https://img.shields.io/badge/Telemetry-OpenTelemetry_%2B_Jaeger_%2B_Prometheus-E6522C?logo=prometheus&logoColor=white)](./deploy/telemetry)
[![IaC](https://img.shields.io/badge/IaC-Terraform_(GKE)-7B42BC?logo=terraform&logoColor=white)](./terraform)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](./LICENSE)

[**Architecture**](#1-system-architecture--disaggregated-lifecycle) •
[**UI Screenshots**](#2-observatory-ui-showcase) •
[**Live GKE & NIXL Proof**](#3-live-gke-verification--nixl-kv-cache-transfer-proof) •
[**Telemetry Provenance**](#4-telemetry-provenance-contract) •
[**Version Matrix**](#5-pinned-component-version-matrix) •
[**Quickstart & Teardown**](#6-quickstart--infrastructure-teardown) •
[**Limitations & Security**](#7-telemetry-limitations-troubleshooting--cost-considerations) •
[**Docs**](#8-documentation-index)

</div>

---

An interactive, end-to-end engineering lab and full-stack observability platform for evaluating **llm-d Prefill/Decode (P/D) Disaggregation** on Google Kubernetes Engine (GKE). Workloads are declaratively orchestrated by a real Kubernetes **`DisaggregatedSet`** (`disaggregatedset.x-k8s.io/v1`) and its controller-reconciled child **`LeaderWorkerSet`** (`leaderworkerset.x-k8s.io/v1`) resources, executing real KV-cache block transfers between physically separate Kubernetes nodes via **vLLM `NixlConnector` (`nixlv2`) and OpenUCX**.

### Highlights

- **Declarative Multi-Role Orchestration (`DisaggregatedSet` $\rightarrow$ `LeaderWorkerSet`)**: A single `DisaggregatedSet/qwen25-pd-disagg` manifest automatically reconciles and coordinates independent `prefill` and `decode` `LeaderWorkerSet` pools.
- **Verified Physical Node Isolation**: Prefill and Decode workers are scheduled onto dedicated GKE node pools (`prefill-pool` vs. `decode-pool`) via `nodeSelector` (`llm-d.ai/pd-role`) and required `podAntiAffinity`, continuously verified by the Observer API (`prefill_node != decode_node`).
- **Real Cross-Node vLLM `NixlConnector` KV-Cache Transfer**: Uses `vLLM v0.31.0` + `NIXL 1.5.1` (`NixlConnector`) + `llm-d-router-disagg-sidecar:v1.0.0` (`--kv-connector=nixlv2`) over OpenUCX (`UCX_TLS=tcp,sm,self`), capturing before/after Prometheus scrape-window deltas (`vllm:nixl_xfer_time_seconds`, `vllm:nixl_bytes_transferred`, `vllm:nixl_post_time_seconds`, `vllm:external_prefix_cache_hits_total`).
- **Strict Telemetry Provenance Discipline**: Every metric, latency measurement, trace span, and KV transfer counter in the API and UI is explicitly badged (`observed`, `measured`, `derived`, `aggregate`, `unavailable`, or `simulated`).
- **Four-Screen Interactive React Observatory**: Built with React 19, React Flow, Recharts, and Tailwind CSS to inspect live topology, stream P/D completions, analyze 7-span W3C OpenTelemetry/Jaeger traces, run multi-regime benchmarks, and study disaggregated serving internals.

---

## 1. System Architecture & Disaggregated Lifecycle

```mermaid
flowchart LR
    subgraph ClientTier["Client & Observatory Tier (system-pool)"]
        UI["React + React Flow + Recharts UI<br/>(pd-lab-frontend:8080)"]
        OBS["Go Observer API & Benchmark Runner<br/>(pd-observer-api:8080)"]
    end

    subgraph RoutingTier["llm-d Disaggregated Routing Tier"]
        ENVOY["Envoy Proxy (:80)"]
        EPP["llm-d Endpoint Picker (EPP v1.0.0)<br/>disagg-profile-handler + always-disagg-pd-decider"]
    end

    subgraph ControlPlane["Kubernetes Orchestration (lws-system)"]
        DS["DisaggregatedSet: qwen25-pd-disagg<br/>(disaggregatedset.x-k8s.io/v1)"]
        LWS_P["LeaderWorkerSet: prefill<br/>(leaderworkerset.x-k8s.io/v1)"]
        LWS_D["LeaderWorkerSet: decode<br/>(leaderworkerset.x-k8s.io/v1)"]
    end

    subgraph PrefillNode["GKE Node Pool: prefill-pool (c3-standard-22)"]
        PREFILL["Prefill Worker Pod (role=prefill)<br/>vLLM :8000 | NixlConnector (kv_producer)"]
    end

    subgraph DecodeNode["GKE Node Pool: decode-pool (c3-standard-22)"]
        SIDECAR["Decode Sidecar (routing-proxy)<br/>llm-d-disagg-sidecar :8000 (nixlv2)"]
        DECODE["Decode Worker Pod (role=decode)<br/>vLLM :8200 | NixlConnector (kv_consumer)"]
    end

    subgraph TelemetryTier["Observability Stack (system-pool)"]
        OTEL["OpenTelemetry Collector (:4317/:4318)"]
        JAEGER["Jaeger All-in-One (:16686)"]
        PROM["Prometheus (:9090)"]
    end

    UI -->|POST /api/infer| OBS
    OBS -->|1. POST /v1/chat/completions| ENVOY
    ENVOY <-->|gRPC ext_proc| EPP
    ENVOY -->|2. Route + x-prefiller-host-port| SIDECAR
    SIDECAR -->|"3. Stage-1 Prefill (max_tokens=1, do_remote_decode=true)"| PREFILL
    PREFILL -.->|"4. NIXL KV-Cache Transfer (UCX :5600)"| DECODE
    SIDECAR -->|5. Stage-2 Decode + kv_transfer_params| DECODE
    DS -.->|Reconciles| LWS_P
    DS -.->|Reconciles| LWS_D
    LWS_P -.->|Manages| PREFILL
    LWS_D -.->|Manages| DECODE
    OBS -.->|W3C OTLP| OTEL
    EPP -.->|W3C OTLP| OTEL
    SIDECAR -.->|W3C OTLP| OTEL
    OTEL --> JAEGER
    PROM -.->|Scrapes /metrics| PREFILL
    PROM -.->|Scrapes /metrics| DECODE
    PROM -.->|Scrapes /metrics| EPP
```

### Two-Stage P/D Handshake & 11-Stage Chronological Request Lifecycle

All lifecycle events and OpenTelemetry spans are normalized against a single canonical request start timestamp (`t0 = created_at`). The backend and UI strictly separate **event occurrence timestamps** (`@ +elapsed_ms`), **correlated span execution windows** (`span: +span_start_ms -> +span_end_ms (dur: duration_ms)`), and **scrape-window aggregate KV-transfer deltas**:

| Stage # | Stage ID (`stage_id`) | Lifecycle Event(s) | Telemetry Source | Timing Semantics & Provenance |
| :---: | :--- | :--- | :--- | :--- |
| **1** | `request_received` | `request_received` (`request.accepted`) | `pd-observer-api` | Milestone at `+0.00 ms` (`observed`); ingress validation & `traceparent` assignment |
| **2** | `gateway_forwarded` | `gateway_forwarded` (`gateway.forwarded`) | `pd-observer-api -> envoy` | Span offset & duration of forwarding to `llm-d` Gateway (`observed`) |
| **3** | `epp_routing_profile` | `routing_started` (`routing.started`) | `llm-d-router/epp` | Synchronized to `request_orchestration` OTel span start & duration (`observed`) |
| **4** | `decode_endpoint_selected` | `endpoint_selected` (`endpoint.selected`) | `llm-d-router/epp` | Primary Decode pod selection via `run_scheduler_profile` span (`observed`) |
| **5** | `prefill_endpoint_selected` | `endpoint_selected` (`endpoint.selected`) | `llm-d-router/epp` | Remote Prefill pod selection (`x-prefiller-host-port`) & `prepare_disaggregation` span (`observed`) |
| **6** | `prefill_execution` | `prefill_started` $\rightarrow$ `prefill_completed` | `llm-d-disagg-sidecar -> prefill-vllm` | `prefill_started` milestone at span start; `prefill_completed` at `start + duration` (`observed`) |
| **7** | `kv_cache_transfer` | `kv_transfer_observed` (`nixl.transfer.window`) | `decode-vllm & prefill-vllm /metrics` | **`start_offset_ms: null`**, **`duration_ms: null`** (`position_basis: "inferred_between_prefill_and_decode"`, `observation_kind: "aggregate"`). Displays scrape capture window (`captured_before_at -> captured_after_at`) and marks per-request span `unavailable` |
| **8** | `decode_kv_access` | `decode_started` (`decode.started`) | `llm-d-disagg-sidecar -> decode-vllm` | Milestone at Decode sidecar `decode` span start (`aggregate` / `observed`) |
| **9** | `decode_execution_start` | `response_headers_received`, `first_token_emitted` | `pd-observer-api` & `decode-vllm` | Distinguishes HTTP 200 header arrival (`model.request.started`) from first token emission (`model.first_token`, True TTFT, `measured`) |
| **10** | `token_streaming` | `token_streamed` (`model.token`), `decode_completed` | `pd-observer-api` SSE stream | Autoregressive token stream (`span_start_ms = TTFT`, `duration_ms = streamEnd - TTFT`, `measured`) |
| **11** | `request_completion` | `request_completed` (`request.completed`) | `pd-observer-api` | **Milestone** (`duration_ms: null`, `position_basis: "milestone_offset"`, `measured`). Full E2E latency is kept in the request summary rather than duplicated as completion duration |

---

## 2. Observatory UI Showcase

### 2.1 Screen A — Live P/D Disaggregation Topology, NIXL Inspector & Streaming Playground

Displays the live execution mode banner, physical node separation verification (`gke-llm-d-pd-lab-prefill-pool-e545f7f2-fh2r` vs. `gke-llm-d-pd-lab-decode-pool-54aaddd1-5l9b`), interactive React Flow P/D topology, **NIXL KV-Cache Transfer Inspector** (`52` completed transfers, `51,456.0 KiB` transferred, `4.08 ms` mean transfer latency, `0` failed transfers), and the inline **Live Disaggregated Inference Playground**.

![Screen A — Live P/D Topology & NIXL KV-Cache Transfer Inspector](./docs/assets/screenshots/01-topology-nixl-inspector.png)

### 2.2 Screen A — Kubernetes `DisaggregatedSet` & Workload Node Inspector

Clicking any node in the topology switches the right-hand inspector to display live Kubernetes CRD status (`DisaggregatedSet/qwen25-pd-disagg` and its controller-owned child `LeaderWorkerSet` resources for `prefill` and `decode`), alongside the cluster's GKE node pool inventory.

![Screen A — DisaggregatedSet & LWS Node Inspector](./docs/assets/screenshots/02-topology-disaggregatedset-inspector.png)

### 2.3 Screen B — Live Request Timeline, 11-Stage Lifecycle Waterfall & Hierarchical OTel Trace Spans

Presents each request's **11-Stage P/D Inference Lifecycle Overview** (with click-to-inspect stage cards), a dedicated **Stage 7: KV-Cache Transfer Detail Panel** (showing Prefill producer $\rightarrow$ Decode consumer endpoints, `NixlConnector (nixlv2)` over `UCX TCP`, scrape capture window timestamps, and explicit `Per-Request Transfer Span: UNAVAILABLE` vs. `Window Scope: AGGREGATE` badges), a **Stages 8–10: Decode Execution & Token Streaming** panel (with collapsible per-token SSE inspector), the **Chronological P/D Lifecycle Waterfall** (distinguishing `@ +elapsed_ms` from `span: +start -> +end (dur)`), and **25 hierarchical OpenTelemetry trace spans** (with collapsible EPP filter/scorer sub-spans).

![Screen B — Request Timeline, Lifecycle Waterfall & OTel Trace Spans](./docs/assets/screenshots/03-request-timeline-waterfall.png)

### 2.4 Screen C — Controlled P/D Benchmark Runner & Prompt-Regime Evaluation

Executes repeatable benchmark suites across `short`, `medium`, and `long` prompt regimes with configurable concurrency and warmup trials. Reports p50/p95 **TTFT**, **ITL**, and **E2E** distributions, scrape-window **NIXL KV deltas**, interactive Recharts bar charts, per-sample node assignment tables, and one-click JSON export.

![Screen C — Controlled P/D Disaggregation Benchmark Runner](./docs/assets/screenshots/04-experiments-benchmark-suite.png)

### 2.5 Screen D — Interactive Architecture & Operations Learning Lab

Provides seven interactive engineering modules covering Prefill vs. Decode compute/memory regimes, `LeaderWorkerSet` vs. `DisaggregatedSet`, EPP & Sidecar coordination, `NixlConnector` internals, TTFT/ITL decomposition, and regime trade-offs.

![Screen D — Interactive Architecture & Operations Learning Lab](./docs/assets/screenshots/05-learning-lab.png)

---

## 3. Live GKE Verification & NIXL KV-Cache Transfer Proof

All live verification artifacts were captured from the GKE cluster (`llm-d-pd-lab`, zone `us-west4-a`) and are preserved under [`artifacts/test-results/`](./artifacts/test-results/), including [`timeline-lifecycle-verification.json`](./artifacts/test-results/timeline-lifecycle-verification.json) and [`final-verification-report.json`](./artifacts/test-results/final-verification-report.json).

> **Cloud Environment Lifecycle Notice**: To prevent ongoing cloud compute charges (`\$2.585/hr` / `\$1,887.05/month`), the live GKE cluster (`llm-d-pd-lab`) was verified end-to-end and then cleanly torn down via `make cleanup-gke` and `AUTHORIZE_DESTROY=true make tf-destroy` at the conclusion of final verification (recorded in [`artifacts/test-results/terraform-destroy-result.json`](./artifacts/test-results/terraform-destroy-result.json)). Follow [Section 6.3](#63-full-cloud-provisioning--end-to-end-verification-pipeline) to re-provision the cluster at any time, or [Section 6.1](#61-run-locally-in-simulated-educational-mode-no-cloud-cluster-required) to run the full observatory locally in Simulated Mode.

### 3.1 Verified Physical Node Separation (`GET /api/topology`)

| Role | Pod Name | Pod IP | GKE Node Pool | Physical Kubernetes Node | Machine Type |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **Prefill (`kv_producer`)** | `qwen25-pd-disagg-0-c1c08aea-prefill-0` | `10.24.2.8` | `prefill-pool` | `gke-llm-d-pd-lab-prefill-pool-e545f7f2-fh2r` | `c3-standard-22` |
| **Decode (`kv_consumer`)** | `qwen25-pd-disagg-0-c1c08aea-decode-0` | `10.24.0.14` | `decode-pool` | `gke-llm-d-pd-lab-decode-pool-54aaddd1-5l9b` | `c3-standard-22` |
| **Router / EPP** | `llm-d-router-epp-7c98ff8fb5-*` | `10.24.2.6` | `prefill-pool` | `gke-llm-d-pd-lab-prefill-pool-e545f7f2-fh2r` | `c3-standard-22` |
| **Observer & Telemetry** | `pd-observer-api`, `jaeger`, `prometheus`, `otel` | `10.24.1.*` | `system-pool` | `gke-llm-d-pd-lab-system-pool-a6a0d7e5-pl10` | `e2-standard-4` |

### 3.2 Live Prometheus `vLLM NixlConnector` Transfer Proof

Extracted from [`artifacts/test-results/live-nixl-kv-transfer-proof.json`](./artifacts/test-results/live-nixl-kv-transfer-proof.json):

| Prometheus Metric / Counter | Before Verification Window | After Verification Window | Window Delta | Provenance |
| :--- | ---: | ---: | ---: | :--- |
| `vllm:nixl_xfer_time_seconds_count` (Completed Transfers) | `37` | `52` | **`+15 transfers`** | `aggregate` |
| `vllm:nixl_bytes_transferred_sum` (KV Bytes Moved) | `40,894,464 B` | `52,690,944 B` | **`+11,796,480 B` (`11.25 MiB`)** | `aggregate` |
| `vllm:nixl_xfer_time_seconds_sum` (Total Transfer Time) | `0.1465 s` | `0.2123 s` | **`+0.0658 s` (`4.08 ms` mean)** | `aggregate` |
| `vllm:nixl_post_time_seconds_sum` (Descriptor Post Time) | `0.0039 s` | `0.0054 s` | **`+0.0015 s` (`0.10 ms` mean)** | `aggregate` |
| `vllm:nixl_num_failed_transfers` (Failed Transfers) | `0` | `0` | **`0`** | `aggregate` |
| `vllm:external_prefix_cache_hits_total` (KV Cache Hits) | `2,945 tokens` | `3,754 tokens` | **`+809 tokens`** | `aggregate` |

### 3.3 Live GKE Benchmark Regimes

| Benchmark Regime | Concurrency | Input Tokens / Req | TTFT p50 | TTFT p95 | Mean ITL | Decode Tok/s | NIXL Window Delta | Artifact |
| :--- | :---: | :---: | ---: | ---: | ---: | ---: | :--- | :--- |
| **Short Prompt** | `c=1` (3 reqs + 1 warmup) | `18` | `84.9 ms` | `88.1 ms` | `21.4 ms` | `41.6 tok/s` | `4 xfers` (`3,072 KiB`) | [`live-benchmark-short.json`](./artifacts/test-results/live-benchmark-short.json) |
| **Long Context Prompt** | `c=1` (3 reqs + 1 warmup) | `313` | `92.3 ms` | `147.4 ms` | `21.1 ms` | `40.3 tok/s` | `4 xfers` (`3,072 KiB`) | [`live-benchmark-long.json`](./artifacts/test-results/live-benchmark-long.json) |
| **Concurrent Burst** | `c=2` (4 reqs + 1 warmup) | `18` | `146.8 ms` | `182.8 ms` | `19.9 ms` | `72.4 tok/s` | `5 xfers` (`3,840 KiB`) | [`live-benchmark-concurrent.json`](./artifacts/test-results/live-benchmark-concurrent.json) |

---

## 4. Telemetry Provenance Contract

Every metric and lifecycle event in the backend and UI carries an explicit provenance classification so operators never confuse process-wide counters with single-request trace spans:

| Provenance Badge | Meaning | Example Telemetry |
| :--- | :--- | :--- |
| **`observed`** | Directly reported by Kubernetes API, Envoy/EPP headers, or OpenTelemetry spans | Pod/Node placement, `prefill` (`38.90 ms`) & `decode` (`1058.32 ms`) sidecar OTel spans |
| **`measured`** | Directly timed by the Go Observer API / Benchmark Runner on the SSE stream | Request `TTFT` (`213.73 ms`), `upstream_headers_ms` (`213.28 ms`), `total_duration_ms` (`1187.0 ms`), per-token arrival timestamps |
| **`derived`** | Mathematically computed from `measured` or `observed` quantities | `mean_itl_ms` (`20.70 ms`), `p95_itl_ms` (`23.86 ms`), `TPOT`, `decode_tokens_per_sec` (`48.3 tok/s`) |
| **`aggregate`** | Process-wide Prometheus counter or histogram scraped over a time window | `vllm:nixl_xfer_time_seconds`, `vllm:nixl_bytes_transferred`, `nixl_window` before/after deltas |
| **`unavailable`** | Not instrumented as a per-request span by upstream components (never fabricated or shown as zero) | Isolated single-request RDMA/UCX socket sub-span duration (`start_offset_ms: null`, `duration_ms: null`) |
| **`simulated`** | Synthetic data generated only when running offline with `OBSERVER_MOCK_MODE=true` | Local educational simulator mode |

---

## 5. Pinned Component Version Matrix

| Component | Pinned Version / Image | Role |
| :--- | :--- | :--- |
| **GKE Cluster** | `1.36.4-gke.2046003` (`us-west4-a`) | 3 Node Pools: `system-pool` (`e2-standard-4`), `prefill-pool` (`c3-standard-22`), `decode-pool` (`c3-standard-22`) |
| **LWS & DisaggregatedSet Controller** | `registry.k8s.io/lws/lws:v1.0.0` | Reconciles `DisaggregatedSet` (`disaggregatedset.x-k8s.io/v1`) and child `LeaderWorkerSet` CRDs |
| **Gateway API Inference Extension** | `v1.6.2` | `InferencePool` CRD & endpoint selection semantics |
| **llm-d Endpoint Picker (EPP)** | `ghcr.io/llm-d/llm-d-router-endpoint-picker:v1.0.0` | `disagg-profile-handler` + `always-disagg-pd-decider` (`x-prefiller-host-port` injection) |
| **llm-d Disaggregation Sidecar** | `ghcr.io/llm-d/llm-d-router-disagg-sidecar:v1.0.0` | 2-stage prefill (`max_tokens=1`) $\rightarrow$ decode (`kv_transfer_params`) proxy (`--kv-connector=nixlv2`) |
| **Model Server + NIXL** | `vllm/vllm-openai-cpu:v0.31.0` + `nixl==1.5.1` | `NixlConnector` (`kv_producer` / `kv_consumer`) over OpenUCX (`UCX_TLS=tcp,sm,self`) |
| **Served Model** | `Qwen/Qwen2.5-0.5B-Instruct` | Identical model weights served on Prefill (`:8000`) and Decode (`:8200`) workers |
| **Observability Stack** | OTel Collector `0.114.0`, Jaeger `1.62.0`, Prometheus `v2.55.1` | W3C distributed trace correlation and `vllm:nixl_*` metric scraping |

---

## 6. Quickstart & Infrastructure Teardown

### 6.1 Run Locally in Simulated Educational Mode (No Cloud Cluster Required)

You can run the full Go backend and React observatory locally on your laptop at any time using either Docker Compose or native toolchains:

```bash
# Option A: Docker Compose
docker compose up --build
# Open http://localhost:5173

# Option B: Native Go + Vite Dev Server
cd backend && OBSERVER_MOCK_MODE=true OBSERVER_LISTEN_ADDR=127.0.0.1:8080 go run ./cmd/pd-observer &
cd frontend && VITE_API_PROXY_TARGET=http://127.0.0.1:8080 pnpm dev
```

### 6.2 Run Automated Test Suites

```bash
make test-backend    # Go unit + race detector tests (fmt, vet, test -race)
make test-frontend   # TypeScript typecheck, ESLint, Vitest unit tests, production build
make test-e2e        # Playwright end-to-end browser verification across all 4 screens
```

### 6.3 Full Cloud Provisioning & End-to-End Verification Pipeline

To provision (or re-provision) the GKE environment from scratch:

```bash
# 1. Validate local toolchains, GCP quotas, and Kubernetes manifests
make preflight
make render-manifests
make validate-manifests

# 2. Provision the 3-pool GKE cluster and Artifact Registry via Terraform
make tf-plan
make tf-apply

# 3. Build and publish container images (vLLM+NIXL, Observer API, Frontend)
make build-images
make publish-images

# 4. Deploy CRDs, Telemetry, DisaggregatedSet, EPP Router, and Observatory
make deploy-gke

# 5. Execute the automated live GKE verification & benchmark suite
make verify-live
```

### 6.4 Access a Deployed GKE Environment

When the GKE cluster is active:

```bash
# 1. Fetch GKE cluster credentials
gcloud container clusters get-credentials llm-d-pd-lab \
  --zone us-west4-a \
  --project your-gcp-project-id

# 2. Port-forward the Observer API and Observatory Frontend UI
kubectl -n llm-d-pd-lab port-forward svc/pd-observer-api 8080:8080 &
kubectl -n llm-d-pd-lab port-forward svc/pd-lab-frontend 5173:8080 &
```

Open **[http://localhost:5173](http://localhost:5173)** in your browser.

### 6.5 Clean Up Kubernetes Workloads & Destroy GKE Infrastructure

To cleanly tear down the project's Kubernetes workloads and destroy only the GCP infrastructure owned by `llm-d-pd-disaggregation-lab` (preserving shared GCP APIs and sibling projects):

```bash
# 1. Uninstall the Helm release and delete namespace llm-d-pd-lab workloads
make cleanup-gke

# 2. Inspect and verify the Terraform destroy plan ownership boundary
make tf-destroy

# 3. Execute the verified Terraform destroy plan
AUTHORIZE_DESTROY=true make tf-destroy
```

---

## 7. Telemetry Limitations, Troubleshooting & Cost Considerations

### 7.1 Known Upstream Telemetry Limitations
- **No Native Per-Request OpenTelemetry Span in `vLLM NixlConnector`**: Upstream `vLLM` instruments `NixlConnector` via worker-level Prometheus counters and histograms (`vllm:nixl_xfer_time_seconds`, `vllm:nixl_post_time_seconds`, `vllm:nixl_bytes_transferred`, `vllm:nixl_num_failed_transfers_total`). Per-request transfer spans are therefore truthfully badged **`unavailable`**, and Stage 7 (`kv_cache_transfer`) is positioned by architectural inference between `prefill_completed` and `decode_started` (`start_offset_ms: null`, `duration_ms: null`, `observation_kind: "aggregate"`).
- **Cross-Pod Clock Skew**: OpenTelemetry spans are emitted across three separate pods (`pd-observer-api`, `llm-d-router-epp`, `llm-d-disagg-sidecar`) on distinct GKE nodes. Sub-millisecond clock skew is bounded by Google Cloud NTP synchronization.
- **CPU AMX + UCX TCP Transport Adaptation**: For GCP environments without GPU quota (`GPUS_ALL_REGIONS = 0`), the default profile (`cpu-amx-nixl-tcp`) uses two separate `c3-standard-22` (Intel Sapphire Rapids AMX) node pools with real `vLLM` + `NixlConnector` over OpenUCX TCP (`UCX_TLS=tcp,sm,self`). GPU node pools (`gpu-l4-nixl`) can be enabled via `enable_gpu_workers = true` in `terraform/variables.tf` when GPU quota is available.

### 7.2 Security & Cost Summary
- **Defense-in-Depth Security**: Enforces default SHA-256 prompt redaction (`OBSERVER_REDACT_PROMPTS=true`), SSRF protection (`upstream_override_forbidden`), model allowlisting, non-root containers, and Kubernetes `NetworkPolicy` isolation (see [`docs/SECURITY.md`](./docs/SECURITY.md)).
- **Cost Profile**: When active in `us-west4-a`, the 3-node GKE cluster (`2x c3-standard-22` + `1x e2-standard-4`) costs approximately **`\$2.585/hr` (`\$62.04/day`)**. Destroying the cluster when not in active use eliminates all compute, disk, and NAT gateway charges.

---

## 8. Documentation Index

| Document | Description |
| :--- | :--- |
| [**`ARCHITECTURE.md`**](./ARCHITECTURE.md) | End-to-end system architecture, component boundaries, and design decisions |
| [**`docs/INFERENCE_LIFECYCLE.md`**](./docs/INFERENCE_LIFECYCLE.md) | Step-by-step walkthrough of the 11-stage P/D lifecycle, timestamp normalization, and OTel trace hierarchy |
| [**`docs/NIXL_AND_KV_TRANSFER.md`**](./docs/NIXL_AND_KV_TRANSFER.md) | Deep dive into `NixlConnector`, OpenUCX transport, `kv_transfer_params`, and scrape-window `vllm:nixl_*` metrics |
| [**`docs/DISAGGREGATEDSET_AND_LWS.md`**](./docs/DISAGGREGATEDSET_AND_LWS.md) | How `DisaggregatedSet` reconciles `LeaderWorkerSet` pools and enforces node separation |
| [**`docs/TESTING.md`**](./docs/TESTING.md) | Unit, integration, Playwright E2E, and live GKE verification methodology |
| [**`docs/LOCAL_DEVELOPMENT.md`**](./docs/LOCAL_DEVELOPMENT.md) | Running and extending the stack locally in Simulated Mode or with port-forwarding |
| [**`docs/DEPLOYMENT.md`**](./docs/DEPLOYMENT.md) | Terraform GKE provisioning, image building, Kubernetes rollout, and teardown guide |
| [**`docs/OPERATIONS.md`**](./docs/OPERATIONS.md) | Day-2 operations, health checks, log inspection, and troubleshooting runbook |
| [**`docs/SECURITY.md`**](./docs/SECURITY.md) | Prompt redaction (`SHA-256`), SSRF protection, least-privilege RBAC, and NetworkPolicies |
| [**`docs/LEARNING_GUIDE.md`**](./docs/LEARNING_GUIDE.md) | Guided curriculum for mastering Prefill/Decode disaggregation on Kubernetes |

---

## License

Released under the [MIT License](./LICENSE).
