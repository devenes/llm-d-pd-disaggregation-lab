# Architecture Decision Record (ADR) & System Design

This document records the architectural design, upstream compatibility verification, hardware/quota adaptation, and observability design of `llm-d-pd-disaggregation-lab`.

---

## 1. Architecture Decision Record (ADR)

### 1.1 What Was Reused Conceptually from Sibling Repositories
- From `llm-d-inference-observatory`:
  - Go Observer API structure (`internal/events`, `internal/telemetry`, `internal/server`, `internal/benchmark`), explicit provenance classification, W3C `traceparent` propagation, and React 19 + Tailwind CSS v4 + `@xyflow/react` + Recharts + Playwright E2E patterns.
- From `llm-d-gke-cpu-lab`:
  - Terraform GKE Standard cluster layout, dedicated node pools, Cloud NAT, Artifact Registry, and Intel Sapphire Rapids AMX (`c3-standard-22`) vLLM execution patterns.

### 1.2 Upstream Component Selection & Pinning
All deployed components are pinned to mutually compatible upstream releases (`deploy/versions.env`):
- **Orchestration**: `kubernetes-sigs/lws` **`v1.0.0`**, which natively bundles both `leaderworkersets.leaderworkerset.x-k8s.io` (`v1`) and `disaggregatedsets.disaggregatedset.x-k8s.io` (`v1`).
- **Gateway API Inference Extension (GAIE)**: `kubernetes-sigs/gateway-api-inference-extension` **`v1.6.2`**.
- **Router & Endpoint Picker (EPP)**: `ghcr.io/llm-d/llm-d-router-endpoint-picker:v1.0.0` configured with `disagg-profile-handler`, `always-disagg-pd-decider`, `prefill-filter`, and `decode-filter`.
- **Disaggregation Sidecar**: `ghcr.io/llm-d/llm-d-router-disagg-sidecar:v1.0.0` running as a native Kubernetes sidecar (`initContainers` with `restartPolicy: Always`) on the Decode Pod (`--port=8000 --model-server-port=8200 --kv-connector=nixlv2 --tracing=true`).
- **Model Server & NIXL**: `docker.io/vllm/vllm-openai-cpu:v0.31.0` layered with `nixl==1.5.1` (`NixlConnector`, OpenUCX backend) serving `Qwen/Qwen2.5-0.5B-Instruct`.

### 1.3 Hardware Constraint & Real NIXL UCX TCP Transport Adaptation
During preflight (`scripts/preflight.sh` -> `artifacts/test-results/preflight-report.json`), we verified that GCP project `your-gcp-project-id` has `GPUS_ALL_REGIONS = 0` and `NVIDIA_L4_GPUS = 0` in `us-west4`.
Rather than falling back to a mock or simulated transfer, we engineered a **100% genuine, upstream-compatible NIXL UCX DRAM-to-DRAM deployment** (`deploy/model-server/Dockerfile.vllm-cpu-nixl`):
- Provisions two separate `c3-standard-22` (22 vCPU, 88 GiB RAM, Intel Sapphire Rapids AMX BF16) node pools (`prefill-pool` and `decode-pool`) in `us-west4-a`.
- Configures Prefill vLLM with `--kv-transfer-config '{"kv_connector":"NixlConnector","kv_role":"kv_producer","kv_buffer_device":"cpu","kv_connector_extra_config":{"backends":["UCX"]}}'`.
- Configures Decode vLLM with `--kv-transfer-config '{"kv_connector":"NixlConnector","kv_role":"kv_consumer","kv_buffer_device":"cpu","kv_connector_extra_config":{"backends":["UCX"]}}'`.
- Uses `UCX_TLS=tcp,sm,self` and `VLLM_NIXL_SIDE_CHANNEL_PORT=5600` to execute real NIXL KV-cache block transfers over the GKE Pod network between the two separate physical nodes.
- Clearly labels the transport mode as **TCP development/test transport (non-RDMA)** across all API responses, UI inspectors, and documentation.

### 1.4 Chronological Request Timeline & Telemetry Normalization Design
In `llm-d` P/D disaggregation, the Decode routing sidecar (`llm-d-disagg-sidecar`) executes Stage-1 remote Prefill synchronously *before* returning HTTP 200 streaming headers from the Decode worker. To prevent out-of-order lifecycle waterfalls:
- **`NormalizeRequestTimeline` (`backend/internal/events/hub.go`)**: Normalizes all OpenTelemetry span `StartOffsetMs` values and lifecycle events against the canonical request start timestamp (`rec.CreatedAt`), synchronizes `routing.started` and `endpoint.selected` to the correlated EPP spans (`request_orchestration`, `run_scheduler_profile`, `prepare_disaggregation`), emits both `prefill.started` (milestone at prefill span start) and `prefill.completed` (at `start + duration`), and sorts all timed events strictly chronologically.
- **Event Timestamp vs. Span Window Separation**: Every `EventEnvelope` separates its occurrence offset (`elapsed_ms`) from any correlated span start (`span_start_ms`) and duration (`duration_ms`).
- **Truthful KV-Cache Transfer & Completion Semantics**: Because upstream `vLLM` instruments `NixlConnector` via worker-level Prometheus counters/histograms rather than per-request OpenTelemetry spans, Stage 7 (`kv_cache_transfer` / `nixl.transfer.window`) sets `start_offset_ms: null` and `duration_ms: null` (`position_basis: "inferred_between_prefill_and_decode"`, `observation_kind: "aggregate"`) and records the exact scrape capture window (`captured_before_at -> captured_after_at`). Stage 11 (`request_completion` / `request.completed`) is rendered as a completion milestone (`duration_ms: null`), while total E2E latency stays in the request summary.

---

## 2. Component Interaction Topology

```mermaid
flowchart TB
    subgraph K8sControlPlane["Kubernetes Control Plane (lws-system)"]
        LWS_CTRL["lws-controller-manager (v1.0.0)"]
        DS_CR["DisaggregatedSet: qwen25-pd-disagg"]
        LWS_PREFILL["LeaderWorkerSet: qwen25-pd-disagg-prefill"]
        LWS_DECODE["LeaderWorkerSet: qwen25-pd-disagg-decode"]
        LWS_CTRL --> DS_CR
        DS_CR --> LWS_PREFILL
        DS_CR --> LWS_DECODE
    end

    subgraph SystemNode["Node: gke-llm-d-pd-lab-system-pool (e2-standard-4)"]
        FE["pd-lab-frontend (:8080)"]
        API["pd-observer-api (:8080)"]
        OTEL["otel-collector (:4317/:4318)"]
        JAEGER["jaeger (:16686)"]
        PROM["prometheus (:9090)"]
        FE --> API
        API --> OTEL
        OTEL --> JAEGER
    end

    subgraph PrefillNode["Node: gke-llm-d-pd-lab-prefill-pool (c3-standard-22)"]
        EPP["llm-d-router-epp (Envoy :80 + EPP :9002)"]
        P_POD["qwen25-pd-disagg-prefill-0<br/>vLLM :8000 | NIXL :5600"]
        LWS_PREFILL -.-> P_POD
    end

    subgraph DecodeNode["Node: gke-llm-d-pd-lab-decode-pool (c3-standard-22)"]
        D_POD["qwen25-pd-disagg-decode-0<br/>Sidecar :8000 -> vLLM :8200 | NIXL :5600"]
        LWS_DECODE -.-> D_POD
    end

    API -->|HTTP/SSE| EPP
    EPP -->|Route + x-prefiller-host-port| D_POD
    D_POD -->|Stage 1: max_tokens=1| P_POD
    P_POD ==>|NIXL UCX KV Block Transfer (:5600)| D_POD
    PROM -.->|Scrape| P_POD
    PROM -.->|Scrape| D_POD
    PROM -.->|Scrape| EPP
```

---

## 3. Repository Directory Structure

```text
llm-d-pd-disaggregation-lab/
├── ARCHITECTURE.md                  # Architecture Decision Record & system design
├── Makefile                         # Unified build, test, deploy, and verification targets
├── README.md                        # Main entry point and quickstart guide
├── docker-compose.yml               # Local simulated-mode container orchestration
├── artifacts/
│   └── test-results/                # Saved preflight, Terraform, manifest, and live GKE proof JSON/CSV artifacts
├── backend/                         # Go 1.24 Observer API & CLI Benchmark Runner
│   ├── Dockerfile
│   ├── cmd/
│   │   ├── pd-benchmark/            # CLI benchmark runner
│   │   └── pd-observer/             # HTTP/SSE Observer API server
│   └── internal/
│       ├── benchmark/               # Controlled experiment runner & stats
│       ├── config/                  # Env configuration & validation
│       ├── events/                  # Typed P/D lifecycle event model & SSE hub
│       ├── k8s/                     # Live Kubernetes DisaggregatedSet/LWS/Pod/Node inspector
│       ├── mock/                    # Isolated local simulator (OBSERVER_MOCK_MODE=true)
│       ├── redact/                  # Prompt redaction & SHA-256 hashing
│       ├── server/                  # HTTP handlers, SSRF guards, SSE streaming
│       ├── telemetry/               # Prometheus NIXL scraper & OTel/Jaeger trace correlation
│       └── upstream/                # Disaggregated routing client & timing instrumentation
├── deploy/                          # Kubernetes, Helm, DisaggregatedSet & Telemetry manifests
│   ├── versions.env                 # Single source of truth for pinned versions
│   ├── app/                         # pd-observer-api & pd-lab-frontend manifests
│   ├── charts/                      # Pinned llm-d-router-standalone-v1.0.0.tgz chart
│   ├── disaggregatedset/            # DisaggregatedSet & metrics Service manifests
│   ├── llm-d/                       # Helm values (base, pd-disaggregation, prefix-pd) & RBAC
│   ├── model-server/                # Dockerfile.vllm-cpu-nixl (vLLM v0.31.0 + NIXL 1.5.1)
│   ├── namespaces/                  # Namespace definition
│   ├── network-policies/            # Namespace NetworkPolicies
│   └── telemetry/                   # OTel Collector, Jaeger, and Prometheus manifests
├── docs/                            # Deep-dive engineering & operational documentation
├── frontend/                        # React 19 + TypeScript + Tailwind v4 + React Flow + Recharts UI
│   ├── Dockerfile
│   ├── e2e/                         # Playwright E2E browser test suite
│   └── src/
│       ├── components/              # ScreenTopology, ScreenTimeline, ScreenExperiments, ScreenLearningLab
│       ├── test/                    # Vitest component tests
│       ├── types/                   # TypeScript interfaces
│       └── utils/                   # API payload normalization
├── scripts/                         # Automation scripts (preflight, tf-plan, tf-apply, deploy-gke, verify-live)
└── terraform/                       # Non-destructive GCP & GKE Standard Terraform configuration
```
