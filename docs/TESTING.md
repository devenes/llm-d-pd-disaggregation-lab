# Testing and Verification Guide

`llm-d-pd-disaggregation-lab` includes a multi-layered verification pyramid covering Go unit/race tests, React/TypeScript static and component tests, Kubernetes/Helm manifest validation, local Playwright E2E browser tests, and live GKE disaggregated inference & NIXL KV-cache transfer proof tests.

---

## 1. Local Automated Test Commands

### 1.1 Go Backend Unit & Race Detector Suite
```bash
make test-backend
# Equivalent to:
cd backend && test -z "$(gofmt -l .)" && go vet ./... && go test -count=1 -v -race ./...
```
Covers:
- `internal/config`: Environment parsing, allowlists, validation guards.
- `internal/redact`: SHA-256 prompt hashing and default redaction.
- `internal/events`: Monotonic event sequence numbers, SSE pub/sub hub, timing breakdown math, `NormalizeRequestTimeline` chronological timestamp normalization, `ComputeLifecycleStages` 11-stage computation, `kv_cache_transfer` (`start_offset_ms: null`, `duration_ms: null`) and `request_completion` milestone semantics, and NIXL window delta provenance.
- `internal/k8s`: Live Kubernetes API topology parsing, endpoint IP-to-Pod/Node resolution, node separation verification, and simulated mode isolation.
- `internal/telemetry`: Prometheus exposition parser, NIXL before/after counter/histogram delta calculation, W3C `traceparent` propagation, and Jaeger span correlation.
- `internal/upstream`: SSE token chunk parsing, TTFT/ITL/TPOT calculation, `x-prefiller-host-port` / `x-decoder-host-port` extraction.
- `internal/benchmark`: Deterministic prompt generation, concurrency worker pool, percentile distribution calculation, JSON/CSV export.
- `internal/server`: HTTP endpoints, SSRF rejection (`upstream_url` override forbidden), model allowlist enforcement, `max_tokens` bounds, concurrency semaphore, SSE streaming.

### 1.2 Frontend TypeScript, ESLint, Vitest & Production Build
```bash
make test-frontend
# Equivalent to:
cd frontend && pnpm run typecheck && pnpm run lint && pnpm test && pnpm run build
```

### 1.3 Kubernetes, Helm & DisaggregatedSet Manifest Validation
```bash
make render-manifests
make validate-manifests
```
Writes [`artifacts/test-results/manifest-validation-report.json`](../artifacts/test-results/manifest-validation-report.json) verifying all 20 structural invariants (valid `DisaggregatedSet`, `prefill` and `decode` roles, distinct node selectors and anti-affinity, `NixlConnector` config, `llm-d-disagg-sidecar` port mapping `:8000 -> :8200`, EPP P/D plugins, and pinned image tags).

### 1.4 Playwright Browser E2E Suite (Local Simulated Mode)
```bash
make test-e2e
# Equivalent to:
cd frontend && pnpm run test:e2e
```
Automatically launches `pd-observer` (`OBSERVER_MOCK_MODE=true`) and Vite, exercising all 4 screens, node & NIXL inspectors, streaming inference, timeline waterfall, benchmark runner, Learning Lab, and desktop/mobile viewports.

---

## 2. Live GKE End-to-End Verification Suite

Once deployed to GKE (`make deploy-gke`), run:

```bash
make verify-live
# Equivalent to:
./scripts/verify-live.sh
```

`verify-live.sh` executes against the real GKE cluster (`llm-d-pd-lab`) and generates the following evidence artifacts under `artifacts/test-results/`:

| Artifact File | What It Proves |
| :--- | :--- |
| `preflight-report.json` | GCP project, region/zone, machine type availability, quota check, and cost estimate. |
| `terraform-plan-summary.json` | Non-destructive Terraform plan (`25 to create, 0 to destroy`). |
| `terraform-apply-result.json` | Provisioned GKE cluster, Artifact Registry, and 3 node pools (`system-pool`, `prefill-pool`, `decode-pool`). |
| `live-topology-verification.json` | Live `DisaggregatedSet`, child `LeaderWorkerSet`s, and verified physical node separation (`prefill_node != decode_node`). |
| `live-short-prompt.json` | Real disaggregated short-prompt request with TTFT, ITL, E2E latency, and prefill/decode node attribution. |
| `live-long-prompt.json` | Real disaggregated long-prompt request (~380 tokens) demonstrating prefill & NIXL KV transfer scaling. |
| `live-benchmark-short.json` | Controlled benchmark suite for short prompts (`p50`/`p95` TTFT, ITL, E2E, `tok/s`, `nixl_window`). |
| `live-benchmark-long.json` | Controlled benchmark suite for long prompts (`p50`/`p95` TTFT, ITL, E2E, `tok/s`, `nixl_window`). |
| `live-benchmark-concurrent.json` | Controlled concurrent benchmark (`concurrency=2`) verifying multi-request stability. |
| `live-nixl-kv-transfer-proof.json` | Before/after Prometheus NIXL counter/histogram deltas (`vllm:nixl_xfer_time_seconds_count`, `vllm:nixl_bytes_transferred_sum`, `0` failed transfers) proving real KV-cache transfer. |
| `live-failure-handling.json` | Safe validation & SSRF rejection verification (`400 Bad Request` on unauthorized model, excessive `max_tokens`, and `upstream_url` override). |
| `timeline-lifecycle-verification.json` | Complete 11-stage P/D lifecycle stages, chronologically normalized milestone events (`@ +elapsed_ms` vs. `span_start_ms` / `duration_ms`), and 25 correlated OpenTelemetry trace spans. |
| `timeline-overview-live.png` | Full-page screenshot of the live Request Timeline screen on GKE. |
| `final-verification-report.json` | Timestamped final verification summary across all automated tests, live GKE checks, NIXL transfer evidence, and teardown state. |
| `k8s-workload-cleanup.json` | Verification of Helm release (`llm-d-router-standalone`) and `llm-d-pd-lab` namespace cleanup prior to cluster destruction. |
| `terraform-destroy-plan-summary.json` | Verified Terraform destroy plan ownership boundary (`25` project-owned resources, `0` unexpected resources, shared GCP APIs preserved). |
| `terraform-destroy-result.json` | Post-destroy verification confirming `0` remaining Terraform state resources and removal of `llm-d-pd-lab` GKE cluster, VPC, Artifact Registry, and ServiceAccount. |
