#!/usr/bin/env bash
# scripts/verify-live.sh
# Executes comprehensive live GKE end-to-end verification for llm-d-pd-disaggregation-lab
# and writes structured evidence artifacts to artifacts/test-results/.
# Strictly non-destructive: leaves all cluster resources and workloads running.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${ROOT_DIR}/artifacts/test-results"
mkdir -p "${OUT_DIR}"
source "${ROOT_DIR}/deploy/versions.env"

OBSERVER_PORT="${OBSERVER_LOCAL_PORT:-18081}"
FRONTEND_PORT="${FRONTEND_LOCAL_PORT:-15174}"
PF_OBSERVER_LOG="$(mktemp -t pf-observer.XXXXXX.log)"
PF_FRONTEND_LOG="$(mktemp -t pf-frontend.XXXXXX.log)"

cleanup_port_forwards() {
  if [[ -n "${PF_OBSERVER_PID:-}" ]]; then
    kill "${PF_OBSERVER_PID}" >/dev/null 2>&1 || true
  fi
  if [[ -n "${PF_FRONTEND_PID:-}" ]]; then
    kill "${PF_FRONTEND_PID}" >/dev/null 2>&1 || true
  fi
  rm -f "${PF_OBSERVER_LOG}" "${PF_FRONTEND_LOG}"
}
trap cleanup_port_forwards EXIT

echo "=== 1. Capturing Live Kubernetes Cluster, DisaggregatedSet, LWS, Pod & Node State ==="
kubectl get nodes -o json > "${OUT_DIR}/live-k8s-nodes.json"
kubectl -n "${NAMESPACE}" get disaggregatedsets -o json > "${OUT_DIR}/live-disaggregatedsets.json"
kubectl -n "${NAMESPACE}" get leaderworkersets -o json > "${OUT_DIR}/live-leaderworkersets.json"
kubectl -n "${NAMESPACE}" get pods -o json > "${OUT_DIR}/live-pods.json"

echo "=== 2. Starting Port-Forwards to pd-observer-api (:${OBSERVER_PORT}) and pd-lab-frontend (:${FRONTEND_PORT}) ==="
kubectl -n "${NAMESPACE}" port-forward svc/pd-observer-api "${OBSERVER_PORT}:8080" >"${PF_OBSERVER_LOG}" 2>&1 &
PF_OBSERVER_PID=$!
kubectl -n "${NAMESPACE}" port-forward svc/pd-lab-frontend "${FRONTEND_PORT}:8080" >"${PF_FRONTEND_LOG}" 2>&1 &
PF_FRONTEND_PID=$!

OBSERVER_READY=false
for _ in $(seq 1 30); do
  if curl -fsS "http://127.0.0.1:${OBSERVER_PORT}/healthz" >/dev/null 2>&1; then
    OBSERVER_READY=true
    break
  fi
  sleep 1
done
if [[ "${OBSERVER_READY}" != "true" ]]; then
  echo "ERROR: pd-observer-api port-forward on :${OBSERVER_PORT} did not become ready within 30s." >&2
  cat "${PF_OBSERVER_LOG}" >&2 || true
  exit 1
fi

FRONTEND_READY=false
for _ in $(seq 1 30); do
  if curl -fsS "http://127.0.0.1:${FRONTEND_PORT}/healthz" >/dev/null 2>&1; then
    FRONTEND_READY=true
    break
  fi
  sleep 1
done
if [[ "${FRONTEND_READY}" != "true" ]]; then
  echo "ERROR: pd-lab-frontend port-forward on :${FRONTEND_PORT} did not become ready within 30s." >&2
  cat "${PF_FRONTEND_LOG}" >&2 || true
  exit 1
fi

BASE_URL="http://127.0.0.1:${OBSERVER_PORT}"

echo "=== 3. Verifying Live Topology & Node Separation via Observer API ==="
curl -fsS "${BASE_URL}/api/topology" > "${OUT_DIR}/live-topology-verification.json"
curl -fsS "${BASE_URL}/api/metrics" > "${OUT_DIR}/live-metrics-before.json"

echo "=== 4. Running Live Short-Prompt Streaming Disaggregated Inference ==="
SHORT_REQ_ID="req_live_short_$(date +%s)"
curl -fsS -N \
  -H "Content-Type: application/json" \
  -H "X-Request-Id: ${SHORT_REQ_ID}" \
  -d '{
    "prompt": "Explain in three concise bullet points why Prefill and Decode are disaggregated in llm-d.",
    "max_tokens": 32,
    "temperature": 0.2,
    "stream": true
  }' \
  "${BASE_URL}/api/infer/stream" > "${OUT_DIR}/live-short-prompt-sse.txt"

sleep 2
curl -fsS "${BASE_URL}/api/requests/${SHORT_REQ_ID}" > "${OUT_DIR}/live-short-prompt.json"
curl -fsS "${BASE_URL}/api/requests/${SHORT_REQ_ID}/trace" > "${OUT_DIR}/live-short-prompt-trace.json"

echo "=== 5. Running Live Long-Prompt Streaming Disaggregated Inference ==="
LONG_REQ_ID="req_live_long_$(date +%s)"
curl -fsS -N \
  -H "Content-Type: application/json" \
  -H "X-Request-Id: ${LONG_REQ_ID}" \
  -d '{
    "prompt": "You are an AI infrastructure architect evaluating llm-d Prefill/Decode (P/D) disaggregation on Kubernetes with DisaggregatedSet, LeaderWorkerSet (LWS), Endpoint Picker (EPP), llm-d-disagg-sidecar, and vLLM NixlConnector over UCX. In monolithic serving, compute-bound prompt prefill interferes with memory-bandwidth-bound token decode, spiking Inter-Token Latency (ITL) for active streaming users when long prompts arrive. In disaggregated serving, EPP selects both a prefill worker on prefill-pool and a decode worker on decode-pool, passing x-prefiller-host-port. The decode routing sidecar sends max_tokens=1 with do_remote_decode=true to the prefill worker, receives kv_transfer_params, and instructs the local decode vLLM worker to pull KV-cache blocks over NIXL before streaming tokens. Summarize how TTFT, ITL, and NIXL KV transfer behave under short vs long prompts.",
    "max_tokens": 48,
    "temperature": 0.2,
    "stream": true
  }' \
  "${BASE_URL}/api/infer/stream" > "${OUT_DIR}/live-long-prompt-sse.txt"

sleep 2
curl -fsS "${BASE_URL}/api/requests/${LONG_REQ_ID}" > "${OUT_DIR}/live-long-prompt.json"
curl -fsS "${BASE_URL}/api/requests/${LONG_REQ_ID}/trace" > "${OUT_DIR}/live-long-prompt-trace.json"

echo "=== 6. Running Controlled Benchmarks (Short, Long, Concurrent) ==="
curl -fsS -X POST "${BASE_URL}/api/benchmarks/run" \
  -H "Content-Type: application/json" \
  -d '{"prompt_profile":"short","max_tokens":24,"concurrency":1,"measured_requests":3,"warmup_requests":1}' \
  > "${OUT_DIR}/live-benchmark-short.json"

curl -fsS -X POST "${BASE_URL}/api/benchmarks/run" \
  -H "Content-Type: application/json" \
  -d '{"prompt_profile":"long","max_tokens":24,"concurrency":1,"measured_requests":3,"warmup_requests":1}' \
  > "${OUT_DIR}/live-benchmark-long.json"

curl -fsS -X POST "${BASE_URL}/api/benchmarks/run" \
  -H "Content-Type: application/json" \
  -d '{"prompt_profile":"short","max_tokens":20,"concurrency":2,"measured_requests":4,"warmup_requests":1}' \
  > "${OUT_DIR}/live-benchmark-concurrent.json"

echo "=== 7. Capturing Post-Run NIXL Metrics & Worker Logs Proof ==="
curl -fsS "${BASE_URL}/api/metrics" > "${OUT_DIR}/live-metrics-after.json"

PREFILL_POD="$(kubectl -n "${NAMESPACE}" get pod -l llm-d.ai/role=prefill -o jsonpath='{.items[0].metadata.name}')"
DECODE_POD="$(kubectl -n "${NAMESPACE}" get pod -l llm-d.ai/role=decode -o jsonpath='{.items[0].metadata.name}')"

kubectl -n "${NAMESPACE}" logs "${DECODE_POD}" -c routing-proxy --tail=80 > "${OUT_DIR}/live-decode-sidecar.log" || true
kubectl -n "${NAMESPACE}" logs "${DECODE_POD}" -c vllm --tail=80 > "${OUT_DIR}/live-decode-vllm.log" || true
kubectl -n "${NAMESPACE}" logs "${PREFILL_POD}" -c vllm --tail=80 > "${OUT_DIR}/live-prefill-vllm.log" || true

echo "=== 8. Exercising Safe Failure / Validation / Cancellation Scenarios ==="
FAIL_MODEL_CODE="$(curl -s -o "${OUT_DIR}/fail-invalid-model.json" -w "%{http_code}" \
  -X POST "${BASE_URL}/api/infer" \
  -H "Content-Type: application/json" \
  -d '{"model":"unauthorized/model","prompt":"test","max_tokens":10}')"

FAIL_TOKENS_CODE="$(curl -s -o "${OUT_DIR}/fail-max-tokens.json" -w "%{http_code}" \
  -X POST "${BASE_URL}/api/infer" \
  -H "Content-Type: application/json" \
  -d '{"prompt":"test","max_tokens":99999}')"

FAIL_SSRF_CODE="$(curl -s -o "${OUT_DIR}/fail-ssrf.json" -w "%{http_code}" \
  -X POST "${BASE_URL}/api/infer" \
  -H "Content-Type: application/json" \
  -d '{"prompt":"test","upstream_url":"http://169.254.169.254/latest/meta-data/"}')"

python3 - <<'PY' \
  "${OUT_DIR}/live-topology-verification.json" \
  "${OUT_DIR}/live-metrics-before.json" \
  "${OUT_DIR}/live-metrics-after.json" \
  "${OUT_DIR}/live-short-prompt.json" \
  "${OUT_DIR}/live-long-prompt.json" \
  "${OUT_DIR}/live-benchmark-short.json" \
  "${OUT_DIR}/live-benchmark-long.json" \
  "${OUT_DIR}/live-benchmark-concurrent.json" \
  "${FAIL_MODEL_CODE}" "${FAIL_TOKENS_CODE}" "${FAIL_SSRF_CODE}" \
  "${OUT_DIR}/live-nixl-kv-transfer-proof.json" \
  "${OUT_DIR}/live-failure-handling.json"
import json, sys

with open(sys.argv[1]) as f: topo = json.load(f)
with open(sys.argv[2]) as f: m_before = json.load(f)
with open(sys.argv[3]) as f: m_after = json.load(f)
with open(sys.argv[4]) as f: r_short = json.load(f)
with open(sys.argv[5]) as f: r_long = json.load(f)
with open(sys.argv[6]) as f: b_short = json.load(f)
with open(sys.argv[7]) as f: b_long = json.load(f)
with open(sys.argv[8]) as f: b_conc = json.load(f)

nixl_before = m_before.get("nixl", {})
nixl_after = m_after.get("nixl", {})

proof = {
    "verified_at": m_after.get("collected_at"),
    "cluster_name": topo.get("cluster_name"),
    "namespace": topo.get("namespace"),
    "disaggregated_set": topo.get("disaggregated_set"),
    "leader_worker_sets": topo.get("leader_worker_sets"),
    "placement": topo.get("placement"),
    "nixl_before": nixl_before,
    "nixl_after": nixl_after,
    "nixl_delta": {
        "transfer_count_delta": (nixl_after.get("transfer_count_total") or 0) - (nixl_before.get("transfer_count_total") or 0),
        "bytes_transferred_delta": (nixl_after.get("bytes_transferred_total") or 0) - (nixl_before.get("bytes_transferred_total") or 0),
        "xfer_time_seconds_delta": round((nixl_after.get("xfer_time_seconds_sum") or 0) - (nixl_before.get("xfer_time_seconds_sum") or 0), 6),
        "failed_transfers_total": nixl_after.get("failed_transfers_total") or 0,
        "external_prefix_cache_hits_total": nixl_after.get("external_prefix_cache_hits_total") or 0,
    },
    "short_prompt_summary": {
        "request_id": r_short.get("request_id"),
        "status": r_short.get("status"),
        "prefill_pod": r_short.get("prefill_pod_name"),
        "prefill_node": r_short.get("prefill_node_name"),
        "decode_pod": r_short.get("decode_pod_name"),
        "decode_node": r_short.get("decode_node_name"),
        "ttft_ms": r_short.get("timings", {}).get("ttft_ms", {}).get("value"),
        "mean_itl_ms": r_short.get("timings", {}).get("mean_itl_ms", {}).get("value"),
        "total_duration_ms": r_short.get("timings", {}).get("total_duration_ms", {}).get("value"),
        "nixl_window": r_short.get("nixl_window"),
    },
    "long_prompt_summary": {
        "request_id": r_long.get("request_id"),
        "status": r_long.get("status"),
        "prefill_pod": r_long.get("prefill_pod_name"),
        "prefill_node": r_long.get("prefill_node_name"),
        "decode_pod": r_long.get("decode_pod_name"),
        "decode_node": r_long.get("decode_node_name"),
        "ttft_ms": r_long.get("timings", {}).get("ttft_ms", {}).get("value"),
        "mean_itl_ms": r_long.get("timings", {}).get("mean_itl_ms", {}).get("value"),
        "total_duration_ms": r_long.get("timings", {}).get("total_duration_ms", {}).get("value"),
        "nixl_window": r_long.get("nixl_window"),
    },
    "benchmarks_summary": {
        "short": {
            "ttft_p50_ms": b_short.get("ttft_distribution_ms", {}).get("p50"),
            "itl_p50_ms": b_short.get("itl_distribution_ms", {}).get("p50"),
            "e2e_p50_ms": b_short.get("e2e_distribution_ms", {}).get("p50"),
            "tokens_per_sec": b_short.get("aggregate_tokens_per_sec"),
        },
        "long": {
            "ttft_p50_ms": b_long.get("ttft_distribution_ms", {}).get("p50"),
            "itl_p50_ms": b_long.get("itl_distribution_ms", {}).get("p50"),
            "e2e_p50_ms": b_long.get("e2e_distribution_ms", {}).get("p50"),
            "tokens_per_sec": b_long.get("aggregate_tokens_per_sec"),
        },
        "concurrent": {
            "ttft_p50_ms": b_conc.get("ttft_distribution_ms", {}).get("p50"),
            "itl_p50_ms": b_conc.get("itl_distribution_ms", {}).get("p50"),
            "e2e_p50_ms": b_conc.get("e2e_distribution_ms", {}).get("p50"),
            "tokens_per_sec": b_conc.get("aggregate_tokens_per_sec"),
        },
    },
}

with open(sys.argv[12], "w") as f:
    json.dump(proof, f, indent=2)

failures = {
    "invalid_model_http_status": int(sys.argv[9]),
    "max_tokens_exceeded_http_status": int(sys.argv[10]),
    "ssrf_upstream_override_http_status": int(sys.argv[11]),
    "all_rejected_safely": int(sys.argv[9]) == 400 and int(sys.argv[10]) == 400 and int(sys.argv[11]) == 400,
}
with open(sys.argv[13], "w") as f:
    json.dump(failures, f, indent=2)

print("=== Live NIXL KV-Transfer Proof Summary ===")
print(json.dumps(proof, indent=2))
PY

echo "=== 9. Running Playwright E2E Suite Against Live GKE Frontend (http://127.0.0.1:${FRONTEND_PORT}) ==="
cd "${ROOT_DIR}/frontend"
E2E_BASE_URL="http://127.0.0.1:${FRONTEND_PORT}" pnpm run test:e2e
