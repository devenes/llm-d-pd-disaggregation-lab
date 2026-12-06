#!/usr/bin/env bash
# scripts/cleanup-gke.sh
# Safely removes Kubernetes workloads, DisaggregatedSet/LWS resources, and Helm releases
# owned by llm-d-pd-disaggregation-lab in namespace llm-d-pd-lab before cluster teardown.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${ROOT_DIR}/artifacts/test-results"
mkdir -p "${OUT_DIR}"
source "${ROOT_DIR}/deploy/versions.env"

if [[ -z "${PROJECT_ID}" || "${PROJECT_ID}" == "your-gcp-project-id" ]]; then
  echo "ERROR: PROJECT_ID must be set to your real GCP project ID (e.g. export PROJECT_ID=my-gcp-project)." >&2
  exit 1
fi

echo "=== 1. Verifying kubectl context targets ${CLUSTER_NAME} in ${ZONE} (${PROJECT_ID}) ==="
CURRENT_CTX="$(kubectl config current-context || true)"
if [[ "${CURRENT_CTX}" != *"${CLUSTER_NAME}"* ]]; then
  echo "Fetching credentials for ${CLUSTER_NAME}..."
  gcloud container clusters get-credentials "${CLUSTER_NAME}" --zone "${ZONE}" --project "${PROJECT_ID}"
fi

echo "=== 2. Recording Pre-Cleanup Workload Inventory in ${NAMESPACE} ==="
PRE_PODS="$(kubectl -n "${NAMESPACE}" get pods --no-headers 2>/dev/null | wc -l | tr -d ' ')"

echo "=== 3. Uninstalling Helm Release ${RELEASE_NAME} in ${NAMESPACE} ==="
if helm -n "${NAMESPACE}" status "${RELEASE_NAME}" >/dev/null 2>&1; then
  helm -n "${NAMESPACE}" uninstall "${RELEASE_NAME}" --wait --timeout=120s || true
fi

echo "=== 4. Deleting Observer App, DisaggregatedSet, Services, and Telemetry in ${NAMESPACE} ==="
kubectl delete -f "${ROOT_DIR}/deploy/network-policies/network-policies.yaml" --ignore-not-found=true || true
kubectl delete -f "${ROOT_DIR}/deploy/app/frontend.yaml" --ignore-not-found=true || true
kubectl delete -f "${ROOT_DIR}/deploy/app/observer-api.yaml" --ignore-not-found=true || true
kubectl delete -f "${ROOT_DIR}/deploy/disaggregatedset/disaggregatedset.yaml" --ignore-not-found=true || true
kubectl delete -f "${ROOT_DIR}/deploy/disaggregatedset/services.yaml" --ignore-not-found=true || true
kubectl delete -f "${ROOT_DIR}/deploy/telemetry/prometheus.yaml" --ignore-not-found=true || true
kubectl delete -f "${ROOT_DIR}/deploy/telemetry/jaeger.yaml" --ignore-not-found=true || true
kubectl delete -f "${ROOT_DIR}/deploy/telemetry/otel-collector.yaml" --ignore-not-found=true || true
kubectl delete -f "${ROOT_DIR}/deploy/llm-d/rbac-metrics-reader.yaml" --ignore-not-found=true || true
kubectl delete namespace "${NAMESPACE}" --ignore-not-found=true --wait=true --timeout=120s || true

POST_PODS="$(kubectl -n "${NAMESPACE}" get pods --no-headers 2>/dev/null | wc -l | tr -d ' ')"

python3 - <<'PY' "${OUT_DIR}/k8s-workload-cleanup.json" "${CLUSTER_NAME}" "${NAMESPACE}" "${RELEASE_NAME}" "${PRE_PODS}" "${POST_PODS}"
import json, sys
from datetime import datetime, timezone

out_path, cluster, ns, release, pre_pods, post_pods = sys.argv[1:7]
report = {
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "cluster_name": cluster,
    "namespace": ns,
    "helm_release_uninstalled": release,
    "pre_cleanup_pods_in_namespace": int(pre_pods),
    "post_cleanup_pods_in_namespace": int(post_pods),
    "namespace_deleted": int(post_pods) == 0,
    "status": "completed",
}
with open(out_path, "w") as f:
    json.dump(report, f, indent=2)
print(json.dumps(report, indent=2))
PY
