#!/usr/bin/env bash
# scripts/deploy-gke.sh
# Deploys the complete llm-d P/D Disaggregation stack, DisaggregatedSet, LWS controller,
# OpenTelemetry/Jaeger/Prometheus stack, and Observer API + Frontend onto the GKE cluster.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${ROOT_DIR}/deploy/versions.env"

echo "=== 1. Ensuring GKE kubeconfig context for ${CLUSTER_NAME} (${ZONE}) ==="
gcloud container clusters get-credentials "${CLUSTER_NAME}" --zone "${ZONE}" --project "${PROJECT_ID}"

echo "=== 2. Installing Gateway API Inference Extension (GAIE) CRDs (${GAIE_VERSION}) ==="
kubectl apply --server-side -f "${GAIE_CRD_URL}"

echo "=== 3. Installing LeaderWorkerSet & DisaggregatedSet Controller (${LWS_VERSION}) ==="
kubectl apply --server-side -f "${LWS_MANIFEST_URL}"
kubectl -n lws-system rollout status deployment/lws-controller-manager --timeout=180s

echo "=== 4. Installing llm-d Router CRDs (${ROUTER_RELEASE_VERSION}) ==="
kubectl apply --server-side -f "${ROUTER_CRD_URL}"

echo "=== 5. Applying Namespace and RBAC ==="
kubectl apply -f "${ROOT_DIR}/deploy/namespaces/namespace.yaml"
kubectl apply -f "${ROOT_DIR}/deploy/llm-d/rbac-metrics-reader.yaml"

echo "=== 6. Deploying Telemetry Stack (OTel Collector, Jaeger, Prometheus) ==="
kubectl apply -f "${ROOT_DIR}/deploy/telemetry/otel-collector.yaml"
kubectl apply -f "${ROOT_DIR}/deploy/telemetry/jaeger.yaml"
kubectl apply -f "${ROOT_DIR}/deploy/telemetry/prometheus.yaml"

kubectl -n "${NAMESPACE}" rollout status deployment/otel-collector --timeout=180s
kubectl -n "${NAMESPACE}" rollout status deployment/jaeger --timeout=180s
kubectl -n "${NAMESPACE}" rollout status deployment/prometheus --timeout=180s

echo "=== 7. Deploying DisaggregatedSet & Worker Metrics Services ==="
kubectl apply -f "${ROOT_DIR}/deploy/disaggregatedset/services.yaml"
kubectl apply -f "${ROOT_DIR}/deploy/disaggregatedset/disaggregatedset.yaml"

echo "=== 8. Installing llm-d Router Standalone Helm Chart (${ROUTER_CHART_VERSION}) ==="
helm upgrade --install "${RELEASE_NAME}" \
  "${ROOT_DIR}/deploy/charts/llm-d-router-standalone-${ROUTER_CHART_VERSION}.tgz" \
  --namespace "${NAMESPACE}" \
  -f "${ROOT_DIR}/deploy/llm-d/base.values.yaml" \
  -f "${ROOT_DIR}/deploy/llm-d/pd-disaggregation-values.yaml" \
  --wait --timeout=180s
kubectl -n "${NAMESPACE}" set env deployment/llm-d-router-epp OTEL_BSP_SCHEDULE_DELAY=200
kubectl -n "${NAMESPACE}" rollout status deployment/llm-d-router-epp --timeout=180s

echo "=== 9. Deploying Observer API, Frontend, and NetworkPolicies ==="
kubectl apply -f "${ROOT_DIR}/deploy/app/observer-api.yaml"
kubectl apply -f "${ROOT_DIR}/deploy/app/frontend.yaml"
kubectl apply -f "${ROOT_DIR}/deploy/network-policies/network-policies.yaml"

echo "=== 10. Waiting for DisaggregatedSet Child LWS Pods, EPP, Observer API, and Frontend ==="
kubectl -n "${NAMESPACE}" rollout status deployment/pd-observer-api --timeout=180s
kubectl -n "${NAMESPACE}" rollout status deployment/pd-lab-frontend --timeout=180s
kubectl -n "${NAMESPACE}" wait --for=condition=Ready pod -l llm-d.ai/role=prefill --timeout=600s
kubectl -n "${NAMESPACE}" wait --for=condition=Ready pod -l llm-d.ai/role=decode --timeout=600s

echo "=== Deployment Complete: Current Workload State in ${NAMESPACE} ==="
kubectl -n "${NAMESPACE}" get disaggregatedsets,leaderworkersets,pods,svc -o wide
