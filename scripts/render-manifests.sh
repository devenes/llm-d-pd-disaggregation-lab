#!/usr/bin/env bash
# ==============================================================================
# Render llm-d Router Helm manifests for pd-disaggregation and prefix-pd modes
# ==============================================================================
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${REPO_ROOT}/deploy/versions.env"

RENDERED_DIR="${REPO_ROOT}/deploy/rendered"
mkdir -p "${RENDERED_DIR}"
CHART_ARCHIVE="${REPO_ROOT}/deploy/charts/llm-d-router-standalone-${ROUTER_CHART_VERSION}.tgz"

echo "[render] Rendering llm-d-router-standalone ${ROUTER_CHART_VERSION} for pd-disaggregation..."
helm template "${RELEASE_NAME}" "${CHART_ARCHIVE}" \
  --namespace "${NAMESPACE}" \
  -f "${REPO_ROOT}/deploy/llm-d/base.values.yaml" \
  -f "${REPO_ROOT}/deploy/llm-d/pd-disaggregation-values.yaml" \
  > "${RENDERED_DIR}/llm-d-router-pd-disaggregation.yaml"

echo "[render] Rendering llm-d-router-standalone ${ROUTER_CHART_VERSION} for prefix-pd-disaggregation..."
helm template "${RELEASE_NAME}" "${CHART_ARCHIVE}" \
  --namespace "${NAMESPACE}" \
  -f "${REPO_ROOT}/deploy/llm-d/base.values.yaml" \
  -f "${REPO_ROOT}/deploy/llm-d/prefix-pd-disaggregation-values.yaml" \
  > "${RENDERED_DIR}/llm-d-router-prefix-pd-disaggregation.yaml"

echo "[render] Rendered files written to ${RENDERED_DIR}"
