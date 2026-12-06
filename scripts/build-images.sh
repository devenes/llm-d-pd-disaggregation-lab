#!/usr/bin/env bash
# scripts/build-images.sh
# Builds linux/amd64 container images for:
# 1. vllm-cpu-nixl:v0.31.0-nixl1.5.1
# 2. pd-observer-api:v0.1.0
# 3. pd-lab-frontend:v0.1.0
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${ROOT_DIR}/deploy/versions.env"

if [[ -z "${PROJECT_ID}" || "${PROJECT_ID}" == "your-gcp-project-id" ]]; then
  echo "ERROR: PROJECT_ID must be set to your real GCP project ID (e.g. export PROJECT_ID=my-gcp-project)." >&2
  exit 1
fi

echo "=== 1. Building ${VLLM_NIXL_IMAGE} (linux/amd64) ==="
docker build --platform linux/amd64 \
  -t "${VLLM_NIXL_IMAGE}" \
  -f "${ROOT_DIR}/deploy/model-server/Dockerfile.vllm-cpu-nixl" \
  "${ROOT_DIR}/deploy/model-server"

echo "=== 2. Building ${BACKEND_IMAGE} (linux/amd64) ==="
docker build --platform linux/amd64 \
  -t "${BACKEND_IMAGE}" \
  -f "${ROOT_DIR}/backend/Dockerfile" \
  "${ROOT_DIR}/backend"

echo "=== 3. Building ${FRONTEND_IMAGE} (linux/amd64) ==="
docker build --platform linux/amd64 \
  -t "${FRONTEND_IMAGE}" \
  -f "${ROOT_DIR}/frontend/Dockerfile" \
  "${ROOT_DIR}/frontend"

echo "=== All 3 images built successfully ==="
