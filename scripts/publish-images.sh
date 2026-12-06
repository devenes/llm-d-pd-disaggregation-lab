#!/usr/bin/env bash
# scripts/publish-images.sh
# Pushes the built linux/amd64 container images to Artifact Registry:
# ${REGION}-docker.pkg.dev/${PROJECT_ID}/llm-d-pd-lab
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "${ROOT_DIR}/deploy/versions.env"

if [[ -z "${PROJECT_ID}" || "${PROJECT_ID}" == "your-gcp-project-id" ]]; then
  echo "ERROR: PROJECT_ID must be set to your real GCP project ID (e.g. export PROJECT_ID=my-gcp-project)." >&2
  exit 1
fi

echo "=== Configuring Docker authentication for ${REGION}-docker.pkg.dev ==="
gcloud auth configure-docker "${REGION}-docker.pkg.dev" --quiet

echo "=== Pushing ${BACKEND_IMAGE} ==="
docker push "${BACKEND_IMAGE}"

echo "=== Pushing ${FRONTEND_IMAGE} ==="
docker push "${FRONTEND_IMAGE}"

echo "=== Pushing ${VLLM_NIXL_IMAGE} ==="
docker push "${VLLM_NIXL_IMAGE}"

echo "=== All images published to ${ARTIFACT_REGISTRY} ==="
