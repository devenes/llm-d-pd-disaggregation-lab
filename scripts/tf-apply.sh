#!/usr/bin/env bash
# scripts/tf-apply.sh
# Applies the verified non-destructive Terraform plan for llm-d-pd-disaggregation-lab
# and records artifacts/test-results/terraform-apply-result.json.
# NEVER executes terraform destroy or applies a destructive plan.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TF_DIR="${ROOT_DIR}/terraform"
OUT_DIR="${ROOT_DIR}/artifacts/test-results"
mkdir -p "${OUT_DIR}"

cd "${TF_DIR}"

if [[ ! -f tfplan ]]; then
  echo "No tfplan found in ${TF_DIR}. Running ./scripts/tf-plan.sh first..."
  "${ROOT_DIR}/scripts/tf-plan.sh"
fi

echo "=== Verifying tfplan is strictly non-destructive ==="
terraform show -json tfplan > "${OUT_DIR}/tfplan-raw.json"
python3 - <<'PY' "${OUT_DIR}/tfplan-raw.json"
import json, sys

with open(sys.argv[1]) as f:
    plan = json.load(f)

destructive = []
for rc in plan.get("resource_changes", []):
    actions = rc.get("change", {}).get("actions", [])
    if "delete" in actions:
        destructive.append({"address": rc.get("address"), "actions": actions})

if destructive:
    print(f"ERROR: Destructive changes detected in tfplan: {destructive}", file=sys.stderr)
    sys.exit(1)
print("Plan safety check passed: 0 deletions, 0 replacements.")
PY
rm -f "${OUT_DIR}/tfplan-raw.json"

echo "=== Applying Terraform plan ==="
START_TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
terraform apply -input=false tfplan
END_TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"

terraform output -json > "${OUT_DIR}/terraform-outputs.json"

CLUSTER_NAME="$(terraform output -raw cluster_name)"
ZONE="$(terraform output -raw zone)"
PROJECT_ID="$(terraform output -raw project_id)"

echo "=== Fetching GKE credentials for ${CLUSTER_NAME} in ${ZONE} (${PROJECT_ID}) ==="
gcloud container clusters get-credentials "${CLUSTER_NAME}" --zone "${ZONE}" --project "${PROJECT_ID}"

kubectl get nodes -o json > "${OUT_DIR}/gke-nodes-initial.json"

python3 - <<'PY' "${OUT_DIR}/terraform-outputs.json" "${OUT_DIR}/gke-nodes-initial.json" "${OUT_DIR}/terraform-apply-result.json" "${START_TS}" "${END_TS}"
import json, sys

with open(sys.argv[1]) as f:
    outputs = json.load(f)
with open(sys.argv[2]) as f:
    nodes_doc = json.load(f)

nodes = []
for item in nodes_doc.get("items", []):
    labels = item.get("metadata", {}).get("labels", {})
    status_conds = item.get("status", {}).get("conditions", [])
    ready = any(c.get("type") == "Ready" and c.get("status") == "True" for c in status_conds)
    nodes.append({
        "name": item.get("metadata", {}).get("name"),
        "zone": labels.get("topology.kubernetes.io/zone", ""),
        "instance_type": labels.get("node.kubernetes.io/instance-type", ""),
        "workload_pool": labels.get("llm-d.ai/workload-pool") or labels.get("cloud.google.com/gke-nodepool", ""),
        "pd_role": labels.get("llm-d.ai/pd-role", ""),
        "ready": ready,
    })

result = {
    "status": "applied",
    "started_at": sys.argv[4],
    "completed_at": sys.argv[5],
    "outputs": {k: v.get("value") for k, v in outputs.items()},
    "nodes": nodes,
}
with open(sys.argv[3], "w") as f:
    json.dump(result, f, indent=2)
print(json.dumps(result, indent=2))
PY
