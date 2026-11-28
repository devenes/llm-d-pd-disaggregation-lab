#!/usr/bin/env bash
# scripts/tf-destroy.sh
# Generates and verifies the Terraform destroy plan for llm-d-pd-disaggregation-lab,
# enforces strict ownership-boundary checks (never destroying the GCP project, shared APIs,
# or sibling repositories' infrastructure), and executes the destroy when AUTHORIZE_DESTROY=true.
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TF_DIR="${ROOT_DIR}/terraform"
OUT_DIR="${ROOT_DIR}/artifacts/test-results"
mkdir -p "${OUT_DIR}"

cd "${TF_DIR}"
WORKSPACE="$(terraform workspace show)"
echo "=== 1. Terraform Ownership & Workspace Check (workspace=${WORKSPACE}) ==="

terraform plan -destroy -input=false -out=tfdestroy.plan
terraform show -json tfdestroy.plan > "${OUT_DIR}/terraform-destroy-plan-raw.json"
terraform show -no-color tfdestroy.plan > "${OUT_DIR}/terraform-destroy-plan.txt"

python3 - <<'PY' "${OUT_DIR}/terraform-destroy-plan-raw.json" "${OUT_DIR}/terraform-destroy-plan-summary.json" "${WORKSPACE}"
import json, sys
from datetime import datetime, timezone

raw_path, summary_path, workspace = sys.argv[1:4]
with open(raw_path) as f:
    plan = json.load(f)

ALLOWED_PREFIXES = (
    "google_project_service.required[",
    "google_compute_network.vpc",
    "google_compute_subnetwork.nodes",
    "google_compute_router.router",
    "google_compute_router_nat.nat",
    "google_compute_firewall.allow_internal",
    "google_artifact_registry_repository.pd_lab",
    "google_service_account.node_sa",
    "google_project_iam_member.node_sa_roles[",
    "google_container_cluster.primary",
    "google_container_node_pool.system_pool",
    "google_container_node_pool.prefill_pool",
    "google_container_node_pool.decode_pool",
)

planned_deletes = []
unexpected_resources = []

for rc in plan.get("resource_changes", []):
    actions = rc.get("change", {}).get("actions", [])
    addr = rc.get("address", "")
    before = rc.get("change", {}).get("before") or {}
    if "delete" in actions:
        entry = {
            "address": addr,
            "type": rc.get("type"),
            "name": before.get("name") or before.get("repository_id") or before.get("account_id") or before.get("service") or before.get("role"),
            "actions": actions,
        }
        if addr.startswith("google_project_service.required["):
            entry["disable_on_destroy"] = before.get("disable_on_destroy")
            if before.get("disable_on_destroy") is not False:
                unexpected_resources.append(f"{addr} has disable_on_destroy != false")
        planned_deletes.append(entry)
        if not any(addr.startswith(p) for p in ALLOWED_PREFIXES):
            unexpected_resources.append(addr)

summary = {
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "terraform_version": plan.get("terraform_version"),
    "workspace": workspace,
    "project_id": "your-gcp-project-id",
    "region": "us-west4",
    "zone": "us-west4-a",
    "ownership_boundary": "llm-d-pd-disaggregation-lab (cluster_name=llm-d-pd-lab)",
    "total_resources_to_destroy": len(planned_deletes),
    "shared_gcp_apis_preserved_on_destroy": True,
    "unexpected_resources_detected": unexpected_resources,
    "ownership_verified": len(unexpected_resources) == 0 and len(planned_deletes) > 0,
    "planned_deletions": planned_deletes,
}

with open(summary_path, "w") as f:
    json.dump(summary, f, indent=2)

print(json.dumps(summary, indent=2))
if unexpected_resources:
    print(f"ERROR: Unexpected resources in destroy plan: {unexpected_resources}", file=sys.stderr)
    sys.exit(1)
PY

rm -f "${OUT_DIR}/terraform-destroy-plan-raw.json"

if [[ "${AUTHORIZE_DESTROY:-false}" != "true" ]]; then
  echo "Destroy plan verified and saved to ${OUT_DIR}/terraform-destroy-plan-summary.json."
  echo "Set AUTHORIZE_DESTROY=true to execute the verified destroy plan."
  rm -f tfdestroy.plan
  exit 0
fi

echo "=== 2. Executing Verified Terraform Destroy Plan ==="
START_TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
terraform apply -input=false tfdestroy.plan | tee "${OUT_DIR}/terraform-destroy.log"
END_TS="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"
rm -f tfdestroy.plan tfplan

REMAINING_STATE="$(terraform state list | wc -l | tr -d ' ')"
echo "Remaining Terraform state resources: ${REMAINING_STATE}"

echo "=== 3. Verifying Post-Destroy Cloud State in your-gcp-project-id ==="
GKE_CLUSTERS="$(gcloud container clusters list --project your-gcp-project-id --format=json)"
VPCS="$(gcloud compute networks list --project your-gcp-project-id --format=json)"
REPOS="$(gcloud artifacts repositories list --project your-gcp-project-id --location=us-west4 --format=json)"
SAS="$(gcloud iam service-accounts list --project your-gcp-project-id --format=json)"

python3 - <<'PY' \
  "${OUT_DIR}/terraform-destroy-result.json" \
  "${START_TS}" "${END_TS}" "${REMAINING_STATE}" \
  "${GKE_CLUSTERS}" "${VPCS}" "${REPOS}" "${SAS}"
import json, sys

out_path, start_ts, end_ts, rem_state = sys.argv[1:5]
clusters = json.loads(sys.argv[5])
vpcs = json.loads(sys.argv[6])
repos = json.loads(sys.argv[7])
sas = json.loads(sys.argv[8])

cluster_names = [c.get("name") for c in clusters]
vpc_names = [v.get("name") for v in vpcs]
repo_names = [r.get("name", "").split("/")[-1] for r in repos]
sa_emails = [s.get("email") for s in sas]

result = {
    "status": "destroyed",
    "started_at": start_ts,
    "completed_at": end_ts,
    "project_id": "your-gcp-project-id",
    "region": "us-west4",
    "zone": "us-west4-a",
    "terraform_state_remaining_count": int(rem_state),
    "project_owned_resources_verified_deleted": {
        "gke_cluster_llm_d_pd_lab_deleted": "llm-d-pd-lab" not in cluster_names,
        "vpc_llm_d_pd_lab_vpc_deleted": "llm-d-pd-lab-vpc" not in vpc_names,
        "artifact_registry_llm_d_pd_lab_deleted": "llm-d-pd-lab" not in repo_names,
        "service_account_llm_d_pd_lab_node_sa_deleted": "llm-d-pd-lab-node-sa@your-gcp-project-id.iam.gserviceaccount.com" not in sa_emails,
    },
    "remaining_shared_or_sibling_resources_in_project": {
        "gke_clusters": cluster_names,
        "vpcs": vpc_names,
        "artifact_registries_us_west4": repo_names,
    },
}
with open(out_path, "w") as f:
    json.dump(result, f, indent=2)
print(json.dumps(result, indent=2))
PY
