#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TF_DIR="${ROOT_DIR}/terraform"
OUT_DIR="${ROOT_DIR}/artifacts/test-results"

mkdir -p "$OUT_DIR"

cd "$TF_DIR"
terraform fmt -check
terraform init -input=false
terraform validate

terraform plan -input=false -out=tfplan
terraform show -json tfplan > "${OUT_DIR}/terraform-plan.json"
terraform show -no-color tfplan > "${OUT_DIR}/terraform-plan.txt"

python3 - "${OUT_DIR}/terraform-plan.json" "${OUT_DIR}/terraform-plan-summary.json" <<'EOF'
import json
import sys
from datetime import datetime, timezone

plan_path, summary_path = sys.argv[1:3]
with open(plan_path) as f:
    plan = json.load(f)

changes = plan.get("resource_changes", [])
actions_summary = {"create": 0, "update": 0, "delete": 0, "replace": 0, "no-op": 0}
resources = []

for rc in changes:
    actions = rc.get("change", {}).get("actions", [])
    addr = rc.get("address")
    resources.append({"address": addr, "actions": actions})
    if "delete" in actions and "create" in actions:
        actions_summary["replace"] += 1
    elif "delete" in actions:
        actions_summary["delete"] += 1
    elif "create" in actions:
        actions_summary["create"] += 1
    elif "update" in actions:
        actions_summary["update"] += 1
    else:
        actions_summary["no-op"] += 1

destructive = actions_summary["delete"] > 0 or actions_summary["replace"] > 0
summary = {
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "terraform_version": plan.get("terraform_version"),
    "actions_summary": actions_summary,
    "destructive_changes_detected": destructive,
    "resources": resources,
}

with open(summary_path, "w") as f:
    json.dump(summary, f, indent=2)

print(json.dumps(summary, indent=2))
if destructive:
    print("ERROR: Destructive changes (delete or replace) detected in Terraform plan! Aborting.", file=sys.stderr)
    sys.exit(1)
EOF

rm -f "${OUT_DIR}/terraform-plan.json"
echo "Non-destructive Terraform plan verified and saved to ${OUT_DIR}/terraform-plan-summary.json"
