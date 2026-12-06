#!/usr/bin/env bash
set -euo pipefail

PROJECT_ID="${PROJECT_ID:-your-gcp-project-id}"
REGION="${REGION:-us-west4}"
ZONE="${ZONE:-us-west4-a}"
CLUSTER_NAME="${CLUSTER_NAME:-llm-d-pd-lab}"
OUT_DIR="${OUT_DIR:-artifacts/test-results}"

if [[ -z "$PROJECT_ID" || "$PROJECT_ID" == "your-gcp-project-id" ]]; then
  echo "ERROR: PROJECT_ID must be set to your real GCP project ID (e.g. export PROJECT_ID=my-gcp-project)." >&2
  exit 1
fi

mkdir -p "$OUT_DIR"
REPORT_FILE="${OUT_DIR}/preflight-report.json"

echo "=== llm-d-pd-disaggregation-lab Preflight Check ==="
echo "Project: $PROJECT_ID | Region: $REGION | Zone: $ZONE | Cluster: $CLUSTER_NAME"

for tool in gcloud terraform kubectl helm docker go node pnpm python3; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "ERROR: Required tool '$tool' is not installed." >&2
    exit 1
  fi
done

ACTIVE_ACCOUNT="$(gcloud auth list --filter=status:ACTIVE --format="value(account)" | head -n 1)"
if [[ -z "$ACTIVE_ACCOUNT" ]]; then
  echo "ERROR: No active gcloud account found." >&2
  exit 1
fi

echo "Active gcloud account: $ACTIVE_ACCOUNT"

python3 - "$PROJECT_ID" "$REGION" "$ZONE" "$CLUSTER_NAME" "$ACTIVE_ACCOUNT" "$REPORT_FILE" <<'EOF'
import json
import subprocess
import sys
from datetime import datetime, timezone

project_id, region, zone, cluster_name, active_account, report_file = sys.argv[1:7]

def run_json(cmd):
    out = subprocess.check_output(cmd, text=True)
    return json.loads(out) if out.strip() else []

proj_info = run_json(["gcloud", "compute", "project-info", "describe", f"--project={project_id}", "--format=json"])
reg_info = run_json(["gcloud", "compute", "regions", "describe", region, f"--project={project_id}", "--format=json"])
clusters = run_json(["gcloud", "container", "clusters", "list", f"--project={project_id}", "--format=json"])

proj_quotas = {q["metric"]: {"limit": q["limit"], "usage": q["usage"]} for q in proj_info.get("quotas", [])}
reg_quotas = {q["metric"]: {"limit": q["limit"], "usage": q["usage"]} for q in reg_info.get("quotas", [])}

gpus_all_regions = proj_quotas.get("GPUS_ALL_REGIONS", {"limit": 0.0, "usage": 0.0})
l4_gpus = reg_quotas.get("NVIDIA_L4_GPUS", {"limit": 0.0, "usage": 0.0})
t4_gpus = reg_quotas.get("NVIDIA_T4_GPUS", {"limit": 0.0, "usage": 0.0})
preemptible_cpus = reg_quotas.get("PREEMPTIBLE_CPUS", {"limit": 0.0, "usage": 0.0})
c3_cpus = reg_quotas.get("C3_CPUS", {"limit": 0.0, "usage": 0.0})
cpus_all = proj_quotas.get("CPUS_ALL_REGIONS", {"limit": 0.0, "usage": 0.0})
generic_cpus = reg_quotas.get("CPUS", {"limit": 0.0, "usage": 0.0})
ssd_total_gb = reg_quotas.get("SSD_TOTAL_GB", {"limit": 0.0, "usage": 0.0})
in_use_addrs = reg_quotas.get("IN_USE_ADDRESSES", {"limit": 0.0, "usage": 0.0})

two_gpu_nodes_feasible = (
    (gpus_all_regions["limit"] - gpus_all_regions["usage"]) >= 2.0
    and ((l4_gpus["limit"] - l4_gpus["usage"]) >= 2.0 or (t4_gpus["limit"] - t4_gpus["usage"]) >= 2.0)
)
two_c3_nodes_feasible = (
    (c3_cpus["limit"] - c3_cpus["usage"]) >= 44.0
    and (cpus_all["limit"] - cpus_all["usage"]) >= 48.0
    and (ssd_total_gb["limit"] - ssd_total_gb["usage"]) >= 250.0
    and (in_use_addrs["limit"] - in_use_addrs["usage"]) >= 3.0
)

gpu_avail = gpus_all_regions["limit"] - gpus_all_regions["usage"]
l4_avail = l4_gpus["limit"] - l4_gpus["usage"]
t4_avail = t4_gpus["limit"] - t4_gpus["usage"]

report = {
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "project_id": project_id,
    "region": region,
    "zone": zone,
    "cluster_name": cluster_name,
    "active_account": active_account,
    "existing_clusters": [c.get("name") for c in clusters],
    "quotas": {
        "GPUS_ALL_REGIONS": gpus_all_regions,
        "NVIDIA_L4_GPUS": l4_gpus,
        "NVIDIA_T4_GPUS": t4_gpus,
        "PREEMPTIBLE_CPUS": preemptible_cpus,
        "C3_CPUS": c3_cpus,
        "CPUS_ALL_REGIONS": cpus_all,
        "CPUS": generic_cpus,
        "SSD_TOTAL_GB": ssd_total_gb,
        "IN_USE_ADDRESSES": in_use_addrs,
    },
    "feasibility": {
        "two_concurrent_gpu_worker_nodes_feasible": two_gpu_nodes_feasible,
        "gpu_blocker_reason": (
            f"Available GPU quota insufficient for two separate GPU nodes "
            f"(GPUS_ALL_REGIONS available={gpu_avail:.1f}, NVIDIA_L4_GPUS available={l4_avail:.1f}, "
            f"NVIDIA_T4_GPUS available={t4_avail:.1f}; >= 2.0 required)."
            if not two_gpu_nodes_feasible else None
        ),
        "two_concurrent_c3_amx_worker_nodes_feasible": two_c3_nodes_feasible,
        "selected_deployment_profile": "gpu-l4-nixl" if two_gpu_nodes_feasible else "cpu-amx-nixl-tcp",
        "selected_worker_machine_type": "g2-standard-8" if two_gpu_nodes_feasible else "c3-standard-22",
        "selected_system_machine_type": "e2-standard-4",
        "selected_nixl_transport": "UCX TCP (DRAM registration, development/test transport)" if not two_gpu_nodes_feasible else "UCX TCP/CUDA",
        "estimated_hourly_cost_usd": {
            "system_pool_1x_e2_standard_4": 0.134,
            "prefill_pool_1x_c3_standard_22": 1.161,
            "decode_pool_1x_c3_standard_22": 1.161,
            "persistent_disks_250gb_pd_balanced": 0.035,
            "cloud_nat_gateway": 0.045,
            "total_hourly_usd": 2.536,
            "total_daily_usd": 60.86,
        },
    },
}

with open(report_file, "w") as f:
    json.dump(report, f, indent=2)

print(json.dumps(report, indent=2))
if not two_c3_nodes_feasible and not two_gpu_nodes_feasible:
    sys.exit(1)
EOF

echo "Preflight report saved to $REPORT_FILE"
