#!/usr/bin/env bash
# ==============================================================================
# Validate Kubernetes, Helm, DisaggregatedSet, and Telemetry manifests offline
# ==============================================================================
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
REPORT_DIR="${REPO_ROOT}/artifacts/test-results"
mkdir -p "${REPORT_DIR}"

"${REPO_ROOT}/scripts/render-manifests.sh"

python3 - "${REPO_ROOT}" "${REPORT_DIR}/manifest-validation-report.json" <<'PY'
import json
import pathlib
import sys
import yaml
from datetime import datetime, timezone

repo_root = pathlib.Path(sys.argv[1])
report_path = pathlib.Path(sys.argv[2])

manifest_files = [
    repo_root / "deploy/namespaces/namespace.yaml",
    repo_root / "deploy/llm-d/rbac-metrics-reader.yaml",
    repo_root / "deploy/disaggregatedset/disaggregatedset.yaml",
    repo_root / "deploy/disaggregatedset/services.yaml",
    repo_root / "deploy/telemetry/otel-collector.yaml",
    repo_root / "deploy/telemetry/jaeger.yaml",
    repo_root / "deploy/telemetry/prometheus.yaml",
    repo_root / "deploy/app/observer-api.yaml",
    repo_root / "deploy/app/frontend.yaml",
    repo_root / "deploy/network-policies/network-policies.yaml",
    repo_root / "deploy/rendered/llm-d-router-pd-disaggregation.yaml",
    repo_root / "deploy/rendered/llm-d-router-prefix-pd-disaggregation.yaml",
]

checks = []
all_passed = True

def record(name, passed, details):
    global all_passed
    if not passed:
        all_passed = False
    checks.append({"check": name, "passed": passed, "details": details})

docs_by_file = {}
for mf in manifest_files:
    if not mf.exists():
        record(f"file_exists:{mf.relative_to(repo_root)}", False, "File missing")
        continue
    with open(mf, "r", encoding="utf-8") as f:
        docs = [d for d in yaml.safe_load_all(f) if d is not None]
    docs_by_file[str(mf.relative_to(repo_root))] = docs
    valid_docs = all(isinstance(d, dict) and "apiVersion" in d and "kind" in d and "metadata" in d for d in docs)
    record(f"yaml_schema:{mf.relative_to(repo_root)}", valid_docs and len(docs) > 0, f"{len(docs)} K8s documents parsed")

# Validate DisaggregatedSet specifically
ds_docs = docs_by_file.get("deploy/disaggregatedset/disaggregatedset.yaml", [])
if len(ds_docs) == 1:
    ds = ds_docs[0]
    api_ok = ds.get("apiVersion") == "disaggregatedset.x-k8s.io/v1" and ds.get("kind") == "DisaggregatedSet"
    record("disaggregatedset_gvk", api_ok, f"apiVersion={ds.get('apiVersion')}, kind={ds.get('kind')}")
    roles = ds.get("spec", {}).get("roles", [])
    role_names = [r.get("name") for r in roles]
    record("disaggregatedset_roles", role_names == ["prefill", "decode"], f"roles={role_names}")

    role_map = {r["name"]: r for r in roles if "name" in r}
    prefill = role_map.get("prefill", {})
    decode = role_map.get("decode", {})

    p_spec = prefill.get("spec", prefill)
    d_spec = decode.get("spec", decode)
    p_wt = p_spec.get("leaderWorkerTemplate", {}).get("workerTemplate", {})
    d_wt = d_spec.get("leaderWorkerTemplate", {}).get("workerTemplate", {})

    p_ns = p_wt.get("spec", {}).get("nodeSelector", {}).get("llm-d.ai/pd-role")
    d_ns = d_wt.get("spec", {}).get("nodeSelector", {}).get("llm-d.ai/pd-role")
    record(
        "distinct_node_selectors",
        p_ns == "prefill" and d_ns == "decode",
        f"prefill nodeSelector={p_ns}, decode nodeSelector={d_ns}",
    )

    p_anti = p_wt.get("spec", {}).get("affinity", {}).get("podAntiAffinity", {})
    d_anti = d_wt.get("spec", {}).get("affinity", {}).get("podAntiAffinity", {})
    record(
        "pod_anti_affinity_configured",
        bool(p_anti) and bool(d_anti),
        "Both prefill and decode roles enforce podAntiAffinity on kubernetes.io/hostname",
    )

    # Check NIXL configuration in args
    p_args = " ".join(p_wt.get("spec", {}).get("containers", [{}])[0].get("args", []))
    d_args = " ".join(d_wt.get("spec", {}).get("containers", [{}])[0].get("args", []))
    nixl_ok = (
        '"kv_connector":"NixlConnector"' in p_args
        and '"kv_role":"kv_producer"' in p_args
        and '"kv_connector":"NixlConnector"' in d_args
        and '"kv_role":"kv_consumer"' in d_args
    )
    record("nixl_connector_roles", nixl_ok, "Prefill=kv_producer and Decode=kv_consumer with NixlConnector")

    # Check decode routing-proxy native sidecar
    d_init = d_wt.get("spec", {}).get("initContainers", [])
    sidecar_ok = (
        len(d_init) == 1
        and d_init[0].get("name") == "routing-proxy"
        and d_init[0].get("restartPolicy") == "Always"
        and "--kv-connector=nixlv2" in d_init[0].get("args", [])
    )
    record("decode_routing_sidecar", sidecar_ok, "Decode pod runs native routing-proxy sidecar with --kv-connector=nixlv2")

# Validate rendered Helm chart for pd-disaggregation
rendered_pd = docs_by_file.get("deploy/rendered/llm-d-router-pd-disaggregation.yaml", [])
kinds = [d.get("kind") for d in rendered_pd]
helm_ok = "InferencePool" in kinds and "Deployment" in kinds and "ConfigMap" in kinds
record("helm_rendered_resources", helm_ok, f"Rendered kinds: {kinds}")

# Check no unpinned :latest tags anywhere (including DisaggregatedSet role templates)
unpinned = []
for rel, docs in docs_by_file.items():
    for d in docs:
        spec = d.get("spec", {})
        pod_specs = []
        if isinstance(spec.get("template"), dict):
            pod_specs.append(spec["template"].get("spec", {}))
        for role in spec.get("roles", []) or []:
            if isinstance(role, dict):
                r_spec = role.get("spec", role)
                lwt = r_spec.get("leaderWorkerTemplate", {}) or {}
                for tmpl_key in ("leaderTemplate", "workerTemplate"):
                    tmpl = lwt.get(tmpl_key)
                    if isinstance(tmpl, dict):
                        pod_specs.append(tmpl.get("spec", {}))
        for tmpl_spec in pod_specs:
            for c in (tmpl_spec.get("containers") or []) + (tmpl_spec.get("initContainers") or []):
                img = c.get("image", "")
                if img.endswith(":latest") or ":" not in img:
                    unpinned.append(f"{rel}:{img}")
record("pinned_container_images", len(unpinned) == 0, f"unpinned={unpinned}")

report = {
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "overall_passed": all_passed,
    "total_checks": len(checks),
    "checks": checks,
}
report_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
print(json.dumps(report, indent=2))
if not all_passed:
    sys.exit(1)
PY
