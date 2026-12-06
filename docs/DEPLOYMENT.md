# Cloud Deployment Guide (Terraform + GKE + `llm-d` P/D Stack)

This document walks through provisioning the Google Cloud infrastructure with Terraform, building and publishing container images to Artifact Registry, and deploying the complete `llm-d` Prefill/Decode Disaggregation stack onto GKE.

> [!NOTE]
> **Lifecycle & Teardown Policy**: Always inspect `terraform plan` output via `make tf-plan` before applying (`make tf-apply`). When tearing down the environment to stop cloud billing, use the ownership-verified teardown workflow in [Section 6](#6-teardown--re-provisioning-workflow) (`make cleanup-gke` followed by `AUTHORIZE_DESTROY=true make tf-destroy`).

---

## 1. Preflight Verification

Set your target Google Cloud project ID and run the automated GCP preflight check to verify authentication, enabled APIs, machine type availability in `us-west4-a`, quota status, and cost estimation:

```bash
export PROJECT_ID="<your-gcp-project-id>"
make preflight
# Output recorded at: artifacts/test-results/preflight-report.json
```

---

## 2. Terraform Plan & Apply

### 2.1 Generate and Verify a Non-Destructive Plan
```bash
make tf-plan
# Output recorded at: artifacts/test-results/terraform-plan-summary.json
```
Verify that `destructive_changes_detected` is `false` (`0` deletions, `0` replacements).

### 2.2 Apply the Plan
```bash
make tf-apply
# Output recorded at: artifacts/test-results/terraform-apply-result.json
```

Provisioned resources in `$PROJECT_ID` (`us-west4` / `us-west4-a`):
- **VPC & Subnet**: `llm-d-pd-lab-vpc`, `llm-d-pd-lab-nodes` (nodes `10.14.0.0/24`, secondary ranges for Pods `10.24.0.0/16` and Services `10.34.0.0/20`), Cloud Router & Cloud NAT, internal VPC firewall allowing TCP `80`, `443`, `1024-65535` (EPP, vLLM, NIXL side-channel `:5600`, and UCX ephemeral sockets) plus ICMP across node/pod/service CIDRs.
- **Artifact Registry**: `us-west4-docker.pkg.dev/$PROJECT_ID/llm-d-pd-lab`
- **GKE Standard Cluster**: `llm-d-pd-lab` with Workload Identity and Managed Prometheus enabled.
- **Dedicated Node Pools**:
  - `system-pool`: `1x e2-standard-4` (`llm-d.ai/pd-role=system`)
  - `prefill-pool`: `1x c3-standard-22` (`llm-d.ai/pd-role=prefill`, Intel Sapphire Rapids AMX)
  - `decode-pool`: `1x c3-standard-22` (`llm-d.ai/pd-role=decode`, Intel Sapphire Rapids AMX)

---

## 3. Build and Publish Images

```bash
make build-images
make publish-images
```

Publishes:
- `us-west4-docker.pkg.dev/$PROJECT_ID/llm-d-pd-lab/vllm-cpu-nixl:v0.31.0-nixl1.5.1`
- `us-west4-docker.pkg.dev/$PROJECT_ID/llm-d-pd-lab/pd-observer-api:v0.1.0`
- `us-west4-docker.pkg.dev/$PROJECT_ID/llm-d-pd-lab/pd-lab-frontend:v0.1.0`

---

## 4. Deploy Kubernetes & `llm-d` Workloads

```bash
make deploy-gke
```

`scripts/deploy-gke.sh` installs:
1. Gateway API Inference Extension (GAIE) CRDs (`v1.6.2`)
2. LeaderWorkerSet & DisaggregatedSet Controller (`v1.0.0`) in `lws-system`
3. `llm-d` Router CRDs (`v1.0.0`)
4. Namespace `llm-d-pd-lab` and RBAC roles
5. OpenTelemetry Collector (`0.114.0`), Jaeger (`1.62.0`), and Prometheus (`v2.55.1`)
6. `DisaggregatedSet/qwen25-pd-disagg` and worker metrics Services
7. `llm-d-router-standalone` (`v1.0.0`) Helm release with `pd-disaggregation-values.yaml`
8. `pd-observer-api`, `pd-lab-frontend`, and `NetworkPolicy` manifests

---

## 5. Accessing the Live UI and API

```bash
# Terminal 1: Port-forward the Observer API
kubectl -n llm-d-pd-lab port-forward svc/pd-observer-api 8080:8080

# Terminal 2: Port-forward the Frontend UI
kubectl -n llm-d-pd-lab port-forward svc/pd-lab-frontend 5173:8080
```
Then open `http://localhost:5173`.

---

## 6. Teardown & Re-Provisioning Workflow

To avoid ongoing GKE compute and disk costs after completing live experiments, tear down the project's Kubernetes workloads and Terraform-managed infrastructure using the verified scripts:

```bash
# 1. Remove Helm releases (llm-d-router-standalone) and namespace llm-d-pd-lab workloads
make cleanup-gke
# Output recorded at: artifacts/test-results/k8s-workload-cleanup.json

# 2. Generate and verify the Terraform destroy plan ownership boundary
make tf-destroy
# Output recorded at: artifacts/test-results/terraform-destroy-plan-summary.json

# 3. Execute the verified Terraform destroy plan
AUTHORIZE_DESTROY=true make tf-destroy
# Output recorded at: artifacts/test-results/terraform-destroy-result.json
```

All `google_project_service.required` resources are configured with `disable_on_destroy = false`, ensuring shared GCP APIs in `your-gcp-project-id` and sibling projects are never disrupted. To re-provision the cluster later, simply re-run Steps 1–5 above (`make tf-plan && make tf-apply && make build-images && make publish-images && make deploy-gke`).
