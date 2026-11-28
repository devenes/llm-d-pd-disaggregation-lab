# Day-2 Operations and Troubleshooting Runbook

This runbook provides operational health checks, log inspection commands, and troubleshooting steps for `llm-d-pd-disaggregation-lab`.

---

## 1. Quick Cluster & Workload Health Check

```bash
# 1. Verify all 3 node pools are Ready
kubectl get nodes -L llm-d.ai/pd-role,node.kubernetes.io/instance-type

# 2. Verify DisaggregatedSet and child LeaderWorkerSets
kubectl -n llm-d-pd-lab get disaggregatedsets,leaderworkersets -o wide

# 3. Verify all Pods and their physical node placement
kubectl -n llm-d-pd-lab get pods -o wide

# 4. Verify LWS / DisaggregatedSet controller health
kubectl -n lws-system get pods
```

---

## 2. Inspecting Component Logs

### 2.1 Endpoint Picker (`llm-d-router-epp`)
```bash
kubectl -n llm-d-pd-lab logs deploy/llm-d-router-epp -c epp --tail=100
```
Look for `disagg-profile-handler`, `prefill` profile selection, `decode` profile selection, and `x-prefiller-host-port` header injection.

### 2.2 Decode Routing Sidecar (`llm-d-disagg-sidecar`)
```bash
DECODE_POD=$(kubectl -n llm-d-pd-lab get pod -l llm-d.ai/role=decode -o jsonpath='{.items[0].metadata.name}')
kubectl -n llm-d-pd-lab logs "${DECODE_POD}" -c routing-proxy --tail=100
```
Look for stage-1 prefill forwarding (`do_remote_decode=true`, `max_tokens=1`) and stage-2 decode forwarding with `kv_transfer_params`.

### 2.3 Prefill and Decode vLLM Workers (`NixlConnector`)
```bash
PREFILL_POD=$(kubectl -n llm-d-pd-lab get pod -l llm-d.ai/role=prefill -o jsonpath='{.items[0].metadata.name}')
kubectl -n llm-d-pd-lab logs "${PREFILL_POD}" -c vllm --tail=100
kubectl -n llm-d-pd-lab logs "${DECODE_POD}" -c vllm --tail=100
```
Look for `Initializing NIXL wrapper`, `NixlConnector`, and `UCX` backend registration on port `5600`.

---

## 3. Inspecting Live NIXL Prometheus Metrics Directly

```bash
kubectl -n llm-d-pd-lab port-forward svc/qwen25-pd-decode-metrics 18200:8200 &
curl -s http://127.0.0.1:18200/metrics | grep -E "vllm:nixl_|vllm:external_prefix"
```

---

## 4. Common Troubleshooting Scenarios

| Symptom | Root Cause | Resolution |
| :--- | :--- | :--- |
| `DisaggregatedSet` exists but no `LeaderWorkerSet`s are created | `lws-controller-manager` in `lws-system` is not running or webhook cert is still initializing | Check `kubectl -n lws-system logs deploy/lws-controller-manager` and wait 15s for webhook readiness. |
| Prefill or Decode Pod stuck in `Pending` | Node label `llm-d.ai/pd-role` missing or insufficient CPU/memory on `c3-standard-22` | Run `kubectl describe pod <pod> -n llm-d-pd-lab` and verify `prefill-pool` and `decode-pool` nodes are `Ready`. |
| `vllm:nixl_num_failed_transfers_total > 0` | NetworkPolicy or firewall blocking NIXL side-channel port `5600` or ephemeral UCX TCP ports between nodes | Verify `deploy/network-policies/network-policies.yaml` and VPC internal firewall `llm-d-pd-lab-allow-internal`. |
| Trace spans show only `pd-observer-api` | Jaeger/OTel collector still flushing batch | Wait 2–3 seconds after request completion and re-query `/api/requests/{id}/trace`. |
| `routing_started` or `prefill` offsets appear misaligned | Comparing raw HTTP header arrival against OTel span start without normalization | `pd-observer-api` automatically runs `NormalizeRequestTimeline` on every request and trace enrichment update, normalizing all events and spans against `created_at` (`t0 = 0 ms`). |

---

## 5. Clean Teardown & Re-Provisioning

When live GKE testing is finished, remove all Kubernetes workloads and destroy the project-owned GKE cluster to prevent ongoing billing:

```bash
# 1. Clean up Helm releases and Kubernetes workloads in namespace llm-d-pd-lab
make cleanup-gke

# 2. Verify and execute the Terraform destroy plan
AUTHORIZE_DESTROY=true make tf-destroy
```

To provision the environment again later, run `make tf-plan && make tf-apply && make build-images && make publish-images && make deploy-gke`.
