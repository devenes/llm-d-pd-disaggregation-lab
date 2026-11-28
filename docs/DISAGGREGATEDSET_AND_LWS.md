# DisaggregatedSet and LeaderWorkerSet (LWS) Orchestration

This document explains how `DisaggregatedSet` (`disaggregatedset.x-k8s.io/v1`) and `LeaderWorkerSet` (`leaderworkerset.x-k8s.io/v1`) manage the Prefill and Decode model-server pools in `llm-d-pd-disaggregation-lab`.

---

## 1. Architectural Relationship

```mermaid
flowchart TD
    DS["DisaggregatedSet: qwen25-pd-disagg<br/>(disaggregatedset.x-k8s.io/v1)"]
    LWS_P["Child LeaderWorkerSet: qwen25-pd-disagg-prefill<br/>(leaderworkerset.x-k8s.io/v1, role=prefill)"]
    LWS_D["Child LeaderWorkerSet: qwen25-pd-disagg-decode<br/>(leaderworkerset.x-k8s.io/v1, role=decode)"]
    POD_P["Prefill Worker Pod: qwen25-pd-disagg-prefill-0<br/>Container: vllm (:8000, NixlConnector kv_producer)"]
    POD_D["Decode Worker Pod: qwen25-pd-disagg-decode-0<br/>InitSidecar: routing-proxy (:8000)<br/>Container: vllm (:8200, NixlConnector kv_consumer)"]
    NODE_P["GKE Node: prefill-pool<br/>(label: llm-d.ai/pd-role=prefill)"]
    NODE_D["GKE Node: decode-pool<br/>(label: llm-d.ai/pd-role=decode)"]

    DS -->|Controller reconciles role=prefill| LWS_P
    DS -->|Controller reconciles role=decode| LWS_D
    LWS_P -->|Creates Stateful Pod Group| POD_P
    LWS_D -->|Creates Stateful Pod Group| POD_D
    POD_P -->|Scheduled via nodeSelector & anti-affinity| NODE_P
    POD_D -->|Scheduled via nodeSelector & anti-affinity| NODE_D
```

1. **`DisaggregatedSet` (`disaggregatedset.x-k8s.io/v1`)**:
   - Installed via the official upstream `kubernetes-sigs/lws` `v1.0.0` release (`https://github.com/kubernetes-sigs/lws/releases/download/v1.0.0/manifests.yaml`).
   - Declares two named roles in [`deploy/disaggregatedset/disaggregatedset.yaml`](../deploy/disaggregatedset/disaggregatedset.yaml):
     - `prefill` (`replicas: 1`, `size: 1`)
     - `decode` (`replicas: 1`, `size: 1`)
2. **Child `LeaderWorkerSet` Resources (`leaderworkerset.x-k8s.io/v1`)**:
   - The `lws-controller-manager` in `lws-system` reconciles the `DisaggregatedSet` and automatically creates two child `LeaderWorkerSet` objects owned by `qwen25-pd-disagg`.
   - Each `LeaderWorkerSet` manages the lifecycle, rollout strategy (`RollingUpdate`), and group recreation policy (`RecreateGroupOnPodRestart`) for its role.

---

## 2. How Physical Node Separation Is Enforced and Verified

To guarantee that Prefill and Decode never co-locate on the same Kubernetes node:

1. **Dedicated GKE Node Pools** ([`terraform/main.tf`](../terraform/main.tf)):
   - `prefill-pool`: Labeled with `llm-d.ai/pd-role=prefill` and `role=prefill`.
   - `decode-pool`: Labeled with `llm-d.ai/pd-role=decode` and `role=decode`.
   - `system-pool`: Labeled with `llm-d.ai/pd-role=system` and `role=system` (hosts Router/EPP, Observer API, Frontend, OTel, Jaeger, Prometheus).
2. **Hard `nodeSelector` on Each Role**:
   - Prefill worker template specifies `nodeSelector: { "llm-d.ai/pd-role": "prefill" }`.
   - Decode worker template specifies `nodeSelector: { "llm-d.ai/pd-role": "decode" }`.
3. **Required Inter-Role Pod Anti-Affinity**:
   - Prefill Pods carry `requiredDuringSchedulingIgnoredDuringExecution` `podAntiAffinity` against `llm-d.ai/role=decode` on `topologyKey: kubernetes.io/hostname`.
   - Decode Pods carry symmetric `podAntiAffinity` against `llm-d.ai/role=prefill` on `topologyKey: kubernetes.io/hostname`.
4. **Runtime Verification**:
   - `GET /api/topology` inspects live Kubernetes Pod `.spec.nodeName` for `prefill` and `decode` Pods and computes `placement.distinct_nodes_verified = (prefillNode != "" && decodeNode != "" && prefillNode != decodeNode)`.

---

## 3. Useful Inspection Commands

```bash
# Inspect the parent DisaggregatedSet
kubectl -n llm-d-pd-lab get disaggregatedsets.disaggregatedset.x-k8s.io -o wide

# Inspect the controller-generated child LeaderWorkerSets
kubectl -n llm-d-pd-lab get leaderworkersets.leaderworkerset.x-k8s.io -o wide

# Verify that prefill and decode Pods are running on different GKE nodes
kubectl -n llm-d-pd-lab get pods -l app.kubernetes.io/name=qwen25-pd-disagg -o wide
```
