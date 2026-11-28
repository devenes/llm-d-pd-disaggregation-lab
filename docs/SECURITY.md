# Security Architecture and Guardrails

`llm-d-pd-disaggregation-lab` enforces defense-in-depth across cloud IAM, Kubernetes pod security, network segmentation, and API input validation.

---

## 1. API & Application Security (`pd-observer-api`)

1. **Strict SSRF Prevention (`OBSERVER_ALLOWED_UPSTREAM_HOSTS`)**:
   - Client requests attempting to pass an `upstream_url` field in `POST /api/infer` or `POST /api/infer/stream` are immediately rejected with `HTTP 400 Bad Request` (`code: "upstream_override_forbidden"`).
   - The backend validates that its configured `OBSERVER_UPSTREAM_URL` host is in the server-side allowlist (`llm-d-router-epp.llm-d-pd-lab.svc.cluster.local`).
2. **Model Allowlist (`OBSERVER_ALLOWED_MODELS`)**:
   - Only `Qwen/Qwen2.5-0.5B-Instruct` is permitted; arbitrary model strings are rejected with `HTTP 400` (`code: "model_not_allowed"`).
3. **Resource & Token Bounds**:
   - Request bodies are capped by `http.MaxBytesReader` (`64 KiB` default).
   - `max_tokens` is capped at `OBSERVER_MAX_OUTPUT_TOKENS` (`256` default); excessive values return `HTTP 400` (`code: "max_tokens_exceeded"`).
   - In-flight requests are bounded by a non-blocking semaphore (`OBSERVER_MAX_CONCURRENT_REQUESTS`), returning `HTTP 429 Too Many Requests` when saturated.
4. **Default Prompt Redaction (`OBSERVER_REDACT_PROMPTS=true`)**:
   - Full user prompt text is never stored in telemetry or logs when redaction is enabled; only character/word counts and a deterministic SHA-256 prefix hash (`prompt_sha256_prefix`) are recorded.

---

## 2. Kubernetes Pod & Network Security

1. **Least-Privilege ServiceAccounts & RBAC**:
   - Dedicated `ServiceAccount`s (`pd-observer-api`, `pd-lab-frontend`, `llm-d-router-epp`) with read-only RBAC (`get`, `list`, `watch`) scoped to `llm-d-pd-lab` resources and cluster `nodes`.
2. **Container Security Contexts**:
   - `pd-observer-api`, `pd-lab-frontend`, and `llm-d-disagg-sidecar` run as non-root (`runAsNonRoot: true`), with `allowPrivilegeEscalation: false`, `readOnlyRootFilesystem: true`, and `capabilities.drop: ["ALL"]`.
3. **Namespace NetworkPolicies ([`deploy/network-policies/network-policies.yaml`](../deploy/network-policies/network-policies.yaml))**:
   - Restricts ingress to Prefill (`:8000`, `:5600`) and Decode (`:8000`, `:8200`, `:5600`, `:9091`) Pods to in-namespace traffic from `llm-d-router-epp`, `pd-observer-api`, `prometheus`, and peer P/D workers.
4. **No Public LoadBalancers**:
   - All Kubernetes Services use `type: ClusterIP` to avoid exposing unauthenticated model endpoints to the public internet and to conserve regional IPv4 quota.
