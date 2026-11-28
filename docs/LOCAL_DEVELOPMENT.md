# Local Development Guide

`llm-d-pd-disaggregation-lab` supports two execution modes:
1. **Live GKE Disaggregated Mode (`OBSERVER_MOCK_MODE=false`)** — connects to the real GKE cluster (`llm-d-pd-lab`) running `DisaggregatedSet`, `LeaderWorkerSet`s, `llm-d-router-epp`, `llm-d-disagg-sidecar`, and `vLLM` + `NixlConnector`.
2. **Simulated Educational Mode (`OBSERVER_MOCK_MODE=true`)** — runs completely offline on your laptop without requiring a Kubernetes cluster or cloud credentials, while clearly labeling every event, metric, and UI badge as `simulated`.

---

## 1. Prerequisites

- **Go**: `1.24+`
- **Node.js**: `22+` with `pnpm` (`corepack enable`)
- **Docker & Docker Compose**: For containerized local execution
- **Playwright**: `npx playwright install chromium` (for E2E browser tests)

---

## 2. Running Locally Without Docker (Fastest Hot-Reload)

### Terminal 1: Start the Go Observer API in Simulated Mode
```bash
cd backend
OBSERVER_MOCK_MODE=true \
OBSERVER_LISTEN_ADDR=127.0.0.1:8080 \
OBSERVER_CORS_ALLOWED_ORIGINS=http://localhost:5173,http://127.0.0.1:5173 \
go run ./cmd/pd-observer
```

### Terminal 2: Start the React + Vite Frontend
```bash
cd frontend
pnpm install --frozen-lockfile
VITE_API_PROXY_TARGET=http://127.0.0.1:8080 pnpm run dev
```

Open `http://localhost:5173` in your browser. Notice the top banner:
> `SIMULATED EDUCATIONAL MODE (Isolated Local Simulator)`

---

## 3. Running Locally With Docker Compose

```bash
# Validate compose configuration
make compose-config

# Build and start both containers
docker compose up --build
```
- Frontend UI: `http://localhost:5173`
- Observer API: `http://localhost:8080/healthz`

---

## 4. Connecting Local Frontend to the Live GKE Cluster

To develop the frontend locally against the real GKE cluster:

```bash
# Port-forward the live in-cluster Observer API
kubectl -n llm-d-pd-lab port-forward svc/pd-observer-api 8080:8080
```
Then run `VITE_API_PROXY_TARGET=http://127.0.0.1:8080 pnpm run dev` inside `frontend/`.
