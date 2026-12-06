import React, { useState } from 'react';
import { BookOpen } from 'lucide-react';

interface TopicModule {
  id: string;
  title: string;
  subtitle: string;
  badge: string;
  summary: string;
  keyPoints: string[];
  codeSnippet: string;
}

const LEARNING_MODULES: TopicModule[] = [
  {
    id: 'prefill-vs-decode',
    title: '1. Prefill vs. Decode: Two Fundamentally Different Regimes',
    subtitle: 'Compute-bound parallel prompt ingestion vs. memory-bandwidth-bound token generation',
    badge: 'Foundations',
    summary:
      'LLM inference consists of two distinct computational phases. The Prefill phase processes all input prompt tokens in parallel to populate the Key-Value (KV) attention cache and emit the first token. The Decode phase generates subsequent tokens one by one autoregressively, reading model weights and the entire KV cache on every step.',
    keyPoints: [
      'Prefill is compute-bound (high arithmetic intensity, matrix-matrix multiplications across N prompt tokens).',
      'Decode is memory-bandwidth-bound (low arithmetic intensity, matrix-vector operations per generated token).',
      'Colocating both phases on the same worker causes prefill bursts from new requests to stall ongoing decode token streams.',
    ],
    codeSnippet: `# Monolithic vLLM worker contention:
Request A (Decode step #42, needs 15ms ITL) <-- stalled by --> Request B (2048-token Prefill burst)

# Disaggregated P/D execution:
Prefill Pool (Node A) : Executes Request B prefill in parallel, writes KV blocks
Decode Pool  (Node B) : Pulls KV cache via NIXL and streams Request A & B tokens without prefill stalls`,
  },
  {
    id: 'why-pd-disaggregation',
    title: '2. Why Prefill/Decode Disaggregation Exists',
    subtitle: 'Decoupling TTFT scaling from ITL service-level objectives',
    badge: 'Architecture',
    summary:
      'By separating prefill and decode onto dedicated worker pools (and separate Kubernetes nodes), operators can independently scale prefill capacity for prompt bursts (optimizing Time To First Token, TTFT) and decode capacity for concurrent active streams (stabilizing Inter-Token Latency, ITL).',
    keyPoints: [
      'Eliminates prefill-induced jitter on active streaming decode requests (protecting p95/p99 ITL).',
      'Allows independent P:D replica ratios (e.g., 2 Prefill : 1 Decode for RAG workloads, or 1 Prefill : 3 Decode for long-output coding assistants).',
      'Enables heterogeneous hardware sizing: compute-dense nodes for prefill and high-HBM-bandwidth nodes for decode.',
    ],
    codeSnippet: `# Independent P/D scaling in DisaggregatedSet:
spec:
  roles:
    - name: prefill
      replicas: 1   # Scale independently for prompt ingestion throughput (TTFT)
    - name: decode
      replicas: 1   # Scale independently for concurrent active token streams (ITL)`,
  },
  {
    id: 'lws-vs-disaggregatedset',
    title: '3. LeaderWorkerSet (LWS) vs. DisaggregatedSet',
    subtitle: 'How Kubernetes orchestrates multi-role disaggregated inference topologies',
    badge: 'Kubernetes CRDs',
    summary:
      'LeaderWorkerSet (leaderworkerset.x-k8s.io/v1) manages a single homogeneous group of leader/worker Pods (such as tensor/pipeline-parallel shards). DisaggregatedSet (disaggregatedset.x-k8s.io/v1) sits one level higher: it declaratively orchestrates multiple named roles (prefill and decode) by automatically generating and coordinating child LeaderWorkerSet resources.',
    keyPoints: [
      'DisaggregatedSet (disaggregatedset.x-k8s.io/v1) defines roles[] (prefill, decode) in a single atomic manifest.',
      'The DisaggregatedSet controller reconciles one child LeaderWorkerSet per role and injects llm-d.ai/role and disaggregatedset.x-k8s.io/role labels.',
      'Node selectors and anti-affinity rules on each role guarantee that prefill and decode Pods land on distinct physical Kubernetes nodes.',
    ],
    codeSnippet: `apiVersion: disaggregatedset.x-k8s.io/v1
kind: DisaggregatedSet
metadata:
  name: qwen25-pd-disagg
spec:
  roles:
    - name: prefill
      replicas: 1
      leaderWorkerTemplate:
        size: 1
    - name: decode
      replicas: 1
      leaderWorkerTemplate:
        size: 1`,
  },
  {
    id: 'epp-and-sidecar',
    title: '4. Router / EPP and Decode Sidecar Coordination',
    subtitle: 'How llm-d-epp and llm-d-disagg-sidecar orchestrate the 2-phase P/D handshake',
    badge: 'Routing & Control Plane',
    summary:
      'When a request arrives at the Envoy Gateway, the llm-d Endpoint Picker (EPP) runs the disagg-profile-handler plugin. It selects both a decode worker and a prefill worker, routing the request to the decode Pod while attaching the chosen prefill endpoint in the x-prefiller-host-port HTTP header.',
    keyPoints: [
      'Step 1: Envoy calls llm-d-epp over gRPC ext_proc; disagg-profile-handler selects Decode Pod (:8000) and sets x-prefiller-host-port=<prefill-ip>:8000.',
      'Step 2: Decode Pod llm-d-disagg-sidecar (:8000) intercepts the request and sends a prefill request with max_tokens=1 and do_remote_decode=true to the Prefill Pod.',
      'Step 3: Prefill vLLM computes the prompt KV cache and returns kv_transfer_params (remote NIXL host/port/block IDs).',
      'Step 4: Decode sidecar forwards the original request + kv_transfer_params to local Decode vLLM (:8200), which pulls KV blocks via NIXL and streams tokens.',
    ],
    codeSnippet: `# Decode Pod container topology:
Container 1: routing-proxy (llm-d-router-disagg-sidecar:v1.0.0)
  --port=8000 --model-server-port=8200 --kv-connector=nixlv2
Container 2: vllm-worker (vLLM with NixlConnector)
  --port=8200 --kv-transfer-config '{"kv_connector":"NixlConnector","kv_role":"kv_consumer"}'`,
  },
  {
    id: 'nixl-kv-transfer',
    title: '5. KV-Cache Memory and NIXL Transfer Engine',
    subtitle: 'Zero-copy / low-overhead KV block movement via NixlConnector and UCX',
    badge: 'Data Plane',
    summary:
      'Instead of recomputing attention keys and values on the decode node, vLLM uses the NVIDIA Inference Xfer Library (NIXL) connector (NixlConnector). Prefill registers its paged KV-cache memory buffers over a NIXL side channel (port 5600) and transfers KV blocks directly to Decode over UCX (RDMA on InfiniBand/RoCE or TCP/shared-memory sockets in development/cloud TCP environments).',
    keyPoints: [
      'Configured via --kv-transfer-config \'{"kv_connector":"NixlConnector","kv_role":"kv_producer"}\' on Prefill and "kv_consumer" on Decode.',
      'Side-channel handshake uses VLLM_NIXL_SIDE_CHANNEL_HOST (Pod IP) and VLLM_NIXL_SIDE_CHANNEL_PORT=5600.',
      'Verified via Prometheus metrics: vllm:nixl_xfer_time_seconds, vllm:nixl_post_time_seconds, vllm:nixl_bytes_transferred, and vllm:nixl_num_failed_transfers_total.',
    ],
    codeSnippet: `# Key Prometheus NIXL metrics exposed on /metrics:
vllm:nixl_xfer_time_seconds_count     # Total completed KV-cache transfers
vllm:nixl_xfer_time_seconds_sum       # Cumulative transfer duration (seconds)
vllm:nixl_bytes_transferred_sum       # Total KV-cache bytes moved across nodes
vllm:nixl_num_failed_transfers_total  # Failed NIXL transfers (must be 0)`,
  },
  {
    id: 'ttft-vs-itl',
    title: '6. Understanding TTFT vs. ITL in Disaggregated Serving',
    subtitle: 'Decomposing end-to-end latency into phase-specific metrics',
    badge: 'Metrics',
    summary:
      'Time To First Token (TTFT) measures the time from client request submission until the first output token arrives. In P/D disaggregation, TTFT includes Gateway/EPP routing, Prefill execution, and NIXL KV-cache transfer. Inter-Token Latency (ITL) measures the time between consecutive output tokens during the decode stream.',
    keyPoints: [
      'TTFT = T(First Token Emitted) - T(Request Sent). Includes EPP routing + Prefill pass + NIXL KV transfer.',
      'ITL_i = T(Token_i) - T(Token_{i-1}) for i >= 2. Purely reflects Decode worker execution speed.',
      'TPOT (Time Per Output Token) = (E2E Latency - TTFT) / (Output Tokens - 1).',
    ],
    codeSnippet: `|<-------------------- E2E Request Latency -------------------->|
|<-------- TTFT -------->|<--- ITL_2 --->|<--- ITL_3 --->| ... |
[EPP] -> [Prefill] -> [NIXL] -> Tok#1 --------> Tok#2 --------> Tok#3`,
  },
  {
    id: 'short-vs-long-tradeoffs',
    title: '7. When Disaggregation Helps vs. When Transfer Overhead Dominates',
    subtitle: 'Why short prompts can see higher TTFT while long prompts and concurrent streams win',
    badge: 'Performance Analysis',
    summary:
      'P/D disaggregation is not a free lunch for every request profile. For tiny prompts at low concurrency, the extra HTTP hop through llm-d-disagg-sidecar plus the NIXL side-channel pull adds fixed coordination overhead. Disaggregation shines when prompts are long or when concurrent prefill bursts would otherwise degrade decode ITL.',
    keyPoints: [
      'Short prompts (~20–50 tokens) at concurrency=1 have tiny prefill compute, so 2-phase sidecar + NIXL socket setup adds slight TTFT overhead.',
      'Long prompts (hundreds to thousands of tokens) amortize transfer setup while keeping heavy prefill compute off the decode node.',
      'Over TCP transport (UCX_TLS=tcp,sm,self), KV transfer latency is higher than over GPUDirect RDMA — making honest transport labeling essential.',
    ],
    codeSnippet: `# Regime comparison:
Short Prompt (35 tok, c=1)  : Prefill is fast -> Sidecar + NIXL TCP overhead is visible in TTFT
Long Prompt  (400+ tok, c>1): Prefill is heavy -> Decode node ITL remains smooth and isolated`,
  },
];

export const ScreenLearningLab: React.FC = () => {
  const [activeId, setActiveId] = useState<string>(LEARNING_MODULES[0].id);
  const activeModule =
    LEARNING_MODULES.find((m) => m.id === activeId) ?? LEARNING_MODULES[0];

  return (
    <div data-testid="screen-learning-lab" className="space-y-6">
      <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-5">
        <div className="flex items-center gap-2 text-amber-400 text-xs font-mono uppercase">
          <BookOpen className="h-4 w-4" />
          Interactive Architecture & Operations Guide
        </div>
        <h2 className="text-base font-semibold text-slate-100 mt-1">
          Mastering llm-d Prefill/Decode Disaggregation, DisaggregatedSet, and NIXL
        </h2>
        <p className="text-xs text-slate-400 mt-1">
          Explore the seven core engineering concepts behind disaggregated LLM
          serving on Kubernetes.
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-12 gap-6">
        {/* Left Navigation List */}
        <div className="lg:col-span-5 space-y-2">
          {LEARNING_MODULES.map((mod) => {
            const isSelected = mod.id === activeModule.id;
            return (
              <button
                key={mod.id}
                type="button"
                data-testid={`learning-topic-${mod.id}`}
                onClick={() => setActiveId(mod.id)}
                className={`w-full text-left rounded-xl border p-3.5 transition ${
                  isSelected
                    ? 'border-sky-400 bg-sky-500/15'
                    : 'border-slate-800 bg-slate-900/60 hover:border-slate-700'
                }`}
              >
                <div className="flex items-center justify-between gap-2">
                  <span className="text-xs font-semibold text-slate-100">
                    {mod.title}
                  </span>
                  <span className="rounded bg-slate-800 px-2 py-0.5 text-[10px] font-mono text-sky-300 shrink-0">
                    {mod.badge}
                  </span>
                </div>
                <p className="text-[11px] text-slate-400 mt-1">{mod.subtitle}</p>
              </button>
            );
          })}
        </div>

        {/* Right Content Area */}
        <div
          data-testid="learning-module-detail"
          className="lg:col-span-7 rounded-xl border border-slate-800 bg-slate-900/80 p-6 space-y-5"
        >
          <div>
            <span className="rounded bg-sky-500/20 px-2 py-0.5 text-xs font-mono text-sky-300">
              {activeModule.badge}
            </span>
            <h3
              data-testid="learning-active-title"
              className="text-lg font-semibold text-slate-100 mt-2"
            >
              {activeModule.title}
            </h3>
            <p className="text-xs text-slate-400 mt-0.5">
              {activeModule.subtitle}
            </p>
          </div>

          <p className="text-sm text-slate-200 leading-relaxed">
            {activeModule.summary}
          </p>

          <div className="space-y-2">
            <h4 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
              Key Engineering Takeaways
            </h4>
            <ul className="space-y-2 text-xs text-slate-300">
              {activeModule.keyPoints.map((pt, i) => (
                <li
                  key={i}
                  className="flex items-start gap-2 rounded-lg border border-slate-800/80 bg-slate-950/60 p-2.5"
                >
                  <span className="font-mono text-sky-400 font-bold">
                    0{i + 1}.
                  </span>
                  <span>{pt}</span>
                </li>
              ))}
            </ul>
          </div>

          <div className="space-y-2">
            <h4 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
              Reference Manifest / Protocol Diagram
            </h4>
            <pre className="overflow-x-auto rounded-lg border border-slate-800 bg-slate-950 p-3.5 text-xs font-mono text-cyan-300 leading-relaxed">
              {activeModule.codeSnippet}
            </pre>
          </div>
        </div>
      </div>
    </div>
  );
};
