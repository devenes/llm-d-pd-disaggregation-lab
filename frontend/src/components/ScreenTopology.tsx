import React, { useMemo, useState } from 'react';
import {
  ReactFlow,
  Background,
  Controls,
  MarkerType,
  type Node,
  type Edge,
} from '@xyflow/react';
import '@xyflow/react/dist/style.css';
import {
  Server,
  Network,
  Send,
  CheckCircle2,
  AlertTriangle,
  ArrowRightLeft,
  Layers,
  Terminal,
} from 'lucide-react';
import type {
  TopologySnapshot,
  MetricsSnapshot,
  RequestRecord,
} from '../types/pd';
import { ObservationBadge } from './ObservationBadge';

interface ScreenTopologyProps {
  topology: TopologySnapshot | null;
  metrics: MetricsSnapshot | null;
  latestRequest: RequestRecord | null;
  activeStage: string | null;
  streamingText: string;
  isStreaming: boolean;
  requestError?: string | null;
  onSendRequest: (prompt: string, maxTokens: number, temperature: number) => void;
}

const PROMPT_PRESETS: Record<string, { label: string; prompt: string }> = {
  short: {
    label: 'Short Prompt (~35 tokens)',
    prompt:
      'Explain in three concise bullet points how Prefill/Decode disaggregation separates compute-bound prefill from memory-bandwidth-bound decode.',
  },
  long: {
    label: 'Long Context P/D Prompt (~350 tokens)',
    prompt:
      'You are an AI infrastructure systems architect evaluating llm-d Prefill/Decode (P/D) disaggregation on Kubernetes with LeaderWorkerSet (LWS), DisaggregatedSet, and vLLM NixlConnector over UCX. ' +
      'Context background: In traditional monolithic LLM serving, a single vLLM replica executes both the initial prompt prefill phase (which is heavily compute-bound due to parallel attention and GEMM operations across all input tokens) and the iterative autoregressive decode phase (which is memory-bandwidth-bound because every generated token reads model weights and the growing KV cache from memory). ' +
      'When a long-context prompt arrives at a monolithic replica that is mid-generation for other requests, chunked prefill or scheduling stalls increase Inter-Token Latency (ITL) for active streaming users. ' +
      'In llm-d P/D disaggregation, the Endpoint Picker (EPP) disagg-profile-handler selects both a prefill worker and a decode worker, injecting the x-prefiller-host-port header. The decode worker llm-d-disagg-sidecar first sends the request with max_tokens=1 to the prefill worker, receives kv_transfer_params containing the remote NIXL side-channel host and port, and then instructs the local decode vLLM worker to pull the pre-computed KV cache blocks over NIXL/UCX before streaming the remaining output tokens. ' +
      'Question: Summarize the end-to-end request lifecycle, explain how TTFT and ITL behave under short vs long prompts, and describe what telemetry proves that KV-cache transfer occurred between distinct Kubernetes nodes.',
  },
  architecture: {
    label: 'DisaggregatedSet & LWS Deep Dive',
    prompt:
      'Compare the responsibilities of the Kubernetes DisaggregatedSet controller, its child LeaderWorkerSet (LWS) resources, the llm-d Endpoint Picker (EPP), and the llm-d-disagg-sidecar.',
  },
};

export type InspectorTarget =
  | 'client'
  | 'gateway-epp'
  | 'disagg-set'
  | 'prefill-worker'
  | 'decode-worker'
  | 'telemetry'
  | 'nixl-connection';

export const ScreenTopology: React.FC<ScreenTopologyProps> = ({
  topology,
  metrics,
  latestRequest,
  activeStage,
  streamingText,
  isStreaming,
  requestError = null,
  onSendRequest,
}) => {
  const [presetKey, setPresetKey] = useState<string>('short');
  const [prompt, setPrompt] = useState<string>(PROMPT_PRESETS.short.prompt);
  const [maxTokens, setMaxTokens] = useState<number>(48);
  const [temperature, setTemperature] = useState<number>(0.2);
  const [inspectorTarget, setInspectorTarget] =
    useState<InspectorTarget>('nixl-connection');

  const prefillPod = useMemo(
    () => topology?.pods.find((p) => p.role === 'prefill') ?? null,
    [topology]
  );
  const decodePod = useMemo(
    () => topology?.pods.find((p) => p.role === 'decode') ?? null,
    [topology]
  );
  const routerPod = useMemo(
    () => topology?.pods.find((p) => p.role === 'router') ?? null,
    [topology]
  );
  const prefillNode = useMemo(
    () =>
      topology?.nodes.find(
        (n) =>
          n.name === prefillPod?.node_name ||
          n.pd_role === 'prefill' ||
          n.workload_pool === 'prefill-pool'
      ) ?? null,
    [topology, prefillPod]
  );
  const decodeNode = useMemo(
    () =>
      topology?.nodes.find(
        (n) =>
          n.name === decodePod?.node_name ||
          n.pd_role === 'decode' ||
          n.workload_pool === 'decode-pool'
      ) ?? null,
    [topology, decodePod]
  );

  const nodes: Node[] = useMemo(() => {
    const isPrefillActive =
      activeStage === 'prefill_started' || activeStage === 'prefill_completed';
    const isDecodeActive =
      activeStage === 'first_token_emitted' ||
      activeStage === 'decode_token' ||
      activeStage === 'decode_completed';
    const isRoutingActive =
      activeStage === 'request_received' || activeStage === 'endpoint_selected';

    return [
      {
        id: 'client',
        position: { x: 20, y: 170 },
        data: {
          label: (
            <div className="text-left">
              <div className="flex items-center justify-between gap-2">
                <span className="text-[11px] font-mono uppercase text-sky-400">
                  Ingress Client
                </span>
                <span className="h-2 w-2 rounded-full bg-emerald-400" />
              </div>
              <div className="font-semibold text-slate-100 text-xs mt-0.5">
                Observer API / Runner
              </div>
              <div className="text-[11px] text-slate-400 mt-1 font-mono">
                POST /v1/chat/completions (SSE)
              </div>
            </div>
          ),
        },
        style: {
          background: '#0f172a',
          color: '#f8fafc',
          border:
            inspectorTarget === 'client'
              ? '2px solid #38bdf8'
              : '1px solid #334155',
          borderRadius: '10px',
          width: 190,
          padding: '8px',
        },
      },
      {
        id: 'gateway-epp',
        position: { x: 255, y: 160 },
        data: {
          label: (
            <div className="text-left">
              <div className="flex items-center justify-between gap-2">
                <span className="text-[11px] font-mono uppercase text-indigo-400">
                  Router + EPP
                </span>
                <span className="rounded bg-indigo-500/20 px-1.5 py-0.5 text-[10px] font-mono text-indigo-300">
                  v1.0.0
                </span>
              </div>
              <div className="font-semibold text-slate-100 text-xs mt-0.5">
                Envoy + llm-d-epp
              </div>
              <div className="text-[11px] text-slate-400 mt-1 font-mono truncate">
                {routerPod?.name ?? 'llm-d-router-epp'}
              </div>
              <div className="text-[10px] text-indigo-300 mt-0.5 font-mono">
                disagg-profile-handler + x-prefiller-host-port
              </div>
            </div>
          ),
        },
        style: {
          background: isRoutingActive ? '#1e1b4b' : '#0f172a',
          color: '#f8fafc',
          border:
            inspectorTarget === 'gateway-epp'
              ? '2px solid #818cf8'
              : isRoutingActive
                ? '2px solid #6366f1'
                : '1px solid #334155',
          borderRadius: '10px',
          width: 225,
          padding: '8px',
        },
      },
      {
        id: 'disagg-set',
        position: { x: 255, y: 20 },
        data: {
          label: (
            <div className="text-left">
              <div className="flex items-center justify-between gap-2">
                <span className="text-[11px] font-mono uppercase text-purple-400">
                  DisaggregatedSet
                </span>
                <span className="rounded bg-purple-500/20 px-1.5 py-0.5 text-[10px] font-mono text-purple-300">
                  v1
                </span>
              </div>
              <div className="font-semibold text-slate-100 text-xs mt-0.5">
                {topology?.disaggregated_set.name ?? 'qwen25-pd-disagg'}
              </div>
              <div className="text-[10px] text-slate-400 mt-1 font-mono">
                Child LWS: prefill (1) + decode (1)
              </div>
            </div>
          ),
        },
        style: {
          background: '#0f172a',
          color: '#f8fafc',
          border:
            inspectorTarget === 'disagg-set'
              ? '2px solid #c084fc'
              : '1px solid #475569',
          borderRadius: '10px',
          width: 225,
          padding: '8px',
        },
      },
      {
        id: 'prefill-worker',
        position: { x: 545, y: 35 },
        data: {
          label: (
            <div className="text-left">
              <div className="flex items-center justify-between gap-2">
                <span className="text-[11px] font-mono uppercase text-amber-400">
                  Prefill Worker (LWS)
                </span>
                <span className="rounded bg-amber-500/20 px-1.5 py-0.5 text-[10px] font-mono text-amber-300">
                  role=prefill
                </span>
              </div>
              <div className="font-semibold text-slate-100 text-xs mt-0.5 truncate">
                {prefillPod?.name ?? 'qwen25-pd-disagg-prefill-0-0'}
              </div>
              <div className="text-[11px] text-amber-200/90 mt-1 font-mono truncate">
                Node: {prefillPod?.node_name ?? prefillNode?.name ?? 'prefill-pool'}
              </div>
              <div className="text-[10px] text-slate-400 mt-0.5 font-mono">
                vLLM :8000 | NIXL :5600 (NixlConnector)
              </div>
            </div>
          ),
        },
        style: {
          background: isPrefillActive ? '#451a03' : '#0f172a',
          color: '#f8fafc',
          border:
            inspectorTarget === 'prefill-worker'
              ? '2px solid #fbbf24'
              : isPrefillActive
                ? '2px solid #f59e0b'
                : '1px solid #b45309',
          borderRadius: '10px',
          width: 265,
          padding: '8px',
        },
      },
      {
        id: 'decode-worker',
        position: { x: 545, y: 245 },
        data: {
          label: (
            <div className="text-left">
              <div className="flex items-center justify-between gap-2">
                <span className="text-[11px] font-mono uppercase text-emerald-400">
                  Decode Worker (LWS)
                </span>
                <span className="rounded bg-emerald-500/20 px-1.5 py-0.5 text-[10px] font-mono text-emerald-300">
                  role=decode
                </span>
              </div>
              <div className="font-semibold text-slate-100 text-xs mt-0.5 truncate">
                {decodePod?.name ?? 'qwen25-pd-disagg-decode-0-0'}
              </div>
              <div className="text-[11px] text-emerald-200/90 mt-1 font-mono truncate">
                Node: {decodePod?.node_name ?? decodeNode?.name ?? 'decode-pool'}
              </div>
              <div className="text-[10px] text-slate-400 mt-0.5 font-mono">
                disagg-sidecar :8000 → vLLM :8200
              </div>
            </div>
          ),
        },
        style: {
          background: isDecodeActive ? '#064e3b' : '#0f172a',
          color: '#f8fafc',
          border:
            inspectorTarget === 'decode-worker'
              ? '2px solid #34d399'
              : isDecodeActive
                ? '2px solid #10b981'
                : '1px solid #047857',
          borderRadius: '10px',
          width: 265,
          padding: '8px',
        },
      },
      {
        id: 'telemetry',
        position: { x: 20, y: 295 },
        data: {
          label: (
            <div className="text-left">
              <div className="flex items-center justify-between gap-2">
                <span className="text-[11px] font-mono uppercase text-cyan-400">
                  Observability
                </span>
                <span className="rounded bg-cyan-500/20 px-1.5 py-0.5 text-[10px] font-mono text-cyan-300">
                  OTel + Prom
                </span>
              </div>
              <div className="font-semibold text-slate-100 text-xs mt-0.5">
                Jaeger + Prometheus
              </div>
              <div className="text-[10px] text-slate-400 mt-1 font-mono">
                W3C traceparent + vllm:nixl_*
              </div>
            </div>
          ),
        },
        style: {
          background: '#0f172a',
          color: '#f8fafc',
          border:
            inspectorTarget === 'telemetry'
              ? '2px solid #22d3ee'
              : '1px solid #334155',
          borderRadius: '10px',
          width: 190,
          padding: '8px',
        },
      },
    ];
  }, [
    topology,
    prefillPod,
    decodePod,
    routerPod,
    prefillNode,
    decodeNode,
    activeStage,
    inspectorTarget,
  ]);

  const edges: Edge[] = useMemo(() => {
    const nixlHighlighted = inspectorTarget === 'nixl-connection' || isStreaming;
    return [
      {
        id: 'e-client-gateway',
        source: 'client',
        target: 'gateway-epp',
        label: '1. HTTP/SSE',
        animated: isStreaming,
        style: { stroke: '#38bdf8', strokeWidth: 2 },
        labelStyle: { fill: '#cbd5e1', fontSize: 10 },
        markerEnd: { type: MarkerType.ArrowClosed, color: '#38bdf8' },
      },
      {
        id: 'e-disagg-prefill',
        source: 'disagg-set',
        target: 'prefill-worker',
        label: 'manages LWS',
        style: { stroke: '#a855f7', strokeDasharray: '4 4' },
        labelStyle: { fill: '#c084fc', fontSize: 10 },
      },
      {
        id: 'e-disagg-decode',
        source: 'disagg-set',
        target: 'decode-worker',
        label: 'manages LWS',
        style: { stroke: '#a855f7', strokeDasharray: '4 4' },
        labelStyle: { fill: '#c084fc', fontSize: 10 },
      },
      {
        id: 'e-gateway-decode',
        source: 'gateway-epp',
        target: 'decode-worker',
        label: '2. Route + x-prefiller-host-port',
        animated: isStreaming,
        style: { stroke: '#818cf8', strokeWidth: 2 },
        labelStyle: { fill: '#e2e8f0', fontSize: 10 },
        markerEnd: { type: MarkerType.ArrowClosed, color: '#818cf8' },
      },
      {
        id: 'e-sidecar-prefill',
        source: 'decode-worker',
        target: 'prefill-worker',
        label: '3. Sidecar max_tokens=1',
        animated: isStreaming,
        style: { stroke: '#f59e0b', strokeWidth: 1.8 },
        labelStyle: { fill: '#fde68a', fontSize: 10 },
        markerEnd: { type: MarkerType.ArrowClosed, color: '#f59e0b' },
      },
      {
        id: 'e-nixl-kv',
        source: 'prefill-worker',
        target: 'decode-worker',
        label: '4. NIXL KV-Cache Transfer (UCX :5600)',
        animated: true,
        style: {
          stroke: nixlHighlighted ? '#22d3ee' : '#06b6d4',
          strokeWidth: nixlHighlighted ? 3.5 : 2.5,
        },
        labelStyle: {
          fill: '#67e8f9',
          fontWeight: 700,
          fontSize: 11,
        },
        markerEnd: { type: MarkerType.ArrowClosed, color: '#22d3ee' },
      },
      {
        id: 'e-telemetry',
        source: 'gateway-epp',
        target: 'telemetry',
        label: 'OTLP + /metrics',
        style: { stroke: '#64748b', strokeDasharray: '3 3' },
        labelStyle: { fill: '#94a3b8', fontSize: 9 },
      },
    ];
  }, [inspectorTarget, isStreaming]);

  const handlePresetChange = (key: string) => {
    setPresetKey(key);
    if (PROMPT_PRESETS[key]) {
      setPrompt(PROMPT_PRESETS[key].prompt);
    }
  };

  const handleSubmit = (e: React.FormEvent) => {
    e.preventDefault();
    if (!prompt.trim() || isStreaming) return;
    onSendRequest(prompt, maxTokens, temperature);
  };

  const verifiedSeparate =
    topology?.node_separation.verified_separate_nodes ?? false;

  return (
    <div className="space-y-6">
      {/* Node Separation Verification Banner */}
      <div
        data-testid="node-separation-banner"
        className={`rounded-xl border p-4 ${
          verifiedSeparate
            ? 'border-emerald-500/40 bg-emerald-950/20'
            : 'border-amber-500/40 bg-amber-950/20'
        }`}
      >
        <div className="flex flex-wrap items-center justify-between gap-4">
          <div className="flex items-start gap-3">
            {verifiedSeparate ? (
              <CheckCircle2 className="h-6 w-6 text-emerald-400 shrink-0 mt-0.5" />
            ) : (
              <AlertTriangle className="h-6 w-6 text-amber-400 shrink-0 mt-0.5" />
            )}
            <div>
              <div className="flex flex-wrap items-center gap-2">
                <h2 className="text-sm font-semibold text-slate-100">
                  {verifiedSeparate
                    ? 'Physical Node Separation Verified: Prefill and Decode Run on Distinct Kubernetes Nodes'
                    : 'Node Separation Unverified or Degraded'}
                </h2>
                {topology && (
                  <ObservationBadge
                    provenance={topology.node_separation.provenance}
                  />
                )}
              </div>
              <p className="text-xs text-slate-300 mt-1">
                {topology?.node_separation.explanation ??
                  'Waiting for topology snapshot...'}
              </p>
            </div>
          </div>

          <div className="flex flex-wrap items-center gap-3 text-xs font-mono">
            <div className="rounded-lg border border-amber-500/30 bg-slate-900/80 px-3 py-1.5">
              <span className="text-amber-400">Prefill Node: </span>
              <span data-testid="prefill-node-name" className="text-slate-100">
                {topology?.node_separation.prefill_nodes.join(', ') || 'n/a'}
              </span>
            </div>
            <div className="rounded-lg border border-emerald-500/30 bg-slate-900/80 px-3 py-1.5">
              <span className="text-emerald-400">Decode Node: </span>
              <span data-testid="decode-node-name" className="text-slate-100">
                {topology?.node_separation.decode_nodes.join(', ') || 'n/a'}
              </span>
            </div>
          </div>
        </div>
      </div>

      {/* Main Grid: Left = Topology Canvas + Request Playground, Right = Node / NIXL Connection Inspector */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-6">
        <div className="lg:col-span-7 space-y-6">
          {/* Interactive Topology Card */}
          <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-4">
            <div className="flex flex-wrap items-center justify-between gap-2 mb-3">
              <div>
                <h3 className="text-sm font-semibold text-slate-100 flex items-center gap-2">
                  <Network className="h-4 w-4 text-sky-400" />
                  Live llm-d P/D Disaggregation Topology
                </h3>
                <p className="text-xs text-slate-400">
                  Click any node or the NIXL KV-Cache Transfer connection edge to
                  inspect live Kubernetes state and NIXL telemetry.
                </p>
              </div>
              {topology && (
                <ObservationBadge provenance={topology.provenance} />
              )}
            </div>

            {/* Quick-Select Inspector Buttons */}
            <div className="flex flex-wrap items-center gap-1.5 mb-3">
              <button
                type="button"
                data-testid="inspect-nixl-btn"
                onClick={() => setInspectorTarget('nixl-connection')}
                className={`inline-flex items-center gap-1.5 rounded-lg border px-2.5 py-1 text-xs font-medium transition ${
                  inspectorTarget === 'nixl-connection'
                    ? 'border-cyan-400 bg-cyan-500/20 text-cyan-200'
                    : 'border-slate-700 bg-slate-800/80 text-slate-300 hover:border-cyan-500/50'
                }`}
              >
                <ArrowRightLeft className="h-3.5 w-3.5 text-cyan-400" />
                Inspect NIXL KV Transfer Connection
              </button>
              <button
                type="button"
                data-testid="inspect-prefill-btn"
                onClick={() => setInspectorTarget('prefill-worker')}
                className={`rounded-lg border px-2.5 py-1 text-xs font-medium transition ${
                  inspectorTarget === 'prefill-worker'
                    ? 'border-amber-400 bg-amber-500/20 text-amber-200'
                    : 'border-slate-700 bg-slate-800/80 text-slate-300 hover:border-amber-500/50'
                }`}
              >
                Prefill Worker
              </button>
              <button
                type="button"
                data-testid="inspect-decode-btn"
                onClick={() => setInspectorTarget('decode-worker')}
                className={`rounded-lg border px-2.5 py-1 text-xs font-medium transition ${
                  inspectorTarget === 'decode-worker'
                    ? 'border-emerald-400 bg-emerald-500/20 text-emerald-200'
                    : 'border-slate-700 bg-slate-800/80 text-slate-300 hover:border-emerald-500/50'
                }`}
              >
                Decode Worker
              </button>
              <button
                type="button"
                data-testid="inspect-disaggset-btn"
                onClick={() => setInspectorTarget('disagg-set')}
                className={`rounded-lg border px-2.5 py-1 text-xs font-medium transition ${
                  inspectorTarget === 'disagg-set'
                    ? 'border-purple-400 bg-purple-500/20 text-purple-200'
                    : 'border-slate-700 bg-slate-800/80 text-slate-300 hover:border-purple-500/50'
                }`}
              >
                DisaggregatedSet
              </button>
              <button
                type="button"
                data-testid="inspect-gateway-btn"
                onClick={() => setInspectorTarget('gateway-epp')}
                className={`rounded-lg border px-2.5 py-1 text-xs font-medium transition ${
                  inspectorTarget === 'gateway-epp'
                    ? 'border-indigo-400 bg-indigo-500/20 text-indigo-200'
                    : 'border-slate-700 bg-slate-800/80 text-slate-300 hover:border-indigo-500/50'
                }`}
              >
                Router / EPP
              </button>
            </div>

            <div
              data-testid="pd-topology-flow"
              className="h-[380px] w-full rounded-lg border border-slate-800 bg-slate-950"
            >
              <ReactFlow
                nodes={nodes}
                edges={edges}
                fitView
                onNodeClick={(_, node) => {
                  setInspectorTarget(node.id as InspectorTarget);
                }}
                onEdgeClick={(_, edge) => {
                  if (edge.id === 'e-nixl-kv' || edge.id === 'e-sidecar-prefill') {
                    setInspectorTarget('nixl-connection');
                  }
                }}
                proOptions={{ hideAttribution: true }}
              >
                <Background color="#1e293b" gap={20} />
                <Controls />
              </ReactFlow>
            </div>
          </div>

          {/* Interactive Request Playground */}
          <div
            data-testid="request-playground"
            className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-4"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div>
                <h3 className="text-sm font-semibold text-slate-100 flex items-center gap-2">
                  <Terminal className="h-4 w-4 text-emerald-400" />
                  Live Disaggregated Inference Playground
                </h3>
                <p className="text-xs text-slate-400">
                  Send a real streaming completion request through Gateway → EPP →
                  Decode Sidecar → Prefill NIXL → Decode vLLM.
                </p>
              </div>
              {activeStage && (
                <span
                  data-testid="active-lifecycle-stage"
                  className="rounded-full border border-sky-500/40 bg-sky-500/15 px-2.5 py-0.5 text-xs font-mono text-sky-300"
                >
                  Stage: {activeStage}
                </span>
              )}
            </div>

            <form onSubmit={handleSubmit} className="space-y-3">
              <div className="grid grid-cols-1 sm:grid-cols-3 gap-3">
                <div>
                  <label
                    htmlFor="playground-preset-select"
                    className="block text-xs text-slate-400 mb-1"
                  >
                    Prompt Preset
                  </label>
                  <select
                    id="playground-preset-select"
                    data-testid="preset-select"
                    value={presetKey}
                    onChange={(e) => handlePresetChange(e.target.value)}
                    className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100"
                  >
                    {Object.entries(PROMPT_PRESETS).map(([key, item]) => (
                      <option key={key} value={key}>
                        {item.label}
                      </option>
                    ))}
                  </select>
                </div>
                <div>
                  <label
                    htmlFor="playground-max-tokens"
                    className="block text-xs text-slate-400 mb-1"
                  >
                    Max Output Tokens
                  </label>
                  <input
                    id="playground-max-tokens"
                    data-testid="max-tokens-input"
                    type="number"
                    min={1}
                    max={256}
                    value={maxTokens}
                    onChange={(e) => setMaxTokens(Number(e.target.value) || 32)}
                    className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100 font-mono"
                  />
                </div>
                <div>
                  <label
                    htmlFor="playground-temperature"
                    className="block text-xs text-slate-400 mb-1"
                  >
                    Temperature
                  </label>
                  <input
                    id="playground-temperature"
                    type="number"
                    step={0.1}
                    min={0}
                    max={1.5}
                    value={temperature}
                    onChange={(e) => setTemperature(Number(e.target.value) || 0)}
                    className="w-full rounded-lg border border-slate-700 bg-slate-950 px-2.5 py-1.5 text-xs text-slate-100 font-mono"
                  />
                </div>
              </div>

              <div>
                <label
                  htmlFor="playground-prompt-input"
                  className="block text-xs text-slate-400 mb-1"
                >
                  Prompt ({prompt.length} chars)
                </label>
                <textarea
                  id="playground-prompt-input"
                  data-testid="prompt-input"
                  rows={3}
                  value={prompt}
                  onChange={(e) => setPrompt(e.target.value)}
                  className="w-full rounded-lg border border-slate-700 bg-slate-950 p-2.5 text-xs text-slate-100 font-mono"
                />
              </div>

              <div className="flex items-center justify-between gap-3">
                <button
                  type="submit"
                  data-testid="send-request-btn"
                  disabled={isStreaming}
                  className="inline-flex items-center gap-2 rounded-lg bg-sky-500 px-4 py-2 text-xs font-semibold text-slate-950 hover:bg-sky-400 disabled:opacity-50 transition"
                >
                  <Send className="h-3.5 w-3.5" aria-hidden="true" />
                  {isStreaming
                    ? 'Streaming Disaggregated Response...'
                    : 'Send Disaggregated Request'}
                </button>
                {latestRequest && (
                  <span className="text-xs font-mono text-slate-400">
                    Last Request ID:{' '}
                    <span className="text-slate-200">
                      {latestRequest.request_id}
                    </span>
                  </span>
                )}
              </div>

              {requestError && (
                <div
                  role="alert"
                  data-testid="request-error-banner"
                  className="rounded-lg border border-rose-500/40 bg-rose-950/30 px-3 py-2 text-xs font-mono text-rose-200"
                >
                  Inference request failed: {requestError}
                </div>
              )}
            </form>

            {/* Streaming Output & Instant Metrics */}
            <div
              data-testid="streaming-output-panel"
              className="rounded-lg border border-slate-800 bg-slate-950 p-3 space-y-3"
            >
              <div className="flex items-center justify-between text-xs text-slate-400">
                <span className="font-mono uppercase">Generated Token Stream</span>
                {latestRequest && (
                  <ObservationBadge provenance={latestRequest.ttft_provenance} />
                )}
              </div>
              <div
                data-testid="streaming-text-output"
                className="min-h-[60px] whitespace-pre-wrap font-mono text-xs text-slate-200 leading-relaxed"
              >
                {streamingText ||
                  latestRequest?.output_text ||
                  'Submit a request above to observe real-time token streaming and P/D execution metrics.'}
              </div>

              {latestRequest && (
                <div className="grid grid-cols-2 sm:grid-cols-4 gap-2 pt-2 border-t border-slate-800/80 text-xs">
                  <div className="rounded bg-slate-900 p-2">
                    <div className="text-slate-400 flex items-center justify-between">
                      <span>TTFT</span>
                      <ObservationBadge
                        provenance={latestRequest.ttft_provenance}
                      />
                    </div>
                    <div
                      data-testid="latest-ttft-ms"
                      className="text-sm font-mono font-semibold text-sky-300 mt-1"
                    >
                      {latestRequest.ttft_ms.toFixed(1)} ms
                    </div>
                  </div>
                  <div className="rounded bg-slate-900 p-2">
                    <div className="text-slate-400 flex items-center justify-between">
                      <span>Mean ITL</span>
                      <ObservationBadge
                        provenance={latestRequest.itl_provenance}
                      />
                    </div>
                    <div
                      data-testid="latest-itl-ms"
                      className="text-sm font-mono font-semibold text-emerald-300 mt-1"
                    >
                      {latestRequest.mean_itl_ms.toFixed(1)} ms
                    </div>
                  </div>
                  <div className="rounded bg-slate-900 p-2">
                    <div className="text-slate-400 flex items-center justify-between">
                      <span>E2E Latency</span>
                      <ObservationBadge
                        provenance={latestRequest.e2e_provenance}
                      />
                    </div>
                    <div
                      data-testid="latest-e2e-ms"
                      className="text-sm font-mono font-semibold text-indigo-300 mt-1"
                    >
                      {latestRequest.e2e_latency_ms.toFixed(1)} ms
                    </div>
                  </div>
                  <div className="rounded bg-slate-900 p-2">
                    <div className="text-slate-400 flex items-center justify-between">
                      <span>NIXL KV Xfer</span>
                      <ObservationBadge
                        provenance={latestRequest.nixl_kv_transfer_provenance}
                      />
                    </div>
                    <div
                      data-testid="latest-nixl-bytes"
                      className="text-sm font-mono font-semibold text-cyan-300 mt-1"
                    >
                      {latestRequest.nixl_bytes_Delta > 0
                        ? `${(latestRequest.nixl_bytes_Delta / 1024).toFixed(1)} KiB`
                        : latestRequest.nixl_kv_transfer_status}
                    </div>
                  </div>
                </div>
              )}
            </div>
          </div>
        </div>

        {/* Right Column: Inspector Panel (NIXL Transfer Connection Inspector OR Node Inspector) */}
        <div className="lg:col-span-5 space-y-6">
          {inspectorTarget === 'nixl-connection' ? (
            <div
              data-testid="nixl-inspector-panel"
              className="rounded-xl border border-cyan-500/40 bg-slate-900/80 p-5 space-y-4"
            >
              <div className="flex items-start justify-between gap-2">
                <div>
                  <span className="text-[11px] font-mono uppercase tracking-wider text-cyan-400">
                    NIXL KV-Cache Transfer Inspector
                  </span>
                  <h3 className="text-base font-semibold text-slate-100 mt-0.5 flex items-center gap-2">
                    <ArrowRightLeft className="h-4 w-4 text-cyan-400" />
                    Prefill → Decode KV-Cache Data Plane
                  </h3>
                </div>
                {metrics && (
                  <ObservationBadge provenance={metrics.provenance} />
                )}
              </div>

              <div className="rounded-lg border border-slate-800 bg-slate-950 p-3 space-y-2 text-xs font-mono">
                <div className="flex justify-between gap-2">
                  <span className="text-slate-400">Source Prefill Pod:</span>
                  <span className="text-amber-300">
                    {prefillPod?.name ?? 'qwen25-pd-disagg-prefill-0-0'}
                  </span>
                </div>
                <div className="flex justify-between gap-2">
                  <span className="text-slate-400">Source Prefill Node:</span>
                  <span className="text-amber-200">
                    {prefillPod?.node_name ?? prefillNode?.name ?? 'prefill-pool'}
                  </span>
                </div>
                <div className="flex justify-between gap-2">
                  <span className="text-slate-400">Destination Decode Pod:</span>
                  <span className="text-emerald-300">
                    {decodePod?.name ?? 'qwen25-pd-disagg-decode-0-0'}
                  </span>
                </div>
                <div className="flex justify-between gap-2">
                  <span className="text-slate-400">Destination Decode Node:</span>
                  <span className="text-emerald-200">
                    {decodePod?.node_name ?? decodeNode?.name ?? 'decode-pool'}
                  </span>
                </div>
                <div className="flex justify-between gap-2 pt-1 border-t border-slate-800">
                  <span className="text-slate-400">vLLM Connector:</span>
                  <span className="text-cyan-300">NixlConnector (nixlv2)</span>
                </div>
                <div className="flex justify-between gap-2">
                  <span className="text-slate-400">Side-Channel Port:</span>
                  <span className="text-slate-200">
                    VLLM_NIXL_SIDE_CHANNEL_PORT=
                    {metrics?.nixl_side_channel_port ?? 5600}
                  </span>
                </div>
                <div className="flex justify-between gap-2">
                  <span className="text-slate-400">Transport Backend:</span>
                  <span className="text-slate-200">
                    {metrics?.nixl_transport_description ??
                      'NIXL UCX TCP over Pod network (UCX_TLS=tcp,sm,self)'}
                  </span>
                </div>
              </div>

              {/* Aggregate Prometheus NIXL Metrics */}
              <div className="space-y-2">
                <div className="flex items-center justify-between">
                  <h4 className="text-xs font-semibold uppercase tracking-wider text-slate-300">
                    Prometheus vLLM NIXL Telemetry
                  </h4>
                  <ObservationBadge
                    provenance={
                      metrics?.execution_mode === 'simulated'
                        ? 'simulated'
                        : 'aggregate'
                    }
                  />
                </div>

                <div className="grid grid-cols-2 gap-2.5 text-xs">
                  <div className="rounded-lg border border-slate-800 bg-slate-950 p-3">
                    <div className="text-slate-400 font-mono text-[11px]">
                      vllm:nixl_xfer_time_seconds_count
                    </div>
                    <div
                      data-testid="metric-nixl-xfer-count"
                      className="text-lg font-mono font-bold text-cyan-300 mt-1"
                    >
                      {(metrics?.decode.nixl_xfer_time_count ?? 0) +
                        (metrics?.prefill.nixl_xfer_time_count ?? 0)}
                    </div>
                    <div className="text-[11px] text-slate-400 mt-0.5">
                      Completed KV-cache transfers
                    </div>
                  </div>

                  <div className="rounded-lg border border-slate-800 bg-slate-950 p-3">
                    <div className="text-slate-400 font-mono text-[11px]">
                      vllm:nixl_bytes_transferred_sum
                    </div>
                    <div
                      data-testid="metric-nixl-bytes-sum"
                      className="text-lg font-mono font-bold text-emerald-300 mt-1"
                    >
                      {(
                        ((metrics?.decode.nixl_bytes_transferred_sum ?? 0) +
                          (metrics?.prefill.nixl_bytes_transferred_sum ?? 0)) /
                        1024
                      ).toFixed(1)}{' '}
                      KiB
                    </div>
                    <div className="text-[11px] text-slate-400 mt-0.5">
                      Cumulative KV bytes moved
                    </div>
                  </div>

                  <div className="rounded-lg border border-slate-800 bg-slate-950 p-3">
                    <div className="text-slate-400 font-mono text-[11px]">
                      Mean NIXL Transfer Time
                    </div>
                    <div
                      data-testid="metric-nixl-mean-xfer-ms"
                      className="text-lg font-mono font-bold text-sky-300 mt-1"
                    >
                      {(
                        metrics?.decode.nixl_mean_xfer_time_ms ||
                        metrics?.prefill.nixl_mean_xfer_time_ms ||
                        0
                      ).toFixed(2)}{' '}
                      ms
                    </div>
                    <div className="text-[11px] text-slate-400 mt-0.5">
                      Derived from sum / count
                    </div>
                  </div>

                  <div className="rounded-lg border border-slate-800 bg-slate-950 p-3">
                    <div className="text-slate-400 font-mono text-[11px]">
                      vllm:nixl_num_failed_transfers_total
                    </div>
                    <div
                      data-testid="metric-nixl-failed-transfers"
                      className="text-lg font-mono font-bold text-slate-200 mt-1"
                    >
                      {(metrics?.decode.nixl_num_failed_transfers ?? 0) +
                        (metrics?.prefill.nixl_num_failed_transfers ?? 0)}
                    </div>
                    <div className="text-[11px] text-slate-400 mt-0.5">
                      Expired:{' '}
                      {(metrics?.decode.nixl_num_kv_expired_reqs ?? 0) +
                        (metrics?.prefill.nixl_num_kv_expired_reqs ?? 0)}
                    </div>
                  </div>
                </div>
              </div>

              {/* Explicit Provenance & Per-Request Unavailability Disclosure */}
              <div className="rounded-lg border border-amber-500/30 bg-amber-950/20 p-3 text-xs text-slate-300 space-y-1.5">
                <div className="flex items-center justify-between">
                  <span className="font-semibold text-amber-300">
                    Telemetry Provenance Contract
                  </span>
                  <ObservationBadge provenance="unavailable" />
                </div>
                <p className="leading-relaxed">
                  vLLM exposes NIXL KV-cache transfer timing and byte volume via
                  process-wide Prometheus histograms (
                  <code className="text-cyan-300">
                    vllm:nixl_xfer_time_seconds
                  </code>
                  ,{' '}
                  <code className="text-cyan-300">
                    vllm:nixl_bytes_transferred
                  </code>
                  ) labeled as <code className="text-amber-300">aggregate</code>.
                  Individual per-request RDMA/UCX socket transfers do not emit a
                  standalone W3C OpenTelemetry span, so exact isolated per-request
                  transfer sub-spans are marked{' '}
                  <code className="text-slate-200">unavailable</code> rather than
                  fabricated.
                </p>
              </div>
            </div>
          ) : (
            <div
              data-testid="node-inspector-panel"
              className="rounded-xl border border-slate-700 bg-slate-900/80 p-5 space-y-4"
            >
              <div className="flex items-start justify-between gap-2">
                <div>
                  <span className="text-[11px] font-mono uppercase tracking-wider text-sky-400">
                    Kubernetes & Workload Node Inspector
                  </span>
                  <h3
                    data-testid="inspector-node-title"
                    className="text-base font-semibold text-slate-100 mt-0.5 flex items-center gap-2"
                  >
                    <Server className="h-4 w-4 text-sky-400" aria-hidden="true" />
                    {inspectorTarget === 'prefill-worker' &&
                      'Prefill Worker (LWS Role: prefill)'}
                    {inspectorTarget === 'decode-worker' &&
                      'Decode Worker + Sidecar (LWS Role: decode)'}
                    {inspectorTarget === 'disagg-set' &&
                      `DisaggregatedSet (${topology?.disaggregated_set.name ?? 'qwen25-pd-disagg'})`}
                    {inspectorTarget === 'gateway-epp' &&
                      'Envoy Gateway + llm-d Endpoint Picker (EPP)'}
                    {inspectorTarget === 'client' &&
                      'Observer API & Benchmark Runner'}
                    {inspectorTarget === 'telemetry' &&
                      'OpenTelemetry Collector + Jaeger + Prometheus'}
                  </h3>
                </div>
                {topology && (
                  <ObservationBadge provenance={topology.provenance} />
                )}
              </div>

              {inspectorTarget === 'prefill-worker' && (
                <div className="space-y-3 text-xs font-mono">
                  <div className="rounded-lg border border-slate-800 bg-slate-950 p-3 space-y-2">
                    <div className="flex justify-between">
                      <span className="text-slate-400">Pod Name:</span>
                      <span className="text-amber-300">
                        {prefillPod?.name ?? 'qwen25-pd-disagg-prefill-0-0'}
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">Kubernetes Node:</span>
                      <span className="text-amber-200">
                        {prefillPod?.node_name ?? prefillNode?.name ?? 'prefill-pool'}
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">Node Pool Label:</span>
                      <span className="text-slate-200">
                        llm-d.ai/pd-role=prefill
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">Pod IP:</span>
                      <span className="text-slate-200">
                        {prefillPod?.pod_ip || 'n/a'}
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">Listening Ports:</span>
                      <span className="text-slate-200">
                        8000 (vLLM HTTP), 5600 (NIXL UCX)
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">KV Role:</span>
                      <span className="text-amber-300">
                        kv_producer (NixlConnector)
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">KV Cache Usage:</span>
                      <span className="text-slate-200">
                        {metrics?.prefill.kv_cache_usage_percent != null
                          ? `${metrics.prefill.kv_cache_usage_percent.toFixed(2)}%`
                          : 'n/a (unavailable)'}
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">Prefix Cache Hits:</span>
                      <span className="text-slate-200">
                        {metrics?.prefill.external_prefix_cache_hits ?? 0}
                      </span>
                    </div>
                  </div>
                </div>
              )}

              {inspectorTarget === 'decode-worker' && (
                <div className="space-y-3 text-xs font-mono">
                  <div className="rounded-lg border border-slate-800 bg-slate-950 p-3 space-y-2">
                    <div className="flex justify-between">
                      <span className="text-slate-400">Pod Name:</span>
                      <span className="text-emerald-300">
                        {decodePod?.name ?? 'qwen25-pd-disagg-decode-0-0'}
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">Kubernetes Node:</span>
                      <span className="text-emerald-200">
                        {decodePod?.node_name ?? decodeNode?.name ?? 'decode-pool'}
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">Node Pool Label:</span>
                      <span className="text-slate-200">
                        llm-d.ai/pd-role=decode
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">Pod IP:</span>
                      <span className="text-slate-200">
                        {decodePod?.pod_ip || 'n/a'}
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">Containers:</span>
                      <span className="text-slate-200">
                        {(
                          decodePod?.containers ?? [
                            'routing-proxy (llm-d-disagg-sidecar)',
                            'vllm-worker',
                          ]
                        ).join(', ')}
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">Port Mapping:</span>
                      <span className="text-slate-200">
                        Sidecar :8000 → vLLM :8200 | Metrics :9091
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">KV Cache Usage:</span>
                      <span className="text-slate-200">
                        {metrics?.decode.kv_cache_usage_percent != null
                          ? `${metrics.decode.kv_cache_usage_percent.toFixed(2)}%`
                          : 'n/a (unavailable)'}
                      </span>
                    </div>
                  </div>
                </div>
              )}

              {inspectorTarget === 'disagg-set' && (
                <div className="space-y-3 text-xs font-mono">
                  <div className="rounded-lg border border-slate-800 bg-slate-950 p-3 space-y-2">
                    <div className="flex justify-between">
                      <span className="text-slate-400">API Version:</span>
                      <span className="text-purple-300">
                        {topology?.disaggregated_set.api_version ??
                          'disaggregatedset.x-k8s.io/v1'}
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">Resource Name:</span>
                      <span className="text-slate-100">
                        {topology?.disaggregated_set.name ?? 'qwen25-pd-disagg'}
                      </span>
                    </div>
                    <div className="flex justify-between">
                      <span className="text-slate-400">Child LWS Count:</span>
                      <span className="text-slate-100">
                        {topology?.leader_worker_sets.length ?? 2}
                      </span>
                    </div>
                    {(topology?.leader_worker_sets ?? []).map((lws) => (
                      <div
                        key={lws.name}
                        className="flex justify-between border-t border-slate-800 pt-1.5"
                      >
                        <span className="text-slate-400">
                          LWS ({lws.role}):
                        </span>
                        <span className="text-slate-200">
                          {lws.name} ({lws.ready_replicas}/{lws.replicas} ready)
                        </span>
                      </div>
                    ))}
                  </div>
                </div>
              )}

              {(inspectorTarget === 'gateway-epp' ||
                inspectorTarget === 'client' ||
                inspectorTarget === 'telemetry') && (
                <div className="rounded-lg border border-slate-800 bg-slate-950 p-3 space-y-2 text-xs font-mono">
                  <div className="flex justify-between">
                    <span className="text-slate-400">Component:</span>
                    <span className="text-sky-300">{inspectorTarget}</span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">Namespace:</span>
                    <span className="text-slate-200">
                      {topology?.namespace ?? 'llm-d-pd-lab'}
                    </span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">Model ID:</span>
                    <span className="text-slate-200">
                      {topology?.model_id ?? 'Qwen/Qwen2.5-0.5B-Instruct'}
                    </span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">EPP Requests Total:</span>
                    <span className="text-slate-200">
                      {metrics?.epp_requests_total ?? 0}
                    </span>
                  </div>
                  <div className="flex justify-between">
                    <span className="text-slate-400">Sidecar Requests:</span>
                    <span className="text-slate-200">
                      {metrics?.sidecar_requests_total ?? 0}
                    </span>
                  </div>
                </div>
              )}

              <button
                type="button"
                onClick={() => setInspectorTarget('nixl-connection')}
                className="w-full rounded-lg border border-cyan-500/40 bg-cyan-500/10 py-2 text-xs font-medium text-cyan-300 hover:bg-cyan-500/20 transition"
              >
                Switch to NIXL KV-Cache Transfer Connection Inspector
              </button>
            </div>
          )}

          {/* Cluster Node Inventory Card */}
          <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-3">
            <div className="flex items-center justify-between">
              <h4 className="text-xs font-semibold uppercase tracking-wider text-slate-300 flex items-center gap-1.5">
                <Layers className="h-3.5 w-3.5 text-indigo-400" aria-hidden="true" />
                Kubernetes Node Pool Inventory
              </h4>
              <span className="text-xs font-mono text-slate-400">
                {topology?.nodes.length ?? 0} nodes
              </span>
            </div>
            <div className="table-scroll">
              <table className="data-table text-xs font-mono">
                <thead>
                  <tr className="border-b border-slate-800 text-left text-slate-400">
                    <th scope="col" className="py-1.5 pr-2">Node</th>
                    <th scope="col" className="py-1.5 px-2">Pool / Role</th>
                    <th scope="col" className="py-1.5 pl-2">Type</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-slate-800/60">
                  {(topology?.nodes ?? []).map((node) => (
                    <tr key={node.name}>
                      <td className="py-1.5 pr-2 text-slate-200 truncate max-w-[160px]">
                        {node.name}
                      </td>
                      <td className="py-1.5 px-2">
                        <span
                          className={`rounded px-1.5 py-0.5 text-[10px] ${
                            node.pd_role === 'prefill'
                              ? 'bg-amber-500/20 text-amber-300'
                              : node.pd_role === 'decode'
                                ? 'bg-emerald-500/20 text-emerald-300'
                                : 'bg-slate-800 text-slate-300'
                          }`}
                        >
                          {node.workload_pool || node.pd_role || 'system'}
                        </span>
                      </td>
                      <td className="py-1.5 pl-2 text-slate-400">
                        {node.instance_type}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          </div>
        </div>
      </div>
    </div>
  );
};
