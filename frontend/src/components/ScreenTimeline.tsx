import React, { useEffect, useMemo, useState } from 'react';
import {
  Clock,
  GitCommitHorizontal,
  Layers,
  CheckCircle2,
  Activity,
  ArrowRight,
  ChevronDown,
  ChevronRight,
  Cpu,
  Network,
  Server,
  Sparkles,
  AlertTriangle,
  Info,
} from 'lucide-react';
import type {
  LifecycleStage,
  LifecycleStageCategory,
  RequestRecord,
  SpanInfo,
  TraceResponse,
} from '../types/pd';
import { ObservationBadge } from './ObservationBadge';
import {
  buildFallbackLifecycleStages,
  normalizeRequests,
  normalizeTrace,
} from '../utils/normalize';

interface ScreenTimelineProps {
  requests: RequestRecord[];
  selectedRequestId: string | null;
  onSelectRequest: (id: string) => void;
}

const CATEGORY_STYLES: Record<
  LifecycleStageCategory,
  {
    badge: string;
    border: string;
    bar: string;
    selectedBg: string;
    label: string;
  }
> = {
  ingress: {
    badge: 'bg-slate-800 text-slate-200 border-slate-700',
    border: 'border-slate-700/80',
    bar: 'bg-slate-400',
    selectedBg: 'bg-slate-800/70 border-sky-400/70',
    label: 'Ingress / Gateway',
  },
  routing: {
    badge: 'bg-indigo-500/20 text-indigo-300 border-indigo-500/40',
    border: 'border-indigo-500/30',
    bar: 'bg-indigo-500',
    selectedBg: 'bg-indigo-950/40 border-indigo-400',
    label: 'EPP Routing',
  },
  prefill: {
    badge: 'bg-amber-500/20 text-amber-300 border-amber-500/40',
    border: 'border-amber-500/30',
    bar: 'bg-amber-500',
    selectedBg: 'bg-amber-950/40 border-amber-400',
    label: 'Prefill Worker',
  },
  transfer: {
    badge: 'bg-cyan-500/20 text-cyan-300 border-cyan-500/40',
    border: 'border-cyan-500/40',
    bar: 'bg-cyan-400',
    selectedBg: 'bg-cyan-950/40 border-cyan-400',
    label: 'NIXL KV Transfer',
  },
  decode: {
    badge: 'bg-emerald-500/20 text-emerald-300 border-emerald-500/40',
    border: 'border-emerald-500/30',
    bar: 'bg-emerald-500',
    selectedBg: 'bg-emerald-950/40 border-emerald-400',
    label: 'Decode Worker',
  },
  streaming: {
    badge: 'bg-teal-500/20 text-teal-300 border-teal-500/40',
    border: 'border-teal-500/30',
    bar: 'bg-teal-400',
    selectedBg: 'bg-teal-950/40 border-teal-400',
    label: 'Token Streaming',
  },
  completion: {
    badge: 'bg-sky-500/20 text-sky-300 border-sky-500/40',
    border: 'border-sky-500/30',
    bar: 'bg-sky-400',
    selectedBg: 'bg-sky-950/40 border-sky-400',
    label: 'Completion',
  },
};

const EVENT_SEMANTIC_LABELS: Record<string, string> = {
  request_received: 'Request Accepted (t0)',
  gateway_forwarded: 'Gateway Forwarded (Envoy)',
  routing_started: 'EPP Orchestration Started',
  endpoint_selected: 'EPP P/D Endpoints Selected',
  prefill_started: 'Remote Prefill Dispatched',
  prefill_completed: 'Remote Prefill Completed',
  kv_transfer_observed: 'KV-Cache Transfer (Scrape Window)',
  decode_started: 'Decode Execution Dispatched',
  response_headers_received: 'HTTP 200 Response Headers Arrived',
  first_token_emitted: 'First Token Emitted (True TTFT)',
  decode_token: 'Streamed Token Chunk',
  decode_completed: 'Decode Token Stream Completed',
  request_completed: 'Request Completed (Milestone)',
  request_cancelled: 'Request Cancelled (Milestone)',
  request_failed: 'Request Failed (Milestone)',
  trace_enriched: 'OTel Trace Correlated (Async)',
};

function formatStatusChip(status: string) {
  switch (status) {
    case 'completed':
      return 'bg-emerald-500/20 text-emerald-300 border-emerald-500/30';
    case 'in_progress':
      return 'bg-sky-500/20 text-sky-300 border-sky-500/30';
    case 'failed':
      return 'bg-rose-500/20 text-rose-300 border-rose-500/30';
    case 'cancelled':
      return 'bg-amber-500/20 text-amber-300 border-amber-500/30';
    case 'inferred':
      return 'bg-purple-500/20 text-purple-300 border-purple-500/30';
    default:
      return 'bg-slate-800 text-slate-400 border-slate-700';
  }
}

function isLowLevelEPPSchedulerSpan(span: SpanInfo): boolean {
  const svc = span.service_name.toLowerCase();
  const op = span.operation_name.toLowerCase();
  if (!svc.includes('epp')) return false;
  return (
    op.startsWith('filter_') ||
    op.startsWith('scorer.') ||
    op === 'scoring' ||
    op === 'pick_endpoints' ||
    op === 'pick_disagg_profile' ||
    op === 'tokenize'
  );
}

export const ScreenTimeline: React.FC<ScreenTimelineProps> = ({
  requests,
  selectedRequestId,
  onSelectRequest,
}) => {
  const baseRequest =
    requests.find((r) => r.request_id === selectedRequestId) ??
    requests[0] ??
    null;

  const [detailedRequest, setDetailedRequest] = useState<RequestRecord | null>(
    null
  );
  const [traceData, setTraceData] = useState<TraceResponse | null>(null);
  const [loadingTrace, setLoadingTrace] = useState<boolean>(false);
  const [selectedStageId, setSelectedStageId] = useState<string>('kv_cache_transfer');
  const [expandedSpanIds, setExpandedSpanIds] = useState<Record<string, boolean>>({});
  const [spanFilter, setSpanFilter] = useState<'all' | 'stage'>('all');

  useEffect(() => {
    if (!baseRequest) {
      setDetailedRequest(null);
      setTraceData(null);
      return;
    }
    let cancelled = false;
    setLoadingTrace(true);

    // Fetch both full request record (to pick up enriched timings/stages) and trace spans
    Promise.allSettled([
      fetch(`/api/requests/${encodeURIComponent(baseRequest.request_id)}`).then(
        (res) => (res.ok ? res.json() : null)
      ),
      fetch(
        `/api/requests/${encodeURIComponent(baseRequest.request_id)}/trace`
      ).then((res) => (res.ok ? res.json() : null)),
    ])
      .then(([reqRes, traceRes]) => {
        if (cancelled) return;
        if (reqRes.status === 'fulfilled' && reqRes.value) {
          const normList = normalizeRequests([reqRes.value]);
          if (normList.length > 0 && normList[0].request_id === baseRequest.request_id) {
            setDetailedRequest(normList[0]);
          } else {
            setDetailedRequest(null);
          }
        } else {
          setDetailedRequest(null);
        }
        if (traceRes.status === 'fulfilled' && traceRes.value) {
          setTraceData(normalizeTrace(traceRes.value));
        } else {
          setTraceData(null);
        }
      })
      .finally(() => {
        if (!cancelled) setLoadingTrace(false);
      });

    return () => {
      cancelled = true;
    };
  }, [baseRequest?.request_id, baseRequest?.status]);

  const selectedRequest: RequestRecord | null = useMemo(() => {
    if (!baseRequest) return null;
    if (
      detailedRequest &&
      detailedRequest.request_id === baseRequest.request_id &&
      (detailedRequest.events?.length ?? 0) >= (baseRequest.events?.length ?? 0)
    ) {
      return detailedRequest;
    }
    return baseRequest;
  }, [baseRequest, detailedRequest]);

  const lifecycleStages: LifecycleStage[] = useMemo(() => {
    if (!selectedRequest) return [];
    if (
      Array.isArray(selectedRequest.lifecycle_stages) &&
      selectedRequest.lifecycle_stages.length > 0
    ) {
      return selectedRequest.lifecycle_stages;
    }
    return buildFallbackLifecycleStages(selectedRequest);
  }, [selectedRequest]);

  const activeStage: LifecycleStage | null = useMemo(() => {
    if (lifecycleStages.length === 0) return null;
    return (
      lifecycleStages.find((s) => s.stage_id === selectedStageId) ??
      lifecycleStages.find((s) => s.stage_id === 'kv_cache_transfer') ??
      lifecycleStages[0]
    );
  }, [lifecycleStages, selectedStageId]);

  const toggleSpanExpand = (spanId: string) => {
    setExpandedSpanIds((prev) => ({
      ...prev,
      [spanId]: !prev[spanId],
    }));
  };

  // Compute span hierarchy depth and filter
  const { primarySpans, schedulerSubSpans, spanDepthMap, maxTraceEndMs } =
    useMemo(() => {
      const spans = traceData?.spans ?? [];
      const byId = new Map<string, SpanInfo>();
      for (const s of spans) {
        byId.set(s.span_id, s);
      }
      const depthMap = new Map<string, number>();
      const getDepth = (span: SpanInfo): number => {
        let depth = 0;
        let curr: SpanInfo | undefined = span;
        const visited = new Set<string>();
        while (
          curr?.parent_span_id &&
          byId.has(curr.parent_span_id) &&
          !visited.has(curr.span_id)
        ) {
          visited.add(curr.span_id);
          depth += 1;
          curr = byId.get(curr.parent_span_id);
        }
        return Math.min(depth, 5);
      };
      let maxEnd = selectedRequest?.e2e_latency_ms || 1;
      for (const s of spans) {
        depthMap.set(s.span_id, getDepth(s));
        const endMs = (s.start_offset_ms ?? 0) + s.duration_ms;
        if (endMs > maxEnd) maxEnd = endMs;
      }

      const relatedSet = new Set(activeStage?.related_span_ids ?? []);
      const filtered =
        spanFilter === 'stage' && relatedSet.size > 0
          ? spans.filter((s) => relatedSet.has(s.span_id))
          : spans;

      const primary: SpanInfo[] = [];
      const subSpans: SpanInfo[] = [];
      for (const s of filtered) {
        if (spanFilter === 'all' && isLowLevelEPPSchedulerSpan(s)) {
          subSpans.push(s);
        } else {
          primary.push(s);
        }
      }

      return {
        primarySpans: primary,
        schedulerSubSpans: subSpans,
        spanDepthMap: depthMap,
        maxTraceEndMs: Math.max(maxEnd, 1),
      };
    }, [traceData?.spans, activeStage, spanFilter, selectedRequest?.e2e_latency_ms]);

  // Separate non-token lifecycle events from repetitive per-token decode events
  const { milestoneEvents, tokenEvents } = useMemo(() => {
    const evs = selectedRequest?.events ?? [];
    const milestones = evs.filter((e) => e.type !== 'decode_token');
    const tokens = evs.filter((e) => e.type === 'decode_token');
    return { milestoneEvents: milestones, tokenEvents: tokens };
  }, [selectedRequest?.events]);

  // Compute proportional phase breakdown from normalized stage offsets without double-counting overlapping spans
  const phaseBreakdown = useMemo(() => {
    if (!selectedRequest) {
      return {
        routingMs: 0,
        prefillMs: 0,
        handoffMs: 0,
        streamingMs: 0,
        totalMs: 1,
      };
    }
    const totalMs = Math.max(selectedRequest.e2e_latency_ms, 1);
    const ttftMs = Math.min(Math.max(selectedRequest.ttft_ms, 0), totalMs);
    const prefillStage = lifecycleStages.find(
      (s) => s.stage_id === 'prefill_execution'
    );
    const prefillRaw =
      prefillStage?.duration_ms != null
        ? prefillStage.duration_ms
        : selectedRequest.prefill_duration_ms != null
          ? selectedRequest.prefill_duration_ms
          : ttftMs * 0.45;
    const prefillMs = Math.min(Math.max(prefillRaw, 0), ttftMs);
    const observedPrefillStart = prefillStage?.start_offset_ms;
    const routingMs =
      observedPrefillStart != null && observedPrefillStart > 0
        ? Math.min(observedPrefillStart, Math.max(0, ttftMs - prefillMs))
        : Math.min(Math.max(ttftMs - prefillMs, 0) * 0.35, 18);
    const handoffMs = Math.max(0, ttftMs - prefillMs - routingMs);
    const streamingMs = Math.max(0, totalMs - ttftMs);
    return {
      routingMs,
      prefillMs,
      handoffMs,
      streamingMs,
      totalMs,
    };
  }, [selectedRequest, lifecycleStages]);

  return (
    <div data-testid="screen-timeline" className="space-y-6">
      {/* 1. Captured Disaggregated Inference Requests Table */}
      <div className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div>
            <h2 className="text-sm font-semibold text-slate-100 flex items-center gap-2">
              <Clock className="h-4 w-4 text-sky-400" />
              Captured Disaggregated Inference Requests
            </h2>
            <p className="text-xs text-slate-400">
              Select a request to inspect its 11-stage P/D lifecycle, remote
              Prefill execution, NIXL KV-cache transfer evidence, Decode token
              streaming, and hierarchical OpenTelemetry trace spans.
            </p>
          </div>
          <span className="text-xs font-mono text-slate-400">
            {requests.length} requests recorded
          </span>
        </div>

        <div
          tabIndex={0}
          role="region"
          aria-label="Captured Disaggregated Inference Requests"
          className="table-scroll max-h-[220px]"
        >
          <table
            data-testid="request-history-table"
            className="data-table text-xs font-mono"
          >
            <thead>
              <tr className="border-b border-slate-800 text-left text-slate-400">
                <th scope="col" className="py-2 pr-3">Request ID</th>
                <th scope="col" className="py-2 px-2">Status</th>
                <th scope="col" className="py-2 px-2">Prefill</th>
                <th scope="col" className="py-2 px-2">True TTFT</th>
                <th scope="col" className="py-2 px-2">Decode Stream</th>
                <th scope="col" className="py-2 px-2">Mean ITL</th>
                <th scope="col" className="py-2 px-2">E2E</th>
                <th scope="col" className="py-2 px-2">Tokens</th>
                <th scope="col" className="py-2 px-2">Prefill Node → Decode Node</th>
                <th scope="col" className="py-2 pl-2">Node Sep</th>
              </tr>
            </thead>
            <tbody className="divide-y divide-slate-800/60">
              {requests.length === 0 ? (
                <tr>
                  <td colSpan={10} className="py-6 text-center text-slate-400">
                    No requests recorded yet. Send a request from the Topology
                    Playground or run an Experiment.
                  </td>
                </tr>
              ) : (
                requests.map((req) => {
                  const isSelected =
                    selectedRequest?.request_id === req.request_id;
                  const streamWindowMs = Math.max(
                    0,
                    req.e2e_latency_ms - req.ttft_ms
                  );
                  return (
                    <tr
                      key={req.request_id}
                      data-testid={`timeline-row-${req.request_id}`}
                      onClick={() => onSelectRequest(req.request_id)}
                      className={`cursor-pointer transition ${
                        isSelected
                          ? 'bg-sky-500/15 text-slate-100'
                          : 'hover:bg-slate-800/60 text-slate-300'
                      }`}
                    >
                      <td className="py-2 pr-3 font-semibold text-sky-300">
                        {req.request_id}
                      </td>
                      <td className="py-2 px-2">
                        <span
                          className={`rounded border px-1.5 py-0.5 text-[10px] uppercase ${formatStatusChip(
                            req.status
                          )}`}
                        >
                          {req.status}
                        </span>
                      </td>
                      <td className="py-2 px-2 text-amber-300">
                        {req.prefill_duration_ms != null
                          ? `${req.prefill_duration_ms.toFixed(1)} ms`
                          : '—'}
                      </td>
                      <td className="py-2 px-2 text-sky-300">
                        {req.ttft_ms.toFixed(1)} ms
                      </td>
                      <td className="py-2 px-2 text-teal-300">
                        {streamWindowMs.toFixed(1)} ms
                      </td>
                      <td className="py-2 px-2 text-emerald-300">
                        {req.mean_itl_ms.toFixed(1)} ms
                      </td>
                      <td className="py-2 px-2 text-indigo-300">
                        {req.e2e_latency_ms.toFixed(1)} ms
                      </td>
                      <td className="py-2 px-2">
                        {req.input_tokens ? `${req.input_tokens}→` : ''}
                        {req.output_tokens}
                      </td>
                      <td className="py-2 px-2 text-slate-300">
                        <span className="text-amber-300">
                          {req.prefill_node_name || 'prefill-pool'}
                        </span>
                        {' → '}
                        <span className="text-emerald-300">
                          {req.decode_node_name || 'decode-pool'}
                        </span>
                      </td>
                      <td className="py-2 pl-2">
                        {req.verified_separate_nodes ? (
                          <span className="text-emerald-400">Verified</span>
                        ) : (
                          <span className="text-amber-400">Unverified</span>
                        )}
                      </td>
                    </tr>
                  );
                })
              )}
            </tbody>
          </table>
        </div>
      </div>

      {selectedRequest && (
        <>
          {/* 2. Compact 11-Stage Complete Inference Lifecycle Overview */}
          <div
            data-testid="lifecycle-stage-overview"
            className="rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-4"
          >
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div>
                <h3 className="text-sm font-semibold text-slate-100 flex items-center gap-2">
                  <Sparkles className="h-4 w-4 text-amber-400" />
                  Complete P/D Inference Lifecycle Overview (
                  {selectedRequest.request_id})
                </h3>
                <p className="text-xs text-slate-400 mt-0.5">
                  Chronological 11-stage pipeline adapted to observed telemetry.
                  Click any stage to inspect its source, worker placement,
                  attributes, and linked OpenTelemetry spans.
                </p>
              </div>
              <div className="flex flex-wrap items-center gap-2 text-xs font-mono">
                <span className="rounded bg-slate-800 px-2 py-1 text-slate-300">
                  Trace ID:{' '}
                  <strong className="text-sky-300">
                    {selectedRequest.trace_id || 'n/a'}
                  </strong>
                </span>
                <ObservationBadge provenance={selectedRequest.e2e_provenance} />
              </div>
            </div>

            {/* Proportional Non-Overlapping E2E Phase Breakdown Bar */}
            <div className="rounded-lg border border-slate-800 bg-slate-950 p-3 space-y-2">
              <div className="flex flex-wrap items-center justify-between gap-2 text-xs font-mono">
                <div className="flex flex-wrap items-center gap-4">
                  <span className="flex items-center gap-1.5 text-indigo-300">
                    <span className="h-2.5 w-2.5 rounded-sm bg-indigo-500" />
                    Ingress & EPP Routing:{' '}
                    {phaseBreakdown.routingMs.toFixed(1)} ms
                  </span>
                  <span className="flex items-center gap-1.5 text-amber-300">
                    <span className="h-2.5 w-2.5 rounded-sm bg-amber-500" />
                    Remote Prefill:{' '}
                    {selectedRequest.prefill_duration_ms != null
                      ? `${selectedRequest.prefill_duration_ms.toFixed(1)} ms (observed)`
                      : `${phaseBreakdown.prefillMs.toFixed(1)} ms (est)`}
                  </span>
                  <span className="flex items-center gap-1.5 text-cyan-300">
                    <span className="h-2.5 w-2.5 rounded-sm bg-cyan-400" />
                    KV Transfer & Decode First Token:{' '}
                    {phaseBreakdown.handoffMs.toFixed(1)} ms (True TTFT:{' '}
                    {selectedRequest.ttft_ms.toFixed(1)} ms)
                  </span>
                </div>
                <span className="flex items-center gap-1.5 text-emerald-300">
                  <span className="h-2.5 w-2.5 rounded-sm bg-emerald-500" />
                  Decode Token Streaming ({selectedRequest.output_tokens}{' '}
                  tokens): {phaseBreakdown.streamingMs.toFixed(1)} ms
                </span>
              </div>

              <div className="flex h-3.5 w-full overflow-hidden rounded-full bg-slate-800 p-0.5 gap-0.5">
                <div
                  style={{
                    width: `${Math.max(
                      3,
                      (phaseBreakdown.routingMs / phaseBreakdown.totalMs) * 100
                    )}%`,
                  }}
                  className="bg-indigo-500 rounded-l-full"
                  title={`Ingress & EPP Routing: ${phaseBreakdown.routingMs.toFixed(2)} ms`}
                />
                <div
                  style={{
                    width: `${Math.max(
                      5,
                      (phaseBreakdown.prefillMs / phaseBreakdown.totalMs) * 100
                    )}%`,
                  }}
                  className="bg-amber-500"
                  title={`Remote Prefill Execution: ${phaseBreakdown.prefillMs.toFixed(2)} ms`}
                />
                <div
                  style={{
                    width: `${Math.max(
                      4,
                      (phaseBreakdown.handoffMs / phaseBreakdown.totalMs) * 100
                    )}%`,
                  }}
                  className="bg-cyan-400"
                  title={`NIXL KV Handoff & Decode First Token: ${phaseBreakdown.handoffMs.toFixed(2)} ms`}
                />
                <div
                  className="flex-1 bg-emerald-500 rounded-r-full"
                  title={`Autoregressive Decode Token Streaming: ${phaseBreakdown.streamingMs.toFixed(2)} ms`}
                />
              </div>
            </div>

            {/* 11-Stage Interactive Grid */}
            <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 xl:grid-cols-6 gap-2.5">
              {lifecycleStages.map((stage) => {
                const style =
                  CATEGORY_STYLES[stage.category] ?? CATEGORY_STYLES.ingress;
                const isSelected = activeStage?.stage_id === stage.stage_id;
                return (
                  <button
                    key={stage.stage_id}
                    type="button"
                    data-testid={`lifecycle-stage-${stage.stage_id}`}
                    onClick={() => setSelectedStageId(stage.stage_id)}
                    className={`text-left rounded-lg border p-2.5 transition flex flex-col justify-between gap-2 ${
                      isSelected
                        ? `${style.selectedBg} ring-1 ring-sky-400/50`
                        : `bg-slate-950/90 ${style.border} hover:bg-slate-900`
                    }`}
                  >
                    <div className="space-y-1">
                      <div className="flex items-center justify-between gap-1">
                        <span
                          className={`rounded border px-1.5 py-0.5 text-[10px] font-mono font-semibold ${style.badge}`}
                        >
                          #{stage.index} {style.label}
                        </span>
                        <span
                          className={`rounded border px-1.5 py-0.5 text-[9px] font-mono uppercase ${formatStatusChip(
                            stage.status
                          )}`}
                        >
                          {stage.status}
                        </span>
                      </div>
                      <div className="text-xs font-semibold text-slate-100 leading-snug line-clamp-2">
                        {stage.title}
                      </div>
                    </div>

                    <div className="space-y-1 pt-1 border-t border-slate-800/80">
                      <div className="flex items-center justify-between text-[11px] font-mono">
                        <span className="text-slate-400">
                          {stage.start_offset_ms != null
                            ? `+${stage.start_offset_ms.toFixed(1)} ms`
                            : 'Inferred (Post-Prefill)'}
                        </span>
                        <span className="text-sky-300 font-semibold">
                          {stage.stage_id === 'kv_cache_transfer'
                            ? 'Scrape Window'
                            : stage.duration_ms != null
                              ? `${stage.duration_ms.toFixed(2)} ms`
                              : 'Milestone'}
                        </span>
                      </div>
                      <div className="flex items-center justify-between gap-1">
                        <span className="text-[10px] font-mono text-slate-400 truncate max-w-[110px]">
                          {stage.pod_name || stage.source}
                        </span>
                        <ObservationBadge provenance={stage.observation_kind} />
                      </div>
                    </div>
                  </button>
                );
              })}
            </div>

            {/* Selected Stage Detail Inspector */}
            {activeStage && (
              <div
                data-testid="selected-stage-inspector"
                className="rounded-lg border border-slate-700/80 bg-slate-950 p-3.5 space-y-2.5 text-xs"
              >
                <div className="flex flex-wrap items-center justify-between gap-2">
                  <div className="flex flex-wrap items-center gap-2">
                    <span className="rounded bg-sky-500/20 border border-sky-500/40 px-2 py-0.5 font-mono font-semibold text-sky-300">
                      Stage #{activeStage.index}: {activeStage.title}
                    </span>
                    <span
                      className={`rounded border px-2 py-0.5 font-mono text-[10px] uppercase ${formatStatusChip(
                        activeStage.status
                      )}`}
                    >
                      {activeStage.status}
                    </span>
                    <ObservationBadge provenance={activeStage.observation_kind} />
                  </div>
                  <div className="flex flex-wrap items-center gap-3 font-mono text-slate-300">
                    <span>
                      {activeStage.start_offset_ms != null
                        ? 'Start Offset:'
                        : 'Lifecycle Position:'}{' '}
                      <strong className="text-sky-300">
                        {activeStage.start_offset_ms != null
                          ? `+${activeStage.start_offset_ms.toFixed(2)} ms`
                          : 'Inferred (Between Prefill & Decode)'}
                      </strong>
                    </span>
                    <span>
                      Stage Duration:{' '}
                      <strong className="text-emerald-300">
                        {activeStage.stage_id === 'kv_cache_transfer'
                          ? 'Unavailable (Per-Request Span) / Scrape-Window Delta'
                          : activeStage.stage_id === 'request_completion'
                            ? `Milestone (E2E Summary: ${selectedRequest.e2e_latency_ms.toFixed(2)} ms)`
                            : activeStage.duration_ms != null
                              ? `${activeStage.duration_ms.toFixed(2)} ms`
                              : 'Point Milestone'}
                      </strong>
                    </span>
                  </div>
                </div>

                {activeStage.measurement_window && (
                  <div className="rounded border border-cyan-500/30 bg-cyan-950/20 px-2.5 py-1.5 font-mono text-[11px] text-cyan-200 flex flex-wrap items-center justify-between gap-2">
                    <span>
                      <strong>Measurement Scope:</strong> Prometheus Before/After
                      Scrape Window (no exact request-relative offset)
                    </span>
                    <span>
                      <strong>Capture Window:</strong>{' '}
                      {activeStage.measurement_window}
                    </span>
                  </div>
                )}

                <p className="text-slate-200 leading-relaxed">
                  {activeStage.summary}
                </p>

                {activeStage.unavailable_note && (
                  <div className="flex items-start gap-2 rounded border border-amber-500/30 bg-amber-950/20 px-2.5 py-1.5 text-[11px] text-amber-200">
                    <AlertTriangle className="h-3.5 w-3.5 text-amber-400 shrink-0 mt-0.5" />
                    <span>{activeStage.unavailable_note}</span>
                  </div>
                )}

                <div className="grid grid-cols-1 md:grid-cols-3 gap-2 font-mono text-[11px] pt-1">
                  <div className="rounded border border-slate-800 bg-slate-900/70 p-2">
                    <span className="text-slate-400 block">
                      Telemetry Source
                    </span>
                    <span className="text-slate-100">{activeStage.source}</span>
                  </div>
                  <div className="rounded border border-slate-800 bg-slate-900/70 p-2">
                    <span className="text-slate-400 block">
                      Worker Pod / Endpoint
                    </span>
                    <span className="text-amber-300">
                      {activeStage.pod_name || 'Control Plane'}
                      {activeStage.target_endpoint
                        ? ` (${activeStage.target_endpoint})`
                        : ''}
                    </span>
                  </div>
                  <div className="rounded border border-slate-800 bg-slate-900/70 p-2">
                    <span className="text-slate-400 block">
                      Kubernetes Node & Linked Spans
                    </span>
                    <span className="text-emerald-300">
                      {activeStage.node_name || 'system-pool'}
                      {activeStage.related_span_ids &&
                      activeStage.related_span_ids.length > 0
                        ? ` · ${activeStage.related_span_ids.length} span(s)`
                        : ''}
                    </span>
                  </div>
                </div>
              </div>
            )}
          </div>

          {/* 3. Dedicated KV-Cache Transfer & Decode Execution Cards */}
          <div className="grid grid-cols-1 lg:grid-cols-12 gap-6">
            {/* First-Class KV-Cache Transfer Detail Panel */}
            <div
              data-testid="timeline-nixl-stage-card"
              className="lg:col-span-6 rounded-xl border border-cyan-500/30 bg-slate-900/70 p-4 space-y-3.5 text-xs"
            >
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <h3 className="text-sm font-semibold text-cyan-300 flex items-center gap-2">
                    <Network className="h-4 w-4 text-cyan-400" />
                    Stage 7: KV-Cache Transfer Detail (NIXL over UCX)
                  </h3>
                  <p className="text-[11px] text-slate-400 mt-0.5">
                    First-class view of KV block movement from Prefill producer
                    to Decode consumer with strict measurement scope.
                  </p>
                </div>
                <div className="flex flex-wrap items-center gap-1.5 font-mono">
                  <span className="text-[11px] text-slate-400">
                    Per-Request Transfer Span:
                  </span>
                  <span data-testid="nixl-per-request-span-status">
                    <ObservationBadge provenance="unavailable" />
                  </span>
                  <span className="text-[11px] text-slate-400 ml-1">
                    Window Scope:
                  </span>
                  <ObservationBadge
                    provenance={selectedRequest.nixl_kv_transfer_provenance}
                  />
                </div>
              </div>

              {/* Source -> Destination Worker & Node Banner */}
              <div className="grid grid-cols-1 sm:grid-cols-2 gap-2.5 font-mono text-[11px]">
                <div className="rounded-lg border border-amber-500/30 bg-amber-950/15 p-2.5 space-y-1">
                  <div className="text-[10px] uppercase text-amber-300 font-semibold flex items-center justify-between">
                    <span>Source (kv_producer)</span>
                    <span>Port 5600</span>
                  </div>
                  <div className="text-slate-100 font-semibold truncate">
                    {selectedRequest.prefill_pod_name ||
                      'qwen25-pd-disagg-prefill-0'}
                  </div>
                  <div className="text-amber-300 truncate">
                    Node:{' '}
                    {selectedRequest.prefill_node_name || 'prefill-pool'}
                  </div>
                </div>

                <div className="rounded-lg border border-emerald-500/30 bg-emerald-950/15 p-2.5 space-y-1">
                  <div className="text-[10px] uppercase text-emerald-300 font-semibold flex items-center justify-between">
                    <span>Destination (kv_consumer)</span>
                    <span>Port 5600</span>
                  </div>
                  <div className="text-slate-100 font-semibold truncate">
                    {selectedRequest.decode_pod_name ||
                      'qwen25-pd-disagg-decode-0'}
                  </div>
                  <div className="text-emerald-300 truncate">
                    Node: {selectedRequest.decode_node_name || 'decode-pool'}
                  </div>
                </div>
              </div>

              {/* Scrape-Window Metrics Grid */}
              <div className="grid grid-cols-2 sm:grid-cols-3 gap-2 font-mono">
                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5">
                  <div className="text-[10px] text-slate-400">
                    Transfer Count (Window)
                  </div>
                  <div className="text-sm font-semibold text-cyan-300 mt-0.5">
                    +{selectedRequest.nixl_xfer_Delta_count} xfer(s)
                  </div>
                  <div className="text-[10px] text-slate-500">
                    vllm:nixl_xfer_time_seconds_count
                  </div>
                </div>

                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5">
                  <div className="text-[10px] text-slate-400">
                    Transferred Bytes (Window)
                  </div>
                  <div className="text-sm font-semibold text-emerald-300 mt-0.5">
                    {(selectedRequest.nixl_bytes_Delta / 1024).toFixed(1)} KiB (
                    {selectedRequest.nixl_bytes_Delta.toLocaleString()} B)
                  </div>
                  <div className="text-[10px] text-slate-500">
                    vllm:nixl_bytes_transferred_sum
                  </div>
                </div>

                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5">
                  <div className="text-[10px] text-slate-400">
                    Window Transfer Duration
                  </div>
                  <div className="text-sm font-semibold text-sky-300 mt-0.5">
                    {selectedRequest.nixl_xfer_Delta_time_ms.toFixed(2)} ms
                  </div>
                  <div className="text-[10px] text-slate-500">
                    vllm:nixl_xfer_time_seconds_sum
                  </div>
                </div>

                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5">
                  <div className="text-[10px] text-slate-400">
                    Post Descriptor Time
                  </div>
                  <div className="text-sm font-semibold text-indigo-300 mt-0.5">
                    {(selectedRequest.nixl_post_Delta_time_ms ?? 0).toFixed(2)}{' '}
                    ms
                  </div>
                  <div className="text-[10px] text-slate-500">
                    vllm:nixl_post_time_seconds_sum
                  </div>
                </div>

                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5">
                  <div className="text-[10px] text-slate-400">
                    Failed Transfers
                  </div>
                  <div className="text-sm font-semibold text-emerald-400 mt-0.5">
                    {selectedRequest.nixl_failed_Delta_count ?? 0}
                  </div>
                  <div className="text-[10px] text-slate-500">
                    vllm:nixl_num_failed_transfers_total
                  </div>
                </div>

                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5">
                  <div className="text-[10px] text-slate-400">
                    External Prefix Hits
                  </div>
                  <div className="text-sm font-semibold text-amber-300 mt-0.5">
                    +{selectedRequest.nixl_prefix_hits_Delta ?? 0} tokens
                  </div>
                  <div className="text-[10px] text-slate-500">
                    vllm:external_prefix_cache_hits_total
                  </div>
                </div>
              </div>

              {/* Transport, Scope & Provenance Metadata */}
              <div className="rounded-lg border border-cyan-500/20 bg-cyan-950/15 p-2.5 space-y-1.5 text-[11px]">
                <div className="flex flex-wrap items-center justify-between gap-2 font-mono">
                  <span className="text-cyan-200">
                    Connector:{' '}
                    <strong>
                      {selectedRequest.nixl_kv_connector ||
                        'NixlConnector (nixlv2)'}
                    </strong>{' '}
                    · Transport:{' '}
                    <strong>
                      {selectedRequest.nixl_transport_backend ||
                        'UCX TCP over Pod network (DRAM-to-DRAM)'}
                    </strong>
                  </span>
                  <span className="text-slate-400">
                    Status:{' '}
                    <strong className="text-emerald-300">
                      {selectedRequest.nixl_kv_transfer_status}
                    </strong>
                  </span>
                </div>
                <div className="grid grid-cols-1 sm:grid-cols-2 gap-1.5 font-mono text-[10px] pt-1 border-t border-cyan-500/20">
                  <div className="text-slate-300">
                    <span className="text-slate-400">Lifecycle Position: </span>
                    <strong className="text-cyan-300">
                      Inferred (Post-Prefill → Pre-Decode; no request-relative +ms)
                    </strong>
                  </div>
                  <div className="text-slate-300 sm:text-right">
                    <span className="text-slate-400">Scrape Capture Window: </span>
                    <strong className="text-sky-300">
                      {selectedRequest.nixl_captured_before_at &&
                      selectedRequest.nixl_captured_after_at
                        ? `${selectedRequest.nixl_captured_before_at} → ${selectedRequest.nixl_captured_after_at}`
                        : 'Before/After Request Scrape Window'}
                    </strong>
                  </div>
                </div>
                <p className="text-slate-300 leading-relaxed">
                  <strong className="text-cyan-300">
                    Measurement Scope & Provenance:
                  </strong>{' '}
                  vLLM instruments <code className="text-slate-100">NixlConnector</code>{' '}
                  via worker-level Prometheus histograms rather than per-request
                  OpenTelemetry spans. Per-request transfer span remains{' '}
                  <code className="text-slate-100">unavailable</code>; the{' '}
                  <strong className="text-cyan-300">
                    {selectedRequest.nixl_xfer_Delta_count} transfer(s)
                  </strong>{' '}
                  moving{' '}
                  <strong className="text-emerald-300">
                    {(selectedRequest.nixl_bytes_Delta / 1024).toFixed(1)} KiB
                  </strong>{' '}
                  (window cumulative transfer time{' '}
                  <strong className="text-sky-300">
                    {selectedRequest.nixl_xfer_Delta_time_ms.toFixed(2)} ms
                  </strong>
                  ) are before/after scrape-window{' '}
                  <code className="text-slate-100">aggregate</code> deltas from{' '}
                  <code className="text-slate-100">
                    {selectedRequest.nixl_source ||
                      'decode-vllm (:8200/metrics) & prefill-vllm (:8000/metrics)'}
                  </code>
                  .
                </p>
              </div>
            </div>

            {/* Explicit Decode Execution & Token Streaming Card */}
            <div
              data-testid="timeline-decode-execution-card"
              className="lg:col-span-6 rounded-xl border border-emerald-500/30 bg-slate-900/70 p-4 space-y-3.5 text-xs"
            >
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <h3 className="text-sm font-semibold text-emerald-300 flex items-center gap-2">
                    <Cpu className="h-4 w-4 text-emerald-400" />
                    Stages 8–10: Decode Execution & Token Streaming
                  </h3>
                  <p className="text-[11px] text-slate-400 mt-0.5">
                    Independent Decode worker execution on{' '}
                    <code className="text-emerald-300">
                      {selectedRequest.decode_node_name || 'decode-pool'}
                    </code>{' '}
                    measured via sidecar spans and Observer SSE token arrivals.
                  </p>
                </div>
                <div className="flex items-center gap-1.5">
                  <ObservationBadge provenance={selectedRequest.ttft_provenance} />
                  <ObservationBadge provenance={selectedRequest.itl_provenance} />
                </div>
              </div>

              {/* Decode Worker Identity & Separation Proof */}
              <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5 font-mono text-[11px] flex flex-wrap items-center justify-between gap-2">
                <div className="space-y-0.5">
                  <div className="flex items-center gap-1.5 text-emerald-400 font-semibold">
                    <CheckCircle2 className="h-3.5 w-3.5" />
                    <span>
                      Decode Worker:{' '}
                      {selectedRequest.decode_pod_name ||
                        'qwen25-pd-disagg-decode-0'}
                    </span>
                  </div>
                  <div className="text-slate-400">
                    Node:{' '}
                    <span className="text-emerald-300">
                      {selectedRequest.decode_node_name || 'decode-pool'}
                    </span>{' '}
                    (Distinct from Prefill Node{' '}
                    <span className="text-amber-300">
                      {selectedRequest.prefill_node_name || 'prefill-pool'}
                    </span>
                    )
                  </div>
                </div>
                <span className="rounded bg-emerald-500/15 border border-emerald-500/30 px-2 py-1 text-emerald-300">
                  {selectedRequest.tokens_per_second.toFixed(1)} tok/s
                </span>
              </div>

              {/* Decode Execution & Streaming Metrics Grid */}
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-2 font-mono">
                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5">
                  <div className="text-[10px] text-slate-400">
                    True TTFT (1st Token)
                  </div>
                  <div className="text-sm font-semibold text-sky-300 mt-0.5">
                    {selectedRequest.ttft_ms.toFixed(2)} ms
                  </div>
                  <div className="text-[10px] text-slate-500">
                    Observer SSE (measured)
                  </div>
                </div>

                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5">
                  <div className="text-[10px] text-slate-400">
                    Decode Stream Window
                  </div>
                  <div className="text-sm font-semibold text-teal-300 mt-0.5">
                    {phaseBreakdown.streamingMs.toFixed(2)} ms
                  </div>
                  <div className="text-[10px] text-slate-500">
                    {selectedRequest.decode_duration_ms != null
                      ? `Sidecar span: ${selectedRequest.decode_duration_ms.toFixed(1)} ms`
                      : 'Post-TTFT SSE stream'}
                  </div>
                </div>

                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5">
                  <div className="text-[10px] text-slate-400">
                    Mean / p95 ITL
                  </div>
                  <div className="text-sm font-semibold text-emerald-300 mt-0.5">
                    {selectedRequest.mean_itl_ms.toFixed(2)} /{' '}
                    {selectedRequest.p95_itl_ms.toFixed(2)} ms
                  </div>
                  <div className="text-[10px] text-slate-500">
                    Derived from {selectedRequest.output_tokens} tokens
                  </div>
                </div>

                <div className="rounded-lg border border-slate-800 bg-slate-950 p-2.5">
                  <div className="text-[10px] text-slate-400">TPOT</div>
                  <div className="text-sm font-semibold text-amber-300 mt-0.5">
                    {selectedRequest.tpot_ms.toFixed(2)} ms
                  </div>
                  <div className="text-[10px] text-slate-500">
                    Time per output token
                  </div>
                </div>
              </div>

              {/* Inter-Token Latency Bar Distribution */}
              <div className="rounded-lg border border-slate-800 bg-slate-950 p-3 space-y-2">
                <div className="flex items-center justify-between text-[11px] text-slate-400 font-mono">
                  <span className="flex items-center gap-1.5">
                    <Activity className="h-3.5 w-3.5 text-emerald-400" />
                    Inter-Token Arrival Distribution ({
                      (selectedRequest.itl_series_ms ?? []).length
                    }{' '}
                    intervals)
                  </span>
                  <span>
                    Output Tokens:{' '}
                    <strong className="text-slate-200">
                      {selectedRequest.output_tokens}
                    </strong>
                  </span>
                </div>
                <div className="flex items-end gap-1 h-16 overflow-x-auto pb-1">
                  {(selectedRequest.itl_series_ms ?? []).length === 0 ? (
                    <span className="text-xs text-slate-500">
                      Single-token or non-streaming response
                    </span>
                  ) : (
                    (selectedRequest.itl_series_ms ?? []).map((val, i) => {
                      const maxVal = Math.max(
                        ...(selectedRequest.itl_series_ms ?? [1]),
                        1
                      );
                      const heightPct = Math.max(14, (val / maxVal) * 100);
                      return (
                        <div
                          key={i}
                          style={{ height: `${heightPct}%` }}
                          title={`Token #${i + 2}: ${val.toFixed(2)} ms`}
                          className="w-2 shrink-0 rounded-t bg-emerald-500/80 hover:bg-emerald-400"
                        />
                      );
                    })
                  )}
                </div>
              </div>

              {/* Native <details> Collapsible Per-Token Event Inspector (modern-web-guidance: search-hidden-content) */}
              <details
                data-testid="collapsible-token-stream"
                className="rounded-lg border border-slate-800 bg-slate-950 px-3 py-2 text-xs group"
              >
                <summary className="cursor-pointer font-mono text-slate-200 flex items-center justify-between gap-2 select-none">
                  <span className="flex items-center gap-1.5">
                    <ChevronRight className="h-3.5 w-3.5 text-emerald-400 transition-transform group-open:rotate-90" />
                    <span>
                      Inspect Individual Streamed Token Events (
                      {tokenEvents.length > 0
                        ? `${tokenEvents.length} token chunks`
                        : `${(selectedRequest.itl_series_ms ?? []).length} intervals`}
                      )
                    </span>
                  </span>
                  <span className="text-[11px] text-slate-400">
                    Observer-side SSE measurements (searchable via Find-in-Page)
                  </span>
                </summary>
                <div className="mt-2.5 max-h-48 overflow-y-auto divide-y divide-slate-800/70 font-mono text-[11px] pr-1">
                  {tokenEvents.length > 0
                    ? tokenEvents.map((ev, idx) => (
                        <div
                          key={`tok-${idx}`}
                          data-testid={`lifecycle-event-${ev.type}`}
                          className="py-1.5 flex items-center justify-between gap-2 text-slate-300"
                        >
                          <span>
                            Token #{idx + 2} · {ev.message}
                          </span>
                          <span className="text-emerald-300 shrink-0">
                            +{(ev.elapsed_ms ?? 0).toFixed(1)} ms
                            {ev.stage_duration_ms != null
                              ? ` (ITL ${ev.stage_duration_ms.toFixed(2)} ms)`
                              : ''}
                          </span>
                        </div>
                      ))
                    : (selectedRequest.itl_series_ms ?? []).map((itl, idx) => (
                        <div
                          key={`itl-${idx}`}
                          className="py-1.5 flex items-center justify-between gap-2 text-slate-300"
                        >
                          <span>
                            Token #{idx + 2} streamed from{' '}
                            {selectedRequest.decode_pod_name}
                          </span>
                          <span className="text-emerald-300 shrink-0">
                            ITL {itl.toFixed(2)} ms
                          </span>
                        </div>
                      ))}
                </div>
              </details>
            </div>
          </div>

          {/* 4. Chronological Lifecycle Waterfall & Hierarchical OpenTelemetry Trace Spans */}
          <div className="grid grid-cols-1 lg:grid-cols-12 gap-6">
            {/* Left Column: Chronological Lifecycle Waterfall */}
            <div className="lg:col-span-6 rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-3.5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <h3 className="text-sm font-semibold text-slate-100 flex items-center gap-2">
                    <GitCommitHorizontal className="h-4 w-4 text-emerald-400" />
                    Chronological P/D Lifecycle Waterfall
                  </h3>
                  <p className="text-xs text-slate-400 mt-0.5">
                    Normalized against request start (t0 = 0 ms). Distinguishes
                    event occurrence timestamps (@ +ms), span execution windows
                    (span: +start → +end · dur), and scrape-window NIXL transfer
                    evidence.
                  </p>
                </div>
                <span className="text-xs font-mono text-slate-400">
                  {milestoneEvents.length} milestones · {tokenEvents.length}{' '}
                  token events
                </span>
              </div>

              <div
                data-testid="request-lifecycle-waterfall"
                className="space-y-2 max-h-[520px] overflow-y-auto pr-1"
              >
                {milestoneEvents.map((ev, idx) => {
                  const totalE2E = Math.max(selectedRequest.e2e_latency_ms, 1);
                  const isKvTransfer =
                    ev.type === 'kv_transfer_observed' || ev.elapsed_ms == null;
                  const isTerminalCompletion =
                    ev.type === 'request_completed' ||
                    ev.type === 'request_cancelled' ||
                    ev.type === 'request_failed';
                  const durMs =
                    !isKvTransfer && !isTerminalCompletion
                      ? (ev.stage_duration_ms ?? 0)
                      : 0;
                  const isMilestone = !isKvTransfer && durMs <= 0;

                  const eventElapsed = ev.elapsed_ms ?? 0;
                  const spanStartMs =
                    !isKvTransfer && durMs > 0
                      ? ev.span_start_ms != null
                        ? ev.span_start_ms
                        : Math.max(0, eventElapsed - durMs)
                      : eventElapsed;
                  const spanEndMs = spanStartMs + durMs;

                  const inferredStartMs =
                    phaseBreakdown.routingMs + phaseBreakdown.prefillMs;
                  const startPct = isKvTransfer
                    ? Math.min(
                        88,
                        Math.max(0, (inferredStartMs / totalE2E) * 100)
                      )
                    : Math.min(
                        94,
                        Math.max(0, (spanStartMs / totalE2E) * 100)
                      );
                  const widthPct = isKvTransfer
                    ? Math.min(
                        100 - startPct,
                        Math.max(
                          6,
                          (Math.max(phaseBreakdown.handoffMs, 1) / totalE2E) *
                            100
                        )
                      )
                    : durMs > 0
                      ? Math.min(
                          100 - startPct,
                          Math.max(3, (durMs / totalE2E) * 100)
                        )
                      : 2.5;

                  const semanticLabel =
                    EVENT_SEMANTIC_LABELS[ev.type] ?? ev.type;
                  const capturedBefore = String(
                    ev.metadata?.captured_before_at ??
                      selectedRequest.nixl_captured_before_at ??
                      ''
                  );
                  const capturedAfter = String(
                    ev.metadata?.captured_after_at ??
                      selectedRequest.nixl_captured_after_at ??
                      ''
                  );

                  return (
                    <div
                      key={`${ev.type}-${idx}`}
                      data-testid={`lifecycle-event-${ev.type}`}
                      className={`rounded-lg border p-3 text-xs space-y-1.5 ${
                        isKvTransfer
                          ? 'border-cyan-500/40 bg-cyan-950/15'
                          : 'border-slate-800 bg-slate-950'
                      }`}
                    >
                      <div className="flex flex-wrap items-center justify-between gap-2">
                        <div className="flex flex-wrap items-center gap-2 font-mono">
                          {isKvTransfer ? (
                            <>
                              <span
                                data-testid="kv-transfer-inferred-badge"
                                className="rounded border border-cyan-500/40 bg-cyan-500/15 px-1.5 py-0.5 text-[11px] text-cyan-200"
                              >
                                Inferred Position (Post-Prefill)
                              </span>
                              <span className="rounded border border-purple-500/40 bg-purple-500/15 px-1.5 py-0.5 text-[11px] text-purple-200">
                                Scope: Scrape-Window Delta
                              </span>
                            </>
                          ) : (
                            <>
                              <span
                                title="Event occurrence offset relative to request start (t0)"
                                className="rounded bg-slate-800 px-1.5 py-0.5 text-[11px] text-sky-300"
                              >
                                @ +{eventElapsed.toFixed(2)} ms
                              </span>
                              {durMs > 0 ? (
                                <span
                                  title="Correlated span start, end, and duration"
                                  className="rounded bg-emerald-500/15 border border-emerald-500/30 px-1.5 py-0.5 text-[11px] text-emerald-300"
                                >
                                  span: +{spanStartMs.toFixed(2)} → +
                                  {spanEndMs.toFixed(2)} ms (dur:{' '}
                                  {durMs.toFixed(2)} ms)
                                </span>
                              ) : (
                                <span className="rounded bg-slate-800/80 border border-slate-700 px-1.5 py-0.5 text-[10px] text-slate-300">
                                  {isTerminalCompletion
                                    ? `Milestone · E2E Summary: ${selectedRequest.e2e_latency_ms.toFixed(2)} ms`
                                    : 'Milestone'}
                                </span>
                              )}
                            </>
                          )}
                          <span className="font-semibold text-slate-100">
                            {ev.type}
                          </span>
                          <span className="text-[11px] text-slate-400">
                            ({semanticLabel})
                          </span>
                          {ev.component && (
                            <span className="text-[10px] text-slate-400">
                              [{ev.component}]
                            </span>
                          )}
                        </div>
                        <ObservationBadge provenance={ev.provenance} />
                      </div>

                      {/* Relative Timeline Bar or Milestone Marker */}
                      <div className="relative h-1.5 w-full rounded-full bg-slate-800/90 overflow-hidden">
                        <div
                          style={{
                            marginLeft: `${startPct}%`,
                            width: `${widthPct}%`,
                          }}
                          className={`h-full rounded-full ${
                            isKvTransfer
                              ? 'border border-dashed border-cyan-300 bg-cyan-400/40'
                              : isMilestone
                                ? 'bg-amber-300'
                                : 'bg-sky-400'
                          }`}
                        />
                      </div>

                      <p className="text-slate-300">{ev.message}</p>

                      {isKvTransfer && (capturedBefore || capturedAfter) && (
                        <div className="text-[10px] font-mono text-cyan-200/90">
                          Prometheus Scrape Capture Window:{' '}
                          {capturedBefore || 't_before'} →{' '}
                          {capturedAfter || 't_after'} (no per-request OTel
                          transfer span)
                        </div>
                      )}

                      {(ev.prefill_node || ev.decode_node) && (
                        <div className="flex flex-wrap items-center gap-2 text-[11px] font-mono text-slate-400">
                          {ev.prefill_node && (
                            <span>
                              Prefill: {ev.prefill_pod} ({ev.prefill_node})
                            </span>
                          )}
                          {ev.decode_node && (
                            <>
                              <ArrowRight className="h-3 w-3 text-slate-500" />
                              <span>
                                Decode: {ev.decode_pod} ({ev.decode_node})
                              </span>
                            </>
                          )}
                        </div>
                      )}
                    </div>
                  );
                })}

                {tokenEvents.length > 0 && (
                  <details className="rounded-lg border border-teal-500/30 bg-teal-950/15 p-3 text-xs group">
                    <summary className="cursor-pointer font-mono text-teal-300 flex items-center justify-between gap-2 select-none">
                      <span className="flex items-center gap-1.5 font-semibold">
                        <ChevronRight className="h-3.5 w-3.5 transition-transform group-open:rotate-90" />
                        Grouped Decode Token Events ({tokenEvents.length}{' '}
                        streamed tokens)
                      </span>
                      <span className="text-[11px] text-slate-300">
                        Mean ITL: {selectedRequest.mean_itl_ms.toFixed(2)} ms ·
                        Expand to view all
                      </span>
                    </summary>
                    <div className="mt-2 space-y-1.5 max-h-56 overflow-y-auto pr-1 font-mono text-[11px]">
                      {tokenEvents.map((ev, idx) => (
                        <div
                          key={`wf-tok-${idx}`}
                          className="rounded border border-slate-800 bg-slate-950 px-2.5 py-1.5 flex items-center justify-between gap-2"
                        >
                          <span className="text-slate-300">{ev.message}</span>
                          <span className="text-teal-300 shrink-0">
                            +{(ev.elapsed_ms ?? 0).toFixed(1)} ms
                            {ev.stage_duration_ms != null
                              ? ` (${ev.stage_duration_ms.toFixed(2)} ms)`
                              : ''}
                          </span>
                        </div>
                      ))}
                    </div>
                  </details>
                )}
              </div>
            </div>

            {/* Right Column: Hierarchical Distributed OpenTelemetry Trace Explorer */}
            <div className="lg:col-span-6 rounded-xl border border-slate-800 bg-slate-900/60 p-4 space-y-3.5">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <div>
                  <h3 className="text-sm font-semibold text-slate-100 flex items-center gap-2">
                    <Layers className="h-4 w-4 text-indigo-400" />
                    Distributed OpenTelemetry Trace Spans (
                    {(traceData?.spans ?? []).length})
                  </h3>
                  <p className="text-xs text-slate-400 mt-0.5 font-mono">
                    Request: <span className="text-sky-300">{selectedRequest.request_id}</span>{' '}
                    · Trace: <span className="text-indigo-300">{selectedRequest.trace_id || 'n/a'}</span>
                  </p>
                </div>
                <div className="flex items-center gap-2">
                  <div className="flex rounded-lg border border-slate-800 bg-slate-950 p-0.5 text-[11px] font-mono">
                    <button
                      type="button"
                      onClick={() => setSpanFilter('all')}
                      className={`rounded px-2 py-0.5 transition ${
                        spanFilter === 'all'
                          ? 'bg-indigo-500/25 text-indigo-200'
                          : 'text-slate-400 hover:text-slate-200'
                      }`}
                    >
                      All Spans ({(traceData?.spans ?? []).length})
                    </button>
                    <button
                      type="button"
                      onClick={() => setSpanFilter('stage')}
                      className={`rounded px-2 py-0.5 transition ${
                        spanFilter === 'stage'
                          ? 'bg-sky-500/25 text-sky-200'
                          : 'text-slate-400 hover:text-slate-200'
                      }`}
                    >
                      Stage Linked (
                      {(activeStage?.related_span_ids ?? []).length})
                    </button>
                  </div>
                  {traceData && (
                    <ObservationBadge provenance={traceData.provenance} />
                  )}
                </div>
              </div>

              {/* Instrumentation Coverage Disclosure Note */}
              <div className="flex items-start gap-2 rounded-lg border border-slate-800 bg-slate-950 p-2.5 text-[11px] text-slate-300">
                <Info className="h-3.5 w-3.5 text-sky-400 shrink-0 mt-0.5" />
                <div>
                  <strong className="text-slate-100">
                    Native OTel Span Coverage:
                  </strong>{' '}
                  Spans are emitted by{' '}
                  <code className="text-indigo-300">pd-observer-api</code>,{' '}
                  <code className="text-indigo-300">llm-d-router/epp</code>, and{' '}
                  <code className="text-indigo-300">llm-d-disagg-sidecar</code>.
                  Because vLLM model servers and NIXL do not emit native OTel
                  spans, remote prefill and local decode HTTP calls are captured
                  via <code className="text-slate-100">llm-d-disagg-sidecar</code>{' '}
                  spans, token arrivals via Observer SSE measurements, and NIXL
                  KV transfers via Prometheus scrape-window counters. Click any
                  span row to inspect its attributes.
                </div>
              </div>

              {loadingTrace ? (
                <div className="py-6 text-center text-xs text-slate-400">
                  Loading correlated OpenTelemetry trace spans...
                </div>
              ) : (
                <div
                  tabIndex={0}
                  role="region"
                  aria-label="Distributed OpenTelemetry Trace Spans"
                  className="table-scroll max-h-[420px]"
                >
                  <table
                    data-testid="trace-spans-table"
                    className="data-table text-xs font-mono"
                  >
                    <thead>
                      <tr className="border-b border-slate-800 text-left text-slate-400">
                        <th scope="col" className="py-1.5 pr-2">Service / Pod</th>
                        <th scope="col" className="py-1.5 px-2">Operation & Hierarchy</th>
                        <th scope="col" className="py-1.5 px-2">Start / Timeline</th>
                        <th scope="col" className="py-1.5 px-2">Duration</th>
                        <th scope="col" className="py-1.5 pl-2">Provenance</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-slate-800/60">
                      {primarySpans.map((span) => {
                        const depth = spanDepthMap.get(span.span_id) ?? 0;
                        const isExpanded = Boolean(
                          expandedSpanIds[span.span_id]
                        );
                        const isStageHighlighted = Boolean(
                          activeStage?.related_span_ids?.includes(span.span_id)
                        );
                        const startOff = span.start_offset_ms ?? 0;
                        const leftPct = Math.min(
                          90,
                          Math.max(0, (startOff / maxTraceEndMs) * 100)
                        );
                        const widthPct = Math.min(
                          100 - leftPct,
                          Math.max(4, (span.duration_ms / maxTraceEndMs) * 100)
                        );
                        const attrEntries = Object.entries(
                          span.attributes ?? span.tags ?? {}
                        );

                        return (
                          <React.Fragment key={span.span_id}>
                            <tr
                              data-testid={`trace-span-row-${span.span_id}`}
                              onClick={() => toggleSpanExpand(span.span_id)}
                              className={`cursor-pointer transition ${
                                isStageHighlighted
                                  ? 'bg-sky-500/15 hover:bg-sky-500/20'
                                  : 'hover:bg-slate-800/60'
                              }`}
                            >
                              <td className="py-2 pr-2 align-top">
                                <div className="text-indigo-300 font-semibold">
                                  {span.service_name}
                                </div>
                                {span.pod_name && (
                                  <div className="text-[10px] text-slate-400 truncate max-w-[150px]">
                                    {span.pod_name}
                                  </div>
                                )}
                              </td>
                              <td className="py-2 px-2 align-top">
                                <div
                                  style={{ paddingLeft: `${depth * 12}px` }}
                                  className="flex items-center gap-1 text-slate-100"
                                >
                                  {isExpanded ? (
                                    <ChevronDown className="h-3.5 w-3.5 text-sky-400 shrink-0" />
                                  ) : (
                                    <ChevronRight className="h-3.5 w-3.5 text-slate-400 shrink-0" />
                                  )}
                                  <span>{span.operation_name}</span>
                                </div>
                                {span.parent_span_id && (
                                  <div
                                    style={{
                                      paddingLeft: `${depth * 12 + 16}px`,
                                    }}
                                    className="text-[10px] text-slate-500"
                                  >
                                    parent: {span.parent_span_id.slice(0, 8)}
                                  </div>
                                )}
                              </td>
                              <td className="py-2 px-2 align-top min-w-[110px]">
                                <div className="text-[10px] text-slate-400 mb-1">
                                  +{startOff.toFixed(2)} ms
                                </div>
                                <div className="h-1.5 w-full rounded-full bg-slate-800 overflow-hidden">
                                  <div
                                    style={{
                                      marginLeft: `${leftPct}%`,
                                      width: `${widthPct}%`,
                                    }}
                                    className={`h-full rounded-full ${
                                      span.role === 'prefill'
                                        ? 'bg-amber-400'
                                        : span.role === 'decode' ||
                                            span.role === 'decode-sidecar'
                                          ? 'bg-emerald-400'
                                          : 'bg-indigo-400'
                                    }`}
                                  />
                                </div>
                              </td>
                              <td className="py-2 px-2 align-top text-sky-300 font-semibold">
                                {span.duration_ms.toFixed(2)} ms
                              </td>
                              <td className="py-2 pl-2 align-top">
                                <ObservationBadge
                                  provenance={span.provenance}
                                />
                              </td>
                            </tr>
                            {isExpanded && (
                              <tr
                                data-testid={`trace-span-attrs-${span.span_id}`}
                                className="bg-slate-950/90"
                              >
                                <td colSpan={5} className="p-3">
                                  <div className="space-y-2 text-[11px] font-mono">
                                    <div className="flex flex-wrap items-center justify-between gap-2 text-slate-400 border-b border-slate-800 pb-1.5">
                                      <span>
                                        Span ID:{' '}
                                        <strong className="text-slate-200">
                                          {span.span_id}
                                        </strong>
                                        {span.parent_span_id
                                          ? ` · Parent: ${span.parent_span_id}`
                                          : ' (Root Span)'}
                                      </span>
                                      {span.node_name && (
                                        <span className="text-emerald-300">
                                          Node: {span.node_name}
                                        </span>
                                      )}
                                    </div>
                                    {attrEntries.length === 0 ? (
                                      <div className="text-slate-500">
                                        No extra attributes recorded on this
                                        span.
                                      </div>
                                    ) : (
                                      <div className="grid grid-cols-1 sm:grid-cols-2 gap-1.5">
                                        {attrEntries.map(([k, v]) => (
                                          <div
                                            key={k}
                                            className="rounded border border-slate-800/80 bg-slate-900/60 px-2 py-1 flex items-center justify-between gap-2"
                                          >
                                            <span className="text-slate-400 truncate">
                                              {k}
                                            </span>
                                            <span className="text-sky-200 truncate">
                                              {typeof v === 'string'
                                                ? v
                                                : JSON.stringify(v)}
                                            </span>
                                          </div>
                                        ))}
                                      </div>
                                    )}
                                  </div>
                                </td>
                              </tr>
                            )}
                          </React.Fragment>
                        );
                      })}
                    </tbody>
                  </table>
                </div>
              )}

              {/* Collapsible EPP Scheduler Profile Sub-Spans Group */}
              {schedulerSubSpans.length > 0 && (
                <details
                  data-testid="collapsible-epp-scheduler-spans"
                  className="rounded-lg border border-indigo-500/30 bg-indigo-950/15 px-3 py-2 text-xs group"
                >
                  <summary className="cursor-pointer font-mono text-indigo-200 flex items-center justify-between gap-2 select-none">
                    <span className="flex items-center gap-1.5 font-semibold">
                      <Server className="h-3.5 w-3.5 text-indigo-400" />
                      <span>
                        EPP Scheduler Filter / Scorer / Picker Sub-Spans (
                        {schedulerSubSpans.length} grouped spans)
                      </span>
                    </span>
                    <span className="text-[11px] text-slate-400">
                      Expand to inspect low-level filter & scorer spans
                    </span>
                  </summary>
                  <div className="mt-2.5 max-h-56 overflow-y-auto divide-y divide-slate-800/70 font-mono text-[11px] pr-1">
                    {schedulerSubSpans.map((sp) => (
                      <div key={sp.span_id} className="py-2 space-y-1">
                        <div className="flex items-center justify-between gap-2">
                          <span className="text-indigo-300 font-semibold">
                            {sp.operation_name}{' '}
                            <span className="text-slate-500 font-normal">
                              (span: {sp.span_id.slice(0, 8)})
                            </span>
                          </span>
                          <span className="text-sky-300">
                            +{ (sp.start_offset_ms ?? 0).toFixed(2) } ms ·{' '}
                            {sp.duration_ms.toFixed(3)} ms
                          </span>
                        </div>
                        {sp.attributes &&
                          Object.keys(sp.attributes).length > 0 && (
                            <div className="flex flex-wrap gap-1.5 text-[10px] text-slate-400">
                              {Object.entries(sp.attributes)
                                .filter(([k]) => k.startsWith('llm_d.'))
                                .map(([k, v]) => (
                                  <span
                                    key={k}
                                    className="rounded bg-slate-900 px-1.5 py-0.5 text-slate-300"
                                  >
                                    {k.replace('llm_d.epp.', '')}:{' '}
                                    {typeof v === 'string'
                                      ? v
                                      : JSON.stringify(v)}
                                  </span>
                                ))}
                            </div>
                          )}
                      </div>
                    ))}
                  </div>
                </details>
              )}

              {traceData?.note && (
                <p className="text-[11px] text-slate-400 italic">
                  {traceData.note}
                </p>
              )}
            </div>
          </div>
        </>
      )}
    </div>
  );
};
