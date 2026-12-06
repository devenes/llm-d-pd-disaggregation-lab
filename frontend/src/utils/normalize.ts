import type {
  ConfigSnapshot,
  TopologySnapshot,
  MetricsSnapshot,
  RequestRecord,
  TraceResponse,
  BenchmarkSummary,
  ObservationProvenance,
  LifecycleEventType,
  LifecycleStage,
} from '../types/pd';

export function normalizeConfig(raw: any): ConfigSnapshot {
  if (!raw || typeof raw !== 'object') {
    return {
      execution_mode: 'live',
      namespace: 'llm-d-pd-lab',
      model_id: 'Qwen/Qwen2.5-0.5B-Instruct',
      disaggregated_set_name: 'qwen25-pd-disagg',
      gateway_url: '',
      prometheus_url: '',
      jaeger_query_url: '',
      redact_prompts: true,
    };
  }
  const execMode =
    typeof raw.execution_mode === 'string' && raw.execution_mode
      ? raw.execution_mode
      : raw.mock_mode
        ? 'simulated'
        : 'live';
  return {
    execution_mode: execMode,
    namespace: raw.namespace ?? 'llm-d-pd-lab',
    model_id: raw.model_id ?? raw.default_model ?? 'Qwen/Qwen2.5-0.5B-Instruct',
    disaggregated_set_name: raw.disaggregated_set_name ?? 'qwen25-pd-disagg',
    gateway_url: raw.gateway_url ?? raw.upstream_url ?? '',
    prometheus_url: raw.prometheus_url ?? '',
    jaeger_query_url: raw.jaeger_query_url ?? '',
    redact_prompts: Boolean(raw.redact_prompts ?? true),
  };
}

export function normalizeTopology(raw: any): TopologySnapshot {
  if (!raw) {
    throw new Error('empty topology');
  }
  // If already in normalized shape
  if (raw.node_separation && Array.isArray(raw.pods)) {
    return raw as TopologySnapshot;
  }

  const execMode = raw.mock_mode ? 'simulated' : raw.execution_mode ?? 'live';
  const prov: ObservationProvenance =
    raw.observation_kind ?? (raw.mock_mode ? 'simulated' : 'observed');

  const pods = (raw.worker_pods ?? raw.pods ?? []).map((p: any) => ({
    name: p.name ?? '',
    namespace: raw.namespace ?? 'llm-d-pd-lab',
    role: p.role ?? 'app',
    node_name: p.node_name ?? '',
    pod_ip: p.pod_ip ?? '',
    phase: p.phase ?? 'Running',
    ready: Boolean(p.ready),
    containers: Array.isArray(p.containers) ? p.containers : [],
  }));

  const nodes = (raw.nodes ?? []).map((n: any) => ({
    name: n.name ?? '',
    zone: n.zone ?? 'us-west4-a',
    instance_type: n.instance_type ?? '',
    workload_pool:
      n.workload_pool ||
      (n.pd_role ? `${n.pd_role}-pool` : ''),
    pd_role: n.pd_role ?? '',
    ready: Boolean(n.ready),
  }));

  const placement = raw.placement ?? {};
  const prefillNodes = placement.prefill_node
    ? [placement.prefill_node]
    : nodes
        .filter((n: any) => n.pd_role === 'prefill')
        .map((n: any) => n.name);
  const decodeNodes = placement.decode_node
    ? [placement.decode_node]
    : nodes
        .filter((n: any) => n.pd_role === 'decode')
        .map((n: any) => n.name);

  return {
    timestamp: raw.collected_at ?? raw.timestamp ?? new Date().toISOString(),
    execution_mode: execMode,
    namespace: raw.namespace ?? 'llm-d-pd-lab',
    model_id: raw.model_id ?? 'Qwen/Qwen2.5-0.5B-Instruct',
    provenance: prov,
    disaggregated_set: {
      name: raw.disaggregated_set?.name ?? 'qwen25-pd-disagg',
      namespace: raw.disaggregated_set?.namespace ?? 'llm-d-pd-lab',
      api_version:
        raw.disaggregated_set?.api_version ?? 'disaggregatedset.x-k8s.io/v1',
      roles: Array.isArray(raw.disaggregated_set?.roles)
        ? raw.disaggregated_set.roles.map((r: any) =>
            typeof r === 'string'
              ? { name: r, replicas: 1, ready_replicas: 1 }
              : r
          )
        : [
            { name: 'prefill', replicas: 1, ready_replicas: 1 },
            { name: 'decode', replicas: 1, ready_replicas: 1 },
          ],
      ready: Boolean(raw.disaggregated_set?.ready ?? true),
    },
    leader_worker_sets: (raw.leader_worker_sets ?? []).map((l: any) => ({
      name: l.name ?? '',
      namespace: raw.namespace ?? 'llm-d-pd-lab',
      role: l.role ?? '',
      replicas: Number(l.replicas ?? 1),
      ready_replicas: Number(l.ready_replicas ?? 1),
      size: Number(l.size ?? 1),
    })),
    pods,
    nodes,
    node_separation: {
      verified_separate_nodes: Boolean(
        placement.distinct_nodes_verified ??
          (prefillNodes.length > 0 &&
            decodeNodes.length > 0 &&
            prefillNodes[0] !== decodeNodes[0])
      ),
      prefill_nodes: prefillNodes,
      decode_nodes: decodeNodes,
      explanation:
        placement.explanation ??
        'Prefill and Decode pods scheduled onto distinct Kubernetes node pools.',
      provenance: placement.observation_kind ?? prov,
    },
  };
}

export function normalizeMetrics(raw: any): MetricsSnapshot {
  if (raw && raw.prefill && raw.decode) {
    return raw as MetricsSnapshot;
  }
  const nixl = raw?.nixl ?? {};
  const execMode = raw?.mock_mode ? 'simulated' : 'live';
  const prov: ObservationProvenance =
    nixl.observation_kind ??
    raw?.observation_scope ??
    (raw?.mock_mode ? 'simulated' : 'aggregate');

  const seriesByName = new Map<string, number | null>();
  if (Array.isArray(raw?.series)) {
    for (const s of raw.series) {
      if (s && typeof s.name === 'string') {
        seriesByName.set(
          s.name,
          typeof s.value === 'number' && Number.isFinite(s.value)
            ? s.value
            : null
        );
      }
    }
  }
  const seriesNum = (name: string, fallback = 0): number => {
    const v = seriesByName.get(name);
    return v != null ? v : fallback;
  };
  const seriesNullable = (name: string): number | null => {
    const v = seriesByName.get(name);
    return v != null ? v : null;
  };

  const xferCount = Number(nixl.transfer_count_total ?? 0);
  const bytesTotal = Number(nixl.bytes_transferred_total ?? 0);
  const xferSumSec = Number(nixl.xfer_time_seconds_sum ?? 0);
  const meanXferMs = Number(nixl.mean_xfer_time_ms ?? 0);
  const postSumSec = Number(nixl.post_time_seconds_sum ?? 0);
  const failed = Number(nixl.failed_transfers_total ?? 0);
  const expired = Number(nixl.expired_reqs_total ?? 0);
  const extHits = Number(nixl.external_prefix_cache_hits_total ?? 0);
  const extQueries = Number(nixl.external_prefix_cache_queries_total ?? 0);
  const eppReqs = seriesNum('llm_d_epp_request_total', xferCount);

  return {
    timestamp: raw?.collected_at ?? new Date().toISOString(),
    execution_mode: execMode,
    provenance: prov,
    prefill: {
      role: 'prefill',
      nixl_xfer_time_count: 0,
      nixl_xfer_time_sum_seconds: 0,
      nixl_mean_xfer_time_ms: meanXferMs,
      nixl_post_time_count: 0,
      nixl_post_time_sum_seconds: 0,
      nixl_bytes_transferred_sum: 0,
      nixl_bytes_transferred_count: 0,
      nixl_num_failed_transfers: 0,
      nixl_num_kv_expired_reqs: expired,
      external_prefix_cache_hits: extHits,
      external_prefix_cache_queries: extQueries,
      kv_cache_usage_percent: seriesNullable('prefill_vllm_kv_cache_usage_percent'),
      num_requests_running: seriesNum('prefill_vllm_requests_running', 0),
      num_requests_waiting: seriesNum('prefill_vllm_requests_waiting', 0),
      e2e_request_latency_sum_seconds: 0,
      e2e_request_latency_count: 0,
      ttft_sum_seconds: 0,
      ttft_count: 0,
    },
    decode: {
      role: 'decode',
      nixl_xfer_time_count: xferCount,
      nixl_xfer_time_sum_seconds: xferSumSec,
      nixl_mean_xfer_time_ms: meanXferMs,
      nixl_post_time_count: xferCount,
      nixl_post_time_sum_seconds: postSumSec,
      nixl_bytes_transferred_sum: bytesTotal,
      nixl_bytes_transferred_count: xferCount,
      nixl_num_failed_transfers: failed,
      nixl_num_kv_expired_reqs: 0,
      external_prefix_cache_hits: extHits,
      external_prefix_cache_queries: extQueries,
      kv_cache_usage_percent: seriesNullable('decode_vllm_kv_cache_usage_percent'),
      num_requests_running: seriesNum('decode_vllm_requests_running', 0),
      num_requests_waiting: seriesNum('decode_vllm_requests_waiting', 0),
      e2e_request_latency_sum_seconds: 0,
      e2e_request_latency_count: 0,
      ttft_sum_seconds: 0,
      ttft_count: 0,
    },
    sidecar_requests_total: xferCount,
    epp_requests_total: eppReqs,
    nixl_side_channel_port: 5600,
    nixl_transport_description:
      nixl.transport_backend ??
      'NIXL UCX TCP over Pod network (UCX_TLS=tcp,sm,self)',
  };
}

function mapEventType(rawType: string): LifecycleEventType {
  switch (rawType) {
    case 'request.accepted':
      return 'request_received';
    case 'gateway.forwarded':
      return 'gateway_forwarded';
    case 'routing.started':
    case 'queue.observed':
      return 'routing_started';
    case 'endpoint.selected':
      return 'endpoint_selected';
    case 'prefill.started':
      return 'prefill_started';
    case 'prefill.completed':
      return 'prefill_completed';
    case 'nixl.transfer.window':
      return 'kv_transfer_observed';
    case 'decode.started':
      return 'decode_started';
    case 'model.request.started':
      return 'response_headers_received';
    case 'model.first_token':
      return 'first_token_emitted';
    case 'model.token':
      return 'decode_token';
    case 'model.stream.completed':
      return 'decode_completed';
    case 'request.completed':
      return 'request_completed';
    case 'trace.enriched':
      return 'trace_enriched';
    case 'request.cancelled':
      return 'request_cancelled';
    case 'request.failed':
      return 'request_failed';
    default:
      return (rawType as LifecycleEventType) || 'request_received';
  }
}

export function buildFallbackLifecycleStages(rec: RequestRecord): LifecycleStage[] {
  if (Array.isArray(rec.lifecycle_stages) && rec.lifecycle_stages.length > 0) {
    return rec.lifecycle_stages;
  }
  const isSim = rec.execution_mode === 'simulated';
  const obsKind: ObservationProvenance = isSim ? 'simulated' : 'observed';
  const measKind: ObservationProvenance = isSim ? 'simulated' : 'measured';
  const aggKind: ObservationProvenance = isSim
    ? 'simulated'
    : rec.nixl_kv_transfer_provenance || 'aggregate';

  const isFailed = rec.status === 'failed';
  const isCancelled = rec.status === 'cancelled';
  const isInProgress = rec.status === 'in_progress';
  const rejectedPreRouting =
    isFailed && rec.failure_scope === 'rejected_prerouting';

  const prefillDur =
    rec.prefill_duration_ms != null
      ? rec.prefill_duration_ms
      : rec.ttft_ms > 0
        ? Math.round(rec.ttft_ms * 0.45 * 100) / 100
        : null;
  const prefillKind: ObservationProvenance =
    rec.prefill_duration_provenance ??
    (rec.prefill_duration_ms != null ? obsKind : 'derived');

  const streamDur =
    rec.e2e_latency_ms > rec.ttft_ms
      ? Math.round((rec.e2e_latency_ms - rec.ttft_ms) * 100) / 100
      : 0;

  return [
    {
      stage_id: 'request_received',
      index: 1,
      title: 'Request Received by Observer API',
      category: 'ingress',
      status: 'completed',
      start_offset_ms: 0,
      duration_ms: 0.2,
      timestamp: rec.started_at,
      source: 'pd-observer-api (:8080)',
      observation_kind: obsKind,
      summary: `Accepted OpenAI request (${rec.model}) and initialized W3C traceparent context.`,
      attributes: {
        request_id: rec.request_id,
        trace_id: rec.trace_id,
        model: rec.model,
        input_tokens: rec.input_tokens ?? 0,
      },
    },
    {
      stage_id: 'gateway_forwarded',
      index: 2,
      title: 'Forwarded to llm-d Gateway / Envoy',
      category: 'ingress',
      status: rejectedPreRouting ? 'unavailable' : 'completed',
      start_offset_ms: 0.2,
      duration_ms: 1.0,
      source: 'pd-observer-api -> envoy-proxy (:80)',
      observation_kind: rejectedPreRouting ? 'unavailable' : obsKind,
      summary:
        'Forwarded HTTP POST /v1/chat/completions with W3C traceparent header to Envoy proxy.',
    },
    {
      stage_id: 'epp_routing_profile',
      index: 3,
      title: 'EPP Disaggregation Profile & Scheduling',
      category: 'routing',
      status: rejectedPreRouting
        ? 'failed'
        : isInProgress
          ? 'in_progress'
          : 'completed',
      start_offset_ms: 1.2,
      duration_ms: 1.8,
      source: 'llm-d-router/epp (disagg-profile-handler)',
      observation_kind: obsKind,
      summary: rejectedPreRouting
        ? rec.error || 'Request rejected prior to EPP routing.'
        : 'EPP evaluated disagg-profile-handler across prefill and decode scheduling profiles.',
    },
    {
      stage_id: 'decode_endpoint_selected',
      index: 4,
      title: 'Decode Endpoint Selection',
      category: 'routing',
      status: rejectedPreRouting ? 'unavailable' : 'completed',
      start_offset_ms: 3.0,
      duration_ms: 0.6,
      source: 'llm-d-router/epp (decode profile -> active-request-scorer)',
      observation_kind: rejectedPreRouting ? 'unavailable' : obsKind,
      pod_name: rec.decode_pod_name,
      node_name: rec.decode_node_name,
      target_endpoint: rec.selected_endpoint || rec.decode_endpoint,
      summary: `Selected Decode worker ${rec.decode_pod_name || 'decode-worker'} on node ${rec.decode_node_name || 'decode-pool'}.`,
    },
    {
      stage_id: 'prefill_endpoint_selected',
      index: 5,
      title: 'Prefill Endpoint Selection & Sidecar Dispatch',
      category: 'prefill',
      status: rejectedPreRouting ? 'unavailable' : 'completed',
      start_offset_ms: 3.6,
      duration_ms: 0.8,
      source: 'llm-d-router/epp + llm-d-disagg-sidecar (nixlv2)',
      observation_kind: rejectedPreRouting ? 'unavailable' : obsKind,
      pod_name: rec.prefill_pod_name,
      node_name: rec.prefill_node_name,
      target_endpoint: rec.prefill_endpoint,
      summary: `Selected Prefill worker ${rec.prefill_pod_name || 'prefill-worker'} on node ${rec.prefill_node_name || 'prefill-pool'} and dispatched to Decode routing sidecar.`,
    },
    {
      stage_id: 'prefill_execution',
      index: 6,
      title: 'Prefill Execution & KV-Cache Production',
      category: 'prefill',
      status: rejectedPreRouting
        ? 'unavailable'
        : isInProgress
          ? 'in_progress'
          : 'completed',
      start_offset_ms: 4.4,
      duration_ms: prefillDur,
      source: 'llm-d-disagg-sidecar -> prefill-vllm (:8000)',
      observation_kind: rejectedPreRouting ? 'unavailable' : prefillKind,
      pod_name: rec.prefill_pod_name,
      node_name: rec.prefill_node_name,
      target_endpoint: rec.prefill_endpoint,
      summary: `Remote prefill executed on ${rec.prefill_pod_name || 'prefill-worker'} (${rec.prefill_node_name || 'prefill-pool'}), producing KV-cache blocks in DRAM.`,
    },
    {
      stage_id: 'kv_cache_transfer',
      index: 7,
      title: 'KV-Cache Transfer Preparation & NIXL Transfer',
      category: 'transfer',
      status:
        rejectedPreRouting || aggKind === 'unavailable'
          ? 'unavailable'
          : 'completed',
      start_offset_ms: null,
      duration_ms: null,
      position_basis: 'inferred_between_prefill_and_decode',
      measurement_window:
        rec.nixl_captured_before_at && rec.nixl_captured_after_at
          ? `${rec.nixl_captured_before_at} -> ${rec.nixl_captured_after_at}`
          : 'Prometheus before/after request scrape window',
      source:
        rec.nixl_source ||
        'vLLM NixlConnector (:8200/metrics & :8000/metrics)',
      observation_kind: rejectedPreRouting ? 'unavailable' : aggKind,
      pod_name: `${rec.prefill_pod_name || 'prefill'} -> ${rec.decode_pod_name || 'decode'}`,
      node_name: `${rec.prefill_node_name || 'prefill-pool'} -> ${rec.decode_node_name || 'decode-pool'}`,
      summary: `Scrape-window aggregate delta recorded +${rec.nixl_xfer_Delta_count} NIXL transfer(s) (+${(rec.nixl_bytes_Delta / 1024).toFixed(1)} KiB; window cumulative transfer time ${rec.nixl_xfer_Delta_time_ms.toFixed(2)} ms); per-request OTel span is Unavailable.`,
      unavailable_note:
        'Per-request transfer span: Unavailable (vLLM NixlConnector exposes worker-level Prometheus counters/histograms rather than per-request OTel spans; window delta is classified as Aggregate evidence).',
      attributes: {
        per_request_transfer_span: 'unavailable',
        measurement_scope: 'prometheus_scrape_window_aggregate',
        inferred_lifecycle_position: 'post_prefill_pre_decode',
        captured_before_at: rec.nixl_captured_before_at || '',
        captured_after_at: rec.nixl_captured_after_at || '',
        transfer_count_delta: rec.nixl_xfer_Delta_count,
        bytes_transferred_delta: rec.nixl_bytes_Delta,
        window_xfer_duration_ms: rec.nixl_xfer_Delta_time_ms,
      },
    },
    {
      stage_id: 'decode_kv_access',
      index: 8,
      title: 'Decode Worker KV-Cache Access',
      category: 'decode',
      status: rejectedPreRouting ? 'unavailable' : 'completed',
      start_offset_ms: Math.round((4.4 + (prefillDur ?? 20)) * 100) / 100,
      duration_ms: rec.coordinator_overhead_ms ?? 0,
      source: 'decode-vllm (:8200) + llm-d-disagg-sidecar',
      observation_kind: rejectedPreRouting ? 'unavailable' : obsKind,
      pod_name: rec.decode_pod_name,
      node_name: rec.decode_node_name,
      target_endpoint: 'localhost:8200',
      summary: `Decode worker ${rec.decode_pod_name || 'decode-worker'} (${rec.decode_node_name || 'decode-pool'}) accessed transferred KV blocks via NixlConnector.`,
    },
    {
      stage_id: 'decode_execution_start',
      index: 9,
      title: 'Decode Execution & First Token Emission (True TTFT)',
      category: 'decode',
      status: rejectedPreRouting
        ? 'unavailable'
        : isInProgress
          ? 'in_progress'
          : 'completed',
      start_offset_ms: Math.round((4.4 + (prefillDur ?? 20)) * 100) / 100,
      duration_ms:
        rec.ttft_ms > 0
          ? Math.max(
              0,
              Math.round((rec.ttft_ms - (4.4 + (prefillDur ?? 20))) * 100) / 100
            )
          : null,
      source: 'pd-observer-api (SSE stream) + llm-d-disagg-sidecar',
      observation_kind: rejectedPreRouting ? 'unavailable' : rec.ttft_provenance,
      pod_name: rec.decode_pod_name,
      node_name: rec.decode_node_name,
      target_endpoint: 'localhost:8200',
      summary: `Decode execution began on ${rec.decode_pod_name || 'decode-worker'} (${rec.decode_node_name || 'decode-pool'}); first non-empty token emitted at True TTFT = ${rec.ttft_ms.toFixed(2)} ms.`,
    },
    {
      stage_id: 'token_streaming',
      index: 10,
      title: 'Autoregressive Token Streaming (Decode Worker)',
      category: 'streaming',
      status: rejectedPreRouting
        ? 'unavailable'
        : isCancelled
          ? 'cancelled'
          : isInProgress
            ? 'in_progress'
            : 'completed',
      start_offset_ms: rec.ttft_ms,
      duration_ms: streamDur,
      source: 'pd-observer-api (Observer-side SSE token stream measurements)',
      observation_kind: rejectedPreRouting ? 'unavailable' : measKind,
      pod_name: rec.decode_pod_name,
      node_name: rec.decode_node_name,
      target_endpoint: rec.selected_endpoint || 'localhost:8200',
      summary: `Streamed ${rec.output_tokens} output tokens from ${rec.decode_pod_name || 'decode-worker'} (${rec.decode_node_name || 'decode-pool'}) with Mean ITL = ${rec.mean_itl_ms.toFixed(2)} ms (p95 = ${rec.p95_itl_ms.toFixed(2)} ms).`,
    },
    {
      stage_id: 'request_completion',
      index: 11,
      title: isFailed
        ? 'Request Failed'
        : isCancelled
          ? 'Request Cancelled'
          : 'Streaming Completed & Request Finalized',
      category: 'completion',
      status: isFailed
        ? 'failed'
        : isCancelled
          ? 'cancelled'
          : isInProgress
            ? 'in_progress'
            : 'completed',
      start_offset_ms: rec.e2e_latency_ms,
      duration_ms: null,
      position_basis: 'milestone_offset',
      timestamp: rec.completed_at,
      source: 'pd-observer-api',
      observation_kind: rec.e2e_provenance || measKind,
      summary: isFailed
        ? rec.error || 'Request failed.'
        : isCancelled
          ? 'Client cancelled in-flight inference request.'
          : `Completion milestone reached (${rec.output_tokens} output tokens; total E2E latency ${rec.e2e_latency_ms.toFixed(2)} ms recorded in request summary).`,
      attributes: {
        milestone: true,
        total_duration_ms: rec.e2e_latency_ms,
      },
    },
  ];
}

function lifecycleRank(t: LifecycleEventType): number {
  switch (t) {
    case 'request_received':
      return 10;
    case 'gateway_forwarded':
      return 20;
    case 'routing_started':
      return 30;
    case 'endpoint_selected':
      return 40;
    case 'prefill_started':
      return 50;
    case 'prefill_completed':
      return 60;
    case 'kv_transfer_observed':
      return 70;
    case 'decode_started':
      return 80;
    case 'response_headers_received':
      return 90;
    case 'first_token_emitted':
      return 100;
    case 'decode_token':
      return 110;
    case 'decode_completed':
      return 120;
    case 'request_completed':
    case 'request_cancelled':
    case 'request_failed':
      return 130;
    case 'trace_enriched':
      return 140;
    default:
      return 150;
  }
}

function sortAndSanitizeEvents(events: RequestRecord['events']): RequestRecord['events'] {
  const sanitized = events.map((ev) => {
    if (ev.type === 'kv_transfer_observed') {
      return {
        ...ev,
        timestamp: '',
        elapsed_ms: null,
        span_start_ms: null,
        stage_duration_ms: undefined,
      };
    }
    if (
      ev.type === 'request_completed' ||
      ev.type === 'request_cancelled' ||
      ev.type === 'request_failed' ||
      ev.type === 'prefill_started' ||
      ev.type === 'decode_started' ||
      ev.type === 'response_headers_received'
    ) {
      return {
        ...ev,
        stage_duration_ms: undefined,
      };
    }
    return ev;
  });

  const timed = sanitized.filter(
    (ev) => ev.type !== 'kv_transfer_observed' && ev.elapsed_ms != null
  );
  const nixl = sanitized.filter(
    (ev) => ev.type === 'kv_transfer_observed' || ev.elapsed_ms == null
  );

  timed.sort((a, b) => {
    const ea = a.elapsed_ms ?? 0;
    const eb = b.elapsed_ms ?? 0;
    if (Math.abs(ea - eb) > 0.005) {
      return ea - eb;
    }
    return lifecycleRank(a.type) - lifecycleRank(b.type);
  });

  if (nixl.length === 0) {
    return timed;
  }
  let insertIdx = timed.findIndex(
    (ev) => lifecycleRank(ev.type) >= lifecycleRank('decode_started')
  );
  if (insertIdx === -1) {
    insertIdx = timed.length;
  }
  return [
    ...timed.slice(0, insertIdx),
    ...nixl,
    ...timed.slice(insertIdx),
  ];
}

function sanitizeStages(stages: LifecycleStage[], rec: RequestRecord): LifecycleStage[] {
  return stages.map((st) => {
    if (st.stage_id === 'kv_cache_transfer') {
      return {
        ...st,
        start_offset_ms: null,
        duration_ms: null,
        position_basis: st.position_basis || 'inferred_between_prefill_and_decode',
        measurement_window:
          st.measurement_window ||
          (rec.nixl_captured_before_at && rec.nixl_captured_after_at
            ? `${rec.nixl_captured_before_at} -> ${rec.nixl_captured_after_at}`
            : 'Prometheus before/after request scrape window'),
      };
    }
    if (st.stage_id === 'request_completion') {
      return {
        ...st,
        duration_ms: null,
        position_basis: st.position_basis || 'milestone_offset',
      };
    }
    return st;
  });
}

export function normalizeRequests(raw: any): RequestRecord[] {
  const list = Array.isArray(raw)
    ? raw
    : Array.isArray(raw?.requests)
      ? raw.requests
      : [];

  return list.map((r: any): RequestRecord => {
    if (typeof r.ttft_ms === 'number' && typeof r.e2e_latency_ms === 'number') {
      const existing = r as RequestRecord;
      const stages =
        existing.lifecycle_stages && existing.lifecycle_stages.length > 0
          ? sanitizeStages(existing.lifecycle_stages, existing)
          : buildFallbackLifecycleStages(existing);
      return {
        ...existing,
        lifecycle_stages: stages,
        events: sortAndSanitizeEvents(existing.events ?? []),
      };
    }

    const timings = r.timings ?? {};
    const ttftMs = Number(timings.ttft_ms?.value ?? 0);
    const totalMs = Number(timings.total_duration_ms?.value ?? 0);
    const meanItlMs = Number(timings.mean_itl_ms?.value ?? 0);
    const p95ItlMs = Number(timings.p95_itl_ms?.value ?? 0);
    const promptToks = Number(timings.prompt_tokens ?? 0);
    const compToks = Number(timings.completion_tokens ?? 0);
    const tps = Number(
      timings.decode_tokens_per_sec?.value ??
        timings.e2e_tokens_per_sec?.value ??
        0
    );
    const tpotMs =
      compToks > 1 ? Math.max(0, (totalMs - ttftMs) / (compToks - 1)) : meanItlMs;

    const prefillNode = r.prefill_node_name ?? '';
    const decodeNode = r.decode_node_name ?? '';
    const nixlWin = r.nixl_window ?? {};
    const createdMs = r.created_at ? Date.parse(r.created_at) : NaN;

    const rawNormalizedEvents = (r.events ?? []).map((ev: any) => {
      const rawType = String(ev.event_type ?? ev.type ?? '');
      const mappedType = mapEventType(rawType);
      const isKvTransfer = mappedType === 'kv_transfer_observed';
      const isMilestone =
        mappedType === 'request_completed' ||
        mappedType === 'request_cancelled' ||
        mappedType === 'request_failed' ||
        mappedType === 'prefill_started' ||
        mappedType === 'decode_started' ||
        mappedType === 'response_headers_received';

      const stepDurMs =
        isKvTransfer || isMilestone
          ? undefined
          : ev.duration_ms != null
            ? Number(ev.duration_ms)
            : ev.stage_duration_ms != null
              ? Number(ev.stage_duration_ms)
              : undefined;

      let elapsedMs: number | null = null;
      if (!isKvTransfer) {
        if (ev.elapsed_ms != null) {
          elapsedMs = Number(ev.elapsed_ms);
        }
        if (
          (elapsedMs === null || (elapsedMs === 0 && rawType !== 'request.accepted')) &&
          ev.timestamp &&
          !Number.isNaN(createdMs)
        ) {
          const evTime = Date.parse(ev.timestamp);
          if (!Number.isNaN(evTime) && evTime >= createdMs) {
            elapsedMs = Math.round((evTime - createdMs) * 100) / 100;
          }
        }
        if (elapsedMs === null) {
          elapsedMs = stepDurMs ?? 0;
        }
      }

      const spanStartMs =
        !isKvTransfer && ev.span_start_ms != null
          ? Number(ev.span_start_ms)
          : null;

      return {
        request_id: ev.request_id ?? r.request_id,
        trace_id: ev.trace_id ?? r.trace_id,
        span_id: ev.span_id,
        parent_span_id: ev.parent_span_id,
        raw_event_type: rawType,
        type: mappedType,
        component: ev.component,
        role: ev.role,
        source: ev.source,
        timestamp: isKvTransfer ? '' : (ev.timestamp ?? ''),
        elapsed_ms: elapsedMs,
        span_start_ms: spanStartMs,
        stage_duration_ms: stepDurMs,
        provenance:
          ev.observation_kind ??
          ev.provenance ??
          (r.mock_mode ? 'simulated' : 'observed'),
        prefill_pod:
          ev.role === 'prefill' && ev.pod_name
            ? ev.pod_name
            : r.prefill_pod_name,
        prefill_node:
          ev.role === 'prefill' && ev.node_name
            ? ev.node_name
            : r.prefill_node_name,
        decode_pod:
          (ev.role === 'decode' || ev.role === 'decode-sidecar') && ev.pod_name
            ? ev.pod_name
            : r.decode_pod_name,
        decode_node:
          (ev.role === 'decode' || ev.role === 'decode-sidecar') && ev.node_name
            ? ev.node_name
            : r.decode_node_name,
        message: ev.message ?? '',
        metadata: ev.attributes ?? ev.metadata,
      };
    });

    const normalizedEvents = sortAndSanitizeEvents(rawNormalizedEvents);

    const record: RequestRecord = {
      request_id: r.request_id ?? '',
      trace_id: r.trace_id ?? '',
      execution_mode: r.mock_mode ? 'simulated' : 'live',
      model: r.model ?? 'Qwen/Qwen2.5-0.5B-Instruct',
      router_mode: r.router_mode ?? 'pd-disaggregation',
      priority_band: r.priority_band ?? 'standard-traffic',
      prompt_preview: String(r.prompt_metadata?.prompt_preview ?? ''),
      prompt_chars: Number(r.prompt_metadata?.prompt_chars ?? 0),
      max_tokens: Number(r.prompt_metadata?.max_tokens ?? 64),
      temperature: 0.2,
      started_at: r.created_at ?? new Date().toISOString(),
      completed_at: r.completed_at,
      status:
        r.status === 'in_flight'
          ? 'in_progress'
          : r.status === 'completed'
            ? 'completed'
            : r.status === 'cancelled'
              ? 'cancelled'
              : 'failed',
      http_status: r.http_status,
      failure_scope: r.failure_scope,
      error: r.error_message,
      ttft_ms: ttftMs,
      ttft_provenance:
        timings.ttft_ms?.observation_kind ??
        (r.mock_mode ? 'simulated' : 'measured'),
      e2e_latency_ms: totalMs,
      e2e_provenance:
        timings.total_duration_ms?.observation_kind ??
        (r.mock_mode ? 'simulated' : 'measured'),
      upstream_headers_ms:
        timings.upstream_headers_ms?.value != null
          ? Number(timings.upstream_headers_ms.value)
          : null,
      upstream_headers_provenance:
        timings.upstream_headers_ms?.observation_kind ?? 'unavailable',
      prefill_duration_ms:
        timings.prefill_duration_ms?.value != null
          ? Number(timings.prefill_duration_ms.value)
          : null,
      prefill_duration_provenance:
        timings.prefill_duration_ms?.observation_kind ?? 'unavailable',
      decode_duration_ms:
        timings.decode_duration_ms?.value != null
          ? Number(timings.decode_duration_ms.value)
          : null,
      decode_duration_provenance:
        timings.decode_duration_ms?.observation_kind ?? 'unavailable',
      coordinator_overhead_ms:
        timings.coordinator_overhead_ms?.value != null
          ? Number(timings.coordinator_overhead_ms.value)
          : null,
      coordinator_overhead_provenance:
        timings.coordinator_overhead_ms?.observation_kind ?? 'unavailable',
      mean_itl_ms: meanItlMs,
      p95_itl_ms: p95ItlMs,
      itl_provenance:
        timings.mean_itl_ms?.observation_kind ??
        (r.mock_mode ? 'simulated' : 'derived'),
      tpot_ms: tpotMs,
      tpot_provenance: r.mock_mode ? 'simulated' : 'derived',
      itl_series_ms: Array.isArray(timings.itl_samples_ms)
        ? timings.itl_samples_ms
        : [],
      input_tokens: promptToks,
      output_tokens: compToks,
      output_text: '',
      tokens_per_second: tps,
      prefill_pod_name: r.prefill_pod_name ?? '',
      prefill_node_name: prefillNode,
      prefill_endpoint: r.prefill_endpoint ?? '',
      decode_pod_name: r.decode_pod_name ?? '',
      decode_node_name: decodeNode,
      decode_endpoint: r.decode_endpoint ?? '',
      selected_endpoint: r.selected_endpoint ?? '',
      candidate_endpoints: Array.isArray(r.candidate_endpoints)
        ? r.candidate_endpoints
        : [],
      disaggregation_used:
        typeof r.disaggregation_used === 'boolean'
          ? r.disaggregation_used
          : undefined,
      epp_token_count:
        timings.epp_token_count != null ? Number(timings.epp_token_count) : null,
      epp_token_backend: timings.epp_token_backend ?? '',
      verified_separate_nodes: Boolean(
        prefillNode && decodeNode && prefillNode !== decodeNode
      ),
      routing_provenance: r.mock_mode ? 'simulated' : 'observed',
      nixl_kv_transfer_status: nixlWin.evidence_observed
        ? 'verified_delta'
        : 'observed_window',
      nixl_kv_transfer_provenance:
        nixlWin.observation_kind ?? (r.mock_mode ? 'simulated' : 'aggregate'),
      nixl_xfer_Delta_count: Number(nixlWin.transfer_count_delta ?? 0),
      nixl_xfer_Delta_time_ms:
        Number(nixlWin.xfer_time_seconds_delta ?? 0) * 1000,
      nixl_post_Delta_time_ms:
        Number(nixlWin.post_time_seconds_delta ?? 0) * 1000,
      nixl_bytes_Delta: Number(nixlWin.bytes_transferred_delta ?? 0),
      nixl_failed_Delta_count: Number(nixlWin.failed_transfers_delta ?? 0),
      nixl_expired_Delta_count: Number(nixlWin.expired_reqs_delta ?? 0),
      nixl_prefix_hits_Delta: Number(nixlWin.external_prefix_hits_delta ?? 0),
      nixl_source:
        nixlWin.source ??
        'decode-vllm (:8200/metrics) & prefill-vllm (:8000/metrics)',
      nixl_transport_backend:
        nixlWin.transport_backend ??
        'UCX TCP over Pod network (DRAM-to-DRAM)',
      nixl_kv_connector: nixlWin.kv_connector ?? 'NixlConnector (nixlv2)',
      nixl_captured_before_at: nixlWin.captured_before_at ?? '',
      nixl_captured_after_at: nixlWin.captured_after_at ?? '',
      nixl_explanation: nixlWin.explanation ?? '',
      lifecycle_stages: Array.isArray(r.lifecycle_stages)
        ? r.lifecycle_stages
        : undefined,
      events: normalizedEvents,
    };

    if (!record.lifecycle_stages || record.lifecycle_stages.length === 0) {
      record.lifecycle_stages = buildFallbackLifecycleStages(record);
    } else {
      record.lifecycle_stages = sanitizeStages(record.lifecycle_stages, record);
    }
    return record;
  });
}

export function normalizeTrace(raw: any): TraceResponse {
  if (!raw) {
    return {
      request_id: '',
      trace_id: '',
      provenance: 'unavailable',
      spans: [],
    };
  }
  const rawSpans = Array.isArray(raw.spans) ? raw.spans : [];
  const reqStartMs = raw.request_start_time
    ? Date.parse(raw.request_start_time)
    : NaN;
  let minStartMs = !Number.isNaN(reqStartMs) ? reqStartMs : Infinity;
  if (minStartMs === Infinity) {
    for (const s of rawSpans) {
      if (s.start_time) {
        const t = Date.parse(s.start_time);
        if (!Number.isNaN(t) && t < minStartMs) {
          minStartMs = t;
        }
      } else if (typeof s.start_time_unix_us === 'number' && s.start_time_unix_us > 0) {
        const t = s.start_time_unix_us / 1000;
        if (t < minStartMs) {
          minStartMs = t;
        }
      }
    }
  }

  return {
    request_id: raw.request_id ?? '',
    trace_id: raw.trace_id ?? '',
    provenance: raw.provenance ?? raw.observation_kind ?? 'observed',
    note: raw.note ?? raw.error_message,
    spans: rawSpans.map((s: any) => {
      let startUnixUs = Number(s.start_time_unix_us ?? 0);
      let startOffsetMs =
        typeof s.start_offset_ms === 'number' && s.start_offset_ms >= 0
          ? Number(s.start_offset_ms)
          : 0;
      if (s.start_time) {
        const parsedMs = Date.parse(s.start_time);
        if (!Number.isNaN(parsedMs)) {
          startUnixUs = parsedMs * 1000;
          if (
            startOffsetMs === 0 &&
            minStartMs !== Infinity &&
            parsedMs >= minStartMs
          ) {
            startOffsetMs = Math.round((parsedMs - minStartMs) * 100) / 100;
          }
        }
      } else if (startOffsetMs === 0 && startUnixUs > 0 && minStartMs !== Infinity) {
        startOffsetMs = Math.max(
          0,
          Math.round((startUnixUs / 1000 - minStartMs) * 100) / 100
        );
      }

      const rawAttrs =
        s.attributes && typeof s.attributes === 'object'
          ? s.attributes
          : s.tags && typeof s.tags === 'object'
            ? s.tags
            : {};
      const tags: Record<string, string> = {};
      for (const [k, v] of Object.entries(rawAttrs)) {
        tags[k] = typeof v === 'string' ? v : JSON.stringify(v);
      }

      return {
        trace_id: s.trace_id ?? raw.trace_id ?? '',
        span_id: s.span_id ?? '',
        parent_span_id: s.parent_span_id,
        service_name: s.service_name ?? s.component ?? 'pd-observer',
        component: s.component,
        role: s.role,
        pod_name: s.pod_name,
        node_name: s.node_name,
        operation_name: s.operation_name ?? '',
        start_time: s.start_time,
        end_time: s.end_time,
        start_time_unix_us: startUnixUs,
        start_offset_ms: startOffsetMs,
        duration_ms: Number(s.duration_ms ?? 0),
        status: s.status ?? 'ok',
        tags,
        attributes: rawAttrs,
        provenance: s.provenance ?? s.observation_kind ?? 'observed',
      };
    }),
  };
}

export function normalizeBenchmarks(raw: any): BenchmarkSummary[] {
  const list = Array.isArray(raw)
    ? raw
    : Array.isArray(raw?.runs)
      ? raw.runs
      : [];

  return list.map((b: any): BenchmarkSummary => {
    if (typeof b.ttft_p50_ms === 'number') {
      return b as BenchmarkSummary;
    }
    const ttft = b.ttft_distribution_ms ?? {};
    const itl = b.itl_distribution_ms ?? {};
    const e2e = b.e2e_distribution_ms ?? {};
    const nixl = b.nixl_window ?? {};
    const xferCount = Number(nixl.transfer_count_delta ?? 0);
    const xferSec = Number(nixl.xfer_time_seconds_delta ?? 0);

    const normalizedSamples = (b.samples ?? []).map((s: any) => {
      const prefillPod = s.prefill_pod_name || 'n/a';
      const prefillNode = s.prefill_node_name || 'n/a';
      const decodePod = s.decode_pod_name || 'n/a';
      const decodeNode = s.decode_node_name || 'n/a';
      const separateNodes =
        typeof s.separate_nodes === 'boolean'
          ? s.separate_nodes
          : Boolean(
              s.prefill_node_name &&
                s.decode_node_name &&
                s.prefill_node_name !== s.decode_node_name
            );
      return {
        index: Number(s.index ?? 0),
        request_id: s.request_id || `sample-${s.index}`,
        status: s.status ?? 'completed',
        ttft_ms: Number(s.ttft_ms ?? s.ttfb_ms ?? 0),
        e2e_latency_ms: Number(s.duration_ms ?? 0),
        mean_itl_ms: Number(s.mean_itl_ms ?? 0),
        p95_itl_ms: Number(s.p95_itl_ms ?? 0),
        tpot_ms: Number(s.mean_itl_ms ?? 0),
        output_tokens: Number(s.completion_tokens ?? 0),
        tokens_per_second: Number(s.tokens_per_sec ?? 0),
        prefill_pod_name: prefillPod,
        prefill_node_name: prefillNode,
        decode_pod_name: decodePod,
        decode_node_name: decodeNode,
        separate_nodes: separateNodes,
      };
    });

    const verifiedSeparateNodes =
      typeof b.verified_separate_nodes === 'boolean'
        ? b.verified_separate_nodes
        : normalizedSamples.length > 0 &&
          normalizedSamples.every((s: { separate_nodes: boolean }) => s.separate_nodes);

    return {
      id: b.run_id ?? b.id ?? 'bench',
      name:
        b.name ||
        b.config?.name ||
        `P/D ${b.config?.prompt_profile ?? 'short'} (${b.run_id ?? 'run'})`,
      execution_mode: b.is_simulated ? 'simulated' : 'live',
      provenance: b.is_simulated ? 'simulated' : 'measured',
      started_at: b.timestamp ?? new Date().toISOString(),
      completed_at: b.timestamp ?? new Date().toISOString(),
      config: {
        name: b.name || b.config?.name,
        prompt_preset:
          b.config?.prompt_profile ?? b.config?.prompt_preset ?? 'short',
        max_tokens: Number(b.config?.max_tokens ?? 32),
        temperature: 0.2,
        concurrency: Number(b.config?.concurrency ?? 1),
        repetitions: Number(b.config?.measured_requests ?? b.measured_count ?? 1),
        warmup_requests: Number(b.config?.warmup_requests ?? b.warmup_count ?? 0),
      },
      total_requests: Number(b.measured_count ?? 0),
      successful_requests: Number(b.completed_count ?? 0),
      failed_requests: Number(b.http_failure_count ?? 0),
      verified_separate_nodes: verifiedSeparateNodes,
      ttft_p50_ms: Number(ttft.p50 ?? 0),
      ttft_p95_ms: Number(ttft.p95 ?? 0),
      ttft_mean_ms: Number(ttft.mean ?? 0),
      e2e_p50_ms: Number(e2e.p50 ?? 0),
      e2e_p95_ms: Number(e2e.p95 ?? 0),
      e2e_mean_ms: Number(e2e.mean ?? 0),
      itl_p50_ms: Number(itl.p50 ?? 0),
      itl_p95_ms: Number(itl.p95 ?? 0),
      itl_mean_ms: Number(itl.mean ?? 0),
      mean_tokens_per_sec: Number(b.aggregate_tokens_per_sec ?? 0),
      total_output_tokens: Number(b.total_output_tokens ?? 0),
      nixl_xfer_count_delta: xferCount,
      nixl_bytes_transferred_delta: Number(nixl.bytes_transferred_delta ?? 0),
      nixl_mean_xfer_ms: xferCount > 0 ? (xferSec / xferCount) * 1000 : 0,
      nixl_failed_transfers_delta: Number(nixl.failed_transfers_delta ?? 0),
      prefix_cache_hits_delta: Number(nixl.external_prefix_hits_delta ?? 0),
      samples: normalizedSamples,
    };
  });
}
