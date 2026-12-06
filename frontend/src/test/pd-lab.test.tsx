import { render, screen, fireEvent, waitFor } from '@testing-library/react';
import { describe, it, expect, vi, beforeEach } from 'vitest';
import { ObservationBadge } from '../components/ObservationBadge';
import { ScreenLearningLab } from '../components/ScreenLearningLab';
import { ScreenTimeline } from '../components/ScreenTimeline';
import {
  normalizeConfig,
  normalizeMetrics,
  normalizeRequests,
  normalizeTrace,
  normalizeBenchmarks,
} from '../utils/normalize';
import App from '../App';

// Mock ResizeObserver for React Flow and Recharts in JSDOM
class MockResizeObserver {
  observe() {}
  unobserve() {}
  disconnect() {}
}
vi.stubGlobal('ResizeObserver', MockResizeObserver);

const mockTopology = {
  timestamp: '2026-10-27T08:00:00Z',
  execution_mode: 'live',
  namespace: 'llm-d-pd-lab',
  model_id: 'Qwen/Qwen2.5-0.5B-Instruct',
  provenance: 'observed',
  disaggregated_set: {
    name: 'qwen25-pd-disagg',
    namespace: 'llm-d-pd-lab',
    api_version: 'disaggregatedset.x-k8s.io/v1',
    roles: [
      { name: 'prefill', replicas: 1, ready_replicas: 1 },
      { name: 'decode', replicas: 1, ready_replicas: 1 },
    ],
    ready: true,
  },
  leader_worker_sets: [
    {
      name: 'qwen25-pd-disagg-prefill',
      namespace: 'llm-d-pd-lab',
      role: 'prefill',
      replicas: 1,
      ready_replicas: 1,
      size: 1,
    },
    {
      name: 'qwen25-pd-disagg-decode',
      namespace: 'llm-d-pd-lab',
      role: 'decode',
      replicas: 1,
      ready_replicas: 1,
      size: 1,
    },
  ],
  pods: [
    {
      name: 'qwen25-pd-disagg-prefill-0-0',
      namespace: 'llm-d-pd-lab',
      role: 'prefill',
      node_name: 'gke-llm-d-pd-lab-prefill-pool-node-1',
      pod_ip: '10.28.1.10',
      phase: 'Running',
      ready: true,
      containers: ['vllm-worker'],
    },
    {
      name: 'qwen25-pd-disagg-decode-0-0',
      namespace: 'llm-d-pd-lab',
      role: 'decode',
      node_name: 'gke-llm-d-pd-lab-decode-pool-node-1',
      pod_ip: '10.28.2.10',
      phase: 'Running',
      ready: true,
      containers: ['routing-proxy', 'vllm-worker'],
    },
  ],
  nodes: [
    {
      name: 'gke-llm-d-pd-lab-prefill-pool-node-1',
      zone: 'us-west4-a',
      instance_type: 'e2-standard-8',
      workload_pool: 'prefill-pool',
      pd_role: 'prefill',
      ready: true,
    },
    {
      name: 'gke-llm-d-pd-lab-decode-pool-node-1',
      zone: 'us-west4-a',
      instance_type: 'e2-standard-8',
      workload_pool: 'decode-pool',
      pd_role: 'decode',
      ready: true,
    },
  ],
  node_separation: {
    verified_separate_nodes: true,
    prefill_nodes: ['gke-llm-d-pd-lab-prefill-pool-node-1'],
    decode_nodes: ['gke-llm-d-pd-lab-decode-pool-node-1'],
    explanation:
      'Verified: Prefill worker runs on gke-llm-d-pd-lab-prefill-pool-node-1 and Decode worker runs on gke-llm-d-pd-lab-decode-pool-node-1.',
    provenance: 'observed',
  },
};

const mockMetrics = {
  timestamp: '2026-10-27T08:00:00Z',
  execution_mode: 'live',
  provenance: 'aggregate',
  prefill: {
    role: 'prefill',
    nixl_xfer_time_count: 5,
    nixl_xfer_time_sum_seconds: 0.042,
    nixl_mean_xfer_time_ms: 8.4,
    nixl_post_time_count: 5,
    nixl_post_time_sum_seconds: 0.008,
    nixl_bytes_transferred_sum: 262144,
    nixl_bytes_transferred_count: 5,
    nixl_num_failed_transfers: 0,
    nixl_num_kv_expired_reqs: 0,
    external_prefix_cache_hits: 3,
    external_prefix_cache_queries: 5,
    kv_cache_usage_percent: 12.5,
    num_requests_running: 0,
    num_requests_waiting: 0,
    e2e_request_latency_sum_seconds: 0.5,
    e2e_request_latency_count: 5,
    ttft_sum_seconds: 0.3,
    ttft_count: 5,
  },
  decode: {
    role: 'decode',
    nixl_xfer_time_count: 5,
    nixl_xfer_time_sum_seconds: 0.042,
    nixl_mean_xfer_time_ms: 8.4,
    nixl_post_time_count: 5,
    nixl_post_time_sum_seconds: 0.008,
    nixl_bytes_transferred_sum: 262144,
    nixl_bytes_transferred_count: 5,
    nixl_num_failed_transfers: 0,
    nixl_num_kv_expired_reqs: 0,
    external_prefix_cache_hits: 0,
    external_prefix_cache_queries: 0,
    kv_cache_usage_percent: 18.2,
    num_requests_running: 0,
    num_requests_waiting: 0,
    e2e_request_latency_sum_seconds: 2.1,
    e2e_request_latency_count: 5,
    ttft_sum_seconds: 0.4,
    ttft_count: 5,
  },
  sidecar_requests_total: 5,
  epp_requests_total: 5,
  nixl_side_channel_port: 5600,
  nixl_transport_description:
    'NIXL UCX TCP over Pod network (UCX_TLS=tcp,sm,self)',
};

const mockRequests = [
  {
    request_id: 'req-live-001',
    trace_id: '4bf92f3577b34da6a3ce929d0e0e4736',
    execution_mode: 'live',
    model: 'Qwen/Qwen2.5-0.5B-Instruct',
    prompt_preview: 'Explain Prefill/Decode disaggregation',
    prompt_chars: 37,
    max_tokens: 32,
    temperature: 0.2,
    started_at: '2026-10-27T08:00:00Z',
    completed_at: '2026-10-27T08:00:01Z',
    status: 'completed',
    ttft_ms: 142.5,
    ttft_provenance: 'measured',
    e2e_latency_ms: 612.8,
    e2e_provenance: 'measured',
    mean_itl_ms: 19.4,
    p95_itl_ms: 24.1,
    itl_provenance: 'derived',
    tpot_ms: 19.4,
    tpot_provenance: 'derived',
    itl_series_ms: [18.5, 19.2, 20.1, 19.8],
    output_tokens: 25,
    output_text: 'Prefill computes KV cache; Decode streams tokens.',
    tokens_per_second: 40.8,
    prefill_pod_name: 'qwen25-pd-disagg-prefill-0-0',
    prefill_node_name: 'gke-llm-d-pd-lab-prefill-pool-node-1',
    decode_pod_name: 'qwen25-pd-disagg-decode-0-0',
    decode_node_name: 'gke-llm-d-pd-lab-decode-pool-node-1',
    verified_separate_nodes: true,
    routing_provenance: 'observed',
    nixl_kv_transfer_status: 'verified_delta',
    nixl_kv_transfer_provenance: 'aggregate',
    nixl_xfer_Delta_count: 1,
    nixl_xfer_Delta_time_ms: 8.4,
    nixl_bytes_Delta: 52428,
    events: [
      {
        request_id: 'req-live-001',
        type: 'request_received',
        timestamp: '2026-10-27T08:00:00Z',
        elapsed_ms: 0.1,
        provenance: 'measured',
        message: 'Request received by Observer API',
      },
      {
        request_id: 'req-live-001',
        type: 'endpoint_selected',
        timestamp: '2026-10-27T08:00:00Z',
        elapsed_ms: 4.2,
        provenance: 'observed',
        prefill_pod: 'qwen25-pd-disagg-prefill-0-0',
        prefill_node: 'gke-llm-d-pd-lab-prefill-pool-node-1',
        decode_pod: 'qwen25-pd-disagg-decode-0-0',
        decode_node: 'gke-llm-d-pd-lab-decode-pool-node-1',
        message: 'EPP selected separate prefill and decode endpoints',
      },
      {
        request_id: 'req-live-001',
        type: 'first_token_emitted',
        timestamp: '2026-10-27T08:00:00Z',
        elapsed_ms: 142.5,
        provenance: 'measured',
        message: 'First token emitted after NIXL KV transfer',
      },
      {
        request_id: 'req-live-001',
        type: 'request_completed',
        timestamp: '2026-10-27T08:00:01Z',
        elapsed_ms: 612.8,
        provenance: 'measured',
        message: 'Completed 25 tokens',
      },
    ],
  },
];

describe('ObservationBadge', () => {
  it('renders all 6 provenance classifications accurately', () => {
    const types = [
      'observed',
      'measured',
      'derived',
      'aggregate',
      'unavailable',
      'simulated',
    ] as const;

    for (const t of types) {
      const { unmount } = render(<ObservationBadge provenance={t} />);
      expect(screen.getByTestId(`provenance-badge-${t}`)).toHaveTextContent(t);
      unmount();
    }
  });
});

describe('ScreenLearningLab', () => {
  it('switches between educational topics cleanly', () => {
    render(<ScreenLearningLab />);
    expect(screen.getByTestId('learning-active-title')).toHaveTextContent(
      /Prefill vs\. Decode/i
    );

    fireEvent.click(screen.getByTestId('learning-topic-nixl-kv-transfer'));
    expect(screen.getByTestId('learning-active-title')).toHaveTextContent(
      /KV-Cache Memory and NIXL Transfer Engine/i
    );
  });
});

describe('App End-to-End Component Integration', () => {
  beforeEach(() => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        if (url.includes('/api/config')) {
          return {
            ok: true,
            json: async () => ({
              execution_mode: 'live',
              namespace: 'llm-d-pd-lab',
              model_id: 'Qwen/Qwen2.5-0.5B-Instruct',
              disaggregated_set_name: 'qwen25-pd-disagg',
            }),
          };
        }
        if (url.includes('/api/topology')) {
          return { ok: true, json: async () => mockTopology };
        }
        if (url.includes('/api/metrics')) {
          return { ok: true, json: async () => mockMetrics };
        }
        if (url.includes('/api/requests/req-live-001/trace')) {
          return {
            ok: true,
            json: async () => ({
              request_id: 'req-live-001',
              trace_id: '4bf92f3577b34da6a3ce929d0e0e4736',
              provenance: 'observed',
              spans: [
                {
                  trace_id: '4bf92f3577b34da6a3ce929d0e0e4736',
                  span_id: 'span-1',
                  service_name: 'pd-observer',
                  operation_name: 'POST /v1/completions',
                  start_time_unix_us: 1000,
                  duration_ms: 612.8,
                  provenance: 'observed',
                },
              ],
            }),
          };
        }
        if (url.includes('/api/requests')) {
          return { ok: true, json: async () => mockRequests };
        }
        if (url.includes('/api/benchmarks')) {
          return { ok: true, json: async () => [] };
        }
        return { ok: true, json: async () => ({}) };
      })
    );
  });

  it('displays separate prefill/decode nodes, NIXL inspector, and navigates all 4 screens', async () => {
    render(<App />);

    await waitFor(() => {
      expect(screen.getByTestId('prefill-node-name')).toHaveTextContent(
        'gke-llm-d-pd-lab-prefill-pool-node-1'
      );
    });
    expect(screen.getByTestId('decode-node-name')).toHaveTextContent(
      'gke-llm-d-pd-lab-decode-pool-node-1'
    );

    // NIXL Inspector is open by default and shows transfer counts
    expect(screen.getByTestId('nixl-inspector-panel')).toBeInTheDocument();
    expect(screen.getByTestId('metric-nixl-xfer-count')).toHaveTextContent(
      '10'
    );

    // Switch to Prefill Worker Node Inspector
    fireEvent.click(screen.getByTestId('inspect-prefill-btn'));
    expect(screen.getByTestId('node-inspector-panel')).toBeInTheDocument();
    expect(screen.getByTestId('inspector-node-title')).toHaveTextContent(
      /Prefill Worker/i
    );

    // Switch to Timeline tab
    fireEvent.click(screen.getByTestId('tab-timeline'));
    await waitFor(() => {
      expect(screen.getByTestId('screen-timeline')).toBeInTheDocument();
    });
    expect(screen.getByTestId('timeline-nixl-stage-card')).toBeInTheDocument();
    expect(
      screen.getByTestId('timeline-decode-execution-card')
    ).toBeInTheDocument();
    expect(screen.getByTestId('lifecycle-stage-overview')).toBeInTheDocument();

    // Switch to Experiments tab
    fireEvent.click(screen.getByTestId('tab-experiments'));
    expect(screen.getByTestId('screen-experiments')).toBeInTheDocument();

    // Switch to Learning Lab tab
    fireEvent.click(screen.getByTestId('tab-learning'));
    expect(screen.getByTestId('screen-learning-lab')).toBeInTheDocument();
  });
});

describe('ScreenTimeline Complete Lifecycle, NIXL Scope, Decode Streaming, and Span Hierarchy', () => {
  it('renders 11 chronological stages, keeps per-request NIXL span unavailable, groups EPP scheduler spans, and handles failed/cancelled requests', async () => {
    const rawBackendRequests = [
      {
        request_id: 'req_live_full',
        trace_id: 'trace_full_001',
        mock_mode: false,
        model: 'Qwen/Qwen2.5-0.5B-Instruct',
        status: 'completed',
        http_status: 200,
        created_at: '2026-10-27T09:00:00.000Z',
        completed_at: '2026-10-27T09:00:00.760Z',
        prefill_pod_name: 'qwen25-pd-disagg-prefill-0',
        prefill_node_name: 'gke-prefill-pool-node-a',
        prefill_endpoint: '10.24.2.8:8000',
        decode_pod_name: 'qwen25-pd-disagg-decode-0',
        decode_node_name: 'gke-decode-pool-node-b',
        selected_endpoint: 'qwen25-pd-disagg-decode-0 (10.24.0.14:8000)',
        timings: {
          ttft_ms: { value: 84.6, observation_kind: 'measured' },
          prefill_duration_ms: { value: 33.2, observation_kind: 'observed' },
          decode_duration_ms: { value: 716.0, observation_kind: 'observed' },
          coordinator_overhead_ms: { value: 0.4, observation_kind: 'observed' },
          total_duration_ms: { value: 760.0, observation_kind: 'measured' },
          mean_itl_ms: { value: 21.8, observation_kind: 'derived' },
          p95_itl_ms: { value: 24.0, observation_kind: 'derived' },
          decode_tokens_per_sec: { value: 45.8, observation_kind: 'derived' },
          itl_samples_ms: [21.2, 22.4, 21.8],
          prompt_tokens: 49,
          completion_tokens: 32,
        },
        nixl_window: {
          observation_kind: 'aggregate',
          source: 'decode-vllm (:8200/metrics) & prefill-vllm (:8000/metrics)',
          transport_backend: 'UCX TCP over Pod network (DRAM-to-DRAM)',
          kv_connector: 'NixlConnector (nixlv2)',
          transfer_count_delta: 1,
          bytes_transferred_delta: 786432,
          xfer_time_seconds_delta: 0.00205,
          post_time_seconds_delta: 0.00011,
          failed_transfers_delta: 0,
          external_prefix_hits_delta: 49,
          evidence_observed: true,
        },
        events: [
          {
            event_type: 'request.accepted',
            timestamp: '2026-10-27T09:00:00.000Z',
            elapsed_ms: 0,
            observation_kind: 'observed',
            message: 'Accepted request',
          },
          {
            event_type: 'prefill.completed',
            timestamp: '2026-10-27T09:00:00.050Z',
            elapsed_ms: 17.2,
            duration_ms: 33.2,
            observation_kind: 'observed',
            role: 'prefill',
            pod_name: 'qwen25-pd-disagg-prefill-0',
            node_name: 'gke-prefill-pool-node-a',
            message: 'Remote prefill executed on qwen25-pd-disagg-prefill-0 (33.20 ms)',
          },
          {
            event_type: 'model.first_token',
            timestamp: '2026-10-27T09:00:00.084Z',
            elapsed_ms: 84.6,
            duration_ms: 84.6,
            observation_kind: 'measured',
            role: 'decode',
            pod_name: 'qwen25-pd-disagg-decode-0',
            node_name: 'gke-decode-pool-node-b',
            message: 'First non-empty token arrived',
          },
          {
            event_type: 'model.token',
            timestamp: '2026-10-27T09:00:00.106Z',
            elapsed_ms: 105.8,
            duration_ms: 21.2,
            observation_kind: 'measured',
            role: 'decode',
            message: 'Streamed token #2 (ITL 21.20 ms)',
          },
          {
            event_type: 'model.token',
            timestamp: '2026-10-27T09:00:00.128Z',
            elapsed_ms: 128.2,
            duration_ms: 22.4,
            observation_kind: 'measured',
            role: 'decode',
            message: 'Streamed token #3 (ITL 22.40 ms)',
          },
        ],
      },
      {
        request_id: 'req_failed_429',
        trace_id: 'trace_fail_429',
        mock_mode: false,
        model: 'Qwen/Qwen2.5-0.5B-Instruct',
        status: 'failed',
        http_status: 429,
        failure_scope: 'rejected_prerouting',
        error_message: 'HTTP 429: saturation threshold exceeded',
        created_at: '2026-10-27T09:01:00.000Z',
        timings: {},
        events: [],
      },
    ];

    const normalized = normalizeRequests(rawBackendRequests);
    expect(normalized).toHaveLength(2);
    expect(normalized[0].lifecycle_stages).toHaveLength(11);
    expect(normalized[0].prefill_duration_ms).toBe(33.2);
    expect(normalized[1].status).toBe('failed');

    const rawTrace = {
      request_id: 'req_live_full',
      trace_id: 'trace_full_001',
      observation_kind: 'observed',
      spans: [
        {
          span_id: 'sp_root',
          trace_id: 'trace_full_001',
          service_name: 'pd-observer-api',
          operation_name: 'observer.infer',
          start_time: '2026-10-27T09:00:00.000Z',
          duration_ms: 760.0,
          observation_kind: 'observed',
          attributes: { 'llm_d.request_id': 'req_live_full' },
        },
        {
          span_id: 'sp_epp_orch',
          parent_span_id: 'sp_root',
          trace_id: 'trace_full_001',
          service_name: 'llm-d-router/epp',
          operation_name: 'request_orchestration',
          pod_name: 'llm-d-router-epp-0',
          node_name: 'gke-system-node',
          start_time: '2026-10-27T09:00:00.002Z',
          duration_ms: 0.4,
          observation_kind: 'observed',
          attributes: { 'llm_d.epp.pd.disaggregation_used': true },
        },
        {
          span_id: 'sp_epp_filter',
          parent_span_id: 'sp_epp_orch',
          trace_id: 'trace_full_001',
          service_name: 'llm-d-router/epp',
          operation_name: 'filter_endpoints',
          start_time: '2026-10-27T09:00:00.002Z',
          duration_ms: 0.02,
          observation_kind: 'observed',
          attributes: { 'llm_d.epp.filter.candidate_endpoints': 2 },
        },
        {
          span_id: 'sp_sidecar_prefill',
          parent_span_id: 'sp_epp_orch',
          trace_id: 'trace_full_001',
          service_name: 'llm-d-disagg-sidecar',
          operation_name: 'prefill',
          role: 'prefill',
          pod_name: 'qwen25-pd-disagg-prefill-0',
          node_name: 'gke-prefill-pool-node-a',
          start_time: '2026-10-27T09:00:00.017Z',
          duration_ms: 33.2,
          observation_kind: 'observed',
          attributes: {
            'llm_d.pd_proxy.prefill_target': '10.24.2.8:8000',
            'llm_d.pd_proxy.prefill.duration_ms': 33.2,
          },
        },
      ],
    };

    const normTrace = normalizeTrace(rawTrace);
    expect(normTrace.spans).toHaveLength(4);
    expect(normTrace.spans[3].start_offset_ms).toBe(17);

    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string) => {
        if (url.includes('/trace')) {
          return { ok: true, json: async () => rawTrace };
        }
        if (url.includes('/api/requests/req_live_full')) {
          return { ok: true, json: async () => rawBackendRequests[0] };
        }
        return { ok: true, json: async () => ({}) };
      })
    );

    render(
      <ScreenTimeline
        requests={normalized}
        selectedRequestId="req_live_full"
        onSelectRequest={() => {}}
      />
    );

    await waitFor(() => {
      expect(
        screen.getByTestId('trace-span-row-sp_sidecar_prefill')
      ).toBeInTheDocument();
    });

    // Verify per-request transfer span status is explicitly Unavailable
    expect(
      screen.getByTestId('nixl-per-request-span-status')
    ).toHaveTextContent(/unavailable/i);

    // Verify collapsible EPP scheduler sub-spans group is rendered
    expect(
      screen.getByTestId('collapsible-epp-scheduler-spans')
    ).toBeInTheDocument();

    // Verify collapsible token stream is rendered
    expect(screen.getByTestId('collapsible-token-stream')).toBeInTheDocument();

    // Click a stage card in the 11-stage overview to inspect it
    fireEvent.click(screen.getByTestId('lifecycle-stage-prefill_execution'));
    expect(screen.getByTestId('selected-stage-inspector')).toHaveTextContent(
      /Prefill Execution & KV-Cache Production/i
    );

    // Click a span row to expand its attributes
    fireEvent.click(screen.getByTestId('trace-span-row-sp_sidecar_prefill'));
    expect(
      screen.getByTestId('trace-span-attrs-sp_sidecar_prefill')
    ).toHaveTextContent('10.24.2.8:8000');
  });

  it('normalizes timestamps against request start, sorts events chronologically, distinguishes event semantics, keeps KV transfer offset null, and treats completion as a milestone', async () => {
    const rawOutOfOrderRequest = {
      request_id: 'req_chronological_001',
      trace_id: 'trace_chrono_001',
      mock_mode: false,
      model: 'Qwen/Qwen2.5-0.5B-Instruct',
      status: 'completed',
      http_status: 200,
      created_at: '2026-10-27T10:00:00.000Z',
      completed_at: '2026-10-27T10:00:00.620Z',
      prefill_pod_name: 'qwen25-pd-disagg-prefill-0',
      prefill_node_name: 'gke-prefill-node-1',
      prefill_endpoint: '10.24.2.8:8000',
      decode_pod_name: 'qwen25-pd-disagg-decode-0',
      decode_node_name: 'gke-decode-node-1',
      selected_endpoint: 'qwen25-pd-disagg-decode-0 (10.24.0.14:8000)',
      timings: {
        ttft_ms: { value: 92.4, observation_kind: 'measured' },
        prefill_duration_ms: { value: 31.8, observation_kind: 'observed' },
        decode_duration_ms: { value: 571.6, observation_kind: 'observed' },
        coordinator_overhead_ms: { value: 0.42, observation_kind: 'observed' },
        total_duration_ms: { value: 620.0, observation_kind: 'measured' },
        mean_itl_ms: { value: 21.1, observation_kind: 'derived' },
        p95_itl_ms: { value: 23.0, observation_kind: 'derived' },
      },
      nixl_window: {
        observation_kind: 'aggregate',
        source: 'decode-vllm (:8200/metrics) & prefill-vllm (:8000/metrics)',
        captured_before_at: '2026-10-27T09:59:59.998Z',
        captured_after_at: '2026-10-27T10:00:00.622Z',
        transport_backend: 'UCX TCP over Pod network (DRAM-to-DRAM)',
        kv_connector: 'NixlConnector (nixlv2)',
        transfer_count_delta: 1,
        bytes_transferred_delta: 786432,
        xfer_time_seconds_delta: 0.00192,
        post_time_seconds_delta: 0.00011,
        failed_transfers_delta: 0,
        evidence_observed: true,
      },
      // Simulate raw events arriving out of order before sorting
      events: [
        {
          event_type: 'request.accepted',
          timestamp: '2026-10-27T10:00:00.000Z',
          elapsed_ms: 0.05,
          observation_kind: 'observed',
          message: 'Observer accepted inference request',
        },
        {
          event_type: 'model.request.started',
          timestamp: '2026-10-27T10:00:00.091Z',
          elapsed_ms: 91.2,
          observation_kind: 'measured',
          role: 'decode',
          message: 'Upstream HTTP 200 streaming headers received',
        },
        {
          event_type: 'routing.started',
          timestamp: '2026-10-27T10:00:00.002Z',
          elapsed_ms: 2.1,
          duration_ms: 0.42,
          observation_kind: 'observed',
          role: 'router',
          message: 'EPP orchestrated P/D scheduling',
        },
        {
          event_type: 'endpoint.selected',
          timestamp: '2026-10-27T10:00:00.002Z',
          elapsed_ms: 2.4,
          duration_ms: 0.08,
          observation_kind: 'observed',
          role: 'router',
          message: 'Selected prefill and decode endpoints',
        },
        {
          event_type: 'prefill.started',
          timestamp: '2026-10-27T10:00:00.014Z',
          elapsed_ms: 14.0,
          observation_kind: 'observed',
          role: 'prefill',
          message: 'Sidecar dispatched remote prefill',
        },
        {
          event_type: 'prefill.completed',
          timestamp: '2026-10-27T10:00:00.045Z',
          elapsed_ms: 45.8,
          span_start_ms: 14.0,
          duration_ms: 31.8,
          observation_kind: 'observed',
          role: 'prefill',
          message: 'Remote prefill completed (31.80 ms)',
        },
        {
          event_type: 'nixl.transfer.window',
          elapsed_ms: null,
          duration_ms: 999.9, // Should be sanitized to undefined for aggregate window
          observation_kind: 'aggregate',
          role: 'transfer',
          message: 'NIXL KV-cache transfer delta observed',
          attributes: {
            measurement_scope: 'prometheus_scrape_window_aggregate',
            captured_before_at: '2026-10-27T09:59:59.998Z',
            captured_after_at: '2026-10-27T10:00:00.622Z',
          },
        },
        {
          event_type: 'decode.started',
          timestamp: '2026-10-27T10:00:00.046Z',
          elapsed_ms: 46.2,
          observation_kind: 'observed',
          role: 'decode',
          message: 'Sidecar dispatched local decode request',
        },
        {
          event_type: 'model.first_token',
          timestamp: '2026-10-27T10:00:00.092Z',
          elapsed_ms: 92.4,
          span_start_ms: 46.2,
          duration_ms: 46.2,
          observation_kind: 'measured',
          role: 'decode',
          message: 'First token emitted (TTFT 92.40 ms)',
        },
        {
          event_type: 'model.stream.completed',
          timestamp: '2026-10-27T10:00:00.618Z',
          elapsed_ms: 617.8,
          span_start_ms: 92.4,
          duration_ms: 525.4,
          observation_kind: 'measured',
          role: 'decode',
          message: 'Decode streaming finished',
        },
        {
          event_type: 'request.completed',
          timestamp: '2026-10-27T10:00:00.620Z',
          elapsed_ms: 620.0,
          duration_ms: 620.0, // Should be sanitized to undefined (milestone)
          observation_kind: 'measured',
          message: 'Completed P/D request',
        },
      ],
    };

    const [normReq] = normalizeRequests([rawOutOfOrderRequest]);

    // 1. Chronological sorting of events & KV transfer spliced between prefill_completed and decode_started
    const eventTypes = normReq.events.map((e) => e.type);
    expect(eventTypes).toEqual([
      'request_received',
      'routing_started',
      'endpoint_selected',
      'prefill_started',
      'prefill_completed',
      'kv_transfer_observed',
      'decode_started',
      'response_headers_received',
      'first_token_emitted',
      'decode_completed',
      'request_completed',
    ]);

    // 2. Distinct prefill_started (milestone at start) vs prefill_completed (span end with span_start_ms & duration)
    const prefillStartEv = normReq.events.find((e) => e.type === 'prefill_started')!;
    const prefillEndEv = normReq.events.find((e) => e.type === 'prefill_completed')!;
    expect(prefillStartEv.elapsed_ms).toBe(14.0);
    expect(prefillStartEv.stage_duration_ms).toBeUndefined();
    expect(prefillEndEv.elapsed_ms).toBe(45.8);
    expect(prefillEndEv.span_start_ms).toBe(14.0);
    expect(prefillEndEv.stage_duration_ms).toBe(31.8);

    // 3. KV transfer event and Stage 7 have null offset and null duration (never fabricated per-request span)
    const kvEv = normReq.events.find((e) => e.type === 'kv_transfer_observed')!;
    expect(kvEv.elapsed_ms).toBeNull();
    expect(kvEv.stage_duration_ms).toBeUndefined();

    const kvStage = normReq.lifecycle_stages!.find((s) => s.stage_id === 'kv_cache_transfer')!;
    expect(kvStage.start_offset_ms).toBeNull();
    expect(kvStage.duration_ms).toBeNull();
    expect(kvStage.position_basis).toBe('inferred_between_prefill_and_decode');
    expect(kvStage.measurement_window).toBe(
      '2026-10-27T09:59:59.998Z -> 2026-10-27T10:00:00.622Z'
    );

    // 4. Completion is a milestone (duration_ms: null / stage_duration_ms: undefined), while total E2E stays on request
    const completionEv = normReq.events.find((e) => e.type === 'request_completed')!;
    expect(completionEv.elapsed_ms).toBe(620.0);
    expect(completionEv.stage_duration_ms).toBeUndefined();

    const completionStage = normReq.lifecycle_stages!.find((s) => s.stage_id === 'request_completion')!;
    expect(completionStage.start_offset_ms).toBe(620.0);
    expect(completionStage.duration_ms).toBeNull();
    expect(normReq.e2e_latency_ms).toBe(620.0);

    // 5. Render ScreenTimeline and verify UI representation of span vs event offset, inferred KV stage, and milestone completion
    const fetchMock = vi.fn(async () => ({ ok: false, json: async () => null }));
    vi.stubGlobal('fetch', fetchMock);

    render(
      <ScreenTimeline
        requests={[normReq]}
        selectedRequestId="req_chronological_001"
        onSelectRequest={() => {}}
      />
    );

    await waitFor(() => {
      expect(fetchMock).toHaveBeenCalledTimes(2);
    });

    expect(screen.getByTestId('lifecycle-stage-kv_cache_transfer')).toHaveTextContent(
      /Inferred \(Post-Prefill\)/i
    );
    expect(screen.getByTestId('lifecycle-stage-request_completion')).toHaveTextContent(
      /Milestone/i
    );
    expect(screen.getByTestId('lifecycle-event-prefill_completed')).toHaveTextContent(
      /span: \+14\.00 → \+45\.80 ms \(dur: 31\.80 ms\)/i
    );
    expect(screen.getByTestId('lifecycle-event-kv_transfer_observed')).toHaveTextContent(
      /Inferred Position \(Post-Prefill\)/i
    );
    expect(screen.getByTestId('lifecycle-event-response_headers_received')).toHaveTextContent(
      /HTTP 200 Response Headers Arrived/i
    );
    expect(screen.getByTestId('lifecycle-event-request_completed')).toHaveTextContent(
      /Milestone · E2E Summary: 620\.00 ms/i
    );
  });
});

describe('Normalization Provenance Integrity & Error Surfaces', () => {
  it('normalizes backend /api/config mock_mode and default_model accurately', () => {
    const cfg = normalizeConfig({
      mock_mode: true,
      namespace: 'custom-ns',
      default_model: 'Qwen/Qwen2.5-0.5B-Instruct',
      disaggregated_set_name: 'custom-pd',
      upstream_url: 'http://gateway.local',
      redact_prompts: true,
    });
    expect(cfg.execution_mode).toBe('simulated');
    expect(cfg.namespace).toBe('custom-ns');
    expect(cfg.model_id).toBe('Qwen/Qwen2.5-0.5B-Instruct');
    expect(cfg.gateway_url).toBe('http://gateway.local');
  });

  it('extracts real worker series in normalizeMetrics and keeps unavailable KV cache null', () => {
    const withSeries = normalizeMetrics({
      mock_mode: false,
      nixl: {
        transfer_count_total: 7,
        bytes_transferred_total: 65536,
        observation_kind: 'aggregate',
      },
      series: [
        { name: 'llm_d_epp_request_total', value: 19 },
        { name: 'prefill_vllm_requests_running', value: 2 },
        { name: 'prefill_vllm_requests_waiting', value: 1 },
        { name: 'prefill_vllm_kv_cache_usage_percent', value: 0.45 },
        { name: 'decode_vllm_requests_running', value: 3 },
        { name: 'decode_vllm_kv_cache_usage_percent', value: 14.2 },
      ],
    });
    expect(withSeries.epp_requests_total).toBe(19);
    expect(withSeries.prefill.num_requests_running).toBe(2);
    expect(withSeries.prefill.num_requests_waiting).toBe(1);
    expect(withSeries.prefill.kv_cache_usage_percent).toBe(0.45);
    expect(withSeries.decode.num_requests_running).toBe(3);
    expect(withSeries.decode.kv_cache_usage_percent).toBe(14.2);

    const missingKV = normalizeMetrics({
      mock_mode: false,
      nixl: { transfer_count_total: 0 },
      series: [],
    });
    expect(missingKV.prefill.kv_cache_usage_percent).toBeNull();
    expect(missingKV.decode.kv_cache_usage_percent).toBeNull();
  });

  it('does not fabricate verified_separate_nodes or fake pods in normalizeBenchmarks', () => {
    const [unverified] = normalizeBenchmarks({
      runs: [
        {
          run_id: 'bench_unverified',
          name: 'Same Node Check',
          is_simulated: false,
          verified_separate_nodes: false,
          measured_count: 1,
          completed_count: 1,
          samples: [
            {
              index: 0,
              request_id: 'req_1',
              status: 'completed',
              duration_ms: 100,
              prefill_node_name: 'shared-node',
              decode_node_name: 'shared-node',
              separate_nodes: false,
            },
          ],
        },
      ],
    });
    expect(unverified.name).toBe('Same Node Check');
    expect(unverified.verified_separate_nodes).toBe(false);
    expect(unverified.samples[0].prefill_node_name).toBe('shared-node');
    expect(unverified.samples[0].separate_nodes).toBe(false);
  });

  it('renders an accessible alert banner when POST /api/infer fails', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(async (url: string, init?: RequestInit) => {
        if (url.includes('/api/infer') && init?.method === 'POST') {
          return {
            ok: false,
            status: 400,
            statusText: 'Bad Request',
            headers: new Headers(),
            json: async () => ({
              error: { message: 'model not in configured allowlist' },
            }),
          };
        }
        if (url.includes('/api/config')) {
          return {
            ok: true,
            json: async () => ({ mock_mode: true, namespace: 'llm-d-pd-lab' }),
          };
        }
        if (url.includes('/api/topology')) {
          return { ok: true, json: async () => mockTopology };
        }
        if (url.includes('/api/metrics')) {
          return { ok: true, json: async () => mockMetrics };
        }
        if (url.includes('/api/requests')) {
          return { ok: true, json: async () => [] };
        }
        if (url.includes('/api/benchmarks')) {
          return { ok: true, json: async () => [] };
        }
        return { ok: true, json: async () => ({}) };
      })
    );

    render(<App />);
    await waitFor(() => {
      expect(screen.getByTestId('send-request-btn')).toBeInTheDocument();
    });

    fireEvent.click(screen.getByTestId('send-request-btn'));

    await waitFor(() => {
      expect(screen.getByTestId('request-error-banner')).toHaveTextContent(
        /model not in configured allowlist/i
      );
    });
    expect(screen.getByTestId('request-error-banner')).toHaveAttribute(
      'role',
      'alert'
    );
    expect(screen.getByTestId('active-lifecycle-stage')).toHaveTextContent(
      /request_failed/i
    );
  });
});
