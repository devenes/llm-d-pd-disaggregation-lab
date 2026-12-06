export type ObservationProvenance =
  | 'observed'
  | 'measured'
  | 'derived'
  | 'aggregate'
  | 'unavailable'
  | 'simulated';

export interface DisaggregatedSetRoleInfo {
  name: string;
  replicas: number;
  ready_replicas: number;
}

export interface DisaggregatedSetInfo {
  name: string;
  namespace: string;
  api_version: string;
  roles: DisaggregatedSetRoleInfo[];
  ready: boolean;
  labels?: Record<string, string>;
}

export interface LWSInfo {
  name: string;
  namespace: string;
  role: string;
  replicas: number;
  ready_replicas: number;
  size: number;
}

export interface TopologyPodInfo {
  name: string;
  namespace: string;
  role: 'prefill' | 'decode' | 'router' | 'telemetry' | 'app' | string;
  node_name: string;
  pod_ip: string;
  phase: string;
  ready: boolean;
  containers: string[];
  labels?: Record<string, string>;
  ports?: number[];
  sidecar_enabled?: boolean;
}

export interface TopologyNodeInfo {
  name: string;
  zone: string;
  instance_type: string;
  workload_pool: string;
  pd_role: string;
  gpu_product?: string;
  allocatable_cpu?: string;
  allocatable_memory?: string;
  allocatable_gpus?: string;
  ready: boolean;
  labels?: Record<string, string>;
}

export interface NodeSeparationVerdict {
  verified_separate_nodes: boolean;
  prefill_nodes: string[];
  decode_nodes: string[];
  shared_nodes?: string[];
  explanation: string;
  provenance: ObservationProvenance;
}

export interface TopologySnapshot {
  timestamp: string;
  execution_mode: 'live' | 'simulated' | string;
  namespace: string;
  model_id: string;
  provenance: ObservationProvenance;
  disaggregated_set: DisaggregatedSetInfo;
  leader_worker_sets: LWSInfo[];
  pods: TopologyPodInfo[];
  nodes: TopologyNodeInfo[];
  node_separation: NodeSeparationVerdict;
}

export type LifecycleEventType =
  | 'request_received'
  | 'gateway_forwarded'
  | 'routing_started'
  | 'endpoint_selected'
  | 'prefill_started'
  | 'prefill_completed'
  | 'kv_transfer_observed'
  | 'decode_started'
  | 'response_headers_received'
  | 'first_token_emitted'
  | 'decode_token'
  | 'decode_completed'
  | 'request_completed'
  | 'request_cancelled'
  | 'request_failed'
  | 'trace_enriched';

export type LifecycleStageCategory =
  | 'ingress'
  | 'routing'
  | 'prefill'
  | 'transfer'
  | 'decode'
  | 'streaming'
  | 'completion';

export type LifecycleStageStatus =
  | 'completed'
  | 'in_progress'
  | 'failed'
  | 'cancelled'
  | 'unavailable'
  | 'inferred';

export interface LifecycleStage {
  stage_id: string;
  index: number;
  title: string;
  category: LifecycleStageCategory;
  status: LifecycleStageStatus;
  start_offset_ms: number | null;
  duration_ms?: number | null;
  timestamp?: string;
  position_basis?: string;
  measurement_window?: string;
  source: string;
  observation_kind: ObservationProvenance;
  pod_name?: string;
  node_name?: string;
  target_endpoint?: string;
  summary: string;
  unavailable_note?: string;
  related_span_ids?: string[];
  attributes?: Record<string, unknown>;
}

export interface LifecycleEvent {
  request_id: string;
  trace_id?: string;
  span_id?: string;
  parent_span_id?: string;
  raw_event_type?: string;
  type: LifecycleEventType;
  component?: string;
  role?: string;
  source?: string;
  timestamp: string;
  elapsed_ms: number | null;
  span_start_ms?: number | null;
  stage_duration_ms?: number;
  provenance: ObservationProvenance;
  prefill_pod?: string;
  prefill_node?: string;
  decode_pod?: string;
  decode_node?: string;
  message: string;
  metadata?: Record<string, unknown>;
}

export interface RequestRecord {
  request_id: string;
  trace_id: string;
  execution_mode: 'live' | 'simulated' | string;
  model: string;
  router_mode?: string;
  priority_band?: string;
  prompt_preview: string;
  prompt_chars: number;
  max_tokens: number;
  temperature: number;
  started_at: string;
  completed_at?: string;
  status: 'in_progress' | 'completed' | 'failed' | 'cancelled';
  http_status?: number;
  failure_scope?: string;
  error?: string;
  ttft_ms: number;
  ttft_provenance: ObservationProvenance;
  e2e_latency_ms: number;
  e2e_provenance: ObservationProvenance;
  upstream_headers_ms?: number | null;
  upstream_headers_provenance?: ObservationProvenance;
  prefill_duration_ms?: number | null;
  prefill_duration_provenance?: ObservationProvenance;
  decode_duration_ms?: number | null;
  decode_duration_provenance?: ObservationProvenance;
  coordinator_overhead_ms?: number | null;
  coordinator_overhead_provenance?: ObservationProvenance;
  mean_itl_ms: number;
  p95_itl_ms: number;
  itl_provenance: ObservationProvenance;
  tpot_ms: number;
  tpot_provenance: ObservationProvenance;
  itl_series_ms?: number[];
  input_tokens?: number;
  output_tokens: number;
  output_text?: string;
  tokens_per_second: number;
  prefill_pod_name: string;
  prefill_node_name: string;
  prefill_endpoint?: string;
  decode_pod_name: string;
  decode_node_name: string;
  decode_endpoint?: string;
  selected_endpoint?: string;
  candidate_endpoints?: string[];
  disaggregation_used?: boolean;
  epp_token_count?: number | null;
  epp_token_backend?: string;
  verified_separate_nodes: boolean;
  routing_provenance: ObservationProvenance;
  nixl_kv_transfer_status: string;
  nixl_kv_transfer_provenance: ObservationProvenance;
  nixl_xfer_Delta_count: number;
  nixl_xfer_Delta_time_ms: number;
  nixl_post_Delta_time_ms?: number;
  nixl_bytes_Delta: number;
  nixl_failed_Delta_count?: number;
  nixl_expired_Delta_count?: number;
  nixl_prefix_hits_Delta?: number;
  nixl_source?: string;
  nixl_transport_backend?: string;
  nixl_kv_connector?: string;
  nixl_captured_before_at?: string;
  nixl_captured_after_at?: string;
  nixl_explanation?: string;
  lifecycle_stages?: LifecycleStage[];
  events: LifecycleEvent[];
}

export interface SpanInfo {
  trace_id: string;
  span_id: string;
  parent_span_id?: string;
  service_name: string;
  component?: string;
  role?: string;
  pod_name?: string;
  node_name?: string;
  operation_name: string;
  start_time?: string;
  end_time?: string;
  start_time_unix_us: number;
  start_offset_ms?: number;
  duration_ms: number;
  status?: string;
  tags?: Record<string, string>;
  attributes?: Record<string, unknown>;
  provenance: ObservationProvenance;
}

export interface TraceResponse {
  request_id: string;
  trace_id: string;
  provenance: ObservationProvenance;
  spans: SpanInfo[];
  note?: string;
}

export interface NIXLWorkerMetrics {
  role: string;
  pod_name?: string;
  nixl_xfer_time_count: number;
  nixl_xfer_time_sum_seconds: number;
  nixl_mean_xfer_time_ms: number;
  nixl_post_time_count: number;
  nixl_post_time_sum_seconds: number;
  nixl_bytes_transferred_sum: number;
  nixl_bytes_transferred_count: number;
  nixl_num_failed_transfers: number;
  nixl_num_kv_expired_reqs: number;
  external_prefix_cache_hits: number;
  external_prefix_cache_queries: number;
  kv_cache_usage_percent: number | null;
  num_requests_running: number;
  num_requests_waiting: number;
  e2e_request_latency_sum_seconds: number;
  e2e_request_latency_count: number;
  ttft_sum_seconds: number;
  ttft_count: number;
}

export interface MetricsSnapshot {
  timestamp: string;
  execution_mode: 'live' | 'simulated' | string;
  provenance: ObservationProvenance;
  prefill: NIXLWorkerMetrics;
  decode: NIXLWorkerMetrics;
  sidecar_requests_total: number;
  epp_requests_total: number;
  nixl_side_channel_port: number;
  nixl_transport_description: string;
}

export interface BenchmarkRunConfig {
  name?: string;
  prompt_preset: 'short' | 'medium' | 'long' | string;
  custom_prompt?: string;
  max_tokens: number;
  temperature: number;
  concurrency: number;
  repetitions: number;
  warmup_requests: number;
}

export interface BenchmarkSample {
  index: number;
  request_id: string;
  status: string;
  ttft_ms: number;
  e2e_latency_ms: number;
  mean_itl_ms: number;
  p95_itl_ms: number;
  tpot_ms: number;
  output_tokens: number;
  tokens_per_second: number;
  prefill_pod_name: string;
  prefill_node_name: string;
  decode_pod_name: string;
  decode_node_name: string;
  separate_nodes: boolean;
}

export interface BenchmarkSummary {
  id: string;
  name: string;
  execution_mode: 'live' | 'simulated' | string;
  provenance: ObservationProvenance;
  started_at: string;
  completed_at: string;
  config: BenchmarkRunConfig;
  total_requests: number;
  successful_requests: number;
  failed_requests: number;
  verified_separate_nodes: boolean;
  ttft_p50_ms: number;
  ttft_p95_ms: number;
  ttft_mean_ms: number;
  e2e_p50_ms: number;
  e2e_p95_ms: number;
  e2e_mean_ms: number;
  itl_p50_ms: number;
  itl_p95_ms: number;
  itl_mean_ms: number;
  mean_tokens_per_sec: number;
  total_output_tokens: number;
  nixl_xfer_count_delta: number;
  nixl_bytes_transferred_delta: number;
  nixl_mean_xfer_ms: number;
  nixl_failed_transfers_delta: number;
  prefix_cache_hits_delta: number;
  samples: BenchmarkSample[];
}

export interface ConfigSnapshot {
  execution_mode: 'live' | 'simulated' | string;
  namespace: string;
  model_id: string;
  disaggregated_set_name: string;
  gateway_url: string;
  prometheus_url: string;
  jaeger_query_url: string;
  redact_prompts: boolean;
}
