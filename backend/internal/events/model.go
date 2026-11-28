package events

import "time"

// SchemaVersion is the stable contract version for browser lifecycle events.
const SchemaVersion = "1"

// EventType enumerates all supported P/D disaggregation inference lifecycle event types.
type EventType string

const (
	EventRequestAccepted      EventType = "request.accepted"
	EventGatewayForwarded     EventType = "gateway.forwarded"
	EventQueueObserved        EventType = "queue.observed"
	EventRoutingStarted       EventType = "routing.started"
	EventEndpointSelected     EventType = "endpoint.selected"
	EventPrefillStarted       EventType = "prefill.started"
	EventPrefillCompleted     EventType = "prefill.completed"
	EventNIXLTransferWindow   EventType = "nixl.transfer.window"
	EventDecodeStarted        EventType = "decode.started"
	EventModelRequestStarted  EventType = "model.request.started"
	EventModelFirstToken      EventType = "model.first_token"
	EventModelToken           EventType = "model.token"
	EventModelStreamCompleted EventType = "model.stream.completed"
	EventRequestCompleted     EventType = "request.completed"
	EventRequestCancelled     EventType = "request.cancelled"
	EventRequestFailed        EventType = "request.failed"
	EventTraceEnriched        EventType = "trace.enriched"
)

// ObservationKind classifies how an event, timing, or metric was obtained.
type ObservationKind string

const (
	ObservationObserved    ObservationKind = "observed"
	ObservationMeasured    ObservationKind = "measured"
	ObservationAggregate   ObservationKind = "aggregate"
	ObservationDerived     ObservationKind = "derived"
	ObservationUnavailable ObservationKind = "unavailable"
	ObservationSimulated   ObservationKind = "simulated"
)

// EventEnvelope is the typed wire schema emitted over SSE and returned by /api/requests/{id}/events.
type EventEnvelope struct {
	SchemaVersion   string          `json:"schema_version"`
	RequestID       string          `json:"request_id"`
	TraceID         string          `json:"trace_id,omitempty"`
	EventID         string          `json:"event_id"`
	Timestamp       string          `json:"timestamp,omitempty"`
	SourceTimestamp string          `json:"source_timestamp"`
	Sequence        int             `json:"sequence"`
	EventType       EventType       `json:"event_type"`
	Component       string          `json:"component"`
	Role            string          `json:"role,omitempty"`
	NodeName        string          `json:"node_name,omitempty"`
	PodName         string          `json:"pod_name,omitempty"`
	SpanID          string          `json:"span_id,omitempty"`
	ParentSpanID    string          `json:"parent_span_id,omitempty"`
	ElapsedMs       *float64        `json:"elapsed_ms"`
	SpanStartMs     *float64        `json:"span_start_ms,omitempty"`
	DurationMs      *float64        `json:"duration_ms,omitempty"`
	DurationNs      *int64          `json:"duration_ns,omitempty"`
	Status          string          `json:"status"`
	Attributes      map[string]any  `json:"attributes"`
	ObservationKind ObservationKind `json:"observation_kind"`
	Source          string          `json:"source"`
	Message         string          `json:"message"`
}

// ClassifiedValue pairs a numeric value with its observation classification and data source metadata.
type ClassifiedValue struct {
	Value           *float64        `json:"value"`
	Unit            string          `json:"unit"`
	ObservationKind ObservationKind `json:"observation_kind"`
	Source          string          `json:"source"`
	Explanation     string          `json:"explanation"`
}

// NIXLWindowDelta captures before/after Prometheus counter and histogram deltas observed on the
// Decode and Prefill workers during a request window. It is explicitly classified as "aggregate"
// (or "simulated" in mock mode) because Prometheus counters/histograms measure scrape-window activity
// rather than emitting per-request span IDs.
type NIXLWindowDelta struct {
	ObservationKind         ObservationKind `json:"observation_kind"`
	Source                  string          `json:"source"`
	TransportBackend        string          `json:"transport_backend"`
	KVConnector             string          `json:"kv_connector"`
	CapturedBeforeAt        string          `json:"captured_before_at"`
	CapturedAfterAt         string          `json:"captured_after_at"`
	TransferCountDelta      float64         `json:"transfer_count_delta"`
	BytesTransferredDelta   float64         `json:"bytes_transferred_delta"`
	XferTimeSecondsDelta    float64         `json:"xfer_time_seconds_delta"`
	PostTimeSecondsDelta    float64         `json:"post_time_seconds_delta"`
	FailedTransfersDelta    float64         `json:"failed_transfers_delta"`
	ExpiredReqsDelta        float64         `json:"expired_reqs_delta"`
	ExternalPrefixHitsDelta float64         `json:"external_prefix_hits_delta"`
	EvidenceObserved        bool            `json:"evidence_observed"`
	Explanation             string          `json:"explanation"`
}

// TimingBreakdown holds per-request measured and derived timings with explicit provenance.
type TimingBreakdown struct {
	RequestStartTimestamp  string          `json:"request_start_timestamp"`
	UpstreamHeadersMs      ClassifiedValue `json:"upstream_headers_ms"`
	TTFTMs                 ClassifiedValue `json:"ttft_ms"`
	PrefillDurationMs      ClassifiedValue `json:"prefill_duration_ms"`
	CoordinatorOverheadMs  ClassifiedValue `json:"coordinator_overhead_ms"`
	DecodeDurationMs       ClassifiedValue `json:"decode_duration_ms"`
	NIXLTransferStageMs    ClassifiedValue `json:"nixl_transfer_stage_ms"`
	TotalDurationMs        ClassifiedValue `json:"total_duration_ms"`
	MeanITLMs              ClassifiedValue `json:"mean_itl_ms"`
	P95ITLMs               ClassifiedValue `json:"p95_itl_ms"`
	DecodeTokensPerSec     ClassifiedValue `json:"decode_tokens_per_sec"`
	EndToEndTokensPerSec   ClassifiedValue `json:"e2e_tokens_per_sec"`
	ITLSamplesMs           []float64       `json:"itl_samples_ms"`
	PromptTokens           int             `json:"prompt_tokens"`
	CompletionTokens       int             `json:"completion_tokens"`
	PromptTokensSource     string          `json:"prompt_tokens_source,omitempty"`
	CompletionTokensSource string          `json:"completion_tokens_source,omitempty"`
	EPPTokenCount          *int            `json:"epp_token_count,omitempty"`
	EPPTokenBackend        string          `json:"epp_token_backend,omitempty"`
}

// SpanNode represents a trace span correlated with the inference request.
type SpanNode struct {
	SpanID          string          `json:"span_id"`
	ParentSpanID    string          `json:"parent_span_id,omitempty"`
	TraceID         string          `json:"trace_id"`
	OperationName   string          `json:"operation_name"`
	ServiceName     string          `json:"service_name"`
	Component       string          `json:"component"`
	Role            string          `json:"role,omitempty"`
	NodeName        string          `json:"node_name,omitempty"`
	PodName         string          `json:"pod_name,omitempty"`
	StartTime       string          `json:"start_time"`
	EndTime         string          `json:"end_time"`
	StartOffsetMs   float64         `json:"start_offset_ms"`
	DurationNs      int64           `json:"duration_ns"`
	DurationMs      float64         `json:"duration_ms"`
	ObservationKind ObservationKind `json:"observation_kind"`
	Status          string          `json:"status"`
	Attributes      map[string]any  `json:"attributes"`
}

// TraceRecord holds the trace correlation state for a request.
type TraceRecord struct {
	RequestID        string          `json:"request_id"`
	TraceID          string          `json:"trace_id"`
	RequestStartTime string          `json:"request_start_time,omitempty"`
	Status           string          `json:"status"` // pending | enriched | partial | unavailable | timeout
	ObservationKind  ObservationKind `json:"observation_kind"`
	Backend          string          `json:"backend"`
	EnrichedAt       string          `json:"enriched_at,omitempty"`
	ErrorMessage     string          `json:"error_message,omitempty"`
	Spans            []SpanNode      `json:"spans"`
}

// NodeState describes how a topology node participated in a request.
type NodeState struct {
	NodeID          string          `json:"node_id"`
	Role            string          `json:"role,omitempty"`
	PodName         string          `json:"pod_name,omitempty"`
	K8sNodeName     string          `json:"k8s_node_name,omitempty"`
	Status          string          `json:"status"` // observed | skipped | unavailable | configured | error
	ObservationKind ObservationKind `json:"observation_kind"`
	Detail          string          `json:"detail"`
}

// LifecycleStage represents one chronological stage of the P/D inference lifecycle for a request.
type LifecycleStage struct {
	StageID           string          `json:"stage_id"`
	Index             int             `json:"index"`
	Title             string          `json:"title"`
	Category          string          `json:"category"` // ingress | routing | prefill | transfer | decode | streaming | completion
	Status            string          `json:"status"`   // completed | in_progress | failed | cancelled | unavailable | inferred
	StartOffsetMs     *float64        `json:"start_offset_ms"`
	DurationMs        *float64        `json:"duration_ms,omitempty"`
	Timestamp         string          `json:"timestamp,omitempty"`
	PositionBasis     string          `json:"position_basis,omitempty"`
	MeasurementWindow string          `json:"measurement_window,omitempty"`
	Source            string          `json:"source"`
	ObservationKind   ObservationKind `json:"observation_kind"`
	PodName           string          `json:"pod_name,omitempty"`
	NodeName          string          `json:"node_name,omitempty"`
	TargetEndpoint    string          `json:"target_endpoint,omitempty"`
	Summary           string          `json:"summary"`
	UnavailableNote   string          `json:"unavailable_note,omitempty"`
	RelatedSpanIDs    []string        `json:"related_span_ids,omitempty"`
	Attributes        map[string]any  `json:"attributes,omitempty"`
}

// RequestRecord stores the complete lifecycle state of a single P/D inference request in memory.
type RequestRecord struct {
	RequestID          string           `json:"request_id"`
	TraceID            string           `json:"trace_id"`
	Model              string           `json:"model"`
	RouterMode         string           `json:"router_mode"`
	PriorityBand       string           `json:"priority_band"`
	Stream             bool             `json:"stream"`
	MockMode           bool             `json:"mock_mode"`
	Scenario           string           `json:"scenario,omitempty"`
	Status             string           `json:"status"` // in_flight | completed | cancelled | failed
	HTTPStatus         int              `json:"http_status"`
	FailureScope       string           `json:"failure_scope,omitempty"` // rejected_prerouting | routed_upstream_error
	DisaggregationUsed *bool            `json:"disaggregation_used,omitempty"`
	SelectedEndpoint   string           `json:"selected_endpoint,omitempty"`
	PrefillEndpoint    string           `json:"prefill_endpoint,omitempty"`
	PrefillPodName     string           `json:"prefill_pod_name,omitempty"`
	PrefillNodeName    string           `json:"prefill_node_name,omitempty"`
	DecodeEndpoint     string           `json:"decode_endpoint,omitempty"`
	DecodePodName      string           `json:"decode_pod_name,omitempty"`
	DecodeNodeName     string           `json:"decode_node_name,omitempty"`
	CandidateEndpoints []string         `json:"candidate_endpoints,omitempty"`
	CreatedAt          time.Time        `json:"created_at"`
	CompletedAt        *time.Time       `json:"completed_at,omitempty"`
	ErrorMessage       string           `json:"error_message,omitempty"`
	PromptMetadata     map[string]any   `json:"prompt_metadata"`
	Timings            TimingBreakdown  `json:"timings"`
	NIXLWindow         *NIXLWindowDelta `json:"nixl_window,omitempty"`
	LifecycleStages    []LifecycleStage `json:"lifecycle_stages"`
	Events             []EventEnvelope  `json:"events"`
	Trace              TraceRecord      `json:"trace"`
	Topology           []NodeState      `json:"topology"`
}
