package events

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/redact"
	"github.com/google/uuid"
)

// Hub manages bounded in-memory request records and per-request SSE event subscriptions.
type Hub struct {
	mu            sync.RWMutex
	maxRetained   int
	redactPrompts bool
	order         []string
	records       map[string]*RequestRecord
	subscribers   map[string]map[chan EventEnvelope]struct{}
}

// EmitMeta supplies optional role, Kubernetes pod/node, span correlation, and status fields for EmitWithMeta.
type EmitMeta struct {
	Role                string
	NodeName            string
	PodName             string
	SpanID              string
	ParentSpanID        string
	Status              string
	TimestampOverride   string
	ElapsedOverrideMs   *float64
	SpanStartOverrideMs *float64
	OmitElapsedOffset   bool
}

// NewHub creates a bounded in-memory event hub.
func NewHub(maxRetained int, redactPrompts bool) *Hub {
	if maxRetained <= 0 {
		maxRetained = 200
	}
	return &Hub{
		maxRetained:   maxRetained,
		redactPrompts: redactPrompts,
		order:         make([]string, 0, maxRetained),
		records:       make(map[string]*RequestRecord, maxRetained),
		subscribers:   make(map[string]map[chan EventEnvelope]struct{}),
	}
}

// CreateRequest initializes and stores a new RequestRecord, evicting the oldest if capacity is reached.
func (h *Hub) CreateRequest(reqID, traceID, model, routerMode, priorityBand string, stream, mockMode bool, scenario string, promptMeta map[string]any, startTime time.Time) *RequestRecord {
	h.mu.Lock()
	defer h.mu.Unlock()

	_, alreadyExists := h.records[reqID]
	if !alreadyExists && len(h.order) >= h.maxRetained {
		oldest := h.order[0]
		h.order = h.order[1:]
		delete(h.records, oldest)
		if subs, ok := h.subscribers[oldest]; ok {
			for ch := range subs {
				close(ch)
			}
			delete(h.subscribers, oldest)
		}
	}

	traceKind := ObservationObserved
	if mockMode {
		traceKind = ObservationSimulated
	}

	rec := &RequestRecord{
		RequestID:      reqID,
		TraceID:        traceID,
		Model:          model,
		RouterMode:     routerMode,
		PriorityBand:   priorityBand,
		Stream:         stream,
		MockMode:       mockMode,
		Scenario:       scenario,
		Status:         "in_flight",
		CreatedAt:      startTime,
		PromptMetadata: promptMeta,
		Timings: TimingBreakdown{
			RequestStartTimestamp: startTime.UTC().Format(time.RFC3339Nano),
			UpstreamHeadersMs: ClassifiedValue{
				Unit:            "ms",
				ObservationKind: ObservationUnavailable,
				Source:          "pd-observer-api",
				Explanation:     "Time from request start until HTTP response headers arrive from upstream.",
			},
			TTFTMs: ClassifiedValue{
				Unit:            "ms",
				ObservationKind: ObservationUnavailable,
				Source:          "pd-observer-api",
				Explanation:     "True Time To First Token: measured arrival of the first non-empty text token chunk at the Observer API.",
			},
			PrefillDurationMs: ClassifiedValue{
				Unit:            "ms",
				ObservationKind: ObservationUnavailable,
				Source:          "llm-d-disagg-sidecar",
				Explanation:     "Remote prefill phase duration observed from the Decode routing sidecar 'prefill' OpenTelemetry span.",
			},
			CoordinatorOverheadMs: ClassifiedValue{
				Unit:            "ms",
				ObservationKind: ObservationUnavailable,
				Source:          "llm-d-disagg-sidecar",
				Explanation:     "Disaggregation sidecar coordination overhead observed from llm_d.pd_proxy.coordinator_overhead_ms.",
			},
			DecodeDurationMs: ClassifiedValue{
				Unit:            "ms",
				ObservationKind: ObservationUnavailable,
				Source:          "llm-d-disagg-sidecar",
				Explanation:     "Local decode phase duration (including NIXL KV pull and token streaming) observed from the 'decode' OpenTelemetry span.",
			},
			NIXLTransferStageMs: ClassifiedValue{
				Unit:            "ms",
				ObservationKind: ObservationUnavailable,
				Source:          "vllm-nixl-connector",
				Explanation:     "vLLM NixlConnector exports aggregate Prometheus histograms (vllm:nixl_xfer_time_seconds) rather than per-request trace spans. Inspect nixl_window for scrape-window transfer deltas.",
			},
			TotalDurationMs: ClassifiedValue{
				Unit:            "ms",
				ObservationKind: ObservationUnavailable,
				Source:          "pd-observer-api",
				Explanation:     "End-to-end request duration measured by the Observer API.",
			},
			MeanITLMs: ClassifiedValue{
				Unit:            "ms",
				ObservationKind: ObservationUnavailable,
				Source:          "pd-observer-api",
				Explanation:     "Mean inter-token latency derived from consecutive streamed token arrival timestamps.",
			},
			P95ITLMs: ClassifiedValue{
				Unit:            "ms",
				ObservationKind: ObservationUnavailable,
				Source:          "pd-observer-api",
				Explanation:     "95th percentile inter-token latency derived from streamed token arrival intervals.",
			},
			DecodeTokensPerSec: ClassifiedValue{
				Unit:            "tok/s",
				ObservationKind: ObservationUnavailable,
				Source:          "pd-observer-api",
				Explanation:     "Decode throughput derived from post-first-token generation window.",
			},
			EndToEndTokensPerSec: ClassifiedValue{
				Unit:            "tok/s",
				ObservationKind: ObservationUnavailable,
				Source:          "pd-observer-api",
				Explanation:     "End-to-end output token rate derived from total completion tokens divided by total request duration.",
			},
			ITLSamplesMs: []float64{},
		},
		Events: []EventEnvelope{},
		Trace: TraceRecord{
			RequestID:        reqID,
			TraceID:          traceID,
			RequestStartTime: startTime.UTC().Format(time.RFC3339Nano),
			Status:           "pending",
			ObservationKind:  traceKind,
			Backend:          "jaeger-otlp",
			Spans:            []SpanNode{},
		},
		Topology: DefaultTopology(mockMode),
	}
	NormalizeRequestTimeline(rec)
	rec.Topology = ComputeTopology(rec)
	rec.LifecycleStages = ComputeLifecycleStages(rec)

	if !alreadyExists {
		h.order = append(h.order, reqID)
	}
	h.records[reqID] = rec
	return cloneRecord(rec)
}

// Emit appends a correlated lifecycle event to the request and notifies live SSE subscribers.
func (h *Hub) Emit(reqID string, eventType EventType, source, component, message string, obsKind ObservationKind, durationNs *int64, attrs map[string]any) (EventEnvelope, bool) {
	return h.EmitWithMeta(reqID, eventType, source, component, message, obsKind, durationNs, attrs, EmitMeta{})
}

// EmitWithMeta appends a correlated lifecycle event with explicit role, node, pod, and span metadata.
func (h *Hub) EmitWithMeta(reqID string, eventType EventType, source, component, message string, obsKind ObservationKind, durationNs *int64, attrs map[string]any, meta EmitMeta) (EventEnvelope, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	rec, ok := h.records[reqID]
	if !ok {
		return EventEnvelope{}, false
	}

	seq := len(rec.Events) + 1
	cleanAttrs := redact.SanitizeAttributes(attrs, h.redactPrompts)
	var durCopy *int64
	var durMs *float64
	if durationNs != nil && eventType != EventNIXLTransferWindow {
		v := *durationNs
		durCopy = &v
		ms := roundMs(float64(v) / 1e6)
		durMs = &ms
	}

	role := meta.Role
	if role == "" {
		role = defaultRoleForComponent(component)
	}
	status := meta.Status
	if status == "" {
		status = defaultStatusForEvent(eventType, obsKind)
	}
	now := time.Now().UTC()
	sourceTs := now.Format(time.RFC3339Nano)

	var (
		eventTs    string
		elapsedPtr *float64
		spanStart  *float64
	)
	if meta.SpanStartOverrideMs != nil && *meta.SpanStartOverrideMs >= 0 {
		s := roundMs(*meta.SpanStartOverrideMs)
		spanStart = &s
	}

	if eventType == EventNIXLTransferWindow || meta.OmitElapsedOffset {
		eventTs = ""
		elapsedPtr = nil
		if meta.TimestampOverride != "" {
			sourceTs = meta.TimestampOverride
		}
	} else {
		elapsedVal := roundMs(math.Max(0, now.Sub(rec.CreatedAt).Seconds()*1000))
		if eventType == EventRequestAccepted {
			elapsedVal = 0
		}
		if meta.TimestampOverride != "" {
			eventTs = meta.TimestampOverride
			if parsed, err := time.Parse(time.RFC3339Nano, meta.TimestampOverride); err == nil && !rec.CreatedAt.IsZero() {
				elapsedVal = roundMs(math.Max(0, parsed.Sub(rec.CreatedAt).Seconds()*1000))
			}
		}
		if meta.ElapsedOverrideMs != nil && *meta.ElapsedOverrideMs >= 0 {
			elapsedVal = roundMs(*meta.ElapsedOverrideMs)
			if eventTs == "" && !rec.CreatedAt.IsZero() {
				eventTs = rec.CreatedAt.Add(time.Duration(elapsedVal * 1e6)).UTC().Format(time.RFC3339Nano)
			}
		}
		if eventTs == "" {
			eventTs = sourceTs
		}
		elapsedPtr = &elapsedVal
	}

	env := EventEnvelope{
		SchemaVersion:   SchemaVersion,
		RequestID:       reqID,
		TraceID:         rec.TraceID,
		EventID:         fmt.Sprintf("evt_%s_%03d", uuid.NewString()[:8], seq),
		Timestamp:       eventTs,
		SourceTimestamp: sourceTs,
		Sequence:        seq,
		EventType:       eventType,
		Component:       component,
		Role:            role,
		NodeName:        meta.NodeName,
		PodName:         meta.PodName,
		SpanID:          meta.SpanID,
		ParentSpanID:    meta.ParentSpanID,
		ElapsedMs:       elapsedPtr,
		SpanStartMs:     spanStart,
		DurationMs:      durMs,
		DurationNs:      durCopy,
		Status:          status,
		Attributes:      cleanAttrs,
		ObservationKind: obsKind,
		Source:          source,
		Message:         redact.ScrubString(message),
	}

	rec.Events = append(rec.Events, env)
	NormalizeRequestTimeline(rec)
	rec.Topology = ComputeTopology(rec)
	rec.LifecycleStages = ComputeLifecycleStages(rec)

	for i := range rec.Events {
		if rec.Events[i].EventID == env.EventID {
			env = rec.Events[i]
			break
		}
	}

	if subs, exists := h.subscribers[reqID]; exists {
		for ch := range subs {
			select {
			case ch <- env:
			default:
			}
		}
	}

	return env, true
}

func defaultRoleForComponent(component string) string {
	switch component {
	case "observer-api":
		return "client"
	case "gateway-proxy":
		return "gateway"
	case "epp", "inference-pool":
		return "router"
	case "disagg-sidecar", "decode-sidecar":
		return "decode-sidecar"
	case "prefill-worker":
		return "prefill"
	case "decode-worker", "model-server":
		return "decode"
	case "nixl-transfer":
		return "transfer"
	case "otel-collector", "jaeger", "prometheus":
		return "telemetry"
	default:
		return "system"
	}
}

func defaultStatusForEvent(eventType EventType, obsKind ObservationKind) string {
	if obsKind == ObservationSimulated {
		return "simulated"
	}
	switch eventType {
	case EventRequestFailed:
		return "error"
	case EventRequestCancelled:
		return "cancelled"
	case EventRequestCompleted, EventPrefillCompleted, EventModelStreamCompleted, EventTraceEnriched:
		return "completed"
	default:
		return "ok"
	}
}

// UpdateRequest applies a mutation function to a stored RequestRecord under lock.
func (h *Hub) UpdateRequest(reqID string, fn func(rec *RequestRecord)) bool {
	h.mu.Lock()
	defer h.mu.Unlock()

	rec, ok := h.records[reqID]
	if !ok {
		return false
	}
	fn(rec)
	NormalizeRequestTimeline(rec)
	rec.Topology = ComputeTopology(rec)
	rec.LifecycleStages = ComputeLifecycleStages(rec)
	return true
}

// GetRequest returns a deep copy of a stored RequestRecord.
func (h *Hub) GetRequest(reqID string) (*RequestRecord, bool) {
	h.mu.RLock()
	defer h.mu.RUnlock()

	rec, ok := h.records[reqID]
	if !ok {
		return nil, false
	}
	return cloneRecord(rec), true
}

// ListRequests returns recent requests in reverse chronological order.
func (h *Hub) ListRequests(limit int) []*RequestRecord {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if limit <= 0 || limit > len(h.order) {
		limit = len(h.order)
	}
	out := make([]*RequestRecord, 0, limit)
	for i := len(h.order) - 1; i >= 0 && len(out) < limit; i-- {
		if rec, ok := h.records[h.order[i]]; ok {
			out = append(out, cloneRecord(rec))
		}
	}
	return out
}

// Subscribe returns a snapshot of existing events for reqID plus a live channel for subsequent events.
func (h *Hub) Subscribe(reqID string) ([]EventEnvelope, chan EventEnvelope, func(), bool) {
	h.mu.Lock()
	defer h.mu.Unlock()

	rec, ok := h.records[reqID]
	if !ok {
		return nil, nil, nil, false
	}

	snapshot := make([]EventEnvelope, len(rec.Events))
	copy(snapshot, rec.Events)

	ch := make(chan EventEnvelope, 128)
	if _, exists := h.subscribers[reqID]; !exists {
		h.subscribers[reqID] = make(map[chan EventEnvelope]struct{})
	}
	h.subscribers[reqID][ch] = struct{}{}

	var once sync.Once
	unsub := func() {
		once.Do(func() {
			h.mu.Lock()
			defer h.mu.Unlock()
			if subs, exists := h.subscribers[reqID]; exists {
				if _, ok := subs[ch]; ok {
					delete(subs, ch)
					close(ch)
				}
			}
		})
	}

	return snapshot, ch, unsub, true
}

// FinalizeTimings populates measured and derived timing fields on the RequestRecord.
func FinalizeTimings(rec *RequestRecord, headersDur, ttftDur, totalDur *time.Duration, itlSamplesMs []float64, promptTokens, completionTokens int, prefillSpanMs *float64) {
	measuredKind := ObservationMeasured
	derivedKind := ObservationDerived
	observedKind := ObservationObserved
	if rec.MockMode {
		measuredKind = ObservationSimulated
		derivedKind = ObservationSimulated
		observedKind = ObservationSimulated
	}

	rec.Timings.PromptTokens = promptTokens
	rec.Timings.CompletionTokens = completionTokens

	if headersDur != nil {
		ms := roundMs(float64(headersDur.Nanoseconds()) / 1e6)
		rec.Timings.UpstreamHeadersMs.Value = &ms
		rec.Timings.UpstreamHeadersMs.ObservationKind = measuredKind
	}

	if ttftDur != nil {
		ms := roundMs(float64(ttftDur.Nanoseconds()) / 1e6)
		rec.Timings.TTFTMs.Value = &ms
		rec.Timings.TTFTMs.ObservationKind = measuredKind
	}

	if prefillSpanMs != nil {
		v := roundMs(*prefillSpanMs)
		rec.Timings.PrefillDurationMs.Value = &v
		rec.Timings.PrefillDurationMs.ObservationKind = observedKind
		rec.Timings.PrefillDurationMs.Explanation = "Observed directly from Decode routing sidecar 'prefill' OpenTelemetry span."
	}

	if totalDur != nil {
		ms := roundMs(float64(totalDur.Nanoseconds()) / 1e6)
		rec.Timings.TotalDurationMs.Value = &ms
		rec.Timings.TotalDurationMs.ObservationKind = measuredKind

		if completionTokens > 0 && ms > 0 {
			e2eTps := roundMs(float64(completionTokens) / (ms / 1000.0))
			rec.Timings.EndToEndTokensPerSec.Value = &e2eTps
			rec.Timings.EndToEndTokensPerSec.ObservationKind = derivedKind
		}

		if ttftDur != nil && completionTokens > 1 {
			decodeWindowSec := (totalDur.Seconds() - ttftDur.Seconds())
			if decodeWindowSec > 0.001 {
				decodeTps := roundMs(float64(completionTokens-1) / decodeWindowSec)
				rec.Timings.DecodeTokensPerSec.Value = &decodeTps
				rec.Timings.DecodeTokensPerSec.ObservationKind = derivedKind
			}
		}
	}

	if len(itlSamplesMs) > 0 {
		cleanSamples := make([]float64, len(itlSamplesMs))
		var sum float64
		for i, v := range itlSamplesMs {
			cleanSamples[i] = roundMs(v)
			sum += v
		}
		rec.Timings.ITLSamplesMs = cleanSamples
		mean := roundMs(sum / float64(len(itlSamplesMs)))
		rec.Timings.MeanITLMs.Value = &mean
		rec.Timings.MeanITLMs.ObservationKind = derivedKind

		sorted := make([]float64, len(cleanSamples))
		copy(sorted, cleanSamples)
		sort.Float64s(sorted)
		idx := int(math.Ceil(0.95*float64(len(sorted)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(sorted) {
			idx = len(sorted) - 1
		}
		p95 := roundMs(sorted[idx])
		rec.Timings.P95ITLMs.Value = &p95
		rec.Timings.P95ITLMs.ObservationKind = derivedKind
	}
}

// DefaultTopology returns the initial configured P/D topology node states before observations arrive.
func DefaultTopology(mockMode bool) []NodeState {
	kind := ObservationObserved
	if mockMode {
		kind = ObservationSimulated
	}
	return []NodeState{
		{NodeID: "client", Role: "client", Status: "observed", ObservationKind: kind, Detail: "Client playground / benchmark harness"},
		{NodeID: "observer-api", Role: "client", Status: "observed", ObservationKind: kind, Detail: "Go P/D Observer API (:8080) with SSE & W3C trace propagation"},
		{NodeID: "gateway-proxy", Role: "gateway", Status: "configured", ObservationKind: ObservationUnavailable, Detail: "Envoy proxy (:8081) in llm-d-router-epp pod"},
		{NodeID: "epp", Role: "router", Status: "configured", ObservationKind: ObservationUnavailable, Detail: "llm-d Endpoint Picker (:9002 ext_proc) with disagg-profile-handler"},
		{NodeID: "disaggregatedset", Role: "orchestration", Status: "configured", ObservationKind: ObservationUnavailable, Detail: "DisaggregatedSet (disaggregatedset.x-k8s.io/v1) managing prefill & decode LWS roles"},
		{NodeID: "disagg-sidecar", Role: "decode-sidecar", Status: "configured", ObservationKind: ObservationUnavailable, Detail: "llm-d-router-disagg-sidecar (:8000, --kv-connector=nixlv2) in Decode Pod"},
		{NodeID: "prefill-worker", Role: "prefill", Status: "configured", ObservationKind: ObservationUnavailable, Detail: "Prefill vLLM Worker (:8000, NixlConnector kv_producer) on prefill-pool node"},
		{NodeID: "nixl-transfer", Role: "transfer", Status: "configured", ObservationKind: ObservationUnavailable, Detail: "NIXL KV-Cache Transfer Path (UCX TCP over Pod network, side-channel :5600)"},
		{NodeID: "decode-worker", Role: "decode", Status: "configured", ObservationKind: ObservationUnavailable, Detail: "Decode vLLM Worker (:8200, NixlConnector kv_consumer) on decode-pool node"},
		{NodeID: "otel-collector", Role: "telemetry", Status: "configured", ObservationKind: ObservationUnavailable, Detail: "OpenTelemetry Collector (:4317) -> Jaeger trace backend"},
		{NodeID: "prometheus", Role: "telemetry", Status: "configured", ObservationKind: ObservationAggregate, Detail: "Prometheus scraping EPP (:9090), Prefill (:8000), Decode (:8200), Sidecar (:9091)"},
	}
}

// ComputeTopology updates topology node states based on the actual events and spans recorded for a request.
func ComputeTopology(rec *RequestRecord) []NodeState {
	nodes := DefaultTopology(rec.MockMode)
	byID := make(map[string]*NodeState, len(nodes))
	for i := range nodes {
		byID[nodes[i].NodeID] = &nodes[i]
	}

	kind := ObservationObserved
	if rec.MockMode {
		kind = ObservationSimulated
	}

	for _, ev := range rec.Events {
		switch ev.EventType {
		case EventGatewayForwarded:
			byID["gateway-proxy"].Status = "observed"
			byID["gateway-proxy"].ObservationKind = ev.ObservationKind
			byID["gateway-proxy"].Detail = ev.Message
		case EventQueueObserved, EventRoutingStarted:
			byID["epp"].Status = "observed"
			byID["epp"].ObservationKind = ev.ObservationKind
			byID["epp"].Detail = ev.Message
		case EventEndpointSelected:
			byID["epp"].Status = "observed"
			byID["epp"].ObservationKind = ev.ObservationKind
			byID["disaggregatedset"].Status = "observed"
			byID["disaggregatedset"].ObservationKind = ev.ObservationKind
			if ep, ok := ev.Attributes["selected_endpoint"].(string); ok && ep != "" {
				byID["disaggregatedset"].Detail = fmt.Sprintf("EPP selected Decode endpoint %s", ep)
			}
		case EventPrefillStarted, EventPrefillCompleted:
			byID["disagg-sidecar"].Status = "observed"
			byID["disagg-sidecar"].ObservationKind = ev.ObservationKind
			byID["prefill-worker"].Status = "observed"
			byID["prefill-worker"].ObservationKind = ev.ObservationKind
			byID["prefill-worker"].Detail = ev.Message
			if ev.PodName != "" {
				byID["prefill-worker"].PodName = ev.PodName
			}
			if ev.NodeName != "" {
				byID["prefill-worker"].K8sNodeName = ev.NodeName
			}
		case EventNIXLTransferWindow:
			byID["nixl-transfer"].Status = "observed"
			byID["nixl-transfer"].ObservationKind = ev.ObservationKind
			byID["nixl-transfer"].Detail = ev.Message
		case EventDecodeStarted, EventModelRequestStarted, EventModelFirstToken, EventModelToken, EventModelStreamCompleted:
			byID["disagg-sidecar"].Status = "observed"
			byID["disagg-sidecar"].ObservationKind = ev.ObservationKind
			byID["decode-worker"].Status = "observed"
			byID["decode-worker"].ObservationKind = ev.ObservationKind
			byID["decode-worker"].Detail = ev.Message
			if ev.PodName != "" {
				byID["decode-worker"].PodName = ev.PodName
			}
			if ev.NodeName != "" {
				byID["decode-worker"].K8sNodeName = ev.NodeName
			}
		case EventRequestFailed:
			if ev.Component == "epp" || ev.Component == "gateway-proxy" {
				byID[ev.Component].Status = "error"
				byID[ev.Component].ObservationKind = ev.ObservationKind
				byID[ev.Component].Detail = ev.Message
				byID["prefill-worker"].Status = "skipped"
				byID["decode-worker"].Status = "skipped"
			}
		case EventTraceEnriched:
			byID["otel-collector"].Status = "observed"
			byID["otel-collector"].ObservationKind = ev.ObservationKind
			byID["otel-collector"].Detail = ev.Message
		}
	}

	if rec.PrefillPodName != "" {
		byID["prefill-worker"].PodName = rec.PrefillPodName
		byID["prefill-worker"].K8sNodeName = rec.PrefillNodeName
		byID["prefill-worker"].Status = "observed"
		byID["prefill-worker"].ObservationKind = kind
	}
	if rec.DecodePodName != "" {
		byID["decode-worker"].PodName = rec.DecodePodName
		byID["decode-worker"].K8sNodeName = rec.DecodeNodeName
		byID["decode-worker"].Status = "observed"
		byID["decode-worker"].ObservationKind = kind
		byID["disagg-sidecar"].PodName = rec.DecodePodName
		byID["disagg-sidecar"].K8sNodeName = rec.DecodeNodeName
		byID["disagg-sidecar"].Status = "observed"
		byID["disagg-sidecar"].ObservationKind = kind
	}
	if rec.NIXLWindow != nil && rec.NIXLWindow.EvidenceObserved {
		byID["nixl-transfer"].Status = "observed"
		byID["nixl-transfer"].ObservationKind = rec.NIXLWindow.ObservationKind
		byID["nixl-transfer"].Detail = fmt.Sprintf("NIXL UCX transfer delta: +%.0f transfers, +%.0f bytes", rec.NIXLWindow.TransferCountDelta, rec.NIXLWindow.BytesTransferredDelta)
	}
	if rec.SelectedEndpoint != "" {
		byID["epp"].Status = "observed"
		byID["epp"].ObservationKind = kind
		byID["disaggregatedset"].Status = "observed"
		byID["disaggregatedset"].ObservationKind = kind
		if !strings.Contains(byID["decode-worker"].Detail, rec.SelectedEndpoint) && byID["decode-worker"].Status == "observed" {
			byID["decode-worker"].Detail = fmt.Sprintf("%s [endpoint: %s]", byID["decode-worker"].Detail, rec.SelectedEndpoint)
		}
	}

	return nodes
}

func roundMs(v float64) float64 {
	return math.Round(v*100) / 100
}

func ptrMs(v float64) *float64 {
	r := roundMs(v)
	return &r
}

func eventLifecycleRank(t EventType) int {
	switch t {
	case EventRequestAccepted:
		return 10
	case EventGatewayForwarded:
		return 20
	case EventQueueObserved, EventRoutingStarted:
		return 30
	case EventEndpointSelected:
		return 40
	case EventPrefillStarted:
		return 50
	case EventPrefillCompleted:
		return 60
	case EventNIXLTransferWindow:
		return 70
	case EventDecodeStarted:
		return 80
	case EventModelRequestStarted:
		return 90
	case EventModelFirstToken:
		return 100
	case EventModelToken:
		return 110
	case EventModelStreamCompleted:
		return 120
	case EventRequestCompleted, EventRequestCancelled, EventRequestFailed:
		return 130
	case EventTraceEnriched:
		return 140
	default:
		return 150
	}
}

// NormalizeRequestTimeline normalizes all span and event offsets against the single request start time (rec.CreatedAt),
// distinguishes event occurrence timestamps from span start times and durations, strips any fabricated request-relative
// offset or per-request duration from aggregate NIXL transfer events, marks completion as a milestone, and sorts events
// chronologically.
func NormalizeRequestTimeline(rec *RequestRecord) {
	if rec == nil {
		return
	}
	reqStart := rec.CreatedAt
	if !reqStart.IsZero() {
		rec.Trace.RequestStartTime = reqStart.UTC().Format(time.RFC3339Nano)
	}

	var (
		eppRequestSpan       *SpanNode
		eppOrchSpan          *SpanNode
		eppPrefillProfSpan   *SpanNode
		eppDecodeProfSpan    *SpanNode
		eppPrepareDisaggSpan *SpanNode
		sidecarPrefillSpan   *SpanNode
		sidecarDecodeSpan    *SpanNode
	)

	for i := range rec.Trace.Spans {
		sp := &rec.Trace.Spans[i]
		if !reqStart.IsZero() && sp.StartTime != "" {
			if t, err := time.Parse(time.RFC3339Nano, sp.StartTime); err == nil {
				sp.StartOffsetMs = roundMs(math.Max(0, t.Sub(reqStart).Seconds()*1000))
				if sp.EndTime == "" && sp.DurationNs > 0 {
					sp.EndTime = t.Add(time.Duration(sp.DurationNs)).UTC().Format(time.RFC3339Nano)
				}
			}
		}
		lowerSvc := strings.ToLower(sp.ServiceName)
		lowerComp := strings.ToLower(sp.Component)
		lowerOp := strings.ToLower(sp.OperationName)
		switch {
		case strings.Contains(lowerSvc, "epp") || strings.Contains(lowerComp, "epp") || sp.Role == "router":
			switch lowerOp {
			case "request":
				eppRequestSpan = sp
			case "request_orchestration", "llm_d.epp":
				eppOrchSpan = sp
			case "prepare_disaggregation":
				eppPrepareDisaggSpan = sp
			case "run_scheduler_profile":
				profName, _ := sp.Attributes["llm_d.epp.scheduling.profile.name"].(string)
				if profName == "prefill" {
					eppPrefillProfSpan = sp
				} else if profName == "decode" {
					eppDecodeProfSpan = sp
				}
			}
		case strings.Contains(lowerSvc, "sidecar") || strings.Contains(lowerSvc, "disagg") || lowerOp == "prefill" || lowerOp == "decode":
			switch lowerOp {
			case "prefill":
				sidecarPrefillSpan = sp
			case "decode":
				sidecarDecodeSpan = sp
			}
		}
	}

	// Determine EPP endpoint selection span window if EPP spans are available
	var (
		eppSelStartMs float64
		eppSelEndMs   float64
		eppSelEndTime string
		eppSelSpan    *SpanNode
	)
	for _, candidate := range []*SpanNode{eppDecodeProfSpan, eppPrefillProfSpan, eppPrepareDisaggSpan} {
		if candidate == nil {
			continue
		}
		cStart := candidate.StartOffsetMs
		cEnd := roundMs(candidate.StartOffsetMs + candidate.DurationMs)
		if eppSelSpan == nil {
			eppSelStartMs = cStart
			eppSelEndMs = cEnd
			eppSelEndTime = candidate.EndTime
			eppSelSpan = candidate
		} else {
			if cStart < eppSelStartMs {
				eppSelStartMs = cStart
			}
			if cEnd >= eppSelEndMs {
				eppSelEndMs = cEnd
				eppSelEndTime = candidate.EndTime
				eppSelSpan = candidate
			}
		}
	}
	if eppSelSpan == nil && eppOrchSpan != nil {
		eppSelStartMs = eppOrchSpan.StartOffsetMs
		eppSelEndMs = roundMs(eppOrchSpan.StartOffsetMs + eppOrchSpan.DurationMs)
		eppSelEndTime = eppOrchSpan.EndTime
		eppSelSpan = eppOrchSpan
	}

	for i := range rec.Events {
		ev := &rec.Events[i]
		if ev.Attributes == nil {
			ev.Attributes = map[string]any{}
		}

		// Ensure ElapsedMs is populated from Timestamp if missing on non-NIXL events
		if ev.EventType != EventNIXLTransferWindow && ev.ElapsedMs == nil && ev.Timestamp != "" && !reqStart.IsZero() {
			if t, err := time.Parse(time.RFC3339Nano, ev.Timestamp); err == nil {
				ev.ElapsedMs = ptrMs(math.Max(0, t.Sub(reqStart).Seconds()*1000))
			}
		}

		switch ev.EventType {
		case EventRequestAccepted:
			if !reqStart.IsZero() {
				ev.Timestamp = reqStart.UTC().Format(time.RFC3339Nano)
			}
			ev.ElapsedMs = ptrMs(0)
			ev.SpanStartMs = nil
			ev.DurationMs = nil
			ev.DurationNs = nil

		case EventGatewayForwarded:
			ev.SpanStartMs = ptrMs(0)
			if ev.ElapsedMs != nil && *ev.ElapsedMs > 0 && ev.DurationMs == nil {
				ev.DurationMs = ptrMs(*ev.ElapsedMs)
			}

		case EventRoutingStarted:
			refSpan := eppOrchSpan
			if refSpan == nil {
				refSpan = eppRequestSpan
			}
			if refSpan != nil {
				if refSpan.StartTime != "" {
					ev.Timestamp = refSpan.StartTime
				}
				ev.ElapsedMs = ptrMs(refSpan.StartOffsetMs)
				ev.SpanStartMs = ptrMs(refSpan.StartOffsetMs)
				ev.DurationMs = ptrMs(refSpan.DurationMs)
				ev.SpanID = refSpan.SpanID
				ev.ParentSpanID = refSpan.ParentSpanID
				ev.Attributes["timestamp_source"] = "epp_otel_span"
			}

		case EventEndpointSelected:
			if eppSelSpan != nil {
				if eppSelEndTime != "" {
					ev.Timestamp = eppSelEndTime
				} else if !reqStart.IsZero() {
					ev.Timestamp = reqStart.Add(time.Duration(eppSelEndMs * 1e6)).UTC().Format(time.RFC3339Nano)
				}
				ev.ElapsedMs = ptrMs(eppSelEndMs)
				ev.SpanStartMs = ptrMs(eppSelStartMs)
				ev.DurationMs = ptrMs(math.Max(0.01, eppSelEndMs-eppSelStartMs))
				ev.SpanID = eppSelSpan.SpanID
				ev.ParentSpanID = eppSelSpan.ParentSpanID
				ev.Attributes["timestamp_source"] = "epp_otel_span"
			}
			if rec.PrefillPodName != "" {
				ev.Attributes["prefill_pod_name"] = rec.PrefillPodName
				ev.Attributes["prefill_node_name"] = rec.PrefillNodeName
				ev.Attributes["prefill_endpoint"] = rec.PrefillEndpoint
			}
			if rec.DecodePodName != "" {
				ev.Attributes["decode_pod_name"] = rec.DecodePodName
				ev.Attributes["decode_node_name"] = rec.DecodeNodeName
				if ev.PodName == "" {
					ev.PodName = rec.DecodePodName
					ev.NodeName = rec.DecodeNodeName
				}
			}
			if rec.PrefillPodName != "" && rec.DecodePodName != "" && !strings.Contains(ev.Message, rec.PrefillPodName) {
				ev.Message = fmt.Sprintf("EPP selected Prefill worker %s and Decode routing sidecar %s", rec.PrefillPodName, nonEmptyStr(rec.SelectedEndpoint, rec.DecodePodName))
			}

		case EventPrefillStarted:
			if sidecarPrefillSpan != nil {
				if sidecarPrefillSpan.StartTime != "" {
					ev.Timestamp = sidecarPrefillSpan.StartTime
				}
				ev.ElapsedMs = ptrMs(sidecarPrefillSpan.StartOffsetMs)
				ev.SpanStartMs = ptrMs(sidecarPrefillSpan.StartOffsetMs)
				ev.SpanID = sidecarPrefillSpan.SpanID
				ev.ParentSpanID = sidecarPrefillSpan.ParentSpanID
			}
			ev.DurationMs = nil
			ev.DurationNs = nil
			if rec.PrefillPodName != "" && ev.PodName == "" {
				ev.PodName = rec.PrefillPodName
				ev.NodeName = rec.PrefillNodeName
			}

		case EventPrefillCompleted:
			if sidecarPrefillSpan != nil {
				endMs := roundMs(sidecarPrefillSpan.StartOffsetMs + sidecarPrefillSpan.DurationMs)
				if sidecarPrefillSpan.EndTime != "" {
					ev.Timestamp = sidecarPrefillSpan.EndTime
				} else if !reqStart.IsZero() {
					ev.Timestamp = reqStart.Add(time.Duration(endMs * 1e6)).UTC().Format(time.RFC3339Nano)
				}
				ev.ElapsedMs = ptrMs(endMs)
				ev.SpanStartMs = ptrMs(sidecarPrefillSpan.StartOffsetMs)
				ev.DurationMs = ptrMs(sidecarPrefillSpan.DurationMs)
				ev.SpanID = sidecarPrefillSpan.SpanID
				ev.ParentSpanID = sidecarPrefillSpan.ParentSpanID
			} else if ev.DurationMs != nil && ev.ElapsedMs != nil && ev.SpanStartMs == nil {
				if *ev.ElapsedMs >= *ev.DurationMs {
					ev.SpanStartMs = ptrMs(roundMs(*ev.ElapsedMs - *ev.DurationMs))
				} else {
					startOff := *ev.ElapsedMs
					endOff := roundMs(startOff + *ev.DurationMs)
					ev.SpanStartMs = ptrMs(startOff)
					ev.ElapsedMs = ptrMs(endOff)
					if !reqStart.IsZero() {
						ev.Timestamp = reqStart.Add(time.Duration(endOff * 1e6)).UTC().Format(time.RFC3339Nano)
					}
				}
			}
			if rec.PrefillPodName != "" && ev.PodName == "" {
				ev.PodName = rec.PrefillPodName
				ev.NodeName = rec.PrefillNodeName
			}

		case EventNIXLTransferWindow:
			// Never assign an exact request-relative offset or per-request span duration to Prometheus scrape-window deltas.
			ev.Timestamp = ""
			ev.ElapsedMs = nil
			ev.SpanStartMs = nil
			ev.DurationMs = nil
			ev.DurationNs = nil
			ev.Attributes["per_request_transfer_span"] = "unavailable"
			ev.Attributes["measurement_scope"] = "prometheus_scrape_window_aggregate"
			ev.Attributes["inferred_lifecycle_position"] = "post_prefill_pre_decode"
			if rec.NIXLWindow != nil {
				ev.Attributes["captured_before_at"] = rec.NIXLWindow.CapturedBeforeAt
				ev.Attributes["captured_after_at"] = rec.NIXLWindow.CapturedAfterAt
				ev.Attributes["window_xfer_duration_ms"] = roundMs(rec.NIXLWindow.XferTimeSecondsDelta * 1000)
				if rec.NIXLWindow.CapturedAfterAt != "" {
					ev.SourceTimestamp = rec.NIXLWindow.CapturedAfterAt
				}
			}

		case EventDecodeStarted:
			if sidecarDecodeSpan != nil {
				if sidecarDecodeSpan.StartTime != "" {
					ev.Timestamp = sidecarDecodeSpan.StartTime
				}
				ev.ElapsedMs = ptrMs(sidecarDecodeSpan.StartOffsetMs)
				ev.SpanStartMs = ptrMs(sidecarDecodeSpan.StartOffsetMs)
				ev.SpanID = sidecarDecodeSpan.SpanID
				ev.ParentSpanID = sidecarDecodeSpan.ParentSpanID
				ev.Attributes["decode_span_duration_ms"] = sidecarDecodeSpan.DurationMs
			}
			// EventDecodeStarted represents decode request dispatch; keep DurationMs nil so it is not conflated with decode completion.
			ev.DurationMs = nil
			ev.DurationNs = nil
			if rec.DecodePodName != "" && ev.PodName == "" {
				ev.PodName = rec.DecodePodName
				ev.NodeName = rec.DecodeNodeName
			}

		case EventModelRequestStarted:
			// Response headers arrival milestone from Decode routing sidecar.
			ev.Component = "decode-sidecar"
			ev.Role = "decode-sidecar"
			ev.SpanStartMs = nil
			ev.DurationMs = nil
			ev.DurationNs = nil

		case EventModelFirstToken:
			if ev.ElapsedMs != nil {
				ttftVal := *ev.ElapsedMs
				if sidecarDecodeSpan != nil && sidecarDecodeSpan.StartOffsetMs <= ttftVal {
					ev.SpanStartMs = ptrMs(sidecarDecodeSpan.StartOffsetMs)
					ev.DurationMs = ptrMs(roundMs(ttftVal - sidecarDecodeSpan.StartOffsetMs))
				} else if rec.Timings.UpstreamHeadersMs.Value != nil && *rec.Timings.UpstreamHeadersMs.Value <= ttftVal {
					ev.SpanStartMs = ptrMs(*rec.Timings.UpstreamHeadersMs.Value)
					ev.DurationMs = ptrMs(roundMs(ttftVal - *rec.Timings.UpstreamHeadersMs.Value))
				} else if ev.DurationMs != nil && math.Abs(*ev.DurationMs-ttftVal) < 0.05 {
					ev.DurationMs = nil
					ev.DurationNs = nil
				}
			}

		case EventModelStreamCompleted:
			if ev.ElapsedMs != nil {
				streamEndVal := *ev.ElapsedMs
				if rec.Timings.TTFTMs.Value != nil && streamEndVal >= *rec.Timings.TTFTMs.Value {
					ev.SpanStartMs = ptrMs(*rec.Timings.TTFTMs.Value)
					ev.DurationMs = ptrMs(roundMs(streamEndVal - *rec.Timings.TTFTMs.Value))
					ev.Attributes["decode_stream_duration_ms"] = *ev.DurationMs
				} else if ev.DurationMs != nil && rec.Timings.TotalDurationMs.Value != nil && math.Abs(*ev.DurationMs-*rec.Timings.TotalDurationMs.Value) < 1.0 {
					ev.DurationMs = nil
					ev.DurationNs = nil
				}
			}
			if rec.Timings.DecodeDurationMs.Value != nil {
				ev.Attributes["sidecar_decode_span_ms"] = *rec.Timings.DecodeDurationMs.Value
			}

		case EventRequestCompleted, EventRequestCancelled, EventRequestFailed:
			// Completion is a milestone; total E2E duration stays in the request summary and attributes.
			ev.SpanStartMs = nil
			ev.DurationMs = nil
			ev.DurationNs = nil
			if rec.Timings.TotalDurationMs.Value != nil {
				totalVal := *rec.Timings.TotalDurationMs.Value
				ev.ElapsedMs = ptrMs(totalVal)
				ev.Attributes["total_duration_ms"] = totalVal
				if rec.CompletedAt != nil {
					ev.Timestamp = rec.CompletedAt.UTC().Format(time.RFC3339Nano)
				} else if !reqStart.IsZero() {
					ev.Timestamp = reqStart.Add(time.Duration(totalVal * 1e6)).UTC().Format(time.RFC3339Nano)
				}
			}
		}
	}

	// Separate timed events (which have a request-relative ElapsedMs) from scrape-window NIXL transfer events
	// (which intentionally have ElapsedMs == nil), sort timed events chronologically with a strict weak ordering,
	// and splice NIXL transfer events at their inferred lifecycle position between prefill completion and decode start.
	hasPrefill := false
	for i := range rec.Events {
		if rec.Events[i].EventType == EventPrefillStarted || rec.Events[i].EventType == EventPrefillCompleted {
			hasPrefill = true
			break
		}
	}

	timedEvents := make([]EventEnvelope, 0, len(rec.Events))
	nixlEvents := make([]EventEnvelope, 0, 1)
	for i := range rec.Events {
		if rec.Events[i].EventType == EventNIXLTransferWindow || rec.Events[i].ElapsedMs == nil {
			nixlEvents = append(nixlEvents, rec.Events[i])
		} else {
			timedEvents = append(timedEvents, rec.Events[i])
		}
	}

	effectiveSortKeyMs := func(ev *EventEnvelope) float64 {
		if ev.ElapsedMs == nil {
			return 0
		}
		// If EPP spans have not been correlated yet, routing.started and endpoint.selected were emitted when HTTP response headers arrived;
		// keep pre-decode orchestration events before prefill/decode events.
		if (ev.EventType == EventRoutingStarted || ev.EventType == EventEndpointSelected) && ev.SpanID == "" && hasPrefill {
			return float64(eventLifecycleRank(ev.EventType)) * 0.001
		}
		return *ev.ElapsedMs
	}

	sort.SliceStable(timedEvents, func(i, j int) bool {
		a := &timedEvents[i]
		b := &timedEvents[j]
		keyA := effectiveSortKeyMs(a)
		keyB := effectiveSortKeyMs(b)
		if math.Abs(keyA-keyB) > 0.005 {
			return keyA < keyB
		}
		rankA := eventLifecycleRank(a.EventType)
		rankB := eventLifecycleRank(b.EventType)
		if rankA != rankB {
			return rankA < rankB
		}
		return a.Sequence < b.Sequence
	})

	if len(nixlEvents) > 0 {
		insertIdx := len(timedEvents)
		for i := range timedEvents {
			if eventLifecycleRank(timedEvents[i].EventType) >= eventLifecycleRank(EventDecodeStarted) {
				insertIdx = i
				break
			}
		}
		merged := make([]EventEnvelope, 0, len(timedEvents)+len(nixlEvents))
		merged = append(merged, timedEvents[:insertIdx]...)
		merged = append(merged, nixlEvents...)
		merged = append(merged, timedEvents[insertIdx:]...)
		rec.Events = merged
	} else {
		rec.Events = timedEvents
	}

	for i := range rec.Events {
		rec.Events[i].Sequence = i + 1
	}
}

// ComputeLifecycleStages builds the 11-stage chronological P/D inference lifecycle from observed events, spans, timings, and NIXL scrape-window evidence.
func ComputeLifecycleStages(rec *RequestRecord) []LifecycleStage {
	if rec == nil {
		return nil
	}
	obsKind := ObservationObserved
	measKind := ObservationMeasured
	aggKind := ObservationAggregate
	if rec.MockMode {
		obsKind = ObservationSimulated
		measKind = ObservationSimulated
		aggKind = ObservationSimulated
	}

	reqStart := rec.CreatedAt
	spanOffset := func(sp *SpanNode) float64 {
		if sp == nil {
			return 0
		}
		if sp.StartOffsetMs > 0 {
			return sp.StartOffsetMs
		}
		if sp.StartTime != "" && !reqStart.IsZero() {
			if t, err := time.Parse(time.RFC3339Nano, sp.StartTime); err == nil {
				d := t.Sub(reqStart).Seconds() * 1000
				if d > 0 {
					return roundMs(d)
				}
			}
		}
		return 0
	}

	var (
		observerSpan         *SpanNode
		eppRequestSpan       *SpanNode
		eppOrchSpan          *SpanNode
		eppPrefillProfSpan   *SpanNode
		eppDecodeProfSpan    *SpanNode
		eppPrepareDisaggSpan *SpanNode
		sidecarForwardSpan   *SpanNode
		sidecarPrefillSpan   *SpanNode
		sidecarDecodeSpan    *SpanNode

		eppOrchSpanIDs    []string
		eppPrefillSpanIDs []string
		eppDecodeSpanIDs  []string
		sidecarPrefillIDs []string
		sidecarDecodeIDs  []string
	)

	for i := range rec.Trace.Spans {
		sp := &rec.Trace.Spans[i]
		lowerSvc := strings.ToLower(sp.ServiceName)
		lowerComp := strings.ToLower(sp.Component)
		lowerOp := strings.ToLower(sp.OperationName)
		switch {
		case strings.Contains(lowerSvc, "observer") || strings.Contains(lowerComp, "observer") || lowerOp == "observer.infer":
			observerSpan = sp
		case strings.Contains(lowerSvc, "epp") || strings.Contains(lowerComp, "epp") || sp.Role == "router":
			switch lowerOp {
			case "request":
				eppRequestSpan = sp
			case "request_orchestration", "llm_d.epp":
				eppOrchSpan = sp
				eppOrchSpanIDs = append(eppOrchSpanIDs, sp.SpanID)
			case "tokenize", "pick_disagg_profile":
				eppOrchSpanIDs = append(eppOrchSpanIDs, sp.SpanID)
			case "prepare_disaggregation":
				eppPrepareDisaggSpan = sp
				eppPrefillSpanIDs = append(eppPrefillSpanIDs, sp.SpanID)
			case "run_scheduler_profile":
				profName, _ := sp.Attributes["llm_d.epp.scheduling.profile.name"].(string)
				if profName == "prefill" {
					eppPrefillProfSpan = sp
					eppPrefillSpanIDs = append(eppPrefillSpanIDs, sp.SpanID)
				} else if profName == "decode" {
					eppDecodeProfSpan = sp
					eppDecodeSpanIDs = append(eppDecodeSpanIDs, sp.SpanID)
				} else {
					eppOrchSpanIDs = append(eppOrchSpanIDs, sp.SpanID)
				}
			default:
				if eppPrefillProfSpan != nil && (sp.ParentSpanID == eppPrefillProfSpan.SpanID || strings.Contains(lowerOp, "prefix") || strings.Contains(lowerOp, "token-load")) {
					eppPrefillSpanIDs = append(eppPrefillSpanIDs, sp.SpanID)
				} else if eppDecodeProfSpan != nil && (sp.ParentSpanID == eppDecodeProfSpan.SpanID || strings.Contains(lowerOp, "active-request")) {
					eppDecodeSpanIDs = append(eppDecodeSpanIDs, sp.SpanID)
				} else {
					eppOrchSpanIDs = append(eppOrchSpanIDs, sp.SpanID)
				}
			}
		case strings.Contains(lowerSvc, "sidecar") || strings.Contains(lowerSvc, "disagg") || lowerOp == "prefill" || lowerOp == "decode" || lowerOp == "forward_request":
			switch lowerOp {
			case "forward_request", "post /v1/chat/completions":
				if sidecarForwardSpan == nil || lowerOp == "forward_request" {
					sidecarForwardSpan = sp
				}
				eppPrefillSpanIDs = append(eppPrefillSpanIDs, sp.SpanID)
			case "prefill":
				sidecarPrefillSpan = sp
				sidecarPrefillIDs = append(sidecarPrefillIDs, sp.SpanID)
			case "decode":
				sidecarDecodeSpan = sp
				sidecarDecodeIDs = append(sidecarDecodeIDs, sp.SpanID)
			case "http post":
				if urlFull, _ := sp.Attributes["url.full"].(string); strings.Contains(urlFull, ":8200") || strings.Contains(urlFull, "localhost") {
					sidecarDecodeIDs = append(sidecarDecodeIDs, sp.SpanID)
				} else {
					sidecarPrefillIDs = append(sidecarPrefillIDs, sp.SpanID)
				}
			}
		}
	}

	var (
		gatewayEvt      *EventEnvelope
		routingEvt      *EventEnvelope
		endpointEvt     *EventEnvelope
		prefillStartEvt *EventEnvelope
		prefillEvt      *EventEnvelope
		decodeStartEvt  *EventEnvelope
		firstTokEvt     *EventEnvelope
		streamEndEvt    *EventEnvelope
		completeEvt     *EventEnvelope
		failEvt         *EventEnvelope
		cancelEvt       *EventEnvelope
	)
	for i := range rec.Events {
		ev := &rec.Events[i]
		switch ev.EventType {
		case EventGatewayForwarded:
			gatewayEvt = ev
		case EventRoutingStarted, EventQueueObserved:
			routingEvt = ev
		case EventEndpointSelected:
			endpointEvt = ev
		case EventPrefillStarted:
			prefillStartEvt = ev
		case EventPrefillCompleted:
			prefillEvt = ev
		case EventDecodeStarted:
			decodeStartEvt = ev
		case EventModelFirstToken:
			firstTokEvt = ev
		case EventModelStreamCompleted:
			streamEndEvt = ev
		case EventRequestCompleted:
			completeEvt = ev
		case EventRequestFailed:
			failEvt = ev
		case EventRequestCancelled:
			cancelEvt = ev
		}
	}

	rejectedPreRouting := rec.Status == "failed" && rec.FailureScope == "rejected_prerouting"
	isFailed := rec.Status == "failed"
	isCancelled := rec.Status == "cancelled"
	isInFlight := rec.Status == "in_flight"

	// Stage 1: Request received by Observer API
	var obsSpanIDs []string
	if observerSpan != nil {
		obsSpanIDs = []string{observerSpan.SpanID}
	}
	gwOffset := 0.2
	if gatewayEvt != nil && gatewayEvt.ElapsedMs != nil && *gatewayEvt.ElapsedMs > 0 {
		gwOffset = *gatewayEvt.ElapsedMs
	} else if gatewayEvt != nil && gatewayEvt.DurationMs != nil && *gatewayEvt.DurationMs > 0 {
		gwOffset = *gatewayEvt.DurationMs
	}
	stage1 := LifecycleStage{
		StageID:         "request_received",
		Index:           1,
		Title:           "Request Received by Observer API",
		Category:        "ingress",
		Status:          "completed",
		StartOffsetMs:   ptrMs(0),
		DurationMs:      ptrMs(gwOffset),
		Timestamp:       rec.CreatedAt.UTC().Format(time.RFC3339Nano),
		PositionBasis:   "measured_offset",
		Source:          "pd-observer-api (:8080)",
		ObservationKind: obsKind,
		Summary:         fmt.Sprintf("Accepted OpenAI chat completion request (%s) and initialized W3C traceparent context.", rec.Model),
		RelatedSpanIDs:  obsSpanIDs,
		Attributes: map[string]any{
			"request_id":    rec.RequestID,
			"trace_id":      rec.TraceID,
			"model":         rec.Model,
			"router_mode":   rec.RouterMode,
			"stream":        rec.Stream,
			"prompt_tokens": rec.Timings.PromptTokens,
		},
	}

	// Stage 2: Request forwarded to llm-d Gateway / Envoy
	s2Status := "completed"
	s2Kind := obsKind
	if gatewayEvt == nil && rejectedPreRouting {
		s2Status = "unavailable"
		s2Kind = ObservationUnavailable
	}
	s2Dur := 1.0
	if eppRequestSpan != nil {
		off := spanOffset(eppRequestSpan)
		if off > gwOffset {
			s2Dur = off - gwOffset
		}
	} else if eppOrchSpan != nil {
		off := spanOffset(eppOrchSpan)
		if off > gwOffset {
			s2Dur = off - gwOffset
		}
	}
	var s2Ts string
	if gatewayEvt != nil {
		s2Ts = gatewayEvt.Timestamp
	}
	stage2 := LifecycleStage{
		StageID:         "gateway_forwarded",
		Index:           2,
		Title:           "Forwarded to llm-d Gateway / Envoy",
		Category:        "ingress",
		Status:          s2Status,
		StartOffsetMs:   ptrMs(gwOffset),
		DurationMs:      ptrMs(s2Dur),
		Timestamp:       s2Ts,
		PositionBasis:   "measured_offset",
		Source:          "pd-observer-api -> envoy-proxy (:80)",
		ObservationKind: s2Kind,
		Summary:         "Forwarded HTTP POST /v1/chat/completions with W3C traceparent header to Envoy proxy.",
		RelatedSpanIDs:  obsSpanIDs,
	}

	// Stage 3: EPP disaggregation profile selection & routing decisions
	s3Start := gwOffset + s2Dur
	var s3Dur *float64
	var s3Ts string
	s3Status := "completed"
	s3Kind := obsKind
	s3Summary := "EPP evaluated disagg-profile-handler across prefill and decode scheduling profiles."
	if eppOrchSpan != nil {
		if off := spanOffset(eppOrchSpan); off > 0 {
			s3Start = off
		}
		s3Dur = ptrMs(eppOrchSpan.DurationMs)
		s3Ts = eppOrchSpan.StartTime
	} else if routingEvt != nil {
		if routingEvt.ElapsedMs != nil && *routingEvt.ElapsedMs > 0 {
			s3Start = *routingEvt.ElapsedMs
		}
		if routingEvt.DurationMs != nil {
			s3Dur = ptrMs(*routingEvt.DurationMs)
		}
		s3Ts = routingEvt.Timestamp
	} else if rejectedPreRouting {
		s3Status = "failed"
		s3Summary = nonEmptyStr(rec.ErrorMessage, "Request rejected prior to EPP routing.")
	} else if isInFlight {
		s3Status = "in_progress"
	}
	stage3Attrs := map[string]any{
		"router_mode": rec.RouterMode,
	}
	if rec.DisaggregationUsed != nil {
		stage3Attrs["disaggregation_used"] = *rec.DisaggregationUsed
	}
	if rec.Timings.EPPTokenCount != nil {
		stage3Attrs["epp_token_count"] = *rec.Timings.EPPTokenCount
		stage3Attrs["epp_token_backend"] = rec.Timings.EPPTokenBackend
	}
	stage3 := LifecycleStage{
		StageID:         "epp_routing_profile",
		Index:           3,
		Title:           "EPP Disaggregation Profile & Scheduling",
		Category:        "routing",
		Status:          s3Status,
		StartOffsetMs:   ptrMs(s3Start),
		DurationMs:      s3Dur,
		Timestamp:       s3Ts,
		PositionBasis:   "observed_span_offset",
		Source:          "llm-d-router/epp (disagg-profile-handler)",
		ObservationKind: s3Kind,
		Summary:         s3Summary,
		RelatedSpanIDs:  eppOrchSpanIDs,
		Attributes:      stage3Attrs,
	}

	// Stage 4: Decode endpoint selection
	s4Start := s3Start + 0.1
	var s4Dur *float64
	var s4Ts string
	s4Status := "completed"
	s4Kind := obsKind
	if eppDecodeProfSpan != nil {
		if off := spanOffset(eppDecodeProfSpan); off > 0 {
			s4Start = off
		}
		s4Dur = ptrMs(eppDecodeProfSpan.DurationMs)
		s4Ts = eppDecodeProfSpan.StartTime
	} else if endpointEvt != nil && endpointEvt.DurationMs != nil {
		s4Dur = ptrMs(*endpointEvt.DurationMs)
		s4Ts = endpointEvt.Timestamp
	}
	if rejectedPreRouting || (rec.DecodePodName == "" && rec.SelectedEndpoint == "" && (isFailed || isCancelled)) {
		s4Status = "unavailable"
		s4Kind = ObservationUnavailable
	}
	stage4 := LifecycleStage{
		StageID:         "decode_endpoint_selected",
		Index:           4,
		Title:           "Decode Endpoint Selection",
		Category:        "routing",
		Status:          s4Status,
		StartOffsetMs:   ptrMs(s4Start),
		DurationMs:      s4Dur,
		Timestamp:       s4Ts,
		PositionBasis:   "observed_span_offset",
		Source:          "llm-d-router/epp (decode profile -> active-request-scorer)",
		ObservationKind: s4Kind,
		PodName:         rec.DecodePodName,
		NodeName:        rec.DecodeNodeName,
		TargetEndpoint:  nonEmptyStr(rec.SelectedEndpoint, rec.DecodeEndpoint),
		Summary:         fmt.Sprintf("Selected Decode worker %s on node %s.", nonEmptyStr(rec.DecodePodName, "decode-worker"), nonEmptyStr(rec.DecodeNodeName, "decode-pool")),
		RelatedSpanIDs:  eppDecodeSpanIDs,
		Attributes: map[string]any{
			"selected_endpoint":   rec.SelectedEndpoint,
			"decode_pod_name":     rec.DecodePodName,
			"decode_node_name":    rec.DecodeNodeName,
			"candidate_endpoints": rec.CandidateEndpoints,
		},
	}

	// Stage 5: Prefill endpoint selection & dispatch
	s5Start := s4Start + 0.1
	var s5Dur *float64
	var s5Ts string
	s5Status := "completed"
	s5Kind := obsKind
	if eppPrefillProfSpan != nil {
		if off := spanOffset(eppPrefillProfSpan); off > 0 {
			s5Start = off
		}
		s5Dur = ptrMs(eppPrefillProfSpan.DurationMs)
		s5Ts = eppPrefillProfSpan.StartTime
	} else if eppPrepareDisaggSpan != nil {
		if off := spanOffset(eppPrepareDisaggSpan); off > 0 {
			s5Start = off
		}
		s5Dur = ptrMs(eppPrepareDisaggSpan.DurationMs)
		s5Ts = eppPrepareDisaggSpan.StartTime
	}
	if rejectedPreRouting || (rec.PrefillPodName == "" && rec.PrefillEndpoint == "" && (isFailed || isCancelled)) {
		s5Status = "unavailable"
		s5Kind = ObservationUnavailable
	}
	stage5 := LifecycleStage{
		StageID:         "prefill_endpoint_selected",
		Index:           5,
		Title:           "Prefill Endpoint Selection & Sidecar Dispatch",
		Category:        "prefill",
		Status:          s5Status,
		StartOffsetMs:   ptrMs(s5Start),
		DurationMs:      s5Dur,
		Timestamp:       s5Ts,
		PositionBasis:   "observed_span_offset",
		Source:          "llm-d-router/epp + llm-d-disagg-sidecar (nixlv2)",
		ObservationKind: s5Kind,
		PodName:         rec.PrefillPodName,
		NodeName:        rec.PrefillNodeName,
		TargetEndpoint:  rec.PrefillEndpoint,
		Summary:         fmt.Sprintf("Selected Prefill worker %s (%s) on node %s and dispatched request to Decode routing sidecar.", nonEmptyStr(rec.PrefillPodName, "prefill-worker"), nonEmptyStr(rec.PrefillEndpoint, ":8000"), nonEmptyStr(rec.PrefillNodeName, "prefill-pool")),
		RelatedSpanIDs:  eppPrefillSpanIDs,
		Attributes: map[string]any{
			"prefill_endpoint":  rec.PrefillEndpoint,
			"prefill_pod_name":  rec.PrefillPodName,
			"prefill_node_name": rec.PrefillNodeName,
			"kv_connector":      "nixlv2",
		},
	}

	// Stage 6: Prefill execution & KV-cache production
	s6Start := s5Start + 1.0
	var s6Ts string
	if sidecarPrefillSpan != nil {
		if off := spanOffset(sidecarPrefillSpan); off > 0 {
			s6Start = off
		}
		s6Ts = sidecarPrefillSpan.StartTime
	} else if prefillStartEvt != nil && prefillStartEvt.ElapsedMs != nil {
		s6Start = *prefillStartEvt.ElapsedMs
		s6Ts = prefillStartEvt.Timestamp
	} else if prefillEvt != nil && prefillEvt.SpanStartMs != nil {
		s6Start = *prefillEvt.SpanStartMs
	}
	var s6Dur *float64
	s6Status := "completed"
	s6Kind := rec.Timings.PrefillDurationMs.ObservationKind
	s6Summary := fmt.Sprintf("Remote prefill executed on %s (%s), populating KV-cache blocks in DRAM.", nonEmptyStr(rec.PrefillPodName, "prefill-worker"), nonEmptyStr(rec.PrefillNodeName, "prefill-pool"))
	var s6Unavail string
	if sidecarPrefillSpan != nil && sidecarPrefillSpan.DurationMs > 0 {
		s6Dur = ptrMs(sidecarPrefillSpan.DurationMs)
		s6Kind = obsKind
	} else if rec.Timings.PrefillDurationMs.Value != nil {
		s6Dur = ptrMs(*rec.Timings.PrefillDurationMs.Value)
	} else if prefillEvt != nil && prefillEvt.DurationMs != nil {
		s6Dur = ptrMs(*prefillEvt.DurationMs)
		s6Kind = prefillEvt.ObservationKind
	} else if isInFlight {
		s6Status = "in_progress"
		s6Kind = obsKind
	} else {
		s6Status = "unavailable"
		s6Kind = ObservationUnavailable
		s6Unavail = "Sidecar 'prefill' OpenTelemetry span not yet available."
	}
	stage6 := LifecycleStage{
		StageID:         "prefill_execution",
		Index:           6,
		Title:           "Prefill Execution & KV-Cache Production",
		Category:        "prefill",
		Status:          s6Status,
		StartOffsetMs:   ptrMs(s6Start),
		DurationMs:      s6Dur,
		Timestamp:       s6Ts,
		PositionBasis:   "observed_span_offset",
		Source:          "llm-d-disagg-sidecar -> prefill-vllm (:8000)",
		ObservationKind: s6Kind,
		PodName:         rec.PrefillPodName,
		NodeName:        rec.PrefillNodeName,
		TargetEndpoint:  rec.PrefillEndpoint,
		Summary:         s6Summary,
		UnavailableNote: s6Unavail,
		RelatedSpanIDs:  sidecarPrefillIDs,
		Attributes: map[string]any{
			"prefill_pod_name":     rec.PrefillPodName,
			"prefill_node_name":    rec.PrefillNodeName,
			"prefill_target":       rec.PrefillEndpoint,
			"prefill_start_ms":     roundMs(s6Start),
			"prefill_completed_ms": roundMs(s6Start + valOrZero(s6Dur)),
			"prefill_duration_ms":  s6Dur,
			"kv_role":              "kv_producer",
		},
	}

	// Stage 7: KV-cache transfer preparation & NIXL transfer
	// Preserve Stage 7 between prefill and decode, but do NOT assign it an exact request-relative StartOffsetMs
	// or per-request DurationMs when only Prometheus scrape-window deltas are available.
	s7Status := "completed"
	s7Kind := aggKind
	s7Unavail := "Per-request transfer span: Unavailable (vLLM NixlConnector instruments KV transfers via Prometheus histograms/counters rather than per-request OTel spans; transfer metrics are classified as scrape-window Aggregate evidence and lifecycle position is inferred between prefill completion and decode start)."
	s7Summary := "NIXL KV-cache transfer window observed between Prefill (kv_producer) and Decode (kv_consumer) over UCX TCP."
	var s7MeasurementWin string
	s7Attrs := map[string]any{
		"per_request_transfer_span":   "unavailable",
		"measurement_scope":           "prometheus_scrape_window_aggregate",
		"inferred_lifecycle_position": "between_prefill_completed_and_decode_started",
		"source_pod":                  rec.PrefillPodName,
		"source_node":                 rec.PrefillNodeName,
		"destination_pod":             rec.DecodePodName,
		"destination_node":            rec.DecodeNodeName,
		"kv_connector":                "NixlConnector (nixlv2)",
		"transport":                   "UCX TCP over Pod network (DRAM-to-DRAM, port 5600)",
	}
	if rec.NIXLWindow != nil {
		s7Kind = rec.NIXLWindow.ObservationKind
		s7Attrs["transfer_count_delta"] = rec.NIXLWindow.TransferCountDelta
		s7Attrs["bytes_transferred_delta"] = rec.NIXLWindow.BytesTransferredDelta
		s7Attrs["window_xfer_duration_ms"] = roundMs(rec.NIXLWindow.XferTimeSecondsDelta * 1000)
		s7Attrs["window_post_duration_ms"] = roundMs(rec.NIXLWindow.PostTimeSecondsDelta * 1000)
		s7Attrs["failed_transfers_delta"] = rec.NIXLWindow.FailedTransfersDelta
		s7Attrs["external_prefix_hits_delta"] = rec.NIXLWindow.ExternalPrefixHitsDelta
		s7Attrs["captured_before_at"] = rec.NIXLWindow.CapturedBeforeAt
		s7Attrs["captured_after_at"] = rec.NIXLWindow.CapturedAfterAt
		s7Attrs["metrics_source"] = rec.NIXLWindow.Source
		if rec.NIXLWindow.CapturedBeforeAt != "" && rec.NIXLWindow.CapturedAfterAt != "" {
			s7MeasurementWin = fmt.Sprintf("%s -> %s", rec.NIXLWindow.CapturedBeforeAt, rec.NIXLWindow.CapturedAfterAt)
		}
		if rec.NIXLWindow.ObservationKind == ObservationUnavailable {
			s7Status = "unavailable"
		} else if rec.NIXLWindow.EvidenceObserved {
			s7Summary = fmt.Sprintf("Scrape-window aggregate delta recorded +%.0f NIXL transfer(s) (+%.1f KiB in %.2f ms window delta) from %s to %s; lifecycle position is inferred between Prefill and Decode and per-request OTel span is Unavailable.",
				rec.NIXLWindow.TransferCountDelta,
				rec.NIXLWindow.BytesTransferredDelta/1024.0,
				rec.NIXLWindow.XferTimeSecondsDelta*1000.0,
				nonEmptyStr(rec.PrefillPodName, "prefill-worker"),
				nonEmptyStr(rec.DecodePodName, "decode-worker"))
		} else {
			s7Summary = "Scrape window completed with 0 incremental NIXL counter delta (prefix blocks already cached or counter scrape interval did not advance)."
		}
	} else if rejectedPreRouting || isFailed || isCancelled {
		s7Status = "unavailable"
		s7Kind = ObservationUnavailable
	} else if isInFlight {
		s7Status = "in_progress"
	}
	var xferRelatedSpans []string
	if eppPrepareDisaggSpan != nil {
		xferRelatedSpans = append(xferRelatedSpans, eppPrepareDisaggSpan.SpanID)
	}
	if sidecarPrefillSpan != nil {
		xferRelatedSpans = append(xferRelatedSpans, sidecarPrefillSpan.SpanID)
	}
	if sidecarDecodeSpan != nil {
		xferRelatedSpans = append(xferRelatedSpans, sidecarDecodeSpan.SpanID)
	}
	stage7 := LifecycleStage{
		StageID:           "kv_cache_transfer",
		Index:             7,
		Title:             "KV-Cache Transfer Preparation & NIXL Transfer",
		Category:          "transfer",
		Status:            s7Status,
		StartOffsetMs:     nil, // Explicitly nil: do not assign a fabricated request-relative offset when only scrape-window deltas exist
		DurationMs:        nil, // Explicitly nil: never assign aggregate counter/histogram delta as a per-request transfer span duration
		PositionBasis:     "inferred_between_prefill_and_decode",
		MeasurementWindow: s7MeasurementWin,
		Source:            "vLLM NixlConnector (:8200/metrics & :8000/metrics)",
		ObservationKind:   s7Kind,
		PodName:           fmt.Sprintf("%s -> %s", nonEmptyStr(rec.PrefillPodName, "prefill"), nonEmptyStr(rec.DecodePodName, "decode")),
		NodeName:          fmt.Sprintf("%s -> %s", nonEmptyStr(rec.PrefillNodeName, "prefill-pool"), nonEmptyStr(rec.DecodeNodeName, "decode-pool")),
		Summary:           s7Summary,
		UnavailableNote:   s7Unavail,
		RelatedSpanIDs:    xferRelatedSpans,
		Attributes:        s7Attrs,
	}

	// Stage 8: Decode worker receives or accesses transferred KV-cache (Decode request dispatch)
	s8Start := roundMs(s6Start + valOrZero(s6Dur))
	var s8Ts string
	if sidecarDecodeSpan != nil {
		if off := spanOffset(sidecarDecodeSpan); off > 0 {
			s8Start = off
		}
		s8Ts = sidecarDecodeSpan.StartTime
	} else if decodeStartEvt != nil && decodeStartEvt.ElapsedMs != nil {
		s8Start = *decodeStartEvt.ElapsedMs
		s8Ts = decodeStartEvt.Timestamp
	}
	var s8Dur *float64
	if rec.Timings.CoordinatorOverheadMs.Value != nil && *rec.Timings.CoordinatorOverheadMs.Value > 0 {
		s8Dur = ptrMs(*rec.Timings.CoordinatorOverheadMs.Value)
	}
	s8Status := "completed"
	s8Kind := obsKind
	s8Summary := fmt.Sprintf("Decode worker %s (%s) received kv_transfer_params from routing sidecar and accessed remote KV blocks.", nonEmptyStr(rec.DecodePodName, "decode-worker"), nonEmptyStr(rec.DecodeNodeName, "decode-pool"))
	if rec.NIXLWindow != nil && rec.NIXLWindow.ExternalPrefixHitsDelta > 0 {
		s8Kind = rec.NIXLWindow.ObservationKind
		s8Summary = fmt.Sprintf("Decode worker %s (%s) accessed transferred KV blocks (+%.0f external prefix cache hits in scrape window).", nonEmptyStr(rec.DecodePodName, "decode-worker"), nonEmptyStr(rec.DecodeNodeName, "decode-pool"), rec.NIXLWindow.ExternalPrefixHitsDelta)
	}
	if rejectedPreRouting || (isFailed && rec.Timings.TTFTMs.Value == nil) {
		s8Status = "unavailable"
		s8Kind = ObservationUnavailable
	} else if isInFlight && rec.Timings.TTFTMs.Value == nil {
		s8Status = "in_progress"
	}
	stage8 := LifecycleStage{
		StageID:         "decode_kv_access",
		Index:           8,
		Title:           "Decode Worker KV-Cache Access",
		Category:        "decode",
		Status:          s8Status,
		StartOffsetMs:   ptrMs(s8Start),
		DurationMs:      s8Dur,
		Timestamp:       s8Ts,
		PositionBasis:   "observed_span_offset",
		Source:          "decode-vllm (:8200) + llm-d-disagg-sidecar",
		ObservationKind: s8Kind,
		PodName:         rec.DecodePodName,
		NodeName:        rec.DecodeNodeName,
		TargetEndpoint:  "localhost:8200",
		Summary:         s8Summary,
		RelatedSpanIDs:  sidecarDecodeIDs,
		Attributes: map[string]any{
			"decode_pod_name":            rec.DecodePodName,
			"decode_node_name":           rec.DecodeNodeName,
			"kv_role":                    "kv_consumer",
			"coordinator_overhead_ms":    rec.Timings.CoordinatorOverheadMs.Value,
			"external_prefix_hits_delta": floatFromNIXL(rec.NIXLWindow),
		},
	}

	// Stage 9: Decode execution begins & first token emitted (True TTFT)
	s9Start := s8Start
	var s9Dur *float64
	var s9Ts string
	if firstTokEvt != nil {
		s9Ts = firstTokEvt.Timestamp
	}
	s9Status := "completed"
	s9Kind := measKind
	s9Summary := fmt.Sprintf("Decode execution started on %s (%s); first non-empty token arrived at Observer SSE stream.", nonEmptyStr(rec.DecodePodName, "decode-worker"), nonEmptyStr(rec.DecodeNodeName, "decode-pool"))
	if rec.Timings.TTFTMs.Value != nil {
		ttftVal := *rec.Timings.TTFTMs.Value
		if ttftVal >= s9Start {
			s9Dur = ptrMs(ttftVal - s9Start)
		} else {
			s9Dur = ptrMs(ttftVal)
		}
		s9Kind = rec.Timings.TTFTMs.ObservationKind
		s9Summary = fmt.Sprintf("Decode execution began on %s (%s) at +%.2f ms; first non-empty token emitted at True TTFT = %.2f ms (Observer-side SSE measurement).", nonEmptyStr(rec.DecodePodName, "decode-worker"), nonEmptyStr(rec.DecodeNodeName, "decode-pool"), s9Start, ttftVal)
	} else if !rec.Stream && rec.Status == "completed" && rec.Timings.DecodeDurationMs.Value != nil {
		s9Dur = ptrMs(*rec.Timings.DecodeDurationMs.Value)
		s9Kind = rec.Timings.DecodeDurationMs.ObservationKind
		s9Summary = fmt.Sprintf("Non-streaming decode execution completed on %s (%.2f ms).", nonEmptyStr(rec.DecodePodName, "decode-worker"), *rec.Timings.DecodeDurationMs.Value)
	} else if isInFlight {
		s9Status = "in_progress"
	} else {
		s9Status = "unavailable"
		s9Kind = ObservationUnavailable
	}
	stage9 := LifecycleStage{
		StageID:         "decode_execution_start",
		Index:           9,
		Title:           "Decode Execution & First Token Emission (True TTFT)",
		Category:        "decode",
		Status:          s9Status,
		StartOffsetMs:   ptrMs(s9Start),
		DurationMs:      s9Dur,
		Timestamp:       s9Ts,
		PositionBasis:   "measured_offset",
		Source:          "pd-observer-api (SSE stream) + llm-d-disagg-sidecar (decode span)",
		ObservationKind: s9Kind,
		PodName:         rec.DecodePodName,
		NodeName:        rec.DecodeNodeName,
		TargetEndpoint:  "localhost:8200",
		Summary:         s9Summary,
		RelatedSpanIDs:  sidecarDecodeIDs,
		Attributes: map[string]any{
			"decode_dispatch_offset_ms": s9Start,
			"true_ttft_ms":              rec.Timings.TTFTMs.Value,
			"upstream_headers_ms":       rec.Timings.UpstreamHeadersMs.Value,
			"sidecar_decode_span_ms":    rec.Timings.DecodeDurationMs.Value,
			"decode_pod_name":           rec.DecodePodName,
			"decode_node_name":          rec.DecodeNodeName,
			"first_token_event_present": firstTokEvt != nil,
		},
	}

	// Stage 10: Autoregressive token streaming from decode worker
	s10Start := s9Start
	if rec.Timings.TTFTMs.Value != nil {
		s10Start = roundMs(*rec.Timings.TTFTMs.Value)
	}
	var s10Dur *float64
	var s10Ts string
	if streamEndEvt != nil {
		s10Ts = streamEndEvt.Timestamp
	}
	s10Status := "completed"
	s10Kind := measKind
	if streamEndEvt != nil && streamEndEvt.DurationMs != nil {
		s10Dur = ptrMs(*streamEndEvt.DurationMs)
	} else if rec.Timings.TotalDurationMs.Value != nil && rec.Timings.TTFTMs.Value != nil {
		streamWin := *rec.Timings.TotalDurationMs.Value - *rec.Timings.TTFTMs.Value
		if streamWin < 0 {
			streamWin = 0
		}
		s10Dur = ptrMs(streamWin)
	} else if rec.Timings.DecodeDurationMs.Value != nil {
		s10Dur = ptrMs(*rec.Timings.DecodeDurationMs.Value)
	}
	s10Summary := fmt.Sprintf("Streamed %d output tokens from %s (%s) with Mean ITL = %.2f ms (p95 = %.2f ms).",
		rec.Timings.CompletionTokens,
		nonEmptyStr(rec.DecodePodName, "decode-worker"),
		nonEmptyStr(rec.DecodeNodeName, "decode-pool"),
		valOrZero(rec.Timings.MeanITLMs.Value),
		valOrZero(rec.Timings.P95ITLMs.Value))
	if isInFlight {
		s10Status = "in_progress"
	} else if rejectedPreRouting || (isFailed && rec.Timings.CompletionTokens == 0) {
		s10Status = "unavailable"
		s10Kind = ObservationUnavailable
		s10Summary = "No tokens streamed because request terminated prior to decode token generation."
	} else if isCancelled {
		s10Status = "cancelled"
	}
	stage10 := LifecycleStage{
		StageID:         "token_streaming",
		Index:           10,
		Title:           "Autoregressive Token Streaming (Decode Worker)",
		Category:        "streaming",
		Status:          s10Status,
		StartOffsetMs:   ptrMs(s10Start),
		DurationMs:      s10Dur,
		Timestamp:       s10Ts,
		PositionBasis:   "measured_offset",
		Source:          "pd-observer-api (Observer-side SSE token stream measurements)",
		ObservationKind: s10Kind,
		PodName:         rec.DecodePodName,
		NodeName:        rec.DecodeNodeName,
		TargetEndpoint:  nonEmptyStr(rec.SelectedEndpoint, "localhost:8200"),
		Summary:         s10Summary,
		RelatedSpanIDs:  sidecarDecodeIDs,
		Attributes: map[string]any{
			"completion_tokens":      rec.Timings.CompletionTokens,
			"mean_itl_ms":            rec.Timings.MeanITLMs.Value,
			"mean_itl_provenance":    rec.Timings.MeanITLMs.ObservationKind,
			"p95_itl_ms":             rec.Timings.P95ITLMs.Value,
			"decode_tokens_per_sec":  rec.Timings.DecodeTokensPerSec.Value,
			"sidecar_decode_span_ms": rec.Timings.DecodeDurationMs.Value,
			"itl_samples_count":      len(rec.Timings.ITLSamplesMs),
			"stream_completed_event": streamEndEvt != nil,
		},
	}

	// Stage 11: Request completion / failure / cancellation (Milestone: DurationMs is nil; total E2E duration stays in request summary)
	s11Start := s10Start
	if rec.Timings.TotalDurationMs.Value != nil {
		s11Start = roundMs(*rec.Timings.TotalDurationMs.Value)
	}
	s11Status := "completed"
	s11Title := "Streaming Completed & Request Finalized"
	s11Summary := fmt.Sprintf("Completion milestone reached (%d prompt tokens -> %d output tokens; total E2E latency %.2f ms recorded in request summary).",
		rec.Timings.PromptTokens,
		rec.Timings.CompletionTokens,
		valOrZero(rec.Timings.TotalDurationMs.Value))
	if isFailed {
		s11Status = "failed"
		s11Title = "Request Failed"
		s11Summary = nonEmptyStr(rec.ErrorMessage, "Request failed.")
		if failEvt != nil && failEvt.ElapsedMs != nil && *failEvt.ElapsedMs > 0 {
			s11Start = *failEvt.ElapsedMs
		}
	} else if isCancelled {
		s11Status = "cancelled"
		s11Title = "Request Cancelled"
		s11Summary = "Client cancelled in-flight inference request."
		if cancelEvt != nil && cancelEvt.ElapsedMs != nil && *cancelEvt.ElapsedMs > 0 {
			s11Start = *cancelEvt.ElapsedMs
		}
	} else if isInFlight {
		s11Status = "in_progress"
		s11Title = "Request In Flight"
		s11Summary = "Request is currently in flight."
	}
	var s11Ts string
	if rec.CompletedAt != nil {
		s11Ts = rec.CompletedAt.UTC().Format(time.RFC3339Nano)
	} else if completeEvt != nil {
		s11Ts = completeEvt.Timestamp
	}
	stage11 := LifecycleStage{
		StageID:         "request_completion",
		Index:           11,
		Title:           s11Title,
		Category:        "completion",
		Status:          s11Status,
		StartOffsetMs:   ptrMs(s11Start),
		DurationMs:      nil, // Milestone: total E2E duration is kept in request summary, not as completion stage duration
		Timestamp:       s11Ts,
		PositionBasis:   "milestone_offset",
		Source:          "pd-observer-api",
		ObservationKind: measKind,
		Summary:         s11Summary,
		RelatedSpanIDs:  obsSpanIDs,
		Attributes: map[string]any{
			"milestone":          true,
			"status":             rec.Status,
			"http_status":        rec.HTTPStatus,
			"total_duration_ms":  rec.Timings.TotalDurationMs.Value,
			"e2e_tokens_per_sec": rec.Timings.EndToEndTokensPerSec.Value,
		},
	}

	// Adapt EPP routing/selection stage ordering (stages 3-5) to actual observed span start offsets,
	// while preserving Stage 7 (kv_cache_transfer, which has StartOffsetMs == nil) in its inferred position between Stage 6 and Stage 8.
	eppStages := []LifecycleStage{stage3, stage4, stage5}
	sort.SliceStable(eppStages, func(i, j int) bool {
		if eppStages[i].StartOffsetMs != nil && eppStages[j].StartOffsetMs != nil && *eppStages[i].StartOffsetMs != *eppStages[j].StartOffsetMs {
			return *eppStages[i].StartOffsetMs < *eppStages[j].StartOffsetMs
		}
		return eppStages[i].Index < eppStages[j].Index
	})

	stages := []LifecycleStage{
		stage1,
		stage2,
		eppStages[0],
		eppStages[1],
		eppStages[2],
		stage6,
		stage7,
		stage8,
		stage9,
		stage10,
		stage11,
	}
	for i := range stages {
		stages[i].Index = i + 1
	}

	return stages
}

func nonEmptyStr(val, fallback string) string {
	if strings.TrimSpace(val) != "" {
		return val
	}
	return fallback
}

func valOrZero(v *float64) float64 {
	if v == nil {
		return 0
	}
	return *v
}

func floatFromNIXL(w *NIXLWindowDelta) float64 {
	if w == nil {
		return 0
	}
	return w.ExternalPrefixHitsDelta
}

func cloneRecord(in *RequestRecord) *RequestRecord {
	if in == nil {
		return nil
	}
	out := *in
	if in.CompletedAt != nil {
		t := *in.CompletedAt
		out.CompletedAt = &t
	}
	if in.DisaggregationUsed != nil {
		b := *in.DisaggregationUsed
		out.DisaggregationUsed = &b
	}
	if in.NIXLWindow != nil {
		w := *in.NIXLWindow
		out.NIXLWindow = &w
	}
	if in.Timings.EPPTokenCount != nil {
		c := *in.Timings.EPPTokenCount
		out.Timings.EPPTokenCount = &c
	}
	if len(in.CandidateEndpoints) > 0 {
		out.CandidateEndpoints = make([]string, len(in.CandidateEndpoints))
		copy(out.CandidateEndpoints, in.CandidateEndpoints)
	}
	if len(in.LifecycleStages) > 0 {
		out.LifecycleStages = make([]LifecycleStage, len(in.LifecycleStages))
		copy(out.LifecycleStages, in.LifecycleStages)
	}
	out.Events = make([]EventEnvelope, len(in.Events))
	copy(out.Events, in.Events)
	out.Timings.ITLSamplesMs = make([]float64, len(in.Timings.ITLSamplesMs))
	copy(out.Timings.ITLSamplesMs, in.Timings.ITLSamplesMs)
	out.Trace.Spans = make([]SpanNode, len(in.Trace.Spans))
	copy(out.Trace.Spans, in.Trace.Spans)
	out.Topology = make([]NodeState, len(in.Topology))
	copy(out.Topology, in.Topology)
	return &out
}
