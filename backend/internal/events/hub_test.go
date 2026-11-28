package events

import (
	"testing"
	"time"
)

func TestHubOrderingAndProvenance(t *testing.T) {
	hub := NewHub(10, true)
	now := time.Now().UTC()

	rec := hub.CreateRequest("req_1", "trace_1", "Qwen/Qwen2.5-0.5B-Instruct", "pd-disaggregation", "standard-traffic", true, false, "", map[string]any{}, now)
	if rec.Timings.PrefillDurationMs.ObservationKind != ObservationUnavailable {
		t.Fatalf("expected initial prefill_duration_ms to be unavailable, got %s", rec.Timings.PrefillDurationMs.ObservationKind)
	}
	if rec.Timings.NIXLTransferStageMs.ObservationKind != ObservationUnavailable {
		t.Fatalf("expected initial nixl_transfer_stage_ms to be unavailable, got %s", rec.Timings.NIXLTransferStageMs.ObservationKind)
	}

	_, ch, unsub, ok := hub.Subscribe("req_1")
	if !ok {
		t.Fatalf("expected Subscribe to succeed")
	}
	defer unsub()

	dur := int64(15_000_000)
	ev1, _ := hub.EmitWithMeta("req_1", EventPrefillCompleted, "llm-d-disagg-sidecar", "prefill-worker", "Remote prefill finished", ObservationObserved, &dur, map[string]any{"prefill_tokens": 32}, EmitMeta{
		Role:     "prefill",
		PodName:  "qwen25-pd-disagg-prefill-0-0",
		NodeName: "gke-llm-d-pd-lab-prefill-pool-node1",
		SpanID:   "span_prefill_1",
	})
	if ev1.Sequence != 1 || ev1.Role != "prefill" || ev1.NodeName != "gke-llm-d-pd-lab-prefill-pool-node1" {
		t.Fatalf("unexpected event envelope metadata: %+v", ev1)
	}

	select {
	case streamed := <-ch:
		if streamed.EventID != ev1.EventID {
			t.Fatalf("expected streamed event ID %s, got %s", ev1.EventID, streamed.EventID)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for SSE subscriber event")
	}
}

func TestComputeLifecycleStagesAndTransferProvenance(t *testing.T) {
	hub := NewHub(10, true)
	start := time.Now().UTC()

	hub.CreateRequest("req_stages", "trace_stages", "Qwen/Qwen2.5-0.5B-Instruct", "pd-disaggregation", "standard-traffic", true, false, "", map[string]any{}, start)
	headersDur := 25 * time.Millisecond
	ttftDur := 84 * time.Millisecond
	totalDur := 760 * time.Millisecond
	prefillMs := 33.2
	decodeMs := 716.0
	coordMs := 0.8
	disagg := true

	hub.UpdateRequest("req_stages", func(rec *RequestRecord) {
		rec.Status = "completed"
		rec.HTTPStatus = 200
		rec.DisaggregationUsed = &disagg
		rec.PrefillPodName = "qwen25-pd-disagg-prefill-0"
		rec.PrefillNodeName = "gke-prefill-node-1"
		rec.PrefillEndpoint = "10.24.2.8:8000"
		rec.DecodePodName = "qwen25-pd-disagg-decode-0"
		rec.DecodeNodeName = "gke-decode-node-2"
		rec.SelectedEndpoint = "qwen25-pd-disagg-decode-0 (10.24.0.14:8000)"
		rec.NIXLWindow = &NIXLWindowDelta{
			ObservationKind:         ObservationAggregate,
			Source:                  "decode-vllm (:8200/metrics) & prefill-vllm (:8000/metrics)",
			TransportBackend:        "UCX TCP over Pod network (DRAM-to-DRAM)",
			KVConnector:             "NixlConnector (nixlv2)",
			TransferCountDelta:      1,
			BytesTransferredDelta:   786432,
			XferTimeSecondsDelta:    0.00205,
			PostTimeSecondsDelta:    0.00011,
			FailedTransfersDelta:    0,
			ExternalPrefixHitsDelta: 49,
			EvidenceObserved:        true,
		}
		FinalizeTimings(rec, &headersDur, &ttftDur, &totalDur, []float64{21.2, 22.0, 21.6}, 49, 32, &prefillMs)
		rec.Timings.DecodeDurationMs.Value = &decodeMs
		rec.Timings.DecodeDurationMs.ObservationKind = ObservationObserved
		rec.Timings.CoordinatorOverheadMs.Value = &coordMs
		rec.Timings.CoordinatorOverheadMs.ObservationKind = ObservationObserved
	})

	rec, ok := hub.GetRequest("req_stages")
	if !ok {
		t.Fatalf("expected request record")
	}
	if len(rec.LifecycleStages) != 11 {
		t.Fatalf("expected 11 lifecycle stages, got %d", len(rec.LifecycleStages))
	}

	var xferStage *LifecycleStage
	var decodeStage *LifecycleStage
	for i := range rec.LifecycleStages {
		st := &rec.LifecycleStages[i]
		if st.StageID == "kv_cache_transfer" {
			xferStage = st
		}
		if st.StageID == "token_streaming" {
			decodeStage = st
		}
	}
	if xferStage == nil {
		t.Fatalf("expected kv_cache_transfer stage in lifecycle_stages")
	}
	if xferStage.ObservationKind != ObservationAggregate {
		t.Fatalf("expected kv_cache_transfer provenance to be aggregate, got %s", xferStage.ObservationKind)
	}
	if xferStage.StartOffsetMs != nil {
		t.Fatalf("expected kv_cache_transfer StartOffsetMs to be nil when only scrape-window delta is available, got %v", *xferStage.StartOffsetMs)
	}
	if xferStage.DurationMs != nil {
		t.Fatalf("expected kv_cache_transfer DurationMs to be nil so aggregate transfer time is never misrepresented as a per-request span, got %v", *xferStage.DurationMs)
	}
	if xferStage.PositionBasis != "inferred_between_prefill_and_decode" {
		t.Fatalf("expected kv_cache_transfer PositionBasis=inferred_between_prefill_and_decode, got %s", xferStage.PositionBasis)
	}
	if xferStage.Attributes["per_request_transfer_span"] != "unavailable" {
		t.Fatalf("expected per_request_transfer_span=unavailable, got %v", xferStage.Attributes["per_request_transfer_span"])
	}
	if decodeStage == nil || decodeStage.PodName != "qwen25-pd-disagg-decode-0" || decodeStage.NodeName != "gke-decode-node-2" {
		t.Fatalf("expected token_streaming stage attributed to decode worker, got %+v", decodeStage)
	}
	completionStage := rec.LifecycleStages[len(rec.LifecycleStages)-1]
	if completionStage.StageID != "request_completion" || completionStage.DurationMs != nil {
		t.Fatalf("expected request_completion milestone to have DurationMs=nil, got %+v", completionStage)
	}

	// Verify pre-routing rejected request marks downstream stages unavailable and completion failed
	hub.CreateRequest("req_rejected", "trace_rej", "Qwen/Qwen2.5-0.5B-Instruct", "pd-disaggregation", "standard-traffic", true, false, "", map[string]any{}, start)
	hub.UpdateRequest("req_rejected", func(r *RequestRecord) {
		r.Status = "failed"
		r.HTTPStatus = 429
		r.FailureScope = "rejected_prerouting"
		r.ErrorMessage = "HTTP 429 saturation"
	})
	rejRec, _ := hub.GetRequest("req_rejected")
	if rejRec.LifecycleStages[len(rejRec.LifecycleStages)-1].Status != "failed" {
		t.Fatalf("expected final stage status=failed for rejected request, got %s", rejRec.LifecycleStages[len(rejRec.LifecycleStages)-1].Status)
	}
}

func TestNormalizeRequestTimelineChronologicalAndEventSemantics(t *testing.T) {
	t0 := time.Date(2026, 4, 19, 10, 0, 0, 0, time.UTC)
	headersMs := 52.1
	ttftMs := 125.0
	totalMs := 650.0
	prefillMs := 38.4
	decodeMs := 590.0
	fakeDurNs := int64(650_000_000)

	rec := &RequestRecord{
		RequestID: "req_norm_1",
		TraceID:   "trace_norm_1",
		Status:    "completed",
		CreatedAt: t0,
		Timings: TimingBreakdown{
			UpstreamHeadersMs: ClassifiedValue{Value: &headersMs, ObservationKind: ObservationMeasured},
			TTFTMs:            ClassifiedValue{Value: &ttftMs, ObservationKind: ObservationMeasured},
			TotalDurationMs:   ClassifiedValue{Value: &totalMs, ObservationKind: ObservationMeasured},
			PrefillDurationMs: ClassifiedValue{Value: &prefillMs, ObservationKind: ObservationObserved},
			DecodeDurationMs:  ClassifiedValue{Value: &decodeMs, ObservationKind: ObservationObserved},
		},
		NIXLWindow: &NIXLWindowDelta{
			ObservationKind:       ObservationAggregate,
			Source:                "prometheus:vllm:nixl_*",
			CapturedBeforeAt:      t0.Format(time.RFC3339Nano),
			CapturedAfterAt:       t0.Add(650 * time.Millisecond).Format(time.RFC3339Nano),
			TransferCountDelta:    1,
			BytesTransferredDelta: 65536,
			XferTimeSecondsDelta:  0.0042,
			EvidenceObserved:      true,
		},
		// Events intentionally emitted out of chronological order (as happens when HTTP headers return at +52.1ms and Jaeger spans arrive at +1200ms)
		Events: []EventEnvelope{
			{EventID: "e1", EventType: EventRequestAccepted, Timestamp: t0.Format(time.RFC3339Nano)},
			{EventID: "e2", EventType: EventGatewayForwarded, Timestamp: t0.Add(500 * time.Microsecond).Format(time.RFC3339Nano)},
			{EventID: "e3", EventType: EventRoutingStarted, Timestamp: t0.Add(52100 * time.Microsecond).Format(time.RFC3339Nano)},
			{EventID: "e4", EventType: EventEndpointSelected, Timestamp: t0.Add(52100 * time.Microsecond).Format(time.RFC3339Nano)},
			{EventID: "e5", EventType: EventModelRequestStarted, Timestamp: t0.Add(52100 * time.Microsecond).Format(time.RFC3339Nano), DurationNs: &fakeDurNs},
			{EventID: "e6", EventType: EventModelFirstToken, Timestamp: t0.Add(125 * time.Millisecond).Format(time.RFC3339Nano)},
			{EventID: "e7", EventType: EventModelStreamCompleted, Timestamp: t0.Add(649 * time.Millisecond).Format(time.RFC3339Nano), DurationNs: &fakeDurNs},
			{EventID: "e8", EventType: EventNIXLTransferWindow, Timestamp: t0.Add(650 * time.Millisecond).Format(time.RFC3339Nano), DurationNs: &fakeDurNs},
			{EventID: "e9", EventType: EventRequestCompleted, Timestamp: t0.Add(650 * time.Millisecond).Format(time.RFC3339Nano), DurationNs: &fakeDurNs},
			{EventID: "e10", EventType: EventPrefillStarted, Timestamp: t0.Add(1200 * time.Millisecond).Format(time.RFC3339Nano)},
			{EventID: "e11", EventType: EventPrefillCompleted, Timestamp: t0.Add(1200 * time.Millisecond).Format(time.RFC3339Nano)},
			{EventID: "e12", EventType: EventDecodeStarted, Timestamp: t0.Add(1200 * time.Millisecond).Format(time.RFC3339Nano), DurationNs: &fakeDurNs},
			{EventID: "e13", EventType: EventTraceEnriched, Timestamp: t0.Add(1200 * time.Millisecond).Format(time.RFC3339Nano)},
		},
		Trace: TraceRecord{
			TraceID:         "trace_norm_1",
			Status:          "enriched",
			ObservationKind: ObservationObserved,
			Spans: []SpanNode{
				{
					SpanID:        "sp_epp_orch",
					OperationName: "request_orchestration",
					Component:     "epp",
					StartTime:     t0.Add(2 * time.Millisecond).Format(time.RFC3339Nano),
					EndTime:       t0.Add(6 * time.Millisecond).Format(time.RFC3339Nano),
					DurationMs:    4.0,
				},
				{
					SpanID:        "sp_epp_decode",
					OperationName: "run_scheduler_profile",
					Component:     "epp",
					StartTime:     t0.Add(3 * time.Millisecond).Format(time.RFC3339Nano),
					EndTime:       t0.Add(5 * time.Millisecond).Format(time.RFC3339Nano),
					DurationMs:    2.0,
					Attributes:    map[string]any{"llm_d.epp.scheduling.profile.name": "decode"},
				},
				{
					SpanID:        "sp_prefill",
					OperationName: "prefill",
					Component:     "prefill-worker",
					StartTime:     t0.Add(8 * time.Millisecond).Format(time.RFC3339Nano),
					EndTime:       t0.Add(46400 * time.Microsecond).Format(time.RFC3339Nano),
					DurationMs:    38.4,
				},
				{
					SpanID:        "sp_decode",
					OperationName: "decode",
					Component:     "decode-worker",
					StartTime:     t0.Add(50 * time.Millisecond).Format(time.RFC3339Nano),
					EndTime:       t0.Add(640 * time.Millisecond).Format(time.RFC3339Nano),
					DurationMs:    590.0,
				},
			},
		},
	}

	NormalizeRequestTimeline(rec)

	expectedOrder := []EventType{
		EventRequestAccepted,
		EventGatewayForwarded,
		EventRoutingStarted,
		EventEndpointSelected,
		EventPrefillStarted,
		EventPrefillCompleted,
		EventNIXLTransferWindow,
		EventDecodeStarted,
		EventModelRequestStarted,
		EventModelFirstToken,
		EventModelStreamCompleted,
		EventRequestCompleted,
		EventTraceEnriched,
	}
	if len(rec.Events) != len(expectedOrder) {
		t.Fatalf("expected %d events, got %d", len(expectedOrder), len(rec.Events))
	}
	for i, want := range expectedOrder {
		if rec.Events[i].EventType != want {
			t.Fatalf("event[%d]: expected %s, got %s", i, want, rec.Events[i].EventType)
		}
	}

	// Verify EPP routing_started and endpoint_selected are synchronized to EPP span timestamps (< prefill_started)
	routingEv := rec.Events[2]
	endpointEv := rec.Events[3]
	if routingEv.ElapsedMs == nil || *routingEv.ElapsedMs != 2.0 {
		t.Fatalf("expected routing.started ElapsedMs 2.0, got %v", routingEv.ElapsedMs)
	}
	if endpointEv.ElapsedMs == nil || *endpointEv.ElapsedMs != 5.0 {
		t.Fatalf("expected endpoint.selected ElapsedMs 5.0 (end of decode profile), got %v", endpointEv.ElapsedMs)
	}

	// Verify prefill.started vs prefill.completed timestamps and durations
	prefillStartEv := rec.Events[4]
	prefillDoneEv := rec.Events[5]
	if prefillStartEv.ElapsedMs == nil || *prefillStartEv.ElapsedMs != 8.0 {
		t.Fatalf("expected prefill.started ElapsedMs 8.0, got %v", prefillStartEv.ElapsedMs)
	}
	if prefillStartEv.DurationMs != nil {
		t.Fatalf("expected prefill.started DurationMs nil (milestone), got %v", prefillStartEv.DurationMs)
	}
	if prefillDoneEv.ElapsedMs == nil || *prefillDoneEv.ElapsedMs != 46.4 {
		t.Fatalf("expected prefill.completed ElapsedMs 46.4, got %v", prefillDoneEv.ElapsedMs)
	}
	if prefillDoneEv.SpanStartMs == nil || *prefillDoneEv.SpanStartMs != 8.0 {
		t.Fatalf("expected prefill.completed SpanStartMs 8.0, got %v", prefillDoneEv.SpanStartMs)
	}
	if prefillDoneEv.DurationMs == nil || *prefillDoneEv.DurationMs != 38.4 {
		t.Fatalf("expected prefill.completed DurationMs 38.4, got %v", prefillDoneEv.DurationMs)
	}

	// Verify nixl.transfer.window has no fabricated request-relative offset or per-request duration
	nixlEv := rec.Events[6]
	if nixlEv.ElapsedMs != nil {
		t.Fatalf("expected nixl.transfer.window ElapsedMs nil, got %v", *nixlEv.ElapsedMs)
	}
	if nixlEv.DurationMs != nil {
		t.Fatalf("expected nixl.transfer.window DurationMs nil, got %v", *nixlEv.DurationMs)
	}
	if nixlEv.Timestamp != "" {
		t.Fatalf("expected nixl.transfer.window Timestamp empty, got %s", nixlEv.Timestamp)
	}

	// Verify decode.started vs model.request.started vs model.first_token vs model.stream.completed vs request.completed
	decodeStartEv := rec.Events[7]
	if decodeStartEv.ElapsedMs == nil || *decodeStartEv.ElapsedMs != 50.0 {
		t.Fatalf("expected decode.started ElapsedMs 50.0, got %v", decodeStartEv.ElapsedMs)
	}
	if decodeStartEv.DurationMs != nil {
		t.Fatalf("expected decode.started DurationMs nil (milestone), got %v", decodeStartEv.DurationMs)
	}
	headersEv := rec.Events[8]
	if headersEv.DurationMs != nil {
		t.Fatalf("expected model.request.started DurationMs nil (milestone), got %v", headersEv.DurationMs)
	}
	firstTokEv := rec.Events[9]
	if firstTokEv.ElapsedMs == nil || *firstTokEv.ElapsedMs != 125.0 {
		t.Fatalf("expected model.first_token ElapsedMs 125.0, got %v", firstTokEv.ElapsedMs)
	}
	if firstTokEv.DurationMs == nil || *firstTokEv.DurationMs != 75.0 {
		t.Fatalf("expected model.first_token pre-first-token decode duration 75.0ms (125 - 50), got %v", firstTokEv.DurationMs)
	}
	streamDoneEv := rec.Events[10]
	if streamDoneEv.DurationMs == nil || *streamDoneEv.DurationMs != 524.0 {
		t.Fatalf("expected model.stream.completed streaming phase duration 524.0ms (649 - 125), got %v", streamDoneEv.DurationMs)
	}
	completedEv := rec.Events[11]
	if completedEv.DurationMs != nil {
		t.Fatalf("expected request.completed DurationMs nil (milestone), got %v", completedEv.DurationMs)
	}
}
