package telemetry

import (
	"bufio"
	"context"
	"fmt"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/config"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/events"
)

// MetricSeries represents a single aggregate metric exposed to the UI.
type MetricSeries struct {
	Name            string                 `json:"name"`
	Label           string                 `json:"label"`
	Category        string                 `json:"category"` // observer | epp | prefill | decode | nixl | sidecar
	Role            string                 `json:"role,omitempty"`
	Value           *float64               `json:"value"`
	Unit            string                 `json:"unit"`
	ObservationKind events.ObservationKind `json:"observation_kind"`
	Source          string                 `json:"source"`
	Explanation     string                 `json:"explanation"`
}

// NIXLMetricsSummary holds structured NIXL KV-transfer telemetry from the Decode and Prefill workers.
type NIXLMetricsSummary struct {
	ObservationKind            events.ObservationKind `json:"observation_kind"`
	Source                     string                 `json:"source"`
	KVConnector                string                 `json:"kv_connector"`
	SidecarConnector           string                 `json:"sidecar_connector"`
	TransportBackend           string                 `json:"transport_backend"`
	TransferCountTotal         *float64               `json:"transfer_count_total"`
	BytesTransferredTotal      *float64               `json:"bytes_transferred_total"`
	MeanTransferBytes          *float64               `json:"mean_transfer_bytes"`
	XferTimeSecondsSum         *float64               `json:"xfer_time_seconds_sum"`
	MeanXferTimeMs             *float64               `json:"mean_xfer_time_ms"`
	PostTimeSecondsSum         *float64               `json:"post_time_seconds_sum"`
	MeanPostTimeMs             *float64               `json:"mean_post_time_ms"`
	FailedTransfersTotal       *float64               `json:"failed_transfers_total"`
	ExpiredReqsTotal           *float64               `json:"expired_reqs_total"`
	ExternalPrefixCacheHits    *float64               `json:"external_prefix_cache_hits_total"`
	ExternalPrefixCacheQueries *float64               `json:"external_prefix_cache_queries_total"`
}

// MetricsSummary is returned by GET /api/metrics.
type MetricsSummary struct {
	CollectedAt         string                 `json:"collected_at"`
	MockMode            bool                   `json:"mock_mode"`
	ObservationScope    events.ObservationKind `json:"observation_scope"`
	ScopeNotice         string                 `json:"scope_notice"`
	EPPScrapeStatus     string                 `json:"epp_scrape_status"`
	PrefillScrapeStatus string                 `json:"prefill_scrape_status"`
	DecodeScrapeStatus  string                 `json:"decode_scrape_status"`
	SidecarScrapeStatus string                 `json:"sidecar_scrape_status"`
	NIXL                NIXLMetricsSummary     `json:"nixl"`
	Series              []MetricSeries         `json:"series"`
	RecentTTFTSamplesMs []float64              `json:"recent_ttft_samples_ms"`
	RecentITLSamplesMs  []float64              `json:"recent_itl_samples_ms"`
	RecentTpsSamples    []float64              `json:"recent_tps_samples"`
}

// NIXLRawSnapshot stores a point-in-time scrape of NIXL Prometheus counters/histograms for before/after delta verification.
type NIXLRawSnapshot struct {
	CapturedAt            string  `json:"captured_at"`
	ScrapedOK             bool    `json:"scraped_ok"`
	XferTimeCount         float64 `json:"xfer_time_count"`
	XferTimeSum           float64 `json:"xfer_time_sum"`
	PostTimeCount         float64 `json:"post_time_count"`
	PostTimeSum           float64 `json:"post_time_sum"`
	BytesTransferredCount float64 `json:"bytes_transferred_count"`
	BytesTransferredSum   float64 `json:"bytes_transferred_sum"`
	FailedTransfersTotal  float64 `json:"failed_transfers_total"`
	ExpiredReqsTotal      float64 `json:"expired_reqs_total"`
	ExternalPrefixHits    float64 `json:"external_prefix_hits"`
}

// MetricsCollector tracks Observer API metrics and scrapes upstream EPP, Prefill, Decode, and Sidecar Prometheus endpoints.
type MetricsCollector struct {
	mu                sync.RWMutex
	cfg               config.Config
	httpClient        *http.Client
	inFlight          int64
	totalRequests     int64
	completedRequests int64
	cancelledRequests int64
	failedRequests    int64
	failedPreRouting  int64
	failedUpstream    int64
	promptTokensTotal int64
	outputTokensTotal int64
	ttftSamplesMs     []float64
	itlSamplesMs      []float64
	durationSamplesMs []float64
	tpsSamples        []float64
	forceMissing      bool
}

// NewMetricsCollector creates a new MetricsCollector.
func NewMetricsCollector(cfg config.Config) *MetricsCollector {
	return &MetricsCollector{
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: 2500 * time.Millisecond,
		},
		ttftSamplesMs:     make([]float64, 0, 100),
		itlSamplesMs:      make([]float64, 0, 100),
		durationSamplesMs: make([]float64, 0, 100),
		tpsSamples:        make([]float64, 0, 100),
	}
}

// SetForceMissing toggles the missing-metrics simulation scenario in mock mode.
func (mc *MetricsCollector) SetForceMissing(missing bool) {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.forceMissing = missing
}

// IncInFlight increments the active request gauge.
func (mc *MetricsCollector) IncInFlight() {
	mc.mu.Lock()
	defer mc.mu.Unlock()
	mc.inFlight++
	mc.totalRequests++
}

// RecordCompletion updates counters and rolling latency distributions when a request finishes.
func (mc *MetricsCollector) RecordCompletion(status string, ttftMs, meanITLMs, durationMs, tps *float64, promptTokens, outputTokens int) {
	mc.mu.Lock()
	defer mc.mu.Unlock()

	if mc.inFlight > 0 {
		mc.inFlight--
	}
	switch status {
	case "completed":
		mc.completedRequests++
	case "cancelled":
		mc.cancelledRequests++
	case "failed_upstream":
		mc.failedRequests++
		mc.failedUpstream++
	case "failed_prerouting":
		mc.failedRequests++
		mc.failedPreRouting++
	default:
		mc.failedRequests++
		mc.failedPreRouting++
	}
	mc.promptTokensTotal += int64(promptTokens)
	mc.outputTokensTotal += int64(outputTokens)

	if ttftMs != nil {
		mc.ttftSamplesMs = appendBounded(mc.ttftSamplesMs, *ttftMs, 100)
	}
	if meanITLMs != nil {
		mc.itlSamplesMs = appendBounded(mc.itlSamplesMs, *meanITLMs, 100)
	}
	if durationMs != nil {
		mc.durationSamplesMs = appendBounded(mc.durationSamplesMs, *durationMs, 100)
	}
	if tps != nil {
		mc.tpsSamples = appendBounded(mc.tpsSamples, *tps, 100)
	}
}

// RecordFailure records a failed request and classifies pre-routing vs routed upstream errors.
func (mc *MetricsCollector) RecordFailure(routedToUpstream bool) {
	if routedToUpstream {
		mc.RecordCompletion("failed_upstream", nil, nil, nil, nil, 0, 0)
		return
	}
	mc.RecordCompletion("failed_prerouting", nil, nil, nil, nil, 0, 0)
}

// CaptureNIXLSnapshot scrapes Decode (:8200/metrics) and Prefill (:8000/metrics) to capture point-in-time NIXL counters.
func (mc *MetricsCollector) CaptureNIXLSnapshot(ctx context.Context) NIXLRawSnapshot {
	snap := NIXLRawSnapshot{
		CapturedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}
	if mc.cfg.MockMode {
		mc.mu.RLock()
		completed := float64(mc.completedRequests)
		promptToks := float64(mc.promptTokensTotal)
		mc.mu.RUnlock()
		snap.ScrapedOK = true
		snap.XferTimeCount = completed
		snap.XferTimeSum = completed * 0.0042
		snap.PostTimeCount = completed
		snap.PostTimeSum = completed * 0.0008
		snap.BytesTransferredCount = completed
		if completed > 0 {
			snap.BytesTransferredSum = math.Max(completed, promptToks) * 2048
		}
		snap.ExternalPrefixHits = completed
		return snap
	}

	decodeRes, dErr := mc.scrapeSingleEndpoint(ctx, mc.cfg.DecodeMetricsURL, "")
	prefillRes, pErr := mc.scrapeSingleEndpoint(ctx, mc.cfg.PrefillMetricsURL, "")
	if dErr != nil && pErr != nil {
		return snap
	}
	snap.ScrapedOK = true
	snap.XferTimeCount = decodeRes.Values["vllm:nixl_xfer_time_seconds_count"] + prefillRes.Values["vllm:nixl_xfer_time_seconds_count"]
	snap.XferTimeSum = decodeRes.Values["vllm:nixl_xfer_time_seconds_sum"] + prefillRes.Values["vllm:nixl_xfer_time_seconds_sum"]
	snap.PostTimeCount = decodeRes.Values["vllm:nixl_post_time_seconds_count"] + prefillRes.Values["vllm:nixl_post_time_seconds_count"]
	snap.PostTimeSum = decodeRes.Values["vllm:nixl_post_time_seconds_sum"] + prefillRes.Values["vllm:nixl_post_time_seconds_sum"]
	snap.BytesTransferredCount = decodeRes.Values["vllm:nixl_bytes_transferred_count"] + prefillRes.Values["vllm:nixl_bytes_transferred_count"]
	snap.BytesTransferredSum = decodeRes.Values["vllm:nixl_bytes_transferred_sum"] + prefillRes.Values["vllm:nixl_bytes_transferred_sum"]
	snap.FailedTransfersTotal = firstNonZero(decodeRes.Values["vllm:nixl_num_failed_transfers_total"], decodeRes.Values["vllm:nixl_num_failed_transfers"]) +
		firstNonZero(prefillRes.Values["vllm:nixl_num_failed_transfers_total"], prefillRes.Values["vllm:nixl_num_failed_transfers"])
	snap.ExpiredReqsTotal = firstNonZero(decodeRes.Values["vllm:nixl_num_kv_expired_reqs_total"], decodeRes.Values["vllm:nixl_num_kv_expired_reqs"]) +
		firstNonZero(prefillRes.Values["vllm:nixl_num_kv_expired_reqs_total"], prefillRes.Values["vllm:nixl_num_kv_expired_reqs"])
	snap.ExternalPrefixHits = firstNonZero(decodeRes.Values["vllm:external_prefix_cache_hits_total"], decodeRes.Values["vllm:external_prefix_cache_hits"])
	return snap
}

// ComputeNIXLWindowDelta computes the difference between a pre-request NIXL snapshot and a post-request scrape.
func (mc *MetricsCollector) ComputeNIXLWindowDelta(ctx context.Context, before NIXLRawSnapshot) *events.NIXLWindowDelta {
	after := mc.CaptureNIXLSnapshot(ctx)
	kind := events.ObservationAggregate
	src := "decode-vllm (:8200/metrics) & prefill-vllm (:8000/metrics)"
	transport := "UCX TCP over Pod network (DRAM-to-DRAM)"
	if mc.cfg.MockMode {
		kind = events.ObservationSimulated
		src = "simulated-nixl-metrics"
		transport = "[SIMULATED] UCX TCP over Pod network"
	} else if !before.ScrapedOK || !after.ScrapedOK {
		return &events.NIXLWindowDelta{
			ObservationKind:  events.ObservationUnavailable,
			Source:           src,
			TransportBackend: transport,
			KVConnector:      "NixlConnector (nixlv2)",
			CapturedBeforeAt: before.CapturedAt,
			CapturedAfterAt:  after.CapturedAt,
			EvidenceObserved: false,
			Explanation:      "NIXL Prometheus metrics endpoint could not be scraped before or after the request window.",
		}
	}

	xferCountDelta := math.Max(0, after.XferTimeCount-before.XferTimeCount)
	bytesDelta := math.Max(0, after.BytesTransferredSum-before.BytesTransferredSum)
	xferTimeDelta := math.Max(0, after.XferTimeSum-before.XferTimeSum)
	postTimeDelta := math.Max(0, after.PostTimeSum-before.PostTimeSum)
	failedDelta := math.Max(0, after.FailedTransfersTotal-before.FailedTransfersTotal)
	expiredDelta := math.Max(0, after.ExpiredReqsTotal-before.ExpiredReqsTotal)
	extHitsDelta := math.Max(0, after.ExternalPrefixHits-before.ExternalPrefixHits)

	evidence := xferCountDelta > 0 || bytesDelta > 0 || extHitsDelta > 0
	expl := "Measured scrape-window delta across vLLM NixlConnector Prometheus histograms/counters during the request execution window. Because Prometheus counters aggregate across the worker process, this proves KV-cache transfer activity occurred during the window without claiming a per-request span ID."
	if mc.cfg.MockMode {
		expl = "[SIMULATED] Synthetic NIXL transfer delta generated in local mock mode."
	}

	return &events.NIXLWindowDelta{
		ObservationKind:         kind,
		Source:                  src,
		TransportBackend:        transport,
		KVConnector:             "NixlConnector (nixlv2)",
		CapturedBeforeAt:        before.CapturedAt,
		CapturedAfterAt:         after.CapturedAt,
		TransferCountDelta:      xferCountDelta,
		BytesTransferredDelta:   math.Round(bytesDelta),
		XferTimeSecondsDelta:    math.Round(xferTimeDelta*1e6) / 1e6,
		PostTimeSecondsDelta:    math.Round(postTimeDelta*1e6) / 1e6,
		FailedTransfersDelta:    failedDelta,
		ExpiredReqsDelta:        expiredDelta,
		ExternalPrefixHitsDelta: extHitsDelta,
		EvidenceObserved:        evidence,
		Explanation:             expl,
	}
}

// RenderPrometheus outputs Observer API metrics in standard Prometheus text exposition format.
func (mc *MetricsCollector) RenderPrometheus() string {
	mc.mu.RLock()
	defer mc.mu.RUnlock()

	var b strings.Builder
	b.WriteString("# HELP observer_requests_total Total inference requests received by the P/D Observer API.\n")
	b.WriteString("# TYPE observer_requests_total counter\n")
	fmt.Fprintf(&b, "observer_requests_total{status=\"completed\"} %d\n", mc.completedRequests)
	fmt.Fprintf(&b, "observer_requests_total{status=\"cancelled\"} %d\n", mc.cancelledRequests)
	fmt.Fprintf(&b, "observer_requests_total{status=\"failed\"} %d\n", mc.failedRequests)

	b.WriteString("# HELP observer_requests_in_flight Current number of in-flight inference requests.\n")
	b.WriteString("# TYPE observer_requests_in_flight gauge\n")
	fmt.Fprintf(&b, "observer_requests_in_flight %d\n", mc.inFlight)

	b.WriteString("# HELP observer_prompt_tokens_total Total input prompt tokens observed.\n")
	b.WriteString("# TYPE observer_prompt_tokens_total counter\n")
	fmt.Fprintf(&b, "observer_prompt_tokens_total %d\n", mc.promptTokensTotal)

	b.WriteString("# HELP observer_generation_tokens_total Total generated output tokens observed.\n")
	b.WriteString("# TYPE observer_generation_tokens_total counter\n")
	fmt.Fprintf(&b, "observer_generation_tokens_total %d\n", mc.outputTokensTotal)

	if p50 := percentile(mc.ttftSamplesMs, 0.50); p50 != nil {
		b.WriteString("# HELP observer_ttft_p50_milliseconds Median Time To First Token across recent requests.\n")
		b.WriteString("# TYPE observer_ttft_p50_milliseconds gauge\n")
		fmt.Fprintf(&b, "observer_ttft_p50_milliseconds %.2f\n", *p50)
	}
	return b.String()
}

// GetSummary returns structured aggregate metrics for the UI and verification harness.
func (mc *MetricsCollector) GetSummary(ctx context.Context) MetricsSummary {
	mc.mu.RLock()
	inFlight := float64(mc.inFlight)
	completed := float64(mc.completedRequests)
	cancelled := float64(mc.cancelledRequests)
	failed := float64(mc.failedRequests)
	promptToks := float64(mc.promptTokensTotal)
	outputToks := float64(mc.outputTokensTotal)
	ttftP50 := percentile(mc.ttftSamplesMs, 0.50)
	ttftP95 := percentile(mc.ttftSamplesMs, 0.95)
	itlP50 := percentile(mc.itlSamplesMs, 0.50)
	durP50 := percentile(mc.durationSamplesMs, 0.50)
	tpsMean := meanSlice(mc.tpsSamples)
	ttftCopy := append([]float64(nil), mc.ttftSamplesMs...)
	itlCopy := append([]float64(nil), mc.itlSamplesMs...)
	tpsCopy := append([]float64(nil), mc.tpsSamples...)
	forceMissing := mc.forceMissing
	mc.mu.RUnlock()

	aggKind := events.ObservationAggregate
	if mc.cfg.MockMode {
		aggKind = events.ObservationSimulated
	}

	series := []MetricSeries{
		{
			Name:            "observer_ttft_p50_ms",
			Label:           "Aggregate Median TTFT (p50)",
			Category:        "observer",
			Value:           ttftP50,
			Unit:            "ms",
			ObservationKind: aggKind,
			Source:          "pd-observer-api",
			Explanation:     "Rolling median Time To First Token across recent P/D requests measured by Observer API.",
		},
		{
			Name:            "observer_ttft_p95_ms",
			Label:           "Aggregate Tail TTFT (p95)",
			Category:        "observer",
			Value:           ttftP95,
			Unit:            "ms",
			ObservationKind: aggKind,
			Source:          "pd-observer-api",
			Explanation:     "Rolling 95th percentile Time To First Token across recent P/D requests.",
		},
		{
			Name:            "observer_itl_p50_ms",
			Label:           "Aggregate Median ITL (p50)",
			Category:        "observer",
			Value:           itlP50,
			Unit:            "ms",
			ObservationKind: aggKind,
			Source:          "pd-observer-api",
			Explanation:     "Rolling median Inter-Token Latency across recent streaming requests.",
		},
		{
			Name:            "observer_decode_tokens_per_sec",
			Label:           "Mean Decode Throughput",
			Category:        "observer",
			Value:           tpsMean,
			Unit:            "tok/s",
			ObservationKind: aggKind,
			Source:          "pd-observer-api",
			Explanation:     "Rolling average decode token generation speed across completed requests.",
		},
		{
			Name:            "observer_request_duration_p50_ms",
			Label:           "Median E2E Request Duration",
			Category:        "observer",
			Value:           durP50,
			Unit:            "ms",
			ObservationKind: aggKind,
			Source:          "pd-observer-api",
			Explanation:     "Rolling median end-to-end request duration.",
		},
		{
			Name:            "observer_requests_in_flight",
			Label:           "Observer In-Flight Requests",
			Category:        "observer",
			Value:           &inFlight,
			Unit:            "requests",
			ObservationKind: aggKind,
			Source:          "pd-observer-api",
			Explanation:     "Current active requests held open by the Observer API.",
		},
		{
			Name:            "observer_requests_completed_total",
			Label:           "Completed Requests",
			Category:        "observer",
			Value:           &completed,
			Unit:            "requests",
			ObservationKind: aggKind,
			Source:          "pd-observer-api",
			Explanation:     "Cumulative successful inference requests observed since startup.",
		},
		{
			Name:            "observer_requests_cancelled_total",
			Label:           "Cancelled Requests",
			Category:        "observer",
			Value:           &cancelled,
			Unit:            "requests",
			ObservationKind: aggKind,
			Source:          "pd-observer-api",
			Explanation:     "Cumulative client-cancelled inference requests.",
		},
		{
			Name:            "observer_requests_failed_total",
			Label:           "Failed / Rejected Requests",
			Category:        "observer",
			Value:           &failed,
			Unit:            "requests",
			ObservationKind: aggKind,
			Source:          "pd-observer-api",
			Explanation:     "Total HTTP 4xx/5xx failures across pre-routing and upstream errors.",
		},
		{
			Name:            "observer_prompt_tokens_total",
			Label:           "Total Input Prompt Tokens",
			Category:        "observer",
			Value:           &promptToks,
			Unit:            "tokens",
			ObservationKind: aggKind,
			Source:          "pd-observer-api",
			Explanation:     "Aggregate input tokens across requests.",
		},
		{
			Name:            "observer_generation_tokens_total",
			Label:           "Total Output Generation Tokens",
			Category:        "observer",
			Value:           &outputToks,
			Unit:            "tokens",
			ObservationKind: aggKind,
			Source:          "pd-observer-api",
			Explanation:     "Aggregate generated output tokens across requests.",
		},
	}

	eppStatus := "unavailable"
	prefillStatus := "unavailable"
	decodeStatus := "unavailable"
	sidecarStatus := "unavailable"
	var nixlSummary NIXLMetricsSummary

	if forceMissing {
		eppStatus = "missing_simulated"
		prefillStatus = "missing_simulated"
		decodeStatus = "missing_simulated"
		sidecarStatus = "missing_simulated"
		nixlSummary = NIXLMetricsSummary{
			ObservationKind:  events.ObservationUnavailable,
			Source:           "decode-vllm (:8200/metrics)",
			KVConnector:      "NixlConnector",
			SidecarConnector: "nixlv2",
			TransportBackend: "UCX TCP (DRAM)",
		}
		series = append(series, buildNIXLSeries(nixlSummary)...)
	} else if mc.cfg.MockMode {
		eppStatus = "simulated"
		prefillStatus = "simulated"
		decodeStatus = "simulated"
		sidecarStatus = "simulated"
		xferCount := completed
		bytesTotal := 0.0
		if xferCount > 0 {
			bytesTotal = math.Max(xferCount, promptToks) * 2048
		}
		meanBytes := 0.0
		meanXferMs := 0.0
		meanPostMs := 0.0
		if xferCount > 0 {
			meanBytes = math.Round(bytesTotal / xferCount)
			meanXferMs = 4.20
			meanPostMs = 0.80
		}
		xferSum := math.Round(completed*0.0042*10000) / 10000
		postSum := math.Round(completed*0.0008*10000) / 10000
		zero := 0.0
		nixlSummary = NIXLMetricsSummary{
			ObservationKind:            events.ObservationSimulated,
			Source:                     "simulated-vllm-nixl (:8200/metrics)",
			KVConnector:                "NixlConnector",
			SidecarConnector:           "nixlv2",
			TransportBackend:           "[SIMULATED] UCX TCP over Pod network (DRAM)",
			TransferCountTotal:         &xferCount,
			BytesTransferredTotal:      &bytesTotal,
			MeanTransferBytes:          &meanBytes,
			XferTimeSecondsSum:         &xferSum,
			MeanXferTimeMs:             &meanXferMs,
			PostTimeSecondsSum:         &postSum,
			MeanPostTimeMs:             &meanPostMs,
			FailedTransfersTotal:       &zero,
			ExpiredReqsTotal:           &zero,
			ExternalPrefixCacheHits:    &completed,
			ExternalPrefixCacheQueries: &completed,
		}
		series = append(series, buildNIXLSeries(nixlSummary)...)
	} else {
		eppRes, eppErr := mc.scrapeEndpointWithToken(ctx, mc.cfg.EPPMetricsURL, mc.cfg.EPPBearerToken)
		if eppErr == nil {
			eppStatus = "scraped"
		}
		prefillRes, pErr := mc.scrapeSingleEndpoint(ctx, mc.cfg.PrefillMetricsURL, "")
		if pErr == nil {
			prefillStatus = "scraped"
		}
		decodeRes, dErr := mc.scrapeSingleEndpoint(ctx, mc.cfg.DecodeMetricsURL, "")
		if dErr == nil {
			decodeStatus = "scraped"
		}
		_, sErr := mc.scrapeSingleEndpoint(ctx, mc.cfg.SidecarMetricsURL, "")
		if sErr == nil {
			sidecarStatus = "scraped"
		}

		nixlSummary = buildLiveNIXLSummary(prefillRes, pErr == nil, decodeRes, dErr == nil)
		series = append(series, buildLiveUpstreamAndRoleSeries(eppRes, eppErr == nil, prefillRes, pErr == nil, decodeRes, dErr == nil)...)
		series = append(series, buildNIXLSeries(nixlSummary)...)
	}

	return MetricsSummary{
		CollectedAt:         time.Now().UTC().Format(time.RFC3339Nano),
		MockMode:            mc.cfg.MockMode,
		ObservationScope:    aggKind,
		ScopeNotice:         "Aggregate metrics describe worker-wide Prometheus counters and histograms over a scrape window. Use before/after scrape deltas (nixl_window) for transfer evidence during a test window; never claim an aggregate counter is a single-request trace span.",
		EPPScrapeStatus:     eppStatus,
		PrefillScrapeStatus: prefillStatus,
		DecodeScrapeStatus:  decodeStatus,
		SidecarScrapeStatus: sidecarStatus,
		NIXL:                nixlSummary,
		Series:              series,
		RecentTTFTSamplesMs: ttftCopy,
		RecentITLSamplesMs:  itlCopy,
		RecentTpsSamples:    tpsCopy,
	}
}

func buildLiveNIXLSummary(prefillRes promScrapeResult, pOK bool, decodeRes promScrapeResult, dOK bool) NIXLMetricsSummary {
	if !dOK && !pOK {
		return NIXLMetricsSummary{
			ObservationKind:  events.ObservationUnavailable,
			Source:           "decode-vllm (:8200/metrics) & prefill-vllm (:8000/metrics)",
			KVConnector:      "NixlConnector",
			SidecarConnector: "nixlv2",
			TransportBackend: "UCX TCP over Pod network (DRAM-to-DRAM)",
		}
	}

	nixlRegistered := hasMetric(decodeRes,
		"vllm:nixl_xfer_time_seconds",
		"vllm:nixl_xfer_time_seconds_count",
		"vllm:nixl_bytes_transferred",
		"vllm:nixl_bytes_transferred_count",
		"vllm:nixl_num_failed_transfers_total",
	) || hasMetric(prefillRes,
		"vllm:nixl_xfer_time_seconds",
		"vllm:nixl_num_kv_expired_reqs_total",
	)

	kind := events.ObservationAggregate
	if !nixlRegistered {
		kind = events.ObservationUnavailable
	}

	valOrZero := func(v float64) *float64 {
		if !nixlRegistered {
			return nil
		}
		r := math.Round(v*10000) / 10000
		return &r
	}

	xferCount := decodeRes.Values["vllm:nixl_xfer_time_seconds_count"] + prefillRes.Values["vllm:nixl_xfer_time_seconds_count"]
	bytesSum := decodeRes.Values["vllm:nixl_bytes_transferred_sum"] + prefillRes.Values["vllm:nixl_bytes_transferred_sum"]
	xferSum := decodeRes.Values["vllm:nixl_xfer_time_seconds_sum"] + prefillRes.Values["vllm:nixl_xfer_time_seconds_sum"]
	postCount := decodeRes.Values["vllm:nixl_post_time_seconds_count"] + prefillRes.Values["vllm:nixl_post_time_seconds_count"]
	postSum := decodeRes.Values["vllm:nixl_post_time_seconds_sum"] + prefillRes.Values["vllm:nixl_post_time_seconds_sum"]
	failed := firstNonZero(decodeRes.Values["vllm:nixl_num_failed_transfers_total"], decodeRes.Values["vllm:nixl_num_failed_transfers"]) +
		firstNonZero(prefillRes.Values["vllm:nixl_num_failed_transfers_total"], prefillRes.Values["vllm:nixl_num_failed_transfers"])
	expired := firstNonZero(decodeRes.Values["vllm:nixl_num_kv_expired_reqs_total"], decodeRes.Values["vllm:nixl_num_kv_expired_reqs"]) +
		firstNonZero(prefillRes.Values["vllm:nixl_num_kv_expired_reqs_total"], prefillRes.Values["vllm:nixl_num_kv_expired_reqs"])
	extHits := firstNonZero(decodeRes.Values["vllm:external_prefix_cache_hits_total"], decodeRes.Values["vllm:external_prefix_cache_hits"])
	extQueries := firstNonZero(decodeRes.Values["vllm:external_prefix_cache_queries_total"], decodeRes.Values["vllm:external_prefix_cache_queries"])

	var meanBytes, meanXferMs, meanPostMs *float64
	if nixlRegistered {
		mb := 0.0
		mx := 0.0
		mp := 0.0
		if xferCount > 0 {
			mb = math.Round(bytesSum / xferCount)
			mx = math.Round((xferSum/xferCount)*1000*100) / 100
		}
		if postCount > 0 {
			mp = math.Round((postSum/postCount)*1000*100) / 100
		}
		meanBytes = &mb
		meanXferMs = &mx
		meanPostMs = &mp
	}

	return NIXLMetricsSummary{
		ObservationKind:            kind,
		Source:                     "decode-vllm (:8200/metrics) & prefill-vllm (:8000/metrics)",
		KVConnector:                "NixlConnector",
		SidecarConnector:           "nixlv2",
		TransportBackend:           "UCX TCP over Pod network (DRAM-to-DRAM)",
		TransferCountTotal:         valOrZero(xferCount),
		BytesTransferredTotal:      valOrZero(bytesSum),
		MeanTransferBytes:          meanBytes,
		XferTimeSecondsSum:         valOrZero(xferSum),
		MeanXferTimeMs:             meanXferMs,
		PostTimeSecondsSum:         valOrZero(postSum),
		MeanPostTimeMs:             meanPostMs,
		FailedTransfersTotal:       valOrZero(failed),
		ExpiredReqsTotal:           valOrZero(expired),
		ExternalPrefixCacheHits:    valOrZero(extHits),
		ExternalPrefixCacheQueries: valOrZero(extQueries),
	}
}

func buildNIXLSeries(nixl NIXLMetricsSummary) []MetricSeries {
	return []MetricSeries{
		{
			Name:            "vllm:nixl_xfer_time_seconds",
			Label:           "NIXL Mean KV Transfer Duration",
			Category:        "nixl",
			Role:            "transfer",
			Value:           nixl.MeanXferTimeMs,
			Unit:            "ms",
			ObservationKind: nixl.ObservationKind,
			Source:          nixl.Source,
			Explanation:     "Mean KV-cache transfer duration derived from vllm:nixl_xfer_time_seconds_sum / _count on the Decode consumer.",
		},
		{
			Name:            "vllm:nixl_post_time_seconds",
			Label:           "NIXL Mean Descriptor Post Latency",
			Category:        "nixl",
			Role:            "transfer",
			Value:           nixl.MeanPostTimeMs,
			Unit:            "ms",
			ObservationKind: nixl.ObservationKind,
			Source:          nixl.Source,
			Explanation:     "Mean NIXL transfer descriptor post latency derived from vllm:nixl_post_time_seconds_sum / _count.",
		},
		{
			Name:            "vllm:nixl_bytes_transferred",
			Label:           "NIXL Total KV Bytes Transferred",
			Category:        "nixl",
			Role:            "transfer",
			Value:           nixl.BytesTransferredTotal,
			Unit:            "bytes",
			ObservationKind: nixl.ObservationKind,
			Source:          nixl.Source,
			Explanation:     "Cumulative KV-cache bytes pulled from Prefill to Decode via NixlConnector (vllm:nixl_bytes_transferred_sum).",
		},
		{
			Name:            "vllm:nixl_xfer_count_total",
			Label:           "NIXL Completed KV Transfers",
			Category:        "nixl",
			Role:            "transfer",
			Value:           nixl.TransferCountTotal,
			Unit:            "transfers",
			ObservationKind: nixl.ObservationKind,
			Source:          nixl.Source,
			Explanation:     "Cumulative completed NIXL KV-cache transfers (vllm:nixl_xfer_time_seconds_count).",
		},
		{
			Name:            "vllm:nixl_num_failed_transfers",
			Label:           "NIXL Failed KV Transfers",
			Category:        "nixl",
			Role:            "transfer",
			Value:           nixl.FailedTransfersTotal,
			Unit:            "transfers",
			ObservationKind: nixl.ObservationKind,
			Source:          nixl.Source,
			Explanation:     "Cumulative failed NIXL KV transfers (vllm:nixl_num_failed_transfers_total).",
		},
		{
			Name:            "vllm:nixl_num_kv_expired_reqs",
			Label:           "NIXL Expired Prefill KV Blocks",
			Category:        "nixl",
			Role:            "prefill",
			Value:           nixl.ExpiredReqsTotal,
			Unit:            "requests",
			ObservationKind: nixl.ObservationKind,
			Source:          nixl.Source,
			Explanation:     "Requests whose remote KV blocks expired before Decode pulled them (vllm:nixl_num_kv_expired_reqs_total).",
		},
		{
			Name:            "vllm:external_prefix_cache_hits_total",
			Label:           "Decode External KV-Connector Cache Hits",
			Category:        "nixl",
			Role:            "decode",
			Value:           nixl.ExternalPrefixCacheHits,
			Unit:            "tokens",
			ObservationKind: nixl.ObservationKind,
			Source:          nixl.Source,
			Explanation:     "Cached KV tokens consumed by Decode via the external NIXL KV connector.",
		},
	}
}

func buildLiveUpstreamAndRoleSeries(eppRes promScrapeResult, eppOK bool, prefillRes promScrapeResult, pOK bool, decodeRes promScrapeResult, dOK bool) []MetricSeries {
	lookup := func(res promScrapeResult, ok bool, key string) (*float64, events.ObservationKind) {
		if !ok {
			return nil, events.ObservationUnavailable
		}
		if v, exists := res.Values[key]; exists {
			val := math.Round(v*100) / 100
			return &val, events.ObservationAggregate
		}
		if res.Registered[key] {
			zero := 0.0
			return &zero, events.ObservationAggregate
		}
		return nil, events.ObservationUnavailable
	}

	readyVal, readyKind := lookup(eppRes, eppOK, "llm_d_epp_ready_endpoints")
	reqVal, reqKind := lookup(eppRes, eppOK, "llm_d_epp_request_total")
	lookupPercent := func(res promScrapeResult, ok bool, key string) (*float64, events.ObservationKind) {
		if !ok {
			return nil, events.ObservationUnavailable
		}
		if v, exists := res.Values[key]; exists {
			pct := math.Round(v*10000) / 100
			return &pct, events.ObservationAggregate
		}
		if res.Registered[key] {
			zero := 0.0
			return &zero, events.ObservationAggregate
		}
		return nil, events.ObservationUnavailable
	}

	pRunVal, pRunKind := lookup(prefillRes, pOK, "vllm:num_requests_running")
	pWaitVal, pWaitKind := lookup(prefillRes, pOK, "vllm:num_requests_waiting")
	pKVVal, pKVKind := lookupPercent(prefillRes, pOK, "vllm:kv_cache_usage_perc")
	dRunVal, dRunKind := lookup(decodeRes, dOK, "vllm:num_requests_running")
	dWaitVal, dWaitKind := lookup(decodeRes, dOK, "vllm:num_requests_waiting")
	dKVVal, dKVKind := lookupPercent(decodeRes, dOK, "vllm:kv_cache_usage_perc")

	return []MetricSeries{
		{
			Name:            "llm_d_epp_ready_endpoints",
			Label:           "EPP Ready P/D Endpoints",
			Category:        "epp",
			Role:            "router",
			Value:           readyVal,
			Unit:            "pods",
			ObservationKind: readyKind,
			Source:          "llm-d-router-epp (:9090/metrics)",
			Explanation:     "Number of ready prefill + decode worker pods registered in the InferencePool.",
		},
		{
			Name:            "llm_d_epp_request_total",
			Label:           "EPP Total Routed Requests",
			Category:        "epp",
			Role:            "router",
			Value:           reqVal,
			Unit:            "requests",
			ObservationKind: reqKind,
			Source:          "llm-d-router-epp (:9090/metrics)",
			Explanation:     "Total requests scheduled and routed by EPP across prefill and decode profiles.",
		},
		{
			Name:            "prefill_vllm_requests_running",
			Label:           "Prefill Worker Running Requests",
			Category:        "prefill",
			Role:            "prefill",
			Value:           pRunVal,
			Unit:            "requests",
			ObservationKind: pRunKind,
			Source:          "prefill-vllm (:8000/metrics)",
			Explanation:     "Active requests executing prompt prefill on the prefill-pool worker.",
		},
		{
			Name:            "prefill_vllm_requests_waiting",
			Label:           "Prefill Worker Waiting Queue",
			Category:        "prefill",
			Role:            "prefill",
			Value:           pWaitVal,
			Unit:            "requests",
			ObservationKind: pWaitKind,
			Source:          "prefill-vllm (:8000/metrics)",
			Explanation:     "Requests queued on the prefill-pool worker.",
		},
		{
			Name:            "prefill_vllm_kv_cache_usage_percent",
			Label:           "Prefill Worker KV Cache Usage",
			Category:        "prefill",
			Role:            "prefill",
			Value:           pKVVal,
			Unit:            "%",
			ObservationKind: pKVKind,
			Source:          "prefill-vllm (:8000/metrics)",
			Explanation:     "Observed KV cache utilization percentage from vllm:kv_cache_usage_perc on the prefill worker.",
		},
		{
			Name:            "decode_vllm_requests_running",
			Label:           "Decode Worker Running Requests",
			Category:        "decode",
			Role:            "decode",
			Value:           dRunVal,
			Unit:            "requests",
			ObservationKind: dRunKind,
			Source:          "decode-vllm (:8200/metrics)",
			Explanation:     "Active requests generating tokens on the decode-pool worker.",
		},
		{
			Name:            "decode_vllm_requests_waiting",
			Label:           "Decode Worker Waiting Queue",
			Category:        "decode",
			Role:            "decode",
			Value:           dWaitVal,
			Unit:            "requests",
			ObservationKind: dWaitKind,
			Source:          "decode-vllm (:8200/metrics)",
			Explanation:     "Requests queued on the decode-pool worker.",
		},
		{
			Name:            "decode_vllm_kv_cache_usage_percent",
			Label:           "Decode Worker KV Cache Usage",
			Category:        "decode",
			Role:            "decode",
			Value:           dKVVal,
			Unit:            "%",
			ObservationKind: dKVKind,
			Source:          "decode-vllm (:8200/metrics)",
			Explanation:     "Observed KV cache utilization percentage from vllm:kv_cache_usage_perc on the decode worker.",
		},
	}
}

type promScrapeResult struct {
	Values     map[string]float64
	Registered map[string]bool
}

func newPromScrapeResult() promScrapeResult {
	return promScrapeResult{
		Values:     make(map[string]float64),
		Registered: make(map[string]bool),
	}
}

func (mc *MetricsCollector) scrapeEndpointWithToken(ctx context.Context, targetURL, bearerToken string) (promScrapeResult, error) {
	if bearerToken == "" && strings.Contains(targetURL, ":9090") {
		if b, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/token"); err == nil {
			bearerToken = strings.TrimSpace(string(b))
		}
	}
	return mc.scrapeSingleEndpoint(ctx, targetURL, bearerToken)
}

func (mc *MetricsCollector) scrapeSingleEndpoint(ctx context.Context, targetURL, bearerToken string) (promScrapeResult, error) {
	out := newPromScrapeResult()
	if strings.TrimSpace(targetURL) == "" {
		return out, fmt.Errorf("empty metrics URL")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return out, err
	}
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	resp, err := mc.httpClient.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return out, fmt.Errorf("HTTP %d from %s", resp.StatusCode, targetURL)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 256*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#") {
			fields := strings.Fields(line)
			if len(fields) >= 3 && (fields[1] == "HELP" || fields[1] == "TYPE") {
				out.Registered[fields[2]] = true
			}
			continue
		}
		name, val, ok := parsePrometheusSampleLine(line)
		if !ok {
			continue
		}
		out.Registered[name] = true
		out.Values[name] += val
	}
	return out, scanner.Err()
}

// parsePrometheusSampleLine parses a Prometheus text exposition sample line of the form:
// metric_name[{label="value",...}] <value> [timestamp]
func parsePrometheusSampleLine(line string) (string, float64, bool) {
	i := 0
	for i < len(line) && line[i] != '{' && line[i] != ' ' && line[i] != '\t' {
		i++
	}
	if i == 0 || i >= len(line) {
		return "", 0, false
	}
	name := line[:i]

	rest := line[i:]
	if strings.HasPrefix(rest, "{") {
		inQuotes := false
		escaped := false
		closeIdx := -1
		for j := 1; j < len(rest); j++ {
			ch := rest[j]
			if escaped {
				escaped = false
				continue
			}
			if ch == '\\' && inQuotes {
				escaped = true
				continue
			}
			if ch == '"' {
				inQuotes = !inQuotes
				continue
			}
			if ch == '}' && !inQuotes {
				closeIdx = j
				break
			}
		}
		if closeIdx == -1 {
			return "", 0, false
		}
		rest = rest[closeIdx+1:]
	}

	valueFields := strings.Fields(rest)
	if len(valueFields) == 0 {
		return "", 0, false
	}
	val, err := strconv.ParseFloat(valueFields[0], 64)
	if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
		return "", 0, false
	}
	return name, val, true
}

func hasMetric(res promScrapeResult, keys ...string) bool {
	for _, k := range keys {
		if _, ok := res.Values[k]; ok {
			return true
		}
		if res.Registered[k] {
			return true
		}
	}
	return false
}

func firstNonZero(vals ...float64) float64 {
	for _, v := range vals {
		if v != 0 {
			return v
		}
	}
	return 0
}

func appendBounded(slice []float64, val float64, max int) []float64 {
	if len(slice) >= max {
		slice = slice[1:]
	}
	return append(slice, math.Round(val*100)/100)
}

func percentile(vals []float64, p float64) *float64 {
	if len(vals) == 0 {
		return nil
	}
	cp := make([]float64, len(vals))
	copy(cp, vals)
	sort.Float64s(cp)
	idx := int(math.Ceil(p*float64(len(cp)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	v := math.Round(cp[idx]*100) / 100
	return &v
}

func meanSlice(vals []float64) *float64 {
	if len(vals) == 0 {
		return nil
	}
	var sum float64
	for _, v := range vals {
		sum += v
	}
	m := math.Round((sum/float64(len(vals)))*100) / 100
	return &m
}
