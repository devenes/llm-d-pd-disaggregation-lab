package telemetry

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/config"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/events"
)

func TestNIXLBeforeAfterScrapeAndDelta(t *testing.T) {
	calls := 0
	decodeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "text/plain")
		if calls == 1 {
			_, _ = w.Write([]byte(`
# HELP vllm:nixl_xfer_time_seconds Histogram of NIXL KV transfer times
# TYPE vllm:nixl_xfer_time_seconds histogram
vllm:nixl_xfer_time_seconds_count 2
vllm:nixl_xfer_time_seconds_sum 0.010
# HELP vllm:nixl_post_time_seconds Histogram of NIXL descriptor post times
# TYPE vllm:nixl_post_time_seconds histogram
vllm:nixl_post_time_seconds_count 2
vllm:nixl_post_time_seconds_sum 0.002
# HELP vllm:nixl_bytes_transferred Histogram of NIXL bytes transferred
# TYPE vllm:nixl_bytes_transferred histogram
vllm:nixl_bytes_transferred_count 2
vllm:nixl_bytes_transferred_sum 65536
# HELP vllm:nixl_num_failed_transfers_total Counter of failed transfers
# TYPE vllm:nixl_num_failed_transfers_total counter
vllm:nixl_num_failed_transfers_total 0
# HELP vllm:external_prefix_cache_hits_total External KV hits
# TYPE vllm:external_prefix_cache_hits_total counter
vllm:external_prefix_cache_hits_total 64
`))
			return
		}
		_, _ = w.Write([]byte(`
# HELP vllm:nixl_xfer_time_seconds Histogram of NIXL KV transfer times
# TYPE vllm:nixl_xfer_time_seconds histogram
vllm:nixl_xfer_time_seconds_count 3
vllm:nixl_xfer_time_seconds_sum 0.015
# HELP vllm:nixl_post_time_seconds Histogram of NIXL descriptor post times
# TYPE vllm:nixl_post_time_seconds histogram
vllm:nixl_post_time_seconds_count 3
vllm:nixl_post_time_seconds_sum 0.003
# HELP vllm:nixl_bytes_transferred Histogram of NIXL bytes transferred
# TYPE vllm:nixl_bytes_transferred histogram
vllm:nixl_bytes_transferred_count 3
vllm:nixl_bytes_transferred_sum 98304
# HELP vllm:nixl_num_failed_transfers_total Counter of failed transfers
# TYPE vllm:nixl_num_failed_transfers_total counter
vllm:nixl_num_failed_transfers_total 0
# HELP vllm:external_prefix_cache_hits_total External KV hits
# TYPE vllm:external_prefix_cache_hits_total counter
vllm:external_prefix_cache_hits_total 128
`))
	}))
	defer decodeSrv.Close()

	prefillSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte(`
# HELP vllm:nixl_num_kv_expired_reqs_total Expired KV blocks
# TYPE vllm:nixl_num_kv_expired_reqs_total counter
vllm:nixl_num_kv_expired_reqs_total 0
`))
	}))
	defer prefillSrv.Close()

	cfg := config.Default()
	cfg.MockMode = false
	cfg.DecodeMetricsURL = decodeSrv.URL
	cfg.PrefillMetricsURL = prefillSrv.URL
	mc := NewMetricsCollector(cfg)

	before := mc.CaptureNIXLSnapshot(context.Background())
	if !before.ScrapedOK || before.XferTimeCount != 2 {
		t.Fatalf("unexpected before snapshot: %+v", before)
	}

	delta := mc.ComputeNIXLWindowDelta(context.Background(), before)
	if !delta.EvidenceObserved {
		t.Fatalf("expected NIXL transfer evidence to be observed, got: %+v", delta)
	}
	if delta.ObservationKind != events.ObservationAggregate {
		t.Fatalf("expected NIXL window delta to be classified as aggregate, got %s", delta.ObservationKind)
	}
	if delta.TransferCountDelta != 1 || delta.BytesTransferredDelta != 32768 || delta.ExternalPrefixHitsDelta != 64 {
		t.Fatalf("unexpected NIXL delta values: %+v", delta)
	}
}

func TestParsePrometheusSampleLineAndKVCachePrecision(t *testing.T) {
	cases := []struct {
		line     string
		wantName string
		wantVal  float64
		wantOK   bool
	}{
		{
			line:     `vllm:nixl_xfer_time_seconds_count{model_name="Qwen 2.5",role="decode"} 42 1730000000000`,
			wantName: "vllm:nixl_xfer_time_seconds_count",
			wantVal:  42,
			wantOK:   true,
		},
		{
			line:     `vllm:kv_cache_usage_perc{engine="0",note="escaped \"quote\" } brace"} 0.0045 1730000000123`,
			wantName: "vllm:kv_cache_usage_perc",
			wantVal:  0.0045,
			wantOK:   true,
		},
		{
			line:     `simple_metric 12.5`,
			wantName: "simple_metric",
			wantVal:  12.5,
			wantOK:   true,
		},
		{
			line:   `broken_metric{unclosed="1" 5`,
			wantOK: false,
		},
	}

	for _, tc := range cases {
		name, val, ok := parsePrometheusSampleLine(tc.line)
		if ok != tc.wantOK {
			t.Fatalf("line %q: expected ok=%v, got %v", tc.line, tc.wantOK, ok)
		}
		if ok && (name != tc.wantName || val != tc.wantVal) {
			t.Fatalf("line %q: got (%q, %v), want (%q, %v)", tc.line, name, val, tc.wantName, tc.wantVal)
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("vllm:kv_cache_usage_perc{model_name=\"Qwen 2.5\"} 0.0045 1730000000000\n"))
	}))
	defer srv.Close()

	cfg := config.Default()
	cfg.MockMode = false
	cfg.PrefillMetricsURL = srv.URL
	cfg.DecodeMetricsURL = srv.URL
	cfg.EPPMetricsURL = ""
	cfg.SidecarMetricsURL = ""
	mc := NewMetricsCollector(cfg)

	summary := mc.GetSummary(context.Background())
	found := false
	for _, s := range summary.Series {
		if s.Name == "prefill_vllm_kv_cache_usage_percent" {
			found = true
			if s.Value == nil || *s.Value != 0.45 {
				t.Fatalf("expected prefill_vllm_kv_cache_usage_percent=0.45, got %v", s.Value)
			}
		}
	}
	if !found {
		t.Fatalf("expected prefill_vllm_kv_cache_usage_percent series to be present")
	}
}

func TestMockMetricsBytesLinearScaling(t *testing.T) {
	cfg := config.Default()
	cfg.MockMode = true
	mc := NewMetricsCollector(cfg)

	// Zero completed requests should report 0 bytes and 0 mean latency.
	zeroSummary := mc.GetSummary(context.Background())
	if zeroSummary.NIXL.BytesTransferredTotal == nil || *zeroSummary.NIXL.BytesTransferredTotal != 0 {
		t.Fatalf("expected 0 bytes before any requests, got %v", zeroSummary.NIXL.BytesTransferredTotal)
	}
	if zeroSummary.NIXL.MeanXferTimeMs == nil || *zeroSummary.NIXL.MeanXferTimeMs != 0 {
		t.Fatalf("expected 0 mean transfer time before any requests, got %v", zeroSummary.NIXL.MeanXferTimeMs)
	}

	mc.IncInFlight()
	mc.RecordCompletion("completed", nil, nil, nil, nil, 10, 5)
	mc.IncInFlight()
	mc.RecordCompletion("completed", nil, nil, nil, nil, 10, 5)

	summary := mc.GetSummary(context.Background())
	// 20 total prompt tokens * 2048 = 40960 bytes (linear, not quadratic 2*20*2048=81920)
	if summary.NIXL.BytesTransferredTotal == nil || *summary.NIXL.BytesTransferredTotal != 40960 {
		t.Fatalf("expected linear 40960 bytes for 20 total prompt tokens, got %v", summary.NIXL.BytesTransferredTotal)
	}
}
