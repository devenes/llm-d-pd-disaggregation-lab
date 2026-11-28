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
