package benchmark

import (
	"context"
	"encoding/csv"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

func TestBenchmarkRunnerStreamingTTFTAndITL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-Request-Id", "req_test_1")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		for _, tok := range []string{"Hello ", "from ", "P/D ", "Decode"} {
			_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":%q}}]}\n\n", tok)
			if flusher != nil {
				flusher.Flush()
			}
		}
		_, _ = fmt.Fprintf(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	rep, err := Run(context.Background(), RunConfig{
		TargetURL:      srv.URL,
		Environment:    EnvMock,
		PromptProfile:  "short",
		OutputProfile:  "short",
		Stream:         true,
		WarmupRequests: 1,
		MeasuredReqs:   2,
		Concurrency:    1,
	})
	if err != nil {
		t.Fatalf("unexpected benchmark error: %v", err)
	}
	if !rep.ScenarioPassed || rep.CompletedCount != 2 {
		t.Fatalf("expected 2 completed requests, got: %+v", rep)
	}
	if rep.TTFTDistributionMs.Count != 2 || rep.ITLDistributionMs.Count == 0 {
		t.Fatalf("expected TTFT and ITL distributions to be populated, got TTFT=%+v ITL=%+v", rep.TTFTDistributionMs, rep.ITLDistributionMs)
	}
}

func TestBenchmarkRunnerWarmupClampingNameAndCSV(t *testing.T) {
	var totalHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		totalHits.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("X-Request-Id", "req_clamp")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n")
		_, _ = fmt.Fprintf(w, "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":1}}\n\n")
		_, _ = fmt.Fprintf(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	rep, err := Run(context.Background(), RunConfig{
		Name:           "Prefill/Decode Baseline",
		TargetURL:      srv.URL,
		Environment:    EnvMock,
		Stream:         true,
		WarmupRequests: 25,
		MeasuredReqs:   2,
		Concurrency:    1,
	})
	if err != nil {
		t.Fatalf("unexpected benchmark error: %v", err)
	}
	if rep.Name != "Prefill/Decode Baseline" {
		t.Fatalf("expected report Name to be preserved, got %q", rep.Name)
	}
	if rep.WarmupCount != 10 {
		t.Fatalf("expected WarmupRequests to clamp to 10, got %d", rep.WarmupCount)
	}
	if got := totalHits.Load(); got != 12 {
		t.Fatalf("expected 10 warmup + 2 measured = 12 requests, got %d", got)
	}
	if rep.TotalInputTokens != 24 {
		t.Fatalf("expected SSE usage prompt_tokens (2*12=24) to be captured, got %d", rep.TotalInputTokens)
	}

	csvPath := filepath.Join(t.TempDir(), "bench.csv")
	if err := WriteCSV(csvPath, rep); err != nil {
		t.Fatalf("WriteCSV failed: %v", err)
	}
	f, err := os.Open(csvPath)
	if err != nil {
		t.Fatalf("open CSV failed: %v", err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("read CSV failed: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("expected 1 header + 2 sample rows in CSV, got %d rows", len(rows))
	}
}

func TestBenchmarkRunnerMidStreamErrorMarkedFailed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Content-Length", "4096")
		w.Header().Set("X-Request-Id", "req_broken_stream")
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "data: {\"choices\":[{\"delta\":{\"content\":\"partial\"}}]}\n\n")
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		if hj, ok := w.(http.Hijacker); ok {
			if conn, _, err := hj.Hijack(); err == nil {
				_ = conn.Close()
			}
		}
	}))
	defer srv.Close()

	rep, err := Run(context.Background(), RunConfig{
		TargetURL:      srv.URL,
		Environment:    EnvLiveGKE,
		Stream:         true,
		WarmupRequests: 0,
		MeasuredReqs:   1,
		Concurrency:    1,
	})
	if err != nil {
		t.Fatalf("unexpected benchmark error: %v", err)
	}
	if rep.HTTPFailureCount != 1 || rep.CompletedCount != 0 || rep.ScenarioPassed {
		t.Fatalf("expected mid-stream disconnect to be recorded as failure, got %+v", rep)
	}
	if rep.Samples[0].Status != "failed" || rep.Samples[0].ErrorMessage == "" {
		t.Fatalf("expected sample[0] to have status=failed with error_message, got %+v", rep.Samples[0])
	}
}
