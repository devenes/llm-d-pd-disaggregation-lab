package benchmark

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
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
