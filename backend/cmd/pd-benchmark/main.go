package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/benchmark"
)

func main() {
	var (
		targetURL     = flag.String("target", "http://localhost:8080", "Target P/D Observer API URL")
		envMode       = flag.String("env", "live-gke", "Environment mode: mock | local-cpu | live-gke")
		model         = flag.String("model", "Qwen/Qwen2.5-0.5B-Instruct", "Model name")
		routerMode    = flag.String("router-mode", "pd-disaggregation", "Router mode")
		promptProfile = flag.String("prompt-profile", "short", "Prompt profile: short | medium | long")
		outputProfile = flag.String("output-profile", "short", "Output profile: short | medium | long")
		maxTokens     = flag.Int("max-tokens", 0, "Explicit max_tokens override")
		stream        = flag.Bool("stream", true, "Use SSE streaming")
		scenario      = flag.String("scenario", "success", "Scenario: success | saturated | cancel")
		warmup        = flag.Int("warmup", 1, "Warm-up request count")
		measured      = flag.Int("requests", 3, "Measured request count")
		concurrency   = flag.Int("concurrency", 1, "Request concurrency")
		cancelAfterMs = flag.Int("cancel-after-ms", 0, "Cancel request after N ms (0 disables)")
		timeoutSec    = flag.Int("timeout-sec", 90, "Per-request timeout in seconds")
		jsonOut       = flag.String("json-out", "", "Optional output path for JSON benchmark report")
		csvOut        = flag.String("csv-out", "", "Optional output path for CSV benchmark samples")
	)
	flag.Parse()

	cfg := benchmark.RunConfig{
		TargetURL:      *targetURL,
		Environment:    benchmark.EnvironmentMode(*envMode),
		Model:          *model,
		RouterMode:     *routerMode,
		PriorityBand:   "standard-traffic",
		PromptProfile:  *promptProfile,
		OutputProfile:  *outputProfile,
		MaxTokens:      *maxTokens,
		Stream:         *stream,
		Scenario:       *scenario,
		WarmupRequests: *warmup,
		MeasuredReqs:   *measured,
		Concurrency:    *concurrency,
		CancelAfterMs:  *cancelAfterMs,
		RequestTimeout: time.Duration(*timeoutSec) * time.Second,
		Seed:           42,
	}

	report, err := benchmark.Run(context.Background(), cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchmark error: %v\n", err)
		os.Exit(1)
	}

	if *jsonOut != "" {
		if err := benchmark.WriteJSON(*jsonOut, report); err != nil {
			fmt.Fprintf(os.Stderr, "failed writing JSON report: %v\n", err)
			os.Exit(1)
		}
	}
	if *csvOut != "" {
		if err := benchmark.WriteCSV(*csvOut, report); err != nil {
			fmt.Fprintf(os.Stderr, "failed writing CSV report: %v\n", err)
			os.Exit(1)
		}
	}

	b, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println(string(b))
	if !report.ScenarioPassed {
		os.Exit(2)
	}
}
