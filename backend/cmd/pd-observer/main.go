package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/config"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/events"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/server"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/telemetry"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.LoadFromEnv()
	if err != nil {
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	tracer, err := telemetry.NewTracerManager(ctx, cfg)
	if err != nil {
		logger.Warn("failed to initialize OpenTelemetry tracer; continuing without OTLP export", "error", err)
	}
	defer func() {
		if tracer != nil {
			_ = tracer.Shutdown(context.Background())
		}
	}()

	hub := events.NewHub(cfg.MaxRetainedRequests, cfg.RedactPrompts)
	metrics := telemetry.NewMetricsCollector(cfg)
	srv := server.New(cfg, logger, hub, tracer, metrics)

	httpSrv := &http.Server{
		Addr:              cfg.ListenAddr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		logger.Info("starting P/D Disaggregation Observer API",
			"listen_addr", cfg.ListenAddr,
			"mock_mode", cfg.MockMode,
			"router_mode", cfg.RouterMode,
			"upstream_url", cfg.UpstreamURL,
			"cluster_name", cfg.ClusterName,
			"namespace", cfg.Namespace,
		)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("HTTP server failed", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down P/D Disaggregation Observer API")
	shutCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(shutCtx)
}
