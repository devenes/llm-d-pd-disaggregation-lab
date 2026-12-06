package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/config"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/events"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/server"
	"github.com/devenes/llm-d-pd-disaggregation-lab/backend/internal/telemetry"
)

func runHealthcheck(listenAddr string) error {
	host, port, err := net.SplitHostPort(strings.TrimSpace(listenAddr))
	if err != nil || port == "" {
		host = "127.0.0.1"
		port = "8080"
	} else if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Get(fmt.Sprintf("http://%s/healthz", net.JoinHostPort(host, port)))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected healthz status %d", resp.StatusCode)
	}
	return nil
}

func main() {
	healthcheck := flag.Bool("healthcheck", false, "Run an HTTP healthcheck against the local /healthz endpoint and exit")
	flag.Parse()

	if *healthcheck {
		listenAddr := os.Getenv("OBSERVER_LISTEN_ADDR")
		if strings.TrimSpace(listenAddr) == "" {
			listenAddr = ":8080"
		}
		if err := runHealthcheck(listenAddr); err != nil {
			fmt.Fprintf(os.Stderr, "healthcheck failed: %v\n", err)
			os.Exit(1)
		}
		return
	}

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
