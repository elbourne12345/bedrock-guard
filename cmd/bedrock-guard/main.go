package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/elbourne12345/bedrock-guard/internal/capture"
	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"github.com/elbourne12345/bedrock-guard/internal/loopguard"
	"github.com/elbourne12345/bedrock-guard/internal/proxy"
	"github.com/elbourne12345/bedrock-guard/internal/router"
)

const version = "1.0.0"

func main() {
	var configPath string
	var showVersion bool
	flag.StringVar(&configPath, "config", "", "Optional path to bedrock-guard YAML config (defaults to BG_CONFIG_PATH or env-only)")
	flag.BoolVar(&showVersion, "version", false, "Print version and exit")
	flag.Parse()

	if showVersion {
		fmt.Printf("bedrock-guard v%s\n", version)
		return
	}

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(logger)

	cfg, err := config.Load(configPath)
	if err != nil {
		logger.Error("failed to load configuration", "error", err)
		os.Exit(1)
	}

	cat, err := catalog.Default()
	if err != nil {
		logger.Error("failed to load embedded model catalog", "error", err)
		os.Exit(1)
	}
	if len(cfg.PricingOverrides) > 0 {
		if err := cat.WithOverrides(cfg.PricingOverrides); err != nil {
			logger.Error("invalid pricing_overrides", "error", err)
			os.Exit(1)
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	rtr, err := router.New(ctx, cfg, router.Options{})
	if err != nil {
		logger.Error("failed to initialize router", "error", err)
		os.Exit(1)
	}

	ldg, err := ledger.New(ctx, cfg, nil)
	if err != nil {
		logger.Error("failed to initialize budget ledger", "error", err)
		os.Exit(1)
	}
	defer ldg.Close()

	capSink, err := capture.NewSink(cfg.CaptureJSONLPath, cfg.CaptureScrubPII)
	if err != nil {
		logger.Error("failed to initialize capture sink", "error", err)
		os.Exit(1)
	}

	srvHandler := proxy.NewServer(cfg, cat, rtr, ldg, loopguard.New(nil), capSink)

	httpServer := &http.Server{
		Addr:              cfg.Listen,
		Handler:           srvHandler,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	go func() {
		logger.Info("bedrock-guard listening",
			"version", version,
			"listen", cfg.Listen,
			"primary_region", cfg.PrimaryRegion,
			"state_backend", cfg.State.Backend,
			"auto_cache_min_chars", cfg.AutoCacheMinChars,
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down bedrock-guard gracefully...")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	_ = httpServer.Shutdown(shutdownCtx)
}
