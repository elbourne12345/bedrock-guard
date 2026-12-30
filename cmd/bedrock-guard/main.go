package main

import (
	"context"
	"encoding/json"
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
	"text/tabwriter"
	"time"

	"github.com/elbourne12345/bedrock-guard/internal/capture"
	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"github.com/elbourne12345/bedrock-guard/internal/loopguard"
	"github.com/elbourne12345/bedrock-guard/internal/proxy"
	"github.com/elbourne12345/bedrock-guard/internal/router"
)

var (
	version       = "1.0.0"
	releaseBanner = "bedrock-guard v1.0.0"
)

func versionString() string {
	if releaseBanner == "bedrock-guard v"+version {
		return releaseBanner
	}
	return "bedrock-guard v" + version
}

func parseEnvDuration(key string, fallback time.Duration) time.Duration {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return fallback
	}
	if d, err := time.ParseDuration(raw); err == nil && d >= 0 {
		return d
	}
	if sec, err := time.ParseDuration(raw + "s"); err == nil && sec >= 0 {
		return sec
	}
	return fallback
}

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "version", "--version", "-version":
			fmt.Println(versionString())
			return
		case "healthcheck":
			os.Exit(runHealthcheck(os.Args[2:]))
		case "validate":
			os.Exit(runValidate(os.Args[2:]))
		case "catalog":
			os.Exit(runCatalog(os.Args[2:]))
		case "serve":
			runServe(os.Args[2:])
			return
		}
	}
	runServe(os.Args[1:])
}

func runHealthcheck(args []string) int {
	fs := flag.NewFlagSet("healthcheck", flag.ContinueOnError)
	targetURL := fs.String("url", "", "Override healthz URL (defaults to local BG_LISTEN /healthz)")
	timeout := fs.Duration("timeout", 2*time.Second, "HTTP probe timeout")
	if err := fs.Parse(args); err != nil {
		return 1
	}

	probeURL := *targetURL
	if probeURL == "" {
		listen := os.Getenv("BG_LISTEN")
		if listen == "" {
			listen = "127.0.0.1:8080"
		}
		_, port, err := net.SplitHostPort(listen)
		if err != nil || port == "" {
			port = "8080"
		}
		probeURL = "http://127.0.0.1:" + port + "/healthz"
	}

	client := &http.Client{Timeout: *timeout}
	resp, err := client.Get(probeURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "healthcheck failed: %v\n", err)
		return 1
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		fmt.Fprintf(os.Stderr, "healthcheck unhealthy status: %d\n", resp.StatusCode)
		return 1
	}
	return 0
}

func runValidate(args []string) int {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	configPath := fs.String("config", "", "Path to YAML config file")
	if err := fs.Parse(args); err != nil {
		return 1
	}
	cfg, err := config.Load(*configPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "INVALID CONFIG: %v\n", err)
		return 1
	}
	cat, err := catalog.Default()
	if err != nil {
		fmt.Fprintf(os.Stderr, "CATALOG ERROR: %v\n", err)
		return 1
	}
	if len(cfg.PricingOverrides) > 0 {
		if err := cat.WithOverrides(cfg.PricingOverrides); err != nil {
			fmt.Fprintf(os.Stderr, "INVALID PRICING OVERRIDES: %v\n", err)
			return 1
		}
	}
	fmt.Printf("OK: configuration valid (listen=%s, rings=%d, scopes=%d, state=%s)\n",
		cfg.Listen, len(cfg.ResidencyRings), len(cfg.Scopes), cfg.State.Backend)
	return 0
}

func runCatalog(args []string) int {
	fs := flag.NewFlagSet("catalog", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "Output embedded catalog as JSON")
	if err := fs.Parse(args); err != nil {
		return 1
	}
	cat, err := catalog.Default()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed loading catalog: %v\n", err)
		return 1
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(map[string]any{
			"catalogVersion": cat.CatalogVersion,
			"snapshotDate":   cat.SnapshotDate,
			"staleAfterDays": cat.StaleAfterDays,
			"currency":       cat.Currency,
			"models":         cat.ListModels(),
		})
		return 0
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintf(tw, "MODEL ID\tSTATUS\tEOL DATE\tINPUT $/1M\tOUTPUT $/1M\tCACHE\n")
	for _, m := range cat.ListModels() {
		eol := "-"
		if m.Lifecycle.EOLDate != nil && *m.Lifecycle.EOLDate != "" {
			eol = *m.Lifecycle.EOLDate
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t$%s\t$%s\t%t\n",
			m.ModelID, strings.ToUpper(m.Lifecycle.Status), eol,
			m.Pricing.USDPerMillionInput, m.Pricing.USDPerMillionOutput, m.SupportsPromptCaching)
	}
	_ = tw.Flush()
	return 0
}

func runServe(args []string) {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	var configPath string
	var showVersion bool
	fs.StringVar(&configPath, "config", "", "Optional path to bedrock-guard YAML config (defaults to BG_CONFIG_PATH or env-only)")
	fs.BoolVar(&showVersion, "version", false, "Print version and exit")
	_ = fs.Parse(args)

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
	if err := cat.WithOverrides(cfg.PricingOverrides); err != nil {
		logger.Error("invalid pricing_overrides", "error", err)
		os.Exit(1)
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

	capSink, err := capture.NewSink(cfg.CaptureJSONLPath, cfg.CaptureScrubPII)
	if err != nil {
		_ = ldg.Close()
		logger.Error("failed to initialize capture sink", "error", err)
		os.Exit(1)
	}

	srvHandler := proxy.NewServer(cfg, cat, rtr, ldg, loopguard.New(nil), capSink)

	// SIGHUP live configuration reload without dropping active streaming connections
	sighupCh := make(chan os.Signal, 1)
	signal.Notify(sighupCh, syscall.SIGHUP)
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-sighupCh:
				nextCfg, rErr := config.Load(configPath)
				if rErr != nil {
					logger.Error("SIGHUP config reload rejected (keeping active config)", "error", rErr)
					continue
				}
				if rErr := srvHandler.TryReloadConfig(nextCfg); rErr != nil {
					logger.Error("SIGHUP config reload rejected (keeping active config)", "error", rErr)
					continue
				}
				logger.Info("SIGHUP configuration reloaded cleanly", "scopes", len(nextCfg.Scopes), "rings", len(nextCfg.ResidencyRings))
			}
		}
	}()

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
			"upstream_mode", cfg.UpstreamMode,
			"state_backend", cfg.State.Backend,
			"auto_cache_min_chars", cfg.AutoCacheMinChars,
		)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			_ = ldg.Close()
			logger.Error("http server error", "error", err)
			os.Exit(1)
		}
	}()

	<-ctx.Done()
	srvHandler.SetDraining(true)
	drainDelay := parseEnvDuration("BG_DRAIN_DELAY", 0)
	shutdownTimeout := parseEnvDuration("BG_SHUTDOWN_TIMEOUT", 55*time.Second)
	logger.Info("shutting down bedrock-guard gracefully...",
		"drain_delay", drainDelay.String(),
		"shutdown_timeout", shutdownTimeout.String(),
	)
	if drainDelay > 0 {
		time.Sleep(drainDelay)
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		logger.Warn("http server shutdown deadline reached before all streams completed", "error", err)
	}
	if err := ldg.Close(); err != nil {
		logger.Error("failed flushing budget ledger on shutdown", "error", err)
		os.Exit(1)
	}
}
