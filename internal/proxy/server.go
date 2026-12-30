package proxy

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/elbourne12345/bedrock-guard/internal/cacheinject"
	"github.com/elbourne12345/bedrock-guard/internal/capture"
	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/eventstream"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"github.com/elbourne12345/bedrock-guard/internal/loopguard"
	"github.com/elbourne12345/bedrock-guard/internal/mcpstatus"
	"github.com/elbourne12345/bedrock-guard/internal/router"
)

const maxRequestBodyBytes = 25 * 1024 * 1024 // 25 MiB (supports inline PDFs/images)

type streamFormat int

const (
	streamFormatBedrockBinary streamFormat = iota
	streamFormatAnthropicSSE
	streamFormatOpenAISSE
)

type Server struct {
	reloadMu  sync.Mutex
	cfgMu     sync.RWMutex
	cfg       config.Config
	cfgEpoch  uint64
	cat       *catalog.Catalog
	router    *router.Router
	ledger    *ledger.MemoryLedger
	loopGuard *loopguard.Guard
	capture   *capture.Sink
	mcp       *mcpstatus.Handler

	draining                atomic.Bool
	totalRequests           atomic.Int64
	cacheInjectedCount      atomic.Int64
	hardCeilingBreaches     atomic.Int64
	hardCeilingExcessMicros atomic.Int64
	legacyMu                sync.Mutex
	legacyHits              map[string]int64
}

// SetDraining marks the proxy as draining on SIGTERM so /healthz returns 503 to load balancers/readiness probes while active streams finish.
func (s *Server) SetDraining(v bool) {
	s.draining.Store(v)
}

func NewServer(
	cfg config.Config,
	cat *catalog.Catalog,
	rtr *router.Router,
	ldg *ledger.MemoryLedger,
	lg *loopguard.Guard,
	capSink *capture.Sink,
) *Server {
	if ldg != nil {
		ldg.ReloadScopesWithEpoch(1, cfg.Scopes)
	}
	s := &Server{
		cfg:        cfg,
		cfgEpoch:   1,
		cat:        cat,
		router:     rtr,
		ledger:     ldg,
		loopGuard:  lg,
		capture:    capSink,
		legacyHits: make(map[string]int64),
	}
	s.mcp = mcpstatus.NewHandler(s)
	return s
}

// TryReloadConfig validates and atomically swaps hot-reloadable configuration (budgets, scopes, rings,
// pricing_overrides, cache thresholds, and PII capture settings) on SIGHUP. Changes to restart-only
// settings (listen, primary_region, state.*) or invalid capture/pricing settings are rejected before
// any pricing, ledger, router, or capture mutation occurs.
func (s *Server) TryReloadConfig(next config.Config) error {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()

	curCfg, _, curCap := s.currentState()
	if err := config.ValidateHotReload(curCfg, next); err != nil {
		return err
	}
	nextCap, err := capture.ReconfigureSink(curCap, next.CaptureJSONLPath, next.CaptureScrubPII)
	if err != nil {
		return fmt.Errorf("reload capture sink: %w", err)
	}
	if s.cat != nil {
		if err := s.cat.WithOverrides(next.PricingOverrides); err != nil {
			return fmt.Errorf("reload pricing_overrides: %w", err)
		}
	}

	s.cfgMu.Lock()
	s.cfgEpoch++
	epoch := s.cfgEpoch
	s.cfg = next
	s.capture = nextCap
	if s.ledger != nil {
		s.ledger.ReloadScopesWithEpoch(epoch, next.Scopes)
	}
	s.cfgMu.Unlock()

	if s.router != nil {
		s.router.ReloadRings(next.ResidencyRings)
	}
	return nil
}

// ReloadConfig atomically swaps hot-reloadable runtime configuration when next passes ValidateHotReload.
func (s *Server) ReloadConfig(next config.Config) {
	_ = s.TryReloadConfig(next)
}

func (s *Server) currentState() (config.Config, uint64, *capture.Sink) {
	s.cfgMu.RLock()
	cfg := s.cfg
	epoch := s.cfgEpoch
	capSink := s.capture
	s.cfgMu.RUnlock()
	return cfg, epoch, capSink
}

func (s *Server) currentConfig() config.Config {
	cfg, _, _ := s.currentState()
	return cfg
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rawPath := r.URL.EscapedPath()
	if rawPath == "" {
		rawPath = r.URL.Path
	}

	switch {
	case rawPath == "/healthz" || rawPath == "/ping":
		cfg := s.currentConfig()
		w.Header().Set("Content-Type", "application/json")
		if s.draining.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":       "draining",
				"upstreamMode": cfg.UpstreamMode,
			})
			return
		}
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status":       "ok",
			"upstreamMode": cfg.UpstreamMode,
		})
		return
	case rawPath == "/status":
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"stateBackend":                         s.ledger.Backend(),
			"budgets":                              s.BudgetSnapshot(),
			"regions":                              s.HealthSnapshot(),
			"legacyModels":                         s.LegacyUsageSnapshot(),
			"failovers":                            s.router.TotalFailovers(),
			"loopTrips":                            s.loopGuard.TrippedTotal(),
			"hardCeilingBreaches":                  s.hardCeilingBreaches.Load(),
			"hardCeilingExcessUsd":                 float64(s.hardCeilingExcessMicros.Load()) / float64(catalog.MicrosPerUSD),
			"ledgerMixedVersionConflicts":          s.ledger.MixedVersionConflicts(),
			"ledgerActiveMixedVersionConflictKeys": s.ledger.ActiveMixedVersionConflictKeys(),
			"ledgerQuarantinedAdjustments":         s.ledger.QuarantinedAdjustments(),
		})
		return
	case rawPath == "/metrics":
		s.handleMetrics(w)
		return
	case rawPath == "/mcp" || strings.HasPrefix(rawPath, "/mcp/"):
		s.mcp.ServeHTTP(w, r)
		return
	case rawPath == "/v1/models" && r.Method == http.MethodGet:
		s.handleListModels(w, r)
		return
	case rawPath == "/v1/messages/count_tokens" && r.Method == http.MethodPost:
		s.handleAnthropicCountTokens(w, r)
		return
	case rawPath == "/v1/messages" && r.Method == http.MethodPost:
		s.handleAnthropicMessages(w, r)
		return
	case rawPath == "/v1/chat/completions" && r.Method == http.MethodPost:
		s.handleOpenAIChat(w, r)
		return
	case strings.HasPrefix(rawPath, "/model/") && r.Method == http.MethodPost:
		modelID, op, ok := parseBedrockModelRoute(rawPath)
		if !ok {
			writeBedrockError(w, http.StatusNotFound, "ResourceNotFoundException", "unsupported bedrock-runtime route: "+rawPath, 0)
			return
		}
		s.handleBedrockInvoke(w, r, modelID, op, streamFormatBedrockBinary)
		return
	default:
		writeBedrockError(w, http.StatusNotFound, "ResourceNotFoundException", "route not found: "+rawPath, 0)
	}
}

func parseBedrockModelRoute(escapedPath string) (modelID string, op string, ok bool) {
	trimmed := strings.TrimPrefix(escapedPath, "/model/")
	for _, suffix := range []string{"/converse-stream", "/converse", "/invoke-with-response-stream", "/invoke"} {
		if strings.HasSuffix(trimmed, suffix) {
			encModel := strings.TrimSuffix(trimmed, suffix)
			if encModel == "" {
				return "", "", false
			}
			unescaped, err := url.PathUnescape(encModel)
			if err != nil || unescaped == "" || strings.ContainsAny(unescaped, "\r\n\x00") {
				return "", "", false
			}
			return unescaped, strings.TrimPrefix(suffix, "/"), true
		}
	}
	return "", "", false
}

func (s *Server) handleBedrockInvoke(w http.ResponseWriter, r *http.Request, modelID, op string, outFmt streamFormat) {
	s.totalRequests.Add(1)
	start := time.Now()
	cfg, cfgEpoch, capSink := s.currentState()

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil {
		writeProtocolError(w, outFmt, http.StatusBadRequest, "ValidationException", "failed reading request body", 0)
		return
	}
	if len(rawBody) > maxRequestBodyBytes {
		writeProtocolError(w, outFmt, http.StatusRequestEntityTooLarge, "ValidationException", "request body exceeds 25 MiB limit", 0)
		return
	}

	scopeName, scopeCfg, explicitSession, cleanBody, authErr := s.resolveScopeAndSanitize(cfg, r, rawBody)
	if authErr != "" {
		writeProtocolError(w, outFmt, http.StatusForbidden, "AccessDeniedException", authErr, 0)
		return
	}

	if !isModelAllowed(modelID, scopeCfg.AllowedModels) {
		writeProtocolError(w, outFmt, http.StatusForbidden, "AccessDeniedException",
			fmt.Sprintf("bedrock-guard: model %q is not in allowed_models for scope %q", modelID, scopeName), 0)
		return
	}

	isConverse := op == "converse" || op == "converse-stream"
	isStream := op == "converse-stream" || op == "invoke-with-response-stream"

	// 1. Lifecycle tracking & deprecation header
	modelEntry, _ := s.cat.Lookup(modelID)
	if modelEntry.Lifecycle.Status == "legacy" || modelEntry.Lifecycle.Status == "eol" {
		s.recordLegacyHit(modelEntry.ModelID)
		lcHdr := modelEntry.Lifecycle.Status
		if modelEntry.Lifecycle.EOLDate != nil && *modelEntry.Lifecycle.EOLDate != "" {
			lcHdr += "; eol=" + *modelEntry.Lifecycle.EOLDate
		}
		w.Header().Set("X-Bedrock-Guard-Lifecycle", lcHdr)
	}

	// 2. Stateless tool-loop & velocity circuit breaker
	sessionID := explicitSession
	if isConverse {
		var viol *loopguard.Violation
		sessionID, viol = s.loopGuard.InspectConverse(
			scopeName,
			explicitSession,
			cleanBody,
			scopeCfg.LoopBreaker.MaxIdenticalToolCycles,
			scopeCfg.LoopBreaker.MaxTurnsPer60s,
		)
		if viol != nil {
			w.Header().Set("X-Bedrock-Guard-Block-Reason", "loop_breaker")
			writeProtocolError(w, outFmt, http.StatusTooManyRequests, "ThrottlingException", viol.Error(), 60)
			return
		}
	}

	// 3. Pin an immutable pricing snapshot for the entire request lifecycle (Reserve -> stream -> Commit)
	// so concurrent SIGHUP pricing reloads never cause mid-stream rate skew, and compute pre-flight reservation.
	catSnap := s.cat.Snapshot()
	estUsage, reservedMicros, reqMaxOut, ceilErr := s.computePreFlightReservation(cfg, scopeCfg, catSnap, modelID, cleanBody, isConverse)
	if ceilErr != nil {
		w.Header().Set("X-Bedrock-Guard-Block-Reason", "hard_ceiling_unsupported")
		writeProtocolError(w, outFmt, http.StatusBadRequest, "ValidationException", ceilErr.Error(), 0)
		return
	}
	ticket, rej := s.ledger.Reserve(r.Context(), ledger.ReserveRequest{
		Scope:          scopeName,
		SessionID:      sessionID,
		ReservedMicros: reservedMicros,
		Limits: ledger.Limits{
			HourlyMicros:  catalog.USDToMicros(scopeCfg.HourlyUSD),
			DailyMicros:   catalog.USDToMicros(scopeCfg.DailyUSD),
			SessionMicros: catalog.USDToMicros(scopeCfg.SessionUSD),
		},
		ConfigEpoch: cfgEpoch,
	})
	if rej != nil {
		if rej.Uncertain {
			w.Header().Set("X-Bedrock-Guard-Block-Reason", "ledger_uncertain")
			writeProtocolError(w, outFmt, http.StatusServiceUnavailable, "ServiceUnavailableException", rej.Error(), rej.RetryAfterSec)
			return
		}
		w.Header().Set("X-Bedrock-Guard-Block-Reason", "budget_exceeded")
		writeProtocolError(w, outFmt, http.StatusTooManyRequests, "ThrottlingException", rej.Error(), rej.RetryAfterSec)
		return
	}
	defer ticket.Rollback()

	// 4. Optional offline stub mode for zero-cost CI / AWS Marketplace validation
	var dispRes *router.DispatchResult
	if cfg.UpstreamMode == "stub" {
		if isConverse && cfg.AutoCacheMinChars > 0 {
			sanitized := sanitizeConverseParameters(cleanBody)
			targetEntry, _ := catSnap.Lookup(modelID)
			if _, count := cacheinject.MaybeInjectForModel(modelID, sanitized, targetEntry.SupportsPromptCaching, cfg.AutoCacheMinChars); count > 0 {
				s.cacheInjectedCount.Add(int64(count))
				w.Header().Set("X-Bedrock-Guard-Cache-Injected", strconv.Itoa(count))
			}
		}
		dispRes = buildStubUpstreamResponse(cfg.PrimaryRegion, modelID, op, estUsage)
	} else {
		var injectedCount atomic.Int32
		buildBody := func(targetModelID string) ([]byte, error) {
			if !isConverse {
				return cleanBody, nil
			}
			sanitized := sanitizeConverseParameters(cleanBody)
			if cfg.AutoCacheMinChars <= 0 {
				return sanitized, nil
			}
			targetEntry, _ := catSnap.Lookup(targetModelID)
			mutated, count := cacheinject.MaybeInjectForModel(targetModelID, sanitized, targetEntry.SupportsPromptCaching, cfg.AutoCacheMinChars)
			injectedCount.Store(int32(count))
			return mutated, nil
		}

		var dispErr error
		dispRes, dispErr = s.router.Dispatch(r.Context(), router.DispatchInput{
			RingName:       scopeCfg.Ring,
			ModelID:        modelID,
			OperationPath:  op,
			RawQuery:       r.URL.RawQuery,
			ForwardHeaders: r.Header,
			BuildBodyForID: buildBody,
		})
		if dispErr != nil {
			_ = ticket.Rollback()
			writeProtocolError(w, outFmt, http.StatusServiceUnavailable, "ServiceUnavailableException", dispErr.Error(), 5)
			return
		}
		if c := injectedCount.Load(); c > 0 {
			s.cacheInjectedCount.Add(int64(c))
			w.Header().Set("X-Bedrock-Guard-Cache-Injected", strconv.Itoa(int(c)))
		}
	}
	defer dispRes.Response.Body.Close()

	w.Header().Set("X-Bedrock-Guard-Region", dispRes.UsedRegion)
	w.Header().Set("X-Bedrock-Guard-Model", dispRes.UsedModelID)
	w.Header().Set("X-Bedrock-Guard-Scope", scopeName)
	if _, knownPricing := catSnap.Lookup(dispRes.UsedModelID); knownPricing {
		w.Header().Set("X-Bedrock-Guard-Pricing", "catalog")
	} else {
		w.Header().Set("X-Bedrock-Guard-Pricing", "fallback_estimate")
	}
	if dispRes.FailoverOccurred {
		w.Header().Set("X-Bedrock-Guard-Failover", "true")
	}

	if outFmt == streamFormatBedrockBinary {
		copyUpstreamResponseHeaders(w.Header(), dispRes.Response.Header)
	}

	if dispRes.Response.StatusCode >= 400 {
		_ = ticket.Rollback()
		errBytes, _ := io.ReadAll(io.LimitReader(dispRes.Response.Body, 64*1024))
		if outFmt == streamFormatBedrockBinary {
			w.WriteHeader(dispRes.Response.StatusCode)
			_, _ = w.Write(errBytes)
			return
		}
		var bErr struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(errBytes, &bErr)
		writeProtocolError(w, outFmt, dispRes.Response.StatusCode, "UpstreamError", defaultStr(bErr.Message, string(errBytes)), 0)
		return
	}

	// 5A. Streaming response (Binary EventStream OR real-time translated Anthropic/OpenAI SSE)
	if isStream {
		flusher, _ := w.(http.Flusher)
		wantCapture := capSink != nil && op == "converse-stream"
		var sum eventstream.StreamSummary

		switch outFmt {
		case streamFormatAnthropicSSE:
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("X-Accel-Buffering", "no")
			w.WriteHeader(http.StatusOK)
			sum, _ = eventstream.StreamToAnthropicSSE(w, flusher, dispRes.Response.Body, modelID, start, wantCapture)
		case streamFormatOpenAISSE:
			w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
			w.Header().Set("Cache-Control", "no-cache")
			w.Header().Set("X-Accel-Buffering", "no")
			w.WriteHeader(http.StatusOK)
			sum, _ = eventstream.StreamToOpenAISSE(w, flusher, dispRes.Response.Body, modelID, start, wantCapture)
		default:
			w.WriteHeader(dispRes.Response.StatusCode)
			sum, _ = eventstream.StreamAndTap(w, flusher, dispRes.Response.Body, start, wantCapture)
		}

		if (sum.Interrupted || sum.ExceptionType != "") && !sum.HasExactUsage && !sum.StartedGeneration {
			_ = ticket.Rollback()
			return
		}

		finalUsage := sum.Usage
		if !sum.HasExactUsage {
			var estOut int64
			if sum.ContentChunks > 0 || sum.GeneratedChars > 0 {
				estOut = max64(max64(1, sum.ContentChunks), (sum.GeneratedChars+3)/4)
			}
			if reqMaxOut > 0 && estOut > reqMaxOut {
				estOut = reqMaxOut
			}
			finalUsage = catalog.Usage{
				InputTokens:  estUsage.InputTokens,
				OutputTokens: estOut,
			}
		}
		actualMicros := catSnap.CostMicros(dispRes.UsedModelID, finalUsage)
		savedMicros := catSnap.CacheSavingsMicros(dispRes.UsedModelID, finalUsage)
		if scopeCfg.ReservationMode == "hard_ceiling" && actualMicros > reservedMicros {
			s.recordHardCeilingBreach(scopeName, dispRes.UsedModelID, reservedMicros, actualMicros)
		}
		_ = ticket.Commit(actualMicros, savedMicros)

		if wantCapture && !sum.Interrupted && sum.ExceptionType == "" && sum.AssembledOutput != nil {
			turn := map[string]any{
				"output":     sum.AssembledOutput,
				"stopReason": defaultStr(sum.StopReason, "end_turn"),
				"usage": map[string]any{
					"inputTokens":           finalUsage.InputTokens,
					"outputTokens":          finalUsage.OutputTokens,
					"cacheReadInputTokens":  finalUsage.CacheReadInputTokens,
					"cacheWriteInputTokens": finalUsage.CacheWriteInputTokens,
				},
				"elapsedMs": sum.Elapsed.Milliseconds(),
				"ttftMs":    sum.TTFT.Milliseconds(),
			}
			_ = capSink.Record("ConverseStream", dispRes.UsedModelID, cleanBody, turn)
		}
		return
	}

	// 5B. Non-streaming response
	respBytes, readErr := io.ReadAll(dispRes.Response.Body)
	if readErr != nil {
		inMicros := catSnap.CostMicros(dispRes.UsedModelID, catalog.Usage{InputTokens: estUsage.InputTokens})
		if scopeCfg.ReservationMode == "hard_ceiling" && inMicros > reservedMicros {
			s.recordHardCeilingBreach(scopeName, dispRes.UsedModelID, reservedMicros, inMicros)
		}
		_ = ticket.Commit(inMicros, 0)
		return
	}

	finalUsage := extractNonStreamUsage(op, dispRes.Response.Header, respBytes, estUsage)
	actualMicros := catSnap.CostMicros(dispRes.UsedModelID, finalUsage)
	savedMicros := catSnap.CacheSavingsMicros(dispRes.UsedModelID, finalUsage)
	if scopeCfg.ReservationMode == "hard_ceiling" && actualMicros > reservedMicros {
		s.recordHardCeilingBreach(scopeName, dispRes.UsedModelID, reservedMicros, actualMicros)
	}
	_ = ticket.Commit(actualMicros, savedMicros)

	if capSink != nil && op == "converse" {
		var parsed map[string]any
		if json.Unmarshal(respBytes, &parsed) == nil {
			turn := make(map[string]any)
			for _, k := range []string{"output", "stopReason", "usage", "metrics"} {
				if v, ok := parsed[k]; ok {
					turn[k] = v
				}
			}
			turn["elapsedMs"] = time.Since(start).Milliseconds()
			_ = capSink.Record("Converse", dispRes.UsedModelID, cleanBody, turn)
		}
	}

	switch outFmt {
	case streamFormatAnthropicSSE:
		anthBytes, err := translateConverseToAnthropic(modelID, respBytes)
		if err != nil {
			writeProtocolError(w, outFmt, http.StatusInternalServerError, "InternalError", "failed translating response", 0)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(anthBytes)
	case streamFormatOpenAISSE:
		oaiBytes, err := translateConverseToOpenAI(modelID, respBytes)
		if err != nil {
			writeProtocolError(w, outFmt, http.StatusInternalServerError, "InternalError", "failed translating response", 0)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(oaiBytes)
	default:
		w.WriteHeader(dispRes.Response.StatusCode)
		_, _ = w.Write(respBytes)
	}
}

func (s *Server) handleAnthropicCountTokens(w http.ResponseWriter, r *http.Request) {
	cfg := s.currentConfig()
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil || len(raw) > maxRequestBodyBytes {
		writeProtocolError(w, streamFormatAnthropicSSE, http.StatusBadRequest, "ValidationException", "invalid or oversized request body", 0)
		return
	}
	scopeName, scopeCfg, _, _, authErr := s.resolveScopeAndSanitize(cfg, r, nil)
	if authErr != "" {
		writeProtocolError(w, streamFormatAnthropicSSE, http.StatusForbidden, "AccessDeniedException", authErr, 0)
		return
	}
	modelID, convBody, _, err := translateAnthropicToConverse(raw)
	if err != nil {
		writeProtocolError(w, streamFormatAnthropicSSE, http.StatusBadRequest, "ValidationException", err.Error(), 0)
		return
	}
	if !isModelAllowed(modelID, scopeCfg.AllowedModels) {
		writeProtocolError(w, streamFormatAnthropicSSE, http.StatusForbidden, "AccessDeniedException",
			fmt.Sprintf("bedrock-guard: model %q is not in allowed_models for scope %q", modelID, scopeName), 0)
		return
	}
	estTokens := int64((len(convBody) + 3) / 4)
	if estTokens < 1 {
		estTokens = 1
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"input_tokens": estTokens,
	})
}

func (s *Server) handleAnthropicMessages(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil || len(raw) > maxRequestBodyBytes {
		writeProtocolError(w, streamFormatAnthropicSSE, http.StatusBadRequest, "ValidationException", "invalid or oversized request body", 0)
		return
	}
	modelID, convBody, isStream, err := translateAnthropicToConverse(raw)
	if err != nil {
		writeProtocolError(w, streamFormatAnthropicSSE, http.StatusBadRequest, "ValidationException", err.Error(), 0)
		return
	}
	op := "converse"
	if isStream {
		op = "converse-stream"
	}
	cloneReq := r.Clone(r.Context())
	cloneReq.URL.RawQuery = ""
	cloneReq.Body = io.NopCloser(bytes.NewReader(convBody))
	cloneReq.ContentLength = int64(len(convBody))
	s.handleBedrockInvoke(w, cloneReq, modelID, op, streamFormatAnthropicSSE)
}

func (s *Server) handleOpenAIChat(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil || len(raw) > maxRequestBodyBytes {
		writeProtocolError(w, streamFormatOpenAISSE, http.StatusBadRequest, "ValidationException", "invalid or oversized request body", 0)
		return
	}
	modelID, convBody, isStream, err := translateOpenAIToConverse(raw)
	if err != nil {
		writeProtocolError(w, streamFormatOpenAISSE, http.StatusBadRequest, "ValidationException", err.Error(), 0)
		return
	}
	op := "converse"
	if isStream {
		op = "converse-stream"
	}
	cloneReq := r.Clone(r.Context())
	cloneReq.URL.RawQuery = ""
	cloneReq.Body = io.NopCloser(bytes.NewReader(convBody))
	cloneReq.ContentLength = int64(len(convBody))
	s.handleBedrockInvoke(w, cloneReq, modelID, op, streamFormatOpenAISSE)
}

func (s *Server) handleListModels(w http.ResponseWriter, r *http.Request) {
	cfg := s.currentConfig()
	_, scopeCfg, _, _, authErr := s.resolveScopeAndSanitize(cfg, r, nil)
	if authErr != "" {
		writeProtocolError(w, streamFormatOpenAISSE, http.StatusForbidden, "AccessDeniedException", authErr, 0)
		return
	}
	models := s.cat.ListModels()
	data := make([]map[string]any, 0, len(models))
	for _, m := range models {
		if !isModelAllowed(m.ModelID, scopeCfg.AllowedModels) {
			continue
		}
		data = append(data, map[string]any{
			"id":           m.ModelID,
			"object":       "model",
			"created":      1735689600,
			"owned_by":     strings.ToLower(m.Provider),
			"display_name": m.DisplayName,
		})
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"object": "list",
		"data":   data,
	})
}

func (s *Server) resolveScopeAndSanitize(cfg config.Config, r *http.Request, rawBody []byte) (string, config.ScopeConfig, string, []byte, string) {
	sessionID := strings.TrimSpace(r.Header.Get("X-Bedrock-Session-Id"))
	explicitScope := strings.TrimSpace(r.Header.Get("X-Bedrock-Scope"))

	bearer := ""
	authHdr := strings.TrimSpace(r.Header.Get("Authorization"))
	if strings.HasPrefix(strings.ToLower(authHdr), "bearer ") {
		bearer = strings.TrimSpace(authHdr[7:])
	} else if apiKey := strings.TrimSpace(r.Header.Get("x-api-key")); apiKey != "" {
		bearer = apiKey
	}

	cleanBody := rawBody
	var top map[string]json.RawMessage
	if len(rawBody) > 0 && bytes.Contains(rawBody, []byte(`"requestMetadata"`)) && json.Unmarshal(rawBody, &top) == nil {
		var meta map[string]string
		if json.Unmarshal(top["requestMetadata"], &meta) == nil && len(meta) > 0 {
			if sessionID == "" {
				sessionID = meta["session_id"]
			}
			if explicitScope == "" {
				explicitScope = meta["scope"]
			}
			// Strip internal x_bg_* metadata keys so Bedrock's 16-key limit is never polluted
			mutatedMeta := false
			for k := range meta {
				if strings.HasPrefix(k, "x_bg_") {
					if sessionID == "" && k == "x_bg_session_id" {
						sessionID = meta[k]
					}
					if explicitScope == "" && k == "x_bg_scope" {
						explicitScope = meta[k]
					}
					delete(meta, k)
					mutatedMeta = true
				}
			}
			if mutatedMeta {
				if len(meta) == 0 {
					delete(top, "requestMetadata")
				} else if mb, mErr := json.Marshal(meta); mErr == nil {
					top["requestMetadata"] = mb
				}
				if cb, cErr := json.Marshal(top); cErr == nil {
					cleanBody = cb
				}
			}
		}
	}

	// Deterministic constant-time credential scan across all configured scopes.
	scopeNames := make([]string, 0, len(cfg.Scopes))
	for name := range cfg.Scopes {
		scopeNames = append(scopeNames, name)
	}
	sort.Strings(scopeNames)

	matchedName := ""
	var matchedScope config.ScopeConfig
	if bearer != "" {
		for _, name := range scopeNames {
			sc := cfg.Scopes[name]
			if constantTimeEqual(sc.MatchToken, bearer) && matchedName == "" {
				matchedName = name
				matchedScope = sc
			}
		}
	}

	// Strict ingress mode: EVERY request must present a verified non-empty MatchToken credential,
	// even if the caller explicitly selects a tokenless scope via X-Bedrock-Scope or requestMetadata.
	if !cfg.AllowUnsignedIngress {
		if bearer == "" {
			return "", config.ScopeConfig{}, "", cleanBody, "bedrock-guard: missing virtual bearer token"
		}
		if matchedName == "" {
			return "", config.ScopeConfig{}, "", cleanBody, "bedrock-guard: unrecognized virtual bearer token"
		}
		if explicitScope != "" && explicitScope != matchedName {
			return "", config.ScopeConfig{}, "", cleanBody, "bedrock-guard: credential is not authorized for scope " + explicitScope
		}
		return matchedName, matchedScope, sessionID, cleanBody, ""
	}

	// Permissive unsigned ingress mode (local dev / VPC-internal sidecars):
	if matchedName != "" {
		if explicitScope != "" && explicitScope != matchedName {
			return "", config.ScopeConfig{}, "", cleanBody, "bedrock-guard: credential is not authorized for scope " + explicitScope
		}
		return matchedName, matchedScope, sessionID, cleanBody, ""
	}

	if explicitScope != "" {
		sc, ok := cfg.Scopes[explicitScope]
		if !ok {
			return "", config.ScopeConfig{}, "", cleanBody, "bedrock-guard: unknown scope " + explicitScope
		}
		if sc.MatchToken != "" {
			return "", config.ScopeConfig{}, "", cleanBody, "bedrock-guard: valid token required for scope " + explicitScope
		}
		return explicitScope, sc, sessionID, cleanBody, ""
	}

	defScope, ok := cfg.Scopes["default"]
	if !ok {
		for _, name := range scopeNames {
			if cfg.Scopes[name].MatchToken == "" {
				return name, cfg.Scopes[name], sessionID, cleanBody, ""
			}
		}
		return "", config.ScopeConfig{}, "", cleanBody, "bedrock-guard: valid token required"
	}
	return "default", defScope, sessionID, cleanBody, ""
}

func constantTimeEqual(expected, given string) bool {
	if expected == "" || given == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(expected), []byte(given)) == 1
}

// sanitizeConverseParameters prevents Bedrock HTTP 400 errors when extended thinking is enabled alongside temperature/topP.
func sanitizeConverseParameters(rawBody []byte) []byte {
	if !bytes.Contains(rawBody, []byte(`"thinking"`)) {
		return rawBody
	}
	var top map[string]json.RawMessage
	if json.Unmarshal(rawBody, &top) != nil {
		return rawBody
	}
	var addl struct {
		Thinking *struct {
			Type string `json:"type"`
		} `json:"thinking"`
	}
	if json.Unmarshal(top["additionalModelRequestFields"], &addl) != nil || addl.Thinking == nil || addl.Thinking.Type != "enabled" {
		return rawBody
	}
	infRaw, hasInf := top["inferenceConfig"]
	if !hasInf {
		return rawBody
	}
	var infMap map[string]json.RawMessage
	if json.Unmarshal(infRaw, &infMap) != nil {
		return rawBody
	}
	_, hasTemp := infMap["temperature"]
	_, hasTopP := infMap["topP"]
	if !hasTemp && !hasTopP {
		return rawBody
	}
	delete(infMap, "temperature")
	delete(infMap, "topP")
	if updInf, err := json.Marshal(infMap); err == nil {
		top["inferenceConfig"] = updInf
		if updBody, err := json.Marshal(top); err == nil {
			return updBody
		}
	}
	return rawBody
}

func buildStubUpstreamResponse(region, modelID, op string, est catalog.Usage) *router.DispatchResult {
	hdr := make(http.Header)
	var bodyBuf bytes.Buffer
	if op == "converse-stream" || op == "invoke-with-response-stream" {
		hdr.Set("Content-Type", "application/vnd.amazon.eventstream")
		_ = eventstream.EncodeEvent(&bodyBuf, "messageStart", map[string]any{"role": "assistant"})
		_ = eventstream.EncodeEvent(&bodyBuf, "contentBlockDelta", map[string]any{
			"contentBlockIndex": 0,
			"delta":             map[string]any{"text": `{"stub":true,"status":"ok"}`},
		})
		_ = eventstream.EncodeEvent(&bodyBuf, "messageStop", map[string]any{"stopReason": "end_turn"})
		_ = eventstream.EncodeEvent(&bodyBuf, "metadata", map[string]any{
			"usage": map[string]any{"inputTokens": est.InputTokens, "outputTokens": 12},
		})
	} else {
		hdr.Set("Content-Type", "application/json")
		_ = json.NewEncoder(&bodyBuf).Encode(map[string]any{
			"output": map[string]any{
				"message": map[string]any{
					"role":    "assistant",
					"content": []map[string]any{{"text": `{"stub":true,"status":"ok"}`}},
				},
			},
			"stopReason": "end_turn",
			"usage":      map[string]any{"inputTokens": est.InputTokens, "outputTokens": 12},
		})
	}
	return &router.DispatchResult{
		Response: &http.Response{
			StatusCode: http.StatusOK,
			Header:     hdr,
			Body:       io.NopCloser(bytes.NewReader(bodyBuf.Bytes())),
		},
		UsedRegion:  region,
		UsedModelID: modelID,
		Attempts:    1,
	}
}

func (s *Server) computePreFlightReservation(
	cfg config.Config,
	scopeCfg config.ScopeConfig,
	catSnap *catalog.Snapshot,
	modelID string,
	rawBody []byte,
	isConverse bool,
) (estUsage catalog.Usage, reservedMicros int64, enforcedMaxOut int64, err error) {
	var probe struct {
		InferenceConfig *struct {
			MaxTokens *int64 `json:"maxTokens"`
		} `json:"inferenceConfig"`
	}
	var reqMaxTokens int64
	hasExplicitMaxTokens := false
	if isConverse && json.Unmarshal(rawBody, &probe) == nil && probe.InferenceConfig != nil && probe.InferenceConfig.MaxTokens != nil {
		reqMaxTokens = *probe.InferenceConfig.MaxTokens
		hasExplicitMaxTokens = true
	}

	if scopeCfg.ReservationMode == "hard_ceiling" {
		if !isConverse {
			return catalog.Usage{}, 0, 0, fmt.Errorf("hard_ceiling reservation_mode requires Converse, OpenAI, or Anthropic structured requests (raw InvokeModel payloads cannot bound output tokens)")
		}
		if !hasExplicitMaxTokens || reqMaxTokens <= 0 {
			return catalog.Usage{}, 0, 0, fmt.Errorf("hard_ceiling reservation_mode requires an explicit positive maxTokens / max_tokens output limit")
		}
		if cfg.ReserveMaxOutputTokens > 0 && reqMaxTokens > cfg.ReserveMaxOutputTokens {
			return catalog.Usage{}, 0, 0, fmt.Errorf("hard_ceiling reservation_mode: requested maxTokens (%d) exceeds reserve_max_output_tokens ceiling (%d)", reqMaxTokens, cfg.ReserveMaxOutputTokens)
		}
		if badField := findUnsupportedHardCeilingContent(rawBody); badField != "" {
			return catalog.Usage{}, 0, 0, fmt.Errorf("hard_ceiling reservation_mode does not support opaque %q blocks whose token expansion cannot be bounded pre-flight", badField)
		}

		ring, ok := cfg.ResidencyRings[scopeCfg.Ring]
		if !ok || len(ring.Targets) == 0 {
			return catalog.Usage{}, 0, 0, fmt.Errorf("hard_ceiling reservation_mode: scope ring %q has no targets", scopeCfg.Ring)
		}

		hasExplicitCachePoint := bytes.Contains(rawBody, []byte(`"cachePoint"`))
		var worstInRate, worstOutRate int64
		for _, tc := range ring.Targets {
			targetModel := catalog.RewriteModelID(modelID, tc.ModelRewrite)
			entry, known := catSnap.Lookup(targetModel)
			if !known {
				return catalog.Usage{}, 0, 0, fmt.Errorf("hard_ceiling reservation_mode requires explicit pricing for all failover target models (unknown model %q)", targetModel)
			}
			inCandidate := entry.Rate.InputMicrosPerM
			if entry.Rate.CacheReadMicrosPerM > inCandidate {
				inCandidate = entry.Rate.CacheReadMicrosPerM
			}
			if (entry.SupportsPromptCaching || hasExplicitCachePoint) && entry.Rate.CacheWriteMicrosPerM > inCandidate {
				inCandidate = entry.Rate.CacheWriteMicrosPerM
			}
			if inCandidate > worstInRate {
				worstInRate = inCandidate
			}
			if entry.Rate.OutputMicrosPerM > worstOutRate {
				worstOutRate = entry.Rate.OutputMicrosPerM
			}
		}

		// 1 token per UTF-8 byte + 64 framing tokens is a strict upper bound for BPE text tokenization.
		upperInput := int64(len(rawBody)) + 64
		est := catalog.Usage{
			InputTokens:  upperInput,
			OutputTokens: reqMaxTokens,
		}
		worstRate := catalog.RateMicros{
			InputMicrosPerM:      worstInRate,
			OutputMicrosPerM:     worstOutRate,
			CacheReadMicrosPerM:  worstInRate,
			CacheWriteMicrosPerM: worstInRate,
		}
		return est, catalog.CostMicrosWithRate(worstRate, est), reqMaxTokens, nil
	}

	// Default "estimate" mode (preserves fast 3-bytes/token heuristic and ReserveMaxOutputTokens cap).
	estInput := int64((len(rawBody) + 3) / 3)
	if estInput < 1 {
		estInput = 1
	}
	maxOut := cfg.ReserveMaxOutputTokens
	if hasExplicitMaxTokens && reqMaxTokens > 0 {
		enforcedMaxOut = reqMaxTokens
		if reqMaxTokens < maxOut {
			maxOut = reqMaxTokens
		}
	}
	est := catalog.Usage{
		InputTokens:  estInput,
		OutputTokens: maxOut,
	}
	return est, catSnap.CostMicros(modelID, est), enforcedMaxOut, nil
}

func findUnsupportedHardCeilingContent(rawBody []byte) string {
	var root map[string]any
	if err := json.Unmarshal(rawBody, &root); err != nil {
		return "invalid_json"
	}
	var scan func(v any) string
	scan = func(v any) string {
		switch node := v.(type) {
		case map[string]any:
			for k, child := range node {
				switch k {
				case "image", "document", "video", "audio", "s3Location":
					return k
				}
				if hit := scan(child); hit != "" {
					return hit
				}
			}
		case []any:
			for _, elem := range node {
				if hit := scan(elem); hit != "" {
					return hit
				}
			}
		}
		return ""
	}
	if msgs, ok := root["messages"]; ok {
		if hit := scan(msgs); hit != "" {
			return hit
		}
	}
	if sys, ok := root["system"]; ok {
		if hit := scan(sys); hit != "" {
			return hit
		}
	}
	return ""
}

func extractNonStreamUsage(op string, hdr http.Header, body []byte, fallback catalog.Usage) catalog.Usage {
	if op == "converse" {
		var probe struct {
			Usage *catalog.Usage `json:"usage"`
		}
		if json.Unmarshal(body, &probe) == nil && probe.Usage != nil && (probe.Usage.InputTokens > 0 || probe.Usage.OutputTokens > 0) {
			return *probe.Usage
		}
	}
	inHdr, _ := strconv.ParseInt(hdr.Get("X-Amzn-Bedrock-Input-Token-Count"), 10, 64)
	outHdr, _ := strconv.ParseInt(hdr.Get("X-Amzn-Bedrock-Output-Token-Count"), 10, 64)
	if inHdr > 0 || outHdr > 0 {
		return catalog.Usage{InputTokens: inHdr, OutputTokens: outHdr}
	}
	var anthProbe struct {
		Usage *struct {
			InputTokens  int64 `json:"input_tokens"`
			OutputTokens int64 `json:"output_tokens"`
		} `json:"usage"`
	}
	if json.Unmarshal(body, &anthProbe) == nil && anthProbe.Usage != nil && (anthProbe.Usage.InputTokens > 0 || anthProbe.Usage.OutputTokens > 0) {
		return catalog.Usage{
			InputTokens:  anthProbe.Usage.InputTokens,
			OutputTokens: anthProbe.Usage.OutputTokens,
		}
	}
	return catalog.Usage{
		InputTokens:  fallback.InputTokens,
		OutputTokens: max64(1, int64(len(body))/4),
	}
}

func (s *Server) handleMetrics(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	var sb strings.Builder
	fmt.Fprintf(&sb, "# HELP bedrock_guard_requests_total Total Bedrock requests received.\n")
	fmt.Fprintf(&sb, "# TYPE bedrock_guard_requests_total counter\n")
	fmt.Fprintf(&sb, "bedrock_guard_requests_total %d\n", s.totalRequests.Load())

	fmt.Fprintf(&sb, "# HELP bedrock_guard_failovers_total Total regional or profile failovers executed.\n")
	fmt.Fprintf(&sb, "# TYPE bedrock_guard_failovers_total counter\n")
	fmt.Fprintf(&sb, "bedrock_guard_failovers_total %d\n", s.router.TotalFailovers())

	fmt.Fprintf(&sb, "# HELP bedrock_guard_loop_trips_total Total stuck-agent loop breaker trips.\n")
	fmt.Fprintf(&sb, "# TYPE bedrock_guard_loop_trips_total counter\n")
	fmt.Fprintf(&sb, "bedrock_guard_loop_trips_total %d\n", s.loopGuard.TrippedTotal())

	fmt.Fprintf(&sb, "# HELP bedrock_guard_cache_points_injected_total Total cachePoint blocks auto-injected.\n")
	fmt.Fprintf(&sb, "# TYPE bedrock_guard_cache_points_injected_total counter\n")
	fmt.Fprintf(&sb, "bedrock_guard_cache_points_injected_total %d\n", s.cacheInjectedCount.Load())

	fmt.Fprintf(&sb, "# HELP bedrock_guard_hard_ceiling_breaches_total Total requests whose observed cost exceeded their hard_ceiling pre-flight reservation.\n")
	fmt.Fprintf(&sb, "# TYPE bedrock_guard_hard_ceiling_breaches_total counter\n")
	fmt.Fprintf(&sb, "bedrock_guard_hard_ceiling_breaches_total %d\n", s.hardCeilingBreaches.Load())

	fmt.Fprintf(&sb, "# HELP bedrock_guard_hard_ceiling_excess_usd_total Cumulative observed USD above hard_ceiling pre-flight reservations.\n")
	fmt.Fprintf(&sb, "# TYPE bedrock_guard_hard_ceiling_excess_usd_total counter\n")
	fmt.Fprintf(&sb, "bedrock_guard_hard_ceiling_excess_usd_total %.6f\n", float64(s.hardCeilingExcessMicros.Load())/float64(catalog.MicrosPerUSD))

	fmt.Fprintf(&sb, "# HELP bedrock_guard_ledger_mixed_version_conflicts_total Cumulative distinct DynamoDB bucket spend changes observed at an unchanged (epoch, rev) during mixed-version rollouts.\n")
	fmt.Fprintf(&sb, "# TYPE bedrock_guard_ledger_mixed_version_conflicts_total counter\n")
	fmt.Fprintf(&sb, "bedrock_guard_ledger_mixed_version_conflicts_total %d\n", s.ledger.MixedVersionConflicts())

	fmt.Fprintf(&sb, "# HELP bedrock_guard_ledger_active_mixed_version_conflict_keys Current number of DynamoDB bucket keys holding a conservative spend floor due to an unreconciled mixed-version write.\n")
	fmt.Fprintf(&sb, "# TYPE bedrock_guard_ledger_active_mixed_version_conflict_keys gauge\n")
	fmt.Fprintf(&sb, "bedrock_guard_ledger_active_mixed_version_conflict_keys %d\n", s.ledger.ActiveMixedVersionConflictKeys())

	fmt.Fprintf(&sb, "# HELP bedrock_guard_ledger_quarantined_adjustments Current number of expired (>=24h) WAL ledger adjustments preserved in the quarantine file awaiting manual DynamoDB reconciliation.\n")
	fmt.Fprintf(&sb, "# TYPE bedrock_guard_ledger_quarantined_adjustments gauge\n")
	fmt.Fprintf(&sb, "bedrock_guard_ledger_quarantined_adjustments %d\n", s.ledger.QuarantinedAdjustments())

	budgets := s.BudgetSnapshot()
	sort.Slice(budgets, func(i, j int) bool { return budgets[i].Scope < budgets[j].Scope })
	for _, b := range budgets {
		fmt.Fprintf(&sb, "bedrock_guard_spend_usd_total{scope=%q} %.6f\n", b.Scope, b.TotalSpentUSD)
		fmt.Fprintf(&sb, "bedrock_guard_hourly_spend_usd{scope=%q} %.6f\n", b.Scope, b.HourlySpentUSD)
		fmt.Fprintf(&sb, "bedrock_guard_daily_spend_usd{scope=%q} %.6f\n", b.Scope, b.DailySpentUSD)
		fmt.Fprintf(&sb, "bedrock_guard_cache_saved_usd_total{scope=%q} %.6f\n", b.Scope, b.CacheSavedUSD)
		fmt.Fprintf(&sb, "bedrock_guard_budget_rejections_total{scope=%q} %d\n", b.Scope, b.RejectedRequests)
	}
	for _, h := range s.HealthSnapshot() {
		openVal := 0
		if h.CircuitOpen {
			openVal = 1
		}
		fmt.Fprintf(&sb, "bedrock_guard_circuit_open{ring=%q,region=%q} %d\n", h.Ring, h.Region, openVal)
		fmt.Fprintf(&sb, "bedrock_guard_target_requests_total{ring=%q,region=%q} %d\n", h.Ring, h.Region, h.TotalRequests)
		fmt.Fprintf(&sb, "bedrock_guard_target_throttled_total{ring=%q,region=%q} %d\n", h.Ring, h.Region, h.TotalThrottled429)
	}
	for _, l := range s.LegacyUsageSnapshot() {
		fmt.Fprintf(&sb, "bedrock_guard_legacy_model_requests_total{model_id=%q,status=%q} %d\n", l.ModelID, l.Status, l.Requests)
	}
	_, _ = w.Write([]byte(sb.String()))
}

func (s *Server) recordHardCeilingBreach(scope, modelID string, reservedMicros, observedMicros int64) {
	excess := observedMicros - reservedMicros
	if excess <= 0 {
		return
	}
	s.hardCeilingBreaches.Add(1)
	s.hardCeilingExcessMicros.Add(excess)
	slog.Warn("hard_ceiling reservation exceeded by observed cost",
		"scope", scope,
		"model", modelID,
		"reserved_micros", reservedMicros,
		"observed_micros", observedMicros,
		"excess_micros", excess,
	)
}

func (s *Server) recordLegacyHit(modelID string) {
	s.legacyMu.Lock()
	s.legacyHits[modelID]++
	s.legacyMu.Unlock()
}

func (s *Server) BudgetSnapshot() []ledger.ScopeStatus {
	return s.ledger.Snapshot()
}

func (s *Server) HealthSnapshot() []router.TargetHealth {
	return s.router.HealthSnapshot()
}

func (s *Server) LegacyUsageSnapshot() []mcpstatus.LegacyUsageEntry {
	s.legacyMu.Lock()
	snapshot := make(map[string]int64, len(s.legacyHits))
	for k, v := range s.legacyHits {
		snapshot[k] = v
	}
	s.legacyMu.Unlock()

	out := make([]mcpstatus.LegacyUsageEntry, 0, len(snapshot))
	for modelID, count := range snapshot {
		entry, _ := s.cat.Lookup(modelID)
		eol := ""
		if entry.Lifecycle.EOLDate != nil {
			eol = *entry.Lifecycle.EOLDate
		}
		out = append(out, mcpstatus.LegacyUsageEntry{
			ModelID:                 modelID,
			Status:                  entry.Lifecycle.Status,
			EOLDate:                 eol,
			RecommendedReplacements: entry.Lifecycle.RecommendedReplacements,
			Requests:                count,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ModelID < out[j].ModelID })
	return out
}

func writeProtocolError(w http.ResponseWriter, outFmt streamFormat, status int, errType, message string, retryAfterSec int) {
	switch outFmt {
	case streamFormatAnthropicSSE:
		w.Header().Set("Content-Type", "application/json")
		if retryAfterSec > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(retryAfterSec))
		}
		aType := "api_error"
		if status == http.StatusTooManyRequests {
			aType = "rate_limit_error"
		} else if status == http.StatusBadRequest {
			aType = "invalid_request_error"
		} else if status == http.StatusForbidden {
			aType = "permission_error"
		}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "error",
			"error": map[string]any{
				"type":    aType,
				"message": message,
			},
		})
	case streamFormatOpenAISSE:
		w.Header().Set("Content-Type", "application/json")
		if retryAfterSec > 0 {
			w.Header().Set("Retry-After", strconv.Itoa(retryAfterSec))
		}
		oType := "server_error"
		if status == http.StatusTooManyRequests {
			oType = "rate_limit_error"
		} else if status == http.StatusBadRequest {
			oType = "invalid_request_error"
		}
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": message,
				"type":    oType,
			},
		})
	default:
		writeBedrockError(w, status, errType, message, retryAfterSec)
	}
}

func writeBedrockError(w http.ResponseWriter, status int, errType, message string, retryAfterSec int) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Amzn-Errortype", errType)
	if retryAfterSec > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(retryAfterSec))
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"message": message,
	})
}

func copyUpstreamResponseHeaders(dst, src http.Header) {
	for k, vals := range src {
		kl := strings.ToLower(k)
		if kl == "content-length" || kl == "transfer-encoding" || kl == "connection" {
			continue
		}
		for _, v := range vals {
			dst.Add(k, v)
		}
	}
}

func isModelAllowed(modelID string, allowlist []string) bool {
	if len(allowlist) == 0 {
		return true
	}
	norm := catalog.NormalizeModelID(modelID)
	for _, allowed := range allowlist {
		a := strings.TrimSpace(allowed)
		if a == "*" || a == modelID || catalog.NormalizeModelID(a) == norm {
			return true
		}
		if strings.HasSuffix(a, "*") {
			rawPrefix := strings.TrimSuffix(a, "*")
			normPrefix := strings.TrimSuffix(catalog.NormalizeModelID(a), "*")
			if strings.HasPrefix(modelID, rawPrefix) || (normPrefix != "" && strings.HasPrefix(norm, normPrefix)) {
				return true
			}
		}
	}
	return false
}

func defaultStr(v, fallback string) string {
	if v != "" {
		return v
	}
	return fallback
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
