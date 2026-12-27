package proxy

import (
	"encoding/json"
	"fmt"
	"io"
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

type Server struct {
	cfg       config.Config
	cat       *catalog.Catalog
	router    *router.Router
	ledger    *ledger.MemoryLedger
	loopGuard *loopguard.Guard
	capture   *capture.Sink
	mcp       *mcpstatus.Handler

	totalRequests      atomic.Int64
	cacheInjectedCount atomic.Int64
	legacyMu           sync.Mutex
	legacyHits         map[string]int64
}

func NewServer(
	cfg config.Config,
	cat *catalog.Catalog,
	rtr *router.Router,
	ldg *ledger.MemoryLedger,
	lg *loopguard.Guard,
	capSink *capture.Sink,
) *Server {
	s := &Server{
		cfg:        cfg,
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

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rawPath := r.URL.EscapedPath()
	if rawPath == "" {
		rawPath = r.URL.Path
	}

	switch {
	case rawPath == "/healthz" || rawPath == "/ping":
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"ok"}`))
		return
	case rawPath == "/status":
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"budgets":      s.BudgetSnapshot(),
			"regions":      s.HealthSnapshot(),
			"legacyModels": s.LegacyUsageSnapshot(),
			"failovers":    s.router.TotalFailovers(),
			"loopTrips":    s.loopGuard.TrippedTotal(),
		})
		return
	case rawPath == "/metrics":
		s.handleMetrics(w)
		return
	case rawPath == "/mcp" || strings.HasPrefix(rawPath, "/mcp/"):
		s.mcp.ServeHTTP(w, r)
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
		s.handleBedrockInvoke(w, r, modelID, op)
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
			if err != nil || unescaped == "" {
				return "", "", false
			}
			return unescaped, strings.TrimPrefix(suffix, "/"), true
		}
	}
	return "", "", false
}

func (s *Server) handleBedrockInvoke(w http.ResponseWriter, r *http.Request, modelID, op string) {
	s.totalRequests.Add(1)
	start := time.Now()

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes+1))
	if err != nil {
		writeBedrockError(w, http.StatusBadRequest, "ValidationException", "failed reading request body", 0)
		return
	}
	if len(rawBody) > maxRequestBodyBytes {
		writeBedrockError(w, http.StatusRequestEntityTooLarge, "ValidationException", "request body exceeds 25 MiB limit", 0)
		return
	}

	scopeName, scopeCfg, explicitSession, authErr := s.resolveScopeAndSession(r, rawBody)
	if authErr != "" {
		writeBedrockError(w, http.StatusForbidden, "AccessDeniedException", authErr, 0)
		return
	}

	if !isModelAllowed(modelID, scopeCfg.AllowedModels) {
		writeBedrockError(w, http.StatusForbidden, "AccessDeniedException",
			fmt.Sprintf("bedrock-guard: model %q is not in allowed_models for scope %q", modelID, scopeName), 0)
		return
	}

	isConverse := op == "converse" || op == "converse-stream"
	isStream := op == "converse-stream" || op == "invoke-with-response-stream"

	// 1. Lifecycle tracking & header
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
			rawBody,
			scopeCfg.LoopBreaker.MaxIdenticalToolCycles,
			scopeCfg.LoopBreaker.MaxTurnsPer60s,
		)
		if viol != nil {
			w.Header().Set("X-Bedrock-Guard-Block-Reason", "loop_breaker")
			writeBedrockError(w, http.StatusTooManyRequests, "ThrottlingException", viol.Error(), 60)
			return
		}
	}

	// 3. Two-phase pre-flight micro-USD reservation
	estUsage := s.estimatePreFlightUsage(rawBody, isConverse)
	reservedMicros := s.cat.CostMicros(modelID, estUsage)
	ticket, rej := s.ledger.Reserve(r.Context(), ledger.ReserveRequest{
		Scope:          scopeName,
		SessionID:      sessionID,
		ReservedMicros: reservedMicros,
		Limits: ledger.Limits{
			HourlyMicros:  catalog.USDToMicros(scopeCfg.HourlyUSD),
			DailyMicros:   catalog.USDToMicros(scopeCfg.DailyUSD),
			SessionMicros: catalog.USDToMicros(scopeCfg.SessionUSD),
		},
	})
	if rej != nil {
		w.Header().Set("X-Bedrock-Guard-Block-Reason", "budget_exceeded")
		writeBedrockError(w, http.StatusTooManyRequests, "ThrottlingException", rej.Error(), rej.RetryAfterSec)
		return
	}
	defer ticket.Rollback() // No-op if ticket.Commit() runs first.

	// 4. Optional lossless cachePoint auto-injection + residency-ring failover dispatch
	var injectedCount atomic.Int32
	buildBody := func(targetModelID string) ([]byte, error) {
		if !isConverse || s.cfg.AutoCacheMinChars <= 0 {
			return rawBody, nil
		}
		targetEntry, _ := s.cat.Lookup(targetModelID)
		mutated, count := cacheinject.MaybeInject(rawBody, targetEntry.SupportsPromptCaching, s.cfg.AutoCacheMinChars)
		injectedCount.Store(int32(count))
		return mutated, nil
	}

	dispRes, dispErr := s.router.Dispatch(r.Context(), router.DispatchInput{
		RingName:       scopeCfg.Ring,
		ModelID:        modelID,
		OperationPath:  op,
		ForwardHeaders: r.Header,
		BuildBodyForID: buildBody,
	})
	if dispErr != nil {
		ticket.Rollback()
		writeBedrockError(w, http.StatusServiceUnavailable, "ServiceUnavailableException", dispErr.Error(), 5)
		return
	}
	defer dispRes.Response.Body.Close()

	if c := injectedCount.Load(); c > 0 {
		s.cacheInjectedCount.Add(int64(c))
		w.Header().Set("X-Bedrock-Guard-Cache-Injected", strconv.Itoa(int(c)))
	}
	w.Header().Set("X-Bedrock-Guard-Region", dispRes.UsedRegion)
	w.Header().Set("X-Bedrock-Guard-Model", dispRes.UsedModelID)
	w.Header().Set("X-Bedrock-Guard-Scope", scopeName)
	if dispRes.FailoverOccurred {
		w.Header().Set("X-Bedrock-Guard-Failover", "true")
	}

	// Copy upstream Bedrock headers to client
	copyUpstreamResponseHeaders(w.Header(), dispRes.Response.Header)

	// If upstream returned a non-2xx error, release pre-flight budget reservation and pass error straight through.
	if dispRes.Response.StatusCode >= 400 {
		ticket.Rollback()
		w.WriteHeader(dispRes.Response.StatusCode)
		_, _ = io.Copy(w, dispRes.Response.Body)
		return
	}

	// 5A. Streaming response: zero-buffer binary EventStream pass-through + tap reconciler
	if isStream {
		w.WriteHeader(dispRes.Response.StatusCode)
		flusher, _ := w.(http.Flusher)
		wantCapture := s.capture != nil && op == "converse-stream"
		sum, _ := eventstream.StreamAndTap(w, flusher, dispRes.Response.Body, start, wantCapture)

		finalUsage := sum.Usage
		if !sum.HasExactUsage {
			finalUsage = catalog.Usage{
				InputTokens:  estUsage.InputTokens,
				OutputTokens: max64(1, sum.PayloadBytes/4),
			}
		}
		actualMicros := s.cat.CostMicros(dispRes.UsedModelID, finalUsage)
		savedMicros := s.cat.CacheSavingsMicros(dispRes.UsedModelID, finalUsage)
		ticket.Commit(actualMicros, savedMicros)

		if wantCapture && sum.AssembledOutput != nil {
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
			_ = s.capture.Record("ConverseStream", dispRes.UsedModelID, rawBody, turn)
		}
		return
	}

	// 5B. Non-streaming response: read JSON, extract exact usage, commit ledger, optionally capture JSONL
	respBytes, readErr := io.ReadAll(dispRes.Response.Body)
	if readErr != nil {
		// Conservative settlement on truncated upstream read
		ticket.Commit(s.cat.CostMicros(dispRes.UsedModelID, catalog.Usage{InputTokens: estUsage.InputTokens}), 0)
		return
	}
	w.WriteHeader(dispRes.Response.StatusCode)
	_, _ = w.Write(respBytes)

	finalUsage := extractNonStreamUsage(op, dispRes.Response.Header, respBytes, estUsage)
	actualMicros := s.cat.CostMicros(dispRes.UsedModelID, finalUsage)
	savedMicros := s.cat.CacheSavingsMicros(dispRes.UsedModelID, finalUsage)
	ticket.Commit(actualMicros, savedMicros)

	if s.capture != nil && op == "converse" {
		var parsed map[string]any
		if json.Unmarshal(respBytes, &parsed) == nil {
			turn := make(map[string]any)
			for _, k := range []string{"output", "stopReason", "usage", "metrics"} {
				if v, ok := parsed[k]; ok {
					turn[k] = v
				}
			}
			turn["elapsedMs"] = time.Since(start).Milliseconds()
			_ = s.capture.Record("Converse", dispRes.UsedModelID, rawBody, turn)
		}
	}
}

func (s *Server) handleAnthropicMessages(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes))
	if err != nil {
		http.Error(w, `{"type":"error","error":{"type":"invalid_request_error","message":"failed reading body"}}`, http.StatusBadRequest)
		return
	}
	modelID, convBody, isStream, err := translateAnthropicToConverse(raw)
	if err != nil {
		http.Error(w, fmt.Sprintf(`{"type":"error","error":{"type":"invalid_request_error","message":%q}}`, err.Error()), http.StatusBadRequest)
		return
	}
	if isStream {
		http.Error(w, `{"type":"error","error":{"type":"invalid_request_error","message":"use native Bedrock ConverseStream or stream:false on /v1/messages"}}`, http.StatusBadRequest)
		return
	}

	rec := &bufferedResponseWriter{hdr: make(http.Header)}
	cloneReq := r.Clone(r.Context())
	cloneReq.Body = io.NopCloser(strings.NewReader(string(convBody)))
	cloneReq.ContentLength = int64(len(convBody))
	s.handleBedrockInvoke(rec, cloneReq, modelID, "converse")

	for k, vals := range rec.hdr {
		if strings.HasPrefix(strings.ToLower(k), "x-bedrock-guard-") || strings.ToLower(k) == "retry-after" {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	if rec.status >= 400 {
		errType := "api_error"
		if rec.status == http.StatusTooManyRequests {
			errType = "rate_limit_error"
		}
		var bErr struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(rec.body, &bErr)
		w.WriteHeader(rec.status)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"type": "error",
			"error": map[string]any{
				"type":    errType,
				"message": defaultStr(bErr.Message, string(rec.body)),
			},
		})
		return
	}
	anthBytes, err := translateConverseToAnthropic(modelID, rec.body)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(anthBytes)
}

func (s *Server) handleOpenAIChat(w http.ResponseWriter, r *http.Request) {
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxRequestBodyBytes))
	if err != nil {
		http.Error(w, `{"error":{"message":"failed reading body"}}`, http.StatusBadRequest)
		return
	}
	modelID, convBody, isStream, err := translateOpenAIToConverse(raw)
	if err != nil {
		http.Error(w, fmt.Sprintf(`{"error":{"message":%q}}`, err.Error()), http.StatusBadRequest)
		return
	}
	if isStream {
		http.Error(w, `{"error":{"message":"use stream:false on /v1/chat/completions or native Bedrock ConverseStream"}}`, http.StatusBadRequest)
		return
	}

	rec := &bufferedResponseWriter{hdr: make(http.Header)}
	cloneReq := r.Clone(r.Context())
	cloneReq.Body = io.NopCloser(strings.NewReader(string(convBody)))
	cloneReq.ContentLength = int64(len(convBody))
	s.handleBedrockInvoke(rec, cloneReq, modelID, "converse")

	for k, vals := range rec.hdr {
		if strings.HasPrefix(strings.ToLower(k), "x-bedrock-guard-") || strings.ToLower(k) == "retry-after" {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
	}
	w.Header().Set("Content-Type", "application/json")
	if rec.status >= 400 {
		var bErr struct {
			Message string `json:"message"`
		}
		_ = json.Unmarshal(rec.body, &bErr)
		w.WriteHeader(rec.status)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error": map[string]any{
				"message": defaultStr(bErr.Message, string(rec.body)),
				"type":    "throttling_error",
			},
		})
		return
	}
	oaiBytes, err := translateConverseToOpenAI(modelID, rec.body)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(oaiBytes)
}

func (s *Server) resolveScopeAndSession(r *http.Request, rawBody []byte) (string, config.ScopeConfig, string, string) {
	sessionID := strings.TrimSpace(r.Header.Get("X-Bedrock-Session-Id"))
	explicitScope := strings.TrimSpace(r.Header.Get("X-Bedrock-Scope"))

	// Extract optional bearer token from Authorization or x-api-key
	bearer := ""
	authHdr := strings.TrimSpace(r.Header.Get("Authorization"))
	if strings.HasPrefix(strings.ToLower(authHdr), "bearer ") {
		bearer = strings.TrimSpace(authHdr[7:])
	} else if apiKey := strings.TrimSpace(r.Header.Get("x-api-key")); apiKey != "" {
		bearer = apiKey
	}

	// Probe requestMetadata inside Converse payload if present
	var metaProbe struct {
		RequestMetadata map[string]string `json:"requestMetadata"`
	}
	if len(rawBody) > 0 && json.Unmarshal(rawBody, &metaProbe) == nil && len(metaProbe.RequestMetadata) > 0 {
		if sessionID == "" {
			sessionID = metaProbe.RequestMetadata["session_id"]
		}
		if explicitScope == "" {
			explicitScope = metaProbe.RequestMetadata["scope"]
		}
	}

	if bearer != "" {
		for name, sc := range s.cfg.Scopes {
			if sc.MatchToken != "" && sc.MatchToken == bearer {
				return name, sc, sessionID, ""
			}
		}
		if !s.cfg.AllowUnsignedIngress {
			return "", config.ScopeConfig{}, "", "bedrock-guard: unrecognized virtual bearer token"
		}
	}

	if explicitScope != "" {
		if sc, ok := s.cfg.Scopes[explicitScope]; ok {
			if sc.MatchToken != "" && sc.MatchToken != bearer && !s.cfg.AllowUnsignedIngress {
				return "", config.ScopeConfig{}, "", "bedrock-guard: valid token required for scope " + explicitScope
			}
			return explicitScope, sc, sessionID, ""
		}
	}

	if !s.cfg.AllowUnsignedIngress {
		return "", config.ScopeConfig{}, "", "bedrock-guard: missing virtual bearer token"
	}
	defScope := s.cfg.Scopes["default"]
	return "default", defScope, sessionID, ""
}

func (s *Server) estimatePreFlightUsage(rawBody []byte, isConverse bool) catalog.Usage {
	// Conservative ~3.5 UTF-8 bytes per token estimate.
	estInput := int64((len(rawBody) + 3) / 3)
	if estInput < 1 {
		estInput = 1
	}
	maxOut := s.cfg.ReserveMaxOutputTokens
	if isConverse {
		var probe struct {
			InferenceConfig *struct {
				MaxTokens int64 `json:"maxTokens"`
			} `json:"inferenceConfig"`
		}
		if json.Unmarshal(rawBody, &probe) == nil && probe.InferenceConfig != nil && probe.InferenceConfig.MaxTokens > 0 {
			if probe.InferenceConfig.MaxTokens < maxOut {
				maxOut = probe.InferenceConfig.MaxTokens
			}
		}
	}
	return catalog.Usage{
		InputTokens:  estInput,
		OutputTokens: maxOut,
	}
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
	// InvokeModel reports exact token counts via X-Amzn-Bedrock-Input-Token-Count / Output-Token-Count headers.
	inHdr, _ := strconv.ParseInt(hdr.Get("X-Amzn-Bedrock-Input-Token-Count"), 10, 64)
	outHdr, _ := strconv.ParseInt(hdr.Get("X-Amzn-Bedrock-Output-Token-Count"), 10, 64)
	if inHdr > 0 || outHdr > 0 {
		return catalog.Usage{InputTokens: inHdr, OutputTokens: outHdr}
	}
	// Or inside Anthropic Messages JSON body on InvokeModel:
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

	for _, b := range s.BudgetSnapshot() {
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
		if strings.HasSuffix(a, "*") && strings.HasPrefix(norm, strings.TrimSuffix(catalog.NormalizeModelID(a), "*")) {
			return true
		}
	}
	return false
}

type bufferedResponseWriter struct {
	hdr    http.Header
	status int
	body   []byte
}

func (b *bufferedResponseWriter) Header() http.Header { return b.hdr }
func (b *bufferedResponseWriter) WriteHeader(code int) {
	if b.status == 0 {
		b.status = code
	}
}
func (b *bufferedResponseWriter) Write(p []byte) (int, error) {
	if b.status == 0 {
		b.status = http.StatusOK
	}
	b.body = append(b.body, p...)
	return len(p), nil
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
