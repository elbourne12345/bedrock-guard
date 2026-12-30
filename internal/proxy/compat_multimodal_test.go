package proxy

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"github.com/elbourne12345/bedrock-guard/internal/loopguard"
	"github.com/elbourne12345/bedrock-guard/internal/router"
)

const tiny1x1PNGBase64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="

func TestMultimodalClaudeCodeCountTokensAndEmbeddingsPricing(t *testing.T) {
	var lastRawQuery atomic.Value
	var lastConverseBody atomic.Value

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastRawQuery.Store(r.URL.RawQuery)
		body, _ := io.ReadAll(r.Body)
		lastConverseBody.Store(string(body))

		if strings.HasSuffix(r.URL.Path, "/invoke") {
			// Simulate Titan / Cohere / custom embeddings response with Bedrock input token header and 0 output tokens.
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Amzn-Bedrock-Input-Token-Count", "50")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"embedding":[0.125,-0.5,0.875],"inputTextTokenCount":50}`))
			return
		}

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{
			"output":{"message":{"role":"assistant","content":[{"text":"saw-image-ok"}]}},
			"stopReason":"end_turn",
			"usage":{"inputTokens":120,"outputTokens":10}
		}`))
	}))
	defer upstream.Close()

	cfg := config.Config{
		Listen:                 "127.0.0.1:0",
		PrimaryRegion:          "us-east-1",
		AllowUnsignedIngress:   false,
		ReserveMaxOutputTokens: 1024,
		ResidencyRings: map[string]config.RingConfig{
			"us": {
				CooldownOn429: 10 * time.Second,
				TTFTTimeout:   5 * time.Second,
				Targets: []config.TargetConfig{
					{Region: "us-east-1", EndpointURL: upstream.URL},
				},
			},
		},
		Scopes: map[string]config.ScopeConfig{
			"team-est": {
				MatchToken:      "tok-est",
				Ring:            "us",
				HourlyUSD:       10.0,
				DailyUSD:        50.0,
				ReservationMode: "estimate",
				AllowedModels:   []string{"us.anthropic.*", "amazon.nova-*", "amazon.titan-embed-*", "custom.unpriced-*"},
				LoopBreaker:     config.LoopBreakerConfig{MaxIdenticalToolCycles: 4, MaxTurnsPer60s: 60},
			},
			"team-ceil": {
				MatchToken:      "tok-ceil",
				Ring:            "us",
				HourlyUSD:       10.0,
				DailyUSD:        50.0,
				ReservationMode: "hard_ceiling",
				AllowedModels:   []string{"*"},
				LoopBreaker:     config.LoopBreakerConfig{MaxIdenticalToolCycles: 4, MaxTurnsPer60s: 60},
			},
		},
	}

	cat, err := catalog.Default()
	if err != nil {
		t.Fatalf("catalog.Default: %v", err)
	}
	rtr, err := router.New(t.Context(), cfg, router.Options{})
	if err != nil {
		t.Fatalf("router.New: %v", err)
	}
	ldg := ledger.NewMemory(cfg, nil)
	srv := NewServer(cfg, cat, rtr, ldg, loopguard.New(nil), nil)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. Claude Code POST /v1/messages/count_tokens?beta=true enforces auth + allowed_models and returns input_tokens.
	{
		unauthResp, err := http.Post(ts.URL+"/v1/messages/count_tokens?beta=true", "application/json",
			strings.NewReader(`{"model":"us.anthropic.claude-sonnet-4-6","messages":[{"role":"user","content":"hello"}]}`))
		if err != nil {
			t.Fatalf("count_tokens unauth: %v", err)
		}
		unauthResp.Body.Close()
		if unauthResp.StatusCode != http.StatusForbidden {
			t.Fatalf("expected 403 on unauthenticated count_tokens, got %d", unauthResp.StatusCode)
		}

		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/messages/count_tokens?beta=true",
			strings.NewReader(`{"model":"us.anthropic.claude-sonnet-4-6","messages":[{"role":"user","content":"hello claude code"}]}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-api-key", "tok-est")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("count_tokens auth: %v", err)
		}
		var ct struct {
			InputTokens int64 `json:"input_tokens"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&ct)
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK || ct.InputTokens <= 0 {
			t.Fatalf("expected 200 with positive input_tokens, got status=%d tokens=%d", resp.StatusCode, ct.InputTokens)
		}
	}

	// 2. Anthropic /v1/messages?beta=true strips ?beta=true before upstream dispatch and translates base64 image blocks.
	{
		anthBody := `{
			"model": "us.anthropic.claude-sonnet-4-6",
			"max_tokens": 64,
			"messages": [{
				"role": "user",
				"content": [
					{"type": "text", "text": "What color is this pixel?"},
					{"type": "image", "source": {"type": "base64", "media_type": "image/png", "data": "` + tiny1x1PNGBase64 + `"}}
				]
			}]
		}`
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/messages?beta=true", strings.NewReader(anthBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-api-key", "tok-est")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("anthropic image post: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 on anthropic image post, got %d", resp.StatusCode)
		}
		if gotQ, _ := lastRawQuery.Load().(string); gotQ != "" {
			t.Fatalf("expected ?beta=true stripped before upstream Bedrock Converse call, got RawQuery=%q", gotQ)
		}
		if gotHdr := resp.Header.Get("X-Bedrock-Guard-Pricing"); gotHdr != "catalog" {
			t.Fatalf("expected X-Bedrock-Guard-Pricing=catalog for us.anthropic.claude-sonnet-4-6, got %q", gotHdr)
		}
		forwarded, _ := lastConverseBody.Load().(string)
		if !strings.Contains(forwarded, `"image":{"format":"png","source":{"bytes":"`+tiny1x1PNGBase64+`"}}`) {
			t.Fatalf("expected translated Converse image block in upstream payload, got: %s", forwarded)
		}
	}

	// 3. OpenAI /v1/chat/completions translates data:image/jpeg;base64,... content parts into Bedrock Converse image blocks.
	{
		oaiBody := `{
			"model": "amazon.nova-lite-v1:0",
			"max_tokens": 64,
			"messages": [{
				"role": "user",
				"content": [
					{"type": "text", "text": "Inspect this image"},
					{"type": "image_url", "image_url": {"url": "data:image/jpg;base64,` + tiny1x1PNGBase64 + `"}}
				]
			}]
		}`
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/v1/chat/completions?api-version=2025-01-01", strings.NewReader(oaiBody))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer tok-est")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("openai image post: %v", err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 on openai image post, got %d", resp.StatusCode)
		}
		if gotQ, _ := lastRawQuery.Load().(string); gotQ != "" {
			t.Fatalf("expected ?api-version=... stripped before upstream Bedrock Converse call, got RawQuery=%q", gotQ)
		}
		forwarded, _ := lastConverseBody.Load().(string)
		if !strings.Contains(forwarded, `"image":{"format":"jpeg","source":{"bytes":"`+tiny1x1PNGBase64+`"}}`) {
			t.Fatalf("expected translated jpeg Converse image block in upstream payload, got: %s", forwarded)
		}
	}

	// 4. Embeddings via /model/<id>/invoke:
	//    - Known catalog embeddings model (amazon.titan-embed-text-v2:0) emits X-Bedrock-Guard-Pricing: catalog
	//    - Unpriced custom embeddings model in estimate mode passes through with X-Bedrock-Guard-Pricing: fallback_estimate
	//    - Raw /invoke in hard_ceiling mode fails closed pre-flight with 400 hard_ceiling_unsupported
	{
		reqKnown, _ := http.NewRequest(http.MethodPost, ts.URL+"/model/amazon.titan-embed-text-v2:0/invoke",
			strings.NewReader(`{"inputText":"embed me","dimensions":256}`))
		reqKnown.Header.Set("Authorization", "Bearer tok-est")
		respKnown, err := http.DefaultClient.Do(reqKnown)
		if err != nil {
			t.Fatalf("known embeddings invoke: %v", err)
		}
		respKnown.Body.Close()
		if respKnown.StatusCode != http.StatusOK || respKnown.Header.Get("X-Bedrock-Guard-Pricing") != "catalog" {
			t.Fatalf("expected 200 + catalog pricing on amazon.titan-embed-text-v2:0, got status=%d pricing=%q",
				respKnown.StatusCode, respKnown.Header.Get("X-Bedrock-Guard-Pricing"))
		}

		reqUnpriced, _ := http.NewRequest(http.MethodPost, ts.URL+"/model/custom.unpriced-embed-v1:0/invoke",
			strings.NewReader(`{"inputText":"embed me"}`))
		reqUnpriced.Header.Set("Authorization", "Bearer tok-est")
		respUnpriced, err := http.DefaultClient.Do(reqUnpriced)
		if err != nil {
			t.Fatalf("unpriced embeddings invoke: %v", err)
		}
		respUnpriced.Body.Close()
		if respUnpriced.StatusCode != http.StatusOK || respUnpriced.Header.Get("X-Bedrock-Guard-Pricing") != "fallback_estimate" {
			t.Fatalf("expected 200 + fallback_estimate pricing on custom.unpriced-embed-v1:0, got status=%d pricing=%q",
				respUnpriced.StatusCode, respUnpriced.Header.Get("X-Bedrock-Guard-Pricing"))
		}

		reqCeil, _ := http.NewRequest(http.MethodPost, ts.URL+"/model/amazon.titan-embed-text-v2:0/invoke",
			strings.NewReader(`{"inputText":"embed me"}`))
		reqCeil.Header.Set("Authorization", "Bearer tok-ceil")
		respCeil, err := http.DefaultClient.Do(reqCeil)
		if err != nil {
			t.Fatalf("hard_ceiling embeddings invoke: %v", err)
		}
		respCeil.Body.Close()
		if respCeil.StatusCode != http.StatusBadRequest || respCeil.Header.Get("X-Bedrock-Guard-Block-Reason") != "hard_ceiling_unsupported" {
			t.Fatalf("expected 400 hard_ceiling_unsupported on raw /invoke in hard_ceiling mode, got status=%d reason=%q",
				respCeil.StatusCode, respCeil.Header.Get("X-Bedrock-Guard-Block-Reason"))
		}
	}

	// 5. Claude Code 2.1.358 wire compatibility:
	//    - Inline role="system" entries inside messages[] are hoisted into top-level Converse system[]
	//    - Consecutive user messages separated by inline system messages are coalesced into a single user turn
	//    - thinking={"type":"adaptive"} is stripped on non-Claude models (e.g. Nova) and maxTokens is clamped to Nova ceiling
	{
		ccBody := `{
			"model": "amazon.nova-pro-v1:0",
			"max_tokens": 32000,
			"thinking": {"type": "adaptive"},
			"system": [{"type": "text", "text": "Base system prompt"}],
			"messages": [
				{"role": "user", "content": [{"type": "text", "text": "<system-reminder>part 1</system-reminder>"}]},
				{"role": "system", "content": [{"type": "text", "text": "# Environment: /workspace"}]},
				{"role": "user", "content": [{"type": "text", "text": "Run echo OK"}]}
			]
		}`
		_, convBytes, _, err := translateAnthropicToConverse([]byte(ccBody))
		if err != nil {
			t.Fatalf("translateAnthropicToConverse Claude Code payload: %v", err)
		}
		var doc map[string]any
		if err := json.Unmarshal(convBytes, &doc); err != nil {
			t.Fatalf("unmarshal converse doc: %v", err)
		}
		if doc["additionalModelRequestFields"] != nil {
			t.Fatalf("expected thinking stripped for Nova model, got %+v", doc["additionalModelRequestFields"])
		}
		inf := doc["inferenceConfig"].(map[string]any)
		if int(inf["maxTokens"].(float64)) != 5000 {
			t.Fatalf("expected Nova v1 maxTokens clamped to 5000, got %v", inf["maxTokens"])
		}
		sysSlice := doc["system"].([]any)
		if len(sysSlice) != 2 {
			t.Fatalf("expected 2 hoisted system blocks, got %d: %+v", len(sysSlice), sysSlice)
		}
		msgs := doc["messages"].([]any)
		if len(msgs) != 1 {
			t.Fatalf("expected consecutive user turns coalesced into 1 user turn, got %d: %+v", len(msgs), msgs)
		}
		m0 := msgs[0].(map[string]any)
		if m0["role"] != "user" || len(m0["content"].([]any)) != 2 {
			t.Fatalf("unexpected coalesced user turn: %+v", m0)
		}
	}
}
