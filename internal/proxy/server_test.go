package proxy_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	awseventstream "github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/elbourne12345/bedrock-guard/internal/capture"
	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/eventstream"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"github.com/elbourne12345/bedrock-guard/internal/loopguard"
	"github.com/elbourne12345/bedrock-guard/internal/proxy"
	"github.com/elbourne12345/bedrock-guard/internal/router"
)

func buildTestProxy(t *testing.T, cfg config.Config) *httptest.Server {
	t.Helper()
	cat, err := catalog.Default()
	if err != nil {
		t.Fatalf("catalog.Default: %v", err)
	}
	rtr, err := router.New(context.Background(), cfg, router.Options{
		CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATESTKEY123456789", "testsecretkey1234567890", ""),
	})
	if err != nil {
		t.Fatalf("router.New: %v", err)
	}
	ldg := ledger.NewMemory(cfg, nil)
	t.Cleanup(func() { _ = ldg.Close() })

	capSink, err := capture.NewSink(cfg.CaptureJSONLPath, cfg.CaptureScrubPII)
	if err != nil {
		t.Fatalf("capture.NewSink: %v", err)
	}

	srv := proxy.NewServer(cfg, cat, rtr, ldg, loopguard.New(nil), capSink)
	return httptest.NewServer(srv)
}

func TestFailoverSigV4RewriteAndCacheInjection(t *testing.T) {
	var primaryHits atomic.Int32
	var secondaryHits atomic.Int32
	var secondaryAuth, secondaryHash, secondaryPath string
	var secondaryBody []byte

	// Primary eu-west-2 throttles with 429
	primaryUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		primaryHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Amzn-Errortype", "ThrottlingException")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"message":"Too many requests in eu-west-2"}`))
	}))
	defer primaryUpstream.Close()

	// Secondary eu-central-1 succeeds and verifies SigV4 + eu.* model rewrite + injected cachePoint
	secondaryUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		secondaryHits.Add(1)
		secondaryAuth = r.Header.Get("Authorization")
		secondaryHash = r.Header.Get("X-Amz-Content-Sha256")
		secondaryPath = r.URL.Path
		secondaryBody, _ = io.ReadAll(r.Body)

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{
			"output":{"message":{"role":"assistant","content":[{"text":"Failover succeeded!"}]}},
			"stopReason":"end_turn",
			"usage":{"inputTokens":1200,"outputTokens":50,"cacheReadInputTokens":1000,"cacheWriteInputTokens":0}
		}`))
	}))
	defer secondaryUpstream.Close()

	cfg := config.DefaultConfig()
	cfg.AutoCacheMinChars = 100
	cfg.ResidencyRings["default"] = config.RingConfig{
		CooldownOn429: 30 * time.Second,
		TTFTTimeout:   5 * time.Second,
		Targets: []config.TargetConfig{
			{Region: "eu-west-2", ModelRewrite: "keep", EndpointURL: primaryUpstream.URL},
			{Region: "eu-central-1", ModelRewrite: "prefix:eu", EndpointURL: secondaryUpstream.URL},
		},
	}

	gw := buildTestProxy(t, cfg)
	defer gw.Close()

	longSystem := strings.Repeat("You are a UK regulated banking assistant. ", 10)
	reqPayload := map[string]any{
		"system":          []map[string]any{{"text": longSystem}},
		"messages":        []map[string]any{{"role": "user", "content": []map[string]any{{"text": "Hello"}}}},
		"inferenceConfig": map[string]any{"maxTokens": 256},
	}
	bodyBytes, _ := json.Marshal(reqPayload)

	// Simulate incoming caller with stale localhost SigV4 header to ensure proxy strips & re-signs cleanly.
	req, _ := http.NewRequest(http.MethodPost, gw.URL+"/model/anthropic.claude-sonnet-4-5-20250929-v1:0/converse", bytes.NewReader(bodyBytes))
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=CALLER/20261227/eu-west-2/bedrock/aws4_request, SignedHeaders=host, Signature=deadbeef")
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("proxy request failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200 after failover, got %d: %s", resp.StatusCode, string(raw))
	}
	if resp.Header.Get("X-Bedrock-Guard-Region") != "eu-central-1" {
		t.Fatalf("expected failover region eu-central-1, got %q", resp.Header.Get("X-Bedrock-Guard-Region"))
	}
	if resp.Header.Get("X-Bedrock-Guard-Failover") != "true" {
		t.Fatalf("expected X-Bedrock-Guard-Failover=true")
	}
	if !strings.Contains(resp.Header.Get("X-Bedrock-Guard-Lifecycle"), "legacy; eol=2027-04-08") {
		t.Fatalf("expected legacy lifecycle header for Sonnet 4.5, got %q", resp.Header.Get("X-Bedrock-Guard-Lifecycle"))
	}
	if resp.Header.Get("X-Bedrock-Guard-Cache-Injected") != "1" {
		t.Fatalf("expected 1 cachePoint injected, got %q", resp.Header.Get("X-Bedrock-Guard-Cache-Injected"))
	}

	// Verify model rewrite and fresh SigV4 signature on secondary upstream
	if secondaryPath != "/model/eu.anthropic.claude-sonnet-4-5-20250929-v1:0/converse" {
		t.Fatalf("unexpected upstream path: %s", secondaryPath)
	}
	if !strings.Contains(secondaryAuth, "/eu-central-1/bedrock/aws4_request") {
		t.Fatalf("expected SigV4 re-signed for eu-central-1, got %s", secondaryAuth)
	}
	sum := sha256.Sum256(secondaryBody)
	if secondaryHash != hex.EncodeToString(sum[:]) {
		t.Fatalf("X-Amz-Content-Sha256 mismatch on mutated body")
	}
	if !bytes.Contains(secondaryBody, []byte(`"cachePoint":{"type":"default"}`)) {
		t.Fatalf("expected cachePoint in upstream body: %s", string(secondaryBody))
	}

	// 2nd call should immediately bypass primary (circuit open) in 0ms!
	resp2, err := http.Post(gw.URL+"/model/anthropic.claude-sonnet-4-5-20250929-v1:0/converse", "application/json", bytes.NewReader(bodyBytes))
	if err != nil {
		t.Fatalf("second call failed: %v", err)
	}
	_ = resp2.Body.Close()
	if primaryHits.Load() != 1 {
		t.Fatalf("expected primary circuit to stay open (1 hit), got %d hits", primaryHits.Load())
	}
	if secondaryHits.Load() != 2 {
		t.Fatalf("expected secondary to serve 2nd call directly, got %d hits", secondaryHits.Load())
	}
}

func TestBinaryConverseStreamPassThroughAndCapture(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)

		_ = eventstream.EncodeEvent(w, "messageStart", map[string]any{"role": "assistant"})
		_ = eventstream.EncodeEvent(w, "contentBlockDelta", map[string]any{
			"contentBlockIndex": 0,
			"delta":             map[string]any{"text": "Hello from binary "},
		})
		if fl != nil {
			fl.Flush()
		}
		_ = eventstream.EncodeEvent(w, "contentBlockDelta", map[string]any{
			"contentBlockIndex": 0,
			"delta":             map[string]any{"text": "EventStream!"},
		})
		_ = eventstream.EncodeEvent(w, "messageStop", map[string]any{"stopReason": "end_turn"})
		_ = eventstream.EncodeEvent(w, "metadata", map[string]any{
			"usage": map[string]any{
				"inputTokens":           1000,
				"outputTokens":          200,
				"cacheReadInputTokens":  0,
				"cacheWriteInputTokens": 0,
			},
		})
	}))
	defer upstream.Close()

	tmpDir := t.TempDir()
	capturePath := filepath.Join(tmpDir, "staging.jsonl")

	cfg := config.DefaultConfig()
	cfg.CaptureJSONLPath = capturePath
	cfg.CaptureScrubPII = true
	cfg.ResidencyRings["default"] = config.RingConfig{
		CooldownOn429: 10 * time.Second,
		TTFTTimeout:   5 * time.Second,
		Targets:       []config.TargetConfig{{Region: "eu-west-2", ModelRewrite: "keep", EndpointURL: upstream.URL}},
	}

	gw := buildTestProxy(t, cfg)
	defer gw.Close()

	reqBody := `{"messages":[{"role":"user","content":[{"text":"Contact alice@example.com for order help"}]}],"inferenceConfig":{"maxTokens":2048}}`
	resp, err := http.Post(gw.URL+"/model/anthropic.claude-sonnet-4-20250514-v1:0/converse-stream", "application/json", strings.NewReader(reqBody))
	if err != nil {
		t.Fatalf("converse-stream failed: %v", err)
	}
	defer resp.Body.Close()

	// Decode binary frames on the client side just like botocore does
	dec := awseventstream.NewDecoder()
	buf := make([]byte, 0, 4096)
	var gotText strings.Builder
	frameCount := 0
	for {
		msg, dErr := dec.Decode(resp.Body, buf)
		if dErr != nil {
			break
		}
		frameCount++
		if bytes.Contains(msg.Payload, []byte(`"delta"`)) {
			var d struct {
				Delta struct {
					Text string `json:"text"`
				} `json:"delta"`
			}
			if json.Unmarshal(msg.Payload, &d) == nil {
				gotText.WriteString(d.Delta.Text)
			}
		}
	}
	if frameCount != 5 || gotText.String() != "Hello from binary EventStream!" {
		t.Fatalf("unexpected decoded stream: frames=%d text=%q", frameCount, gotText.String())
	}

	// Verify exact cost settled: Sonnet 4 is $3/M input (1000 tok = $0.003) + $15/M output (200 tok = $0.003) = $0.006 total!
	statusResp, err := http.Get(gw.URL + "/status")
	if err != nil {
		t.Fatalf("GET /status: %v", err)
	}
	defer statusResp.Body.Close()
	var st struct {
		Budgets []ledger.ScopeStatus `json:"budgets"`
	}
	_ = json.NewDecoder(statusResp.Body).Decode(&st)
	if len(st.Budgets) != 1 || st.Budgets[0].TotalSpentUSD < 0.0059 || st.Budgets[0].TotalSpentUSD > 0.0061 {
		t.Fatalf("expected exact settled spend $0.0060, got %+v", st.Budgets)
	}

	// Verify PII-scrubbed captureVersion="1" JSONL was written cleanly
	capBytes, err := os.ReadFile(capturePath)
	if err != nil {
		t.Fatalf("read capture file: %v", err)
	}
	if strings.Contains(string(capBytes), "alice@example.com") || !strings.Contains(string(capBytes), "email-001@redacted.invalid") {
		t.Fatalf("expected PII email scrubbed in capture JSONL, got: %s", string(capBytes))
	}
}

func TestConcurrentTwoPhaseBudgetCapNeverOvershoots(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(10 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		// Each completed call costs 1,000 input ($0.003) + 1,000 output ($0.015) = $0.018 on Sonnet 4
		_, _ = w.Write([]byte(`{
			"output":{"message":{"role":"assistant","content":[{"text":"ok"}]}},
			"stopReason":"end_turn",
			"usage":{"inputTokens":1000,"outputTokens":1000}
		}`))
	}))
	defer upstream.Close()

	cfg := config.DefaultConfig()
	cfg.ResidencyRings["default"] = config.RingConfig{
		CooldownOn429: 5 * time.Second,
		TTFTTimeout:   5 * time.Second,
		Targets:       []config.TargetConfig{{Region: "eu-west-2", ModelRewrite: "keep", EndpointURL: upstream.URL}},
	}
	// Hourly limit $0.060; pre-flight reserves 1,000 maxTokens ($0.015) + small input (~$0.0002) -> at most 3 concurrent calls can pass!
	sc := cfg.Scopes["default"]
	sc.HourlyUSD = 0.060
	sc.LoopBreaker.MaxTurnsPer60s = 1000
	cfg.Scopes["default"] = sc

	gw := buildTestProxy(t, cfg)
	defer gw.Close()

	payload := `{"messages":[{"role":"user","content":[{"text":"hi"}]}],"inferenceConfig":{"maxTokens":1000}}`
	var wg sync.WaitGroup
	var okCount, throttledCount atomic.Int32

	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := http.Post(gw.URL+"/model/anthropic.claude-sonnet-4-20250514-v1:0/converse", "application/json", strings.NewReader(payload))
			if err != nil {
				return
			}
			defer resp.Body.Close()
			_, _ = io.ReadAll(resp.Body)
			if resp.StatusCode == http.StatusOK {
				okCount.Add(1)
			} else if resp.StatusCode == http.StatusTooManyRequests && resp.Header.Get("X-Amzn-Errortype") == "ThrottlingException" {
				throttledCount.Add(1)
			}
		}()
	}
	wg.Wait()

	if okCount.Load() > 3 || okCount.Load() < 1 {
		t.Fatalf("expected 1..3 requests allowed within $0.06 cap (each reserves ~$0.0152), got ok=%d throttled=%d", okCount.Load(), throttledCount.Load())
	}
	if okCount.Load()+throttledCount.Load() != 20 {
		t.Fatalf("expected all 20 requests accounted for, got ok=%d throttled=%d", okCount.Load(), throttledCount.Load())
	}
}

func TestStuckAgentToolLoopBreakerAndAnthropicAndMCP(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"output":{"message":{"role":"assistant","content":[{"text":"Anthropic compat works!"}]}},
			"stopReason":"end_turn",
			"usage":{"inputTokens":100,"outputTokens":20}
		}`))
	}))
	defer upstream.Close()

	cfg := config.DefaultConfig()
	cfg.ResidencyRings["default"] = config.RingConfig{
		CooldownOn429: 5 * time.Second,
		TTFTTimeout:   5 * time.Second,
		Targets:       []config.TargetConfig{{Region: "eu-west-2", ModelRewrite: "keep", EndpointURL: upstream.URL}},
	}
	sc := cfg.Scopes["default"]
	sc.LoopBreaker.MaxIdenticalToolCycles = 3
	cfg.Scopes["default"] = sc

	gw := buildTestProxy(t, cfg)
	defer gw.Close()

	// 1. Stuck tool loop with 3 identical refund_order toolUse turns must trip 429 before reaching upstream
	loopBody := `{
		"messages":[
			{"role":"user","content":[{"text":"Refund order 99"}]},
			{"role":"assistant","content":[{"toolUse":{"toolUseId":"t1","name":"refund_order","input":{"order_id":"99"}}}]},
			{"role":"user","content":[{"toolResult":{"toolUseId":"t1","content":[{"text":"error"}],"status":"error"}}]},
			{"role":"assistant","content":[{"toolUse":{"toolUseId":"t2","name":"refund_order","input":{"order_id":"99"}}}]},
			{"role":"user","content":[{"toolResult":{"toolUseId":"t2","content":[{"text":"error"}],"status":"error"}}]},
			{"role":"assistant","content":[{"toolUse":{"toolUseId":"t3","name":"refund_order","input":{"order_id":"99"}}}]},
			{"role":"user","content":[{"toolResult":{"toolUseId":"t3","content":[{"text":"error"}],"status":"error"}}]}
		]
	}`
	loopResp, err := http.Post(gw.URL+"/model/anthropic.claude-sonnet-4-20250514-v1:0/converse", "application/json", strings.NewReader(loopBody))
	if err != nil {
		t.Fatalf("loop request failed: %v", err)
	}
	defer loopResp.Body.Close()
	if loopResp.StatusCode != http.StatusTooManyRequests || loopResp.Header.Get("X-Bedrock-Guard-Block-Reason") != "loop_breaker" {
		t.Fatalf("expected 429 loop_breaker, got %d (%s)", loopResp.StatusCode, loopResp.Header.Get("X-Bedrock-Guard-Block-Reason"))
	}

	// 2. Anthropic /v1/messages adapter
	anthReq := `{"model":"anthropic.claude-sonnet-4-20250514-v1:0","max_tokens":128,"messages":[{"role":"user","content":"Hello from Claude Code"}]}`
	anthResp, err := http.Post(gw.URL+"/v1/messages", "application/json", strings.NewReader(anthReq))
	if err != nil {
		t.Fatalf("/v1/messages failed: %v", err)
	}
	defer anthResp.Body.Close()
	rawAnth, _ := io.ReadAll(anthResp.Body)
	if anthResp.StatusCode != http.StatusOK || !bytes.Contains(rawAnth, []byte(`"Anthropic compat works!"`)) {
		t.Fatalf("unexpected /v1/messages response (%d): %s", anthResp.StatusCode, string(rawAnth))
	}

	// 3. Stateless MCP 2026-07-28 tools/call on /mcp
	mcpCall := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_budget_status"}}`
	mcpResp, err := http.Post(gw.URL+"/mcp", "application/json", strings.NewReader(mcpCall))
	if err != nil {
		t.Fatalf("POST /mcp failed: %v", err)
	}
	defer mcpResp.Body.Close()
	rawMCP, _ := io.ReadAll(mcpResp.Body)
	var mcpRPC struct {
		Result struct {
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
			IsError bool `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rawMCP, &mcpRPC); err != nil || mcpRPC.Result.IsError || len(mcpRPC.Result.Content) == 0 || !strings.Contains(mcpRPC.Result.Content[0].Text, `"totalSpentUsd"`) {
		t.Fatalf("unexpected /mcp response (%d): %s", mcpResp.StatusCode, string(rawMCP))
	}
}
