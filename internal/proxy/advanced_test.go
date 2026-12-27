package proxy_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/eventstream"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"github.com/elbourne12345/bedrock-guard/internal/loopguard"
	"github.com/elbourne12345/bedrock-guard/internal/proxy"
	"github.com/elbourne12345/bedrock-guard/internal/router"
)

func TestTTFTHeaderTimeoutFailoverDoesNotKillLongRunningStream(t *testing.T) {
	// Primary stalls for 250ms before sending headers (> 60ms TTFTTimeout)
	stalledPrimary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(250 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
			return
		}
	}))
	defer stalledPrimary.Close()

	// Secondary responds with headers in 5ms, then streams chunks over 140ms (> 60ms TTFTTimeout!)
	slowStreamSecondary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
		w.WriteHeader(http.StatusOK)
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		_ = eventstream.EncodeEvent(w, "messageStart", map[string]any{"role": "assistant"})
		for _, word := range []string{"alpha ", "beta ", "gamma"} {
			time.Sleep(45 * time.Millisecond)
			_ = eventstream.EncodeEvent(w, "contentBlockDelta", map[string]any{
				"contentBlockIndex": 0,
				"delta":             map[string]any{"text": word},
			})
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
		}
		_ = eventstream.EncodeEvent(w, "messageStop", map[string]any{"stopReason": "end_turn"})
		_ = eventstream.EncodeEvent(w, "metadata", map[string]any{
			"usage": map[string]any{"inputTokens": 200, "outputTokens": 30},
		})
	}))
	defer slowStreamSecondary.Close()

	cfg := config.DefaultConfig()
	cfg.ResidencyRings["default"] = config.RingConfig{
		CooldownOn429: 15 * time.Second,
		TTFTTimeout:   60 * time.Millisecond,
		Targets: []config.TargetConfig{
			{Region: "eu-west-2", ModelRewrite: "keep", EndpointURL: stalledPrimary.URL},
			{Region: "eu-central-1", ModelRewrite: "prefix:eu", EndpointURL: slowStreamSecondary.URL},
		},
	}

	gw := buildTestProxy(t, cfg)
	defer gw.Close()

	// Request via streaming Anthropic /v1/messages (stream: true)
	anthStreamReq := `{
		"model":"anthropic.claude-sonnet-4-20250514-v1:0",
		"max_tokens":256,
		"stream":true,
		"messages":[{"role":"user","content":"Stream across failover"}]
	}`
	resp, err := http.Post(gw.URL+"/v1/messages", "application/json", strings.NewReader(anthStreamReq))
	if err != nil {
		t.Fatalf("streaming /v1/messages failed: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200 OK, got %d: %s", resp.StatusCode, string(raw))
	}
	if resp.Header.Get("X-Bedrock-Guard-Region") != "eu-central-1" || resp.Header.Get("X-Bedrock-Guard-Failover") != "true" {
		t.Fatalf("expected TTFT failover to eu-central-1, got region=%q failover=%q",
			resp.Header.Get("X-Bedrock-Guard-Region"), resp.Header.Get("X-Bedrock-Guard-Failover"))
	}
	sseBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading SSE body failed: %v", err)
	}
	sse := string(sseBytes)
	for _, want := range []string{`"alpha "`, `"beta "`, `"gamma"`, "event: message_stop"} {
		if !strings.Contains(sse, want) {
			t.Fatalf("expected %s in full survived stream, got:\n%s", want, sse)
		}
	}

	// Also verify streaming OpenAI /v1/chat/completions (stream: true)
	oaiStreamReq := `{
		"model":"anthropic.claude-sonnet-4-20250514-v1:0",
		"stream":true,
		"messages":[{"role":"user","content":"OpenAI stream"}]
	}`
	oaiResp, err := http.Post(gw.URL+"/v1/chat/completions", "application/json", strings.NewReader(oaiStreamReq))
	if err != nil {
		t.Fatalf("streaming /v1/chat/completions failed: %v", err)
	}
	defer oaiResp.Body.Close()
	oaiSSE, _ := io.ReadAll(oaiResp.Body)
	if !bytes.Contains(oaiSSE, []byte("data: [DONE]")) || !bytes.Contains(oaiSSE, []byte(`"gamma"`)) {
		t.Fatalf("unexpected OpenAI SSE output:\n%s", string(oaiSSE))
	}
}

func TestStrictBearerAuthARNPathsThinkingSanitizerAndHotReload(t *testing.T) {
	var lastUpstreamBody []byte
	var lastUpstreamQuery string

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lastUpstreamQuery = r.URL.RawQuery
		lastUpstreamBody, _ = io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"output":{"message":{"role":"assistant","content":[{"text":"secured"}]}},
			"stopReason":"end_turn",
			"usage":{"inputTokens":50,"outputTokens":10}
		}`))
	}))
	defer upstream.Close()

	cfg := config.DefaultConfig()
	cfg.AllowUnsignedIngress = false
	cfg.ResidencyRings["default"] = config.RingConfig{
		CooldownOn429: 5 * time.Second,
		TTFTTimeout:   5 * time.Second,
		Targets:       []config.TargetConfig{{Region: "eu-west-2", ModelRewrite: "keep", EndpointURL: upstream.URL}},
	}
	cfg.Scopes = map[string]config.ScopeConfig{
		"default": {Ring: "default"},
		"checkout-svc": {
			Ring:          "default",
			MatchToken:    "bgk_live_checkout_token_999",
			AllowedModels: []string{"anthropic.claude-sonnet-*", "arn:aws:bedrock:*"},
			HourlyUSD:     5.00,
		},
	}

	cat, _ := catalog.Default()
	rtr, _ := router.New(context.Background(), cfg, router.Options{
		CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATEST", "secret", ""),
	})
	ldg := ledger.NewMemory(cfg, nil)
	defer ldg.Close()
	srvObj := proxy.NewServer(cfg, cat, rtr, ldg, loopguard.New(nil), nil)
	gw := httptest.NewServer(srvObj)
	defer gw.Close()

	// 1. Unsigned request must fail with 403 AccessDeniedException
	unauthResp, _ := http.Post(gw.URL+"/model/anthropic.claude-sonnet-4-20250514-v1:0/converse", "application/json",
		strings.NewReader(`{"messages":[{"role":"user","content":[{"text":"hi"}]}]}`))
	if unauthResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 when unsigned ingress disabled, got %d", unauthResp.StatusCode)
	}
	_ = unauthResp.Body.Close()

	// 2. Disallowed model with valid token must fail with 403
	disallowedReq, _ := http.NewRequest(http.MethodPost, gw.URL+"/model/mistral.mistral-large-2407-v1:0/converse",
		strings.NewReader(`{"messages":[{"role":"user","content":[{"text":"hi"}]}]}`))
	disallowedReq.Header.Set("Authorization", "Bearer bgk_live_checkout_token_999")
	disallowedResp, _ := http.DefaultClient.Do(disallowedReq)
	if disallowedResp.StatusCode != http.StatusForbidden {
		t.Fatalf("expected 403 for disallowed model, got %d", disallowedResp.StatusCode)
	}
	_ = disallowedResp.Body.Close()

	// 3. URL-encoded Application Inference Profile ARN + query string + thinking/temperature conflict + x_bg_* metadata stripping
	arnID := "arn:aws:bedrock:eu-west-2:123456789012:application-inference-profile/prof123"
	escapedARN := url.PathEscape(arnID)
	payload := `{
		"messages":[{"role":"user","content":[{"text":"hi"}]}],
		"inferenceConfig":{"maxTokens":2048,"temperature":0.7,"topP":0.9},
		"additionalModelRequestFields":{"thinking":{"type":"enabled","budget_tokens":1024}},
		"requestMetadata":{"x_bg_session_id":"sess-abc","customer_tag":"keep-me"}
	}`
	validReq, _ := http.NewRequest(http.MethodPost, gw.URL+"/model/"+escapedARN+"/converse?trace=1", strings.NewReader(payload))
	validReq.Header.Set("Authorization", "Bearer bgk_live_checkout_token_999")
	validResp, err := http.DefaultClient.Do(validReq)
	if err != nil {
		t.Fatalf("ARN request failed: %v", err)
	}
	defer validResp.Body.Close()
	if validResp.StatusCode != http.StatusOK || validResp.Header.Get("X-Bedrock-Guard-Scope") != "checkout-svc" {
		t.Fatalf("expected 200 OK in scope checkout-svc, got %d (%s)", validResp.StatusCode, validResp.Header.Get("X-Bedrock-Guard-Scope"))
	}
	if lastUpstreamQuery != "trace=1" {
		t.Fatalf("expected query string preserved for SigV4, got %q", lastUpstreamQuery)
	}
	// Verify temperature & topP were stripped when thinking.type == "enabled", and x_bg_session_id was stripped while customer_tag stayed
	if bytes.Contains(lastUpstreamBody, []byte(`"temperature"`)) || bytes.Contains(lastUpstreamBody, []byte(`"x_bg_session_id"`)) {
		t.Fatalf("expected temperature and x_bg_* stripped from upstream body: %s", string(lastUpstreamBody))
	}
	if !bytes.Contains(lastUpstreamBody, []byte(`"customer_tag":"keep-me"`)) {
		t.Fatalf("expected customer_tag preserved in requestMetadata: %s", string(lastUpstreamBody))
	}

	// 4. Hot-reload into offline stub mode with unsigned ingress allowed
	nextCfg := cfg
	nextCfg.AllowUnsignedIngress = true
	nextCfg.UpstreamMode = "stub"
	srvObj.ReloadConfig(nextCfg)

	stubResp, err := http.Post(gw.URL+"/model/anthropic.claude-sonnet-4-20250514-v1:0/converse", "application/json",
		strings.NewReader(`{"messages":[{"role":"user","content":[{"text":"offline stub check"}]}]}`))
	if err != nil {
		t.Fatalf("stub mode call failed: %v", err)
	}
	defer stubResp.Body.Close()
	var stubJSON map[string]any
	_ = json.NewDecoder(stubResp.Body).Decode(&stubJSON)
	if stubResp.StatusCode != http.StatusOK || stubJSON["stopReason"] != "end_turn" {
		t.Fatalf("expected stub mode 200 OK end_turn, got %d: %+v", stubResp.StatusCode, stubJSON)
	}

	// 5. GET /v1/models respects scope allowed_models filter
	modelsReq, _ := http.NewRequest(http.MethodGet, gw.URL+"/v1/models", nil)
	modelsReq.Header.Set("Authorization", "Bearer bgk_live_checkout_token_999")
	modelsResp, err := http.DefaultClient.Do(modelsReq)
	if err != nil {
		t.Fatalf("GET /v1/models failed: %v", err)
	}
	defer modelsResp.Body.Close()
	var modelsList struct {
		Object string `json:"object"`
		Data   []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.NewDecoder(modelsResp.Body).Decode(&modelsList); err != nil {
		t.Fatalf("decode /v1/models: %v", err)
	}
	if modelsList.Object != "list" || len(modelsList.Data) == 0 {
		t.Fatalf("expected non-empty model list, got %+v", modelsList)
	}
	for _, m := range modelsList.Data {
		if strings.HasPrefix(m.ID, "mistral.") {
			t.Fatalf("expected mistral.* filtered out for checkout-svc allowed_models, got %s", m.ID)
		}
	}
	// 6. Anthropic /v1/messages forced tool_choice + array tool_result through HTTP pipeline
	srvCfg := nextCfg
	srvCfg.UpstreamMode = "bedrock"
	srvObj.ReloadConfig(srvCfg)

	anthReq, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/messages", strings.NewReader(`{
		"model":"anthropic.claude-sonnet-4-5-20250929-v1:0",
		"tools":[{"name":"extract_invoice","input_schema":{"type":"object"}}],
		"tool_choice":{"type":"tool","name":"extract_invoice"},
		"messages":[
			{"role":"user","content":"parse invoice"},
			{"role":"assistant","content":[{"type":"tool_use","id":"tu_1","name":"extract_invoice","input":{"total":42}}]},
			{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu_1","content":[{"type":"text","text":"verified 42"}]}]}
		]
	}`))
	anthReq.Header.Set("x-api-key", "bgk_live_checkout_token_999")
	anthReq.Header.Set("Content-Type", "application/json")
	anthResp, err := http.DefaultClient.Do(anthReq)
	if err != nil {
		t.Fatalf("Anthropic tool_choice HTTP call failed: %v", err)
	}
	_ = anthResp.Body.Close()
	if !bytes.Contains(lastUpstreamBody, []byte(`"toolChoice":{"tool":{"name":"extract_invoice"}}`)) {
		t.Fatalf("expected forced toolChoice in upstream Converse payload: %s", string(lastUpstreamBody))
	}
	if !bytes.Contains(lastUpstreamBody, []byte(`"content":[{"text":"verified 42"}]`)) {
		t.Fatalf("expected unwrapped array tool_result text block: %s", string(lastUpstreamBody))
	}

	// 7. OpenAI /v1/chat/completions tool_choice="required" -> toolChoice.any
	oaiReq, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions", strings.NewReader(`{
		"model":"anthropic.claude-sonnet-4-5-20250929-v1:0",
		"tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object"}}}],
		"tool_choice":"required",
		"messages":[{"role":"user","content":"find it"}]
	}`))
	oaiReq.Header.Set("Authorization", "Bearer bgk_live_checkout_token_999")
	oaiReq.Header.Set("Content-Type", "application/json")
	oaiResp, err := http.DefaultClient.Do(oaiReq)
	if err != nil {
		t.Fatalf("OpenAI tool_choice HTTP call failed: %v", err)
	}
	_ = oaiResp.Body.Close()
	if !bytes.Contains(lastUpstreamBody, []byte(`"toolChoice":{"any":{}}`)) {
		t.Fatalf("expected required -> toolChoice.any in upstream Converse payload: %s", string(lastUpstreamBody))
	}

	// 8. Follow-up turn containing historical tool_use/tool_result without tools[] must synthesize toolConfig stubs
	histReq, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/messages", strings.NewReader(`{
		"model":"anthropic.claude-sonnet-4-5-20250929-v1:0",
		"messages":[
			{"role":"user","content":"check"},
			{"role":"assistant","content":[{"type":"tool_use","id":"t1","name":"check_inventory","input":{}}]},
			{"role":"user","content":[{"type":"tool_result","tool_use_id":"t1","content":"in_stock"}]}
		]
	}`))
	histReq.Header.Set("x-api-key", "bgk_live_checkout_token_999")
	histReq.Header.Set("Content-Type", "application/json")
	histResp, err := http.DefaultClient.Do(histReq)
	if err != nil {
		t.Fatalf("historical tool_use HTTP call failed: %v", err)
	}
	_ = histResp.Body.Close()
	if !bytes.Contains(lastUpstreamBody, []byte(`"toolConfig":{"tools":[{"toolSpec"`)) || !bytes.Contains(lastUpstreamBody, []byte(`"check_inventory"`)) {
		t.Fatalf("expected synthesized toolConfig stub for historical tool_use: %s", string(lastUpstreamBody))
	}
}

func TestStrictIngressRejectsTokenlessScopeSelectionAcrossAllRoutes(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.AllowUnsignedIngress = false
	cfg.UpstreamMode = "stub"
	cfg.Scopes = map[string]config.ScopeConfig{
		"default":   {Ring: "default"},                 // Tokenless default scope
		"public-ro": {Ring: "default", HourlyUSD: 1.0}, // Tokenless named scope
		"verified": {
			Ring:          "default",
			MatchToken:    "bgk_verified_secret_123",
			AllowedModels: []string{"amazon.nova-*"},
			HourlyUSD:     5.0,
		},
	}

	cat, _ := catalog.Default()
	rtr, _ := router.New(context.Background(), cfg, router.Options{
		CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATEST", "secret", ""),
	})
	ldg := ledger.NewMemory(cfg, nil)
	defer ldg.Close()
	srv := proxy.NewServer(cfg, cat, rtr, ldg, loopguard.New(nil), nil)
	gw := httptest.NewServer(srv)
	defer gw.Close()

	type routeAttempt struct {
		name    string
		method  string
		path    string
		body    string
		headers map[string]string
		want    int
	}

	attempts := []routeAttempt{
		// 1. Model listing (/v1/models)
		{name: "models_unsigned_tokenless_header", method: http.MethodGet, path: "/v1/models", headers: map[string]string{"X-Bedrock-Scope": "default"}, want: http.StatusForbidden},
		{name: "models_bad_bearer_tokenless_header", method: http.MethodGet, path: "/v1/models", headers: map[string]string{"Authorization": "Bearer wrong", "X-Bedrock-Scope": "public-ro"}, want: http.StatusForbidden},
		{name: "models_sigv4_header_not_virtual_token", method: http.MethodGet, path: "/v1/models", headers: map[string]string{"Authorization": "AWS4-HMAC-SHA256 Credential=AKIA.../aws4_request", "X-Bedrock-Scope": "default"}, want: http.StatusForbidden},
		{name: "models_valid_token_wrong_scope_escalation", method: http.MethodGet, path: "/v1/models", headers: map[string]string{"Authorization": "Bearer bgk_verified_secret_123", "X-Bedrock-Scope": "public-ro"}, want: http.StatusForbidden},
		{name: "models_valid_token_matching_scope", method: http.MethodGet, path: "/v1/models", headers: map[string]string{"Authorization": "Bearer bgk_verified_secret_123"}, want: http.StatusOK},

		// 2. Native Bedrock Converse (/model/.../converse) via header and requestMetadata
		{name: "converse_tokenless_header", method: http.MethodPost, path: "/model/amazon.nova-micro-v1:0/converse", body: `{"messages":[{"role":"user","content":[{"text":"hi"}]}]}`, headers: map[string]string{"X-Bedrock-Scope": "public-ro"}, want: http.StatusForbidden},
		{name: "converse_tokenless_requestMetadata_scope", method: http.MethodPost, path: "/model/amazon.nova-micro-v1:0/converse", body: `{"messages":[{"role":"user","content":[{"text":"hi"}]}],"requestMetadata":{"scope":"default"}}`, want: http.StatusForbidden},
		{name: "converse_tokenless_requestMetadata_x_bg_scope", method: http.MethodPost, path: "/model/amazon.nova-micro-v1:0/converse", body: `{"messages":[{"role":"user","content":[{"text":"hi"}]}],"requestMetadata":{"x_bg_scope":"public-ro"}}`, want: http.StatusForbidden},
		{name: "converse_valid_token_cross_scope_escalation", method: http.MethodPost, path: "/model/anthropic.claude-sonnet-4-5-20250929-v1:0/converse", body: `{"messages":[{"role":"user","content":[{"text":"hi"}]}],"requestMetadata":{"x_bg_scope":"public-ro"}}`, headers: map[string]string{"Authorization": "Bearer bgk_verified_secret_123"}, want: http.StatusForbidden},
		{name: "converse_valid_token_ok", method: http.MethodPost, path: "/model/amazon.nova-micro-v1:0/converse", body: `{"messages":[{"role":"user","content":[{"text":"hi"}]}]}`, headers: map[string]string{"Authorization": "Bearer bgk_verified_secret_123"}, want: http.StatusOK},

		// 3. OpenAI (/v1/chat/completions)
		{name: "openai_tokenless_header", method: http.MethodPost, path: "/v1/chat/completions", body: `{"model":"amazon.nova-micro-v1:0","messages":[{"role":"user","content":"hi"}]}`, headers: map[string]string{"X-Bedrock-Scope": "default"}, want: http.StatusForbidden},
		{name: "openai_bad_bearer_tokenless_scope", method: http.MethodPost, path: "/v1/chat/completions", body: `{"model":"amazon.nova-micro-v1:0","messages":[{"role":"user","content":"hi"}]}`, headers: map[string]string{"Authorization": "Bearer sk-invalid", "X-Bedrock-Scope": "public-ro"}, want: http.StatusForbidden},
		{name: "openai_valid_token_ok", method: http.MethodPost, path: "/v1/chat/completions", body: `{"model":"amazon.nova-micro-v1:0","messages":[{"role":"user","content":"hi"}]}`, headers: map[string]string{"Authorization": "Bearer bgk_verified_secret_123"}, want: http.StatusOK},

		// 4. Anthropic (/v1/messages)
		{name: "anthropic_tokenless_header", method: http.MethodPost, path: "/v1/messages", body: `{"model":"amazon.nova-micro-v1:0","messages":[{"role":"user","content":"hi"}]}`, headers: map[string]string{"X-Bedrock-Scope": "public-ro"}, want: http.StatusForbidden},
		{name: "anthropic_bad_x_api_key_tokenless_scope", method: http.MethodPost, path: "/v1/messages", body: `{"model":"amazon.nova-micro-v1:0","messages":[{"role":"user","content":"hi"}]}`, headers: map[string]string{"x-api-key": "wrong", "X-Bedrock-Scope": "default"}, want: http.StatusForbidden},
		{name: "anthropic_valid_x_api_key_ok", method: http.MethodPost, path: "/v1/messages", body: `{"model":"amazon.nova-micro-v1:0","messages":[{"role":"user","content":"hi"}]}`, headers: map[string]string{"x-api-key": "bgk_verified_secret_123"}, want: http.StatusOK},
	}

	for _, tc := range attempts {
		req, err := http.NewRequest(tc.method, gw.URL+tc.path, strings.NewReader(tc.body))
		if err != nil {
			t.Fatalf("%s: NewRequest: %v", tc.name, err)
		}
		if tc.body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		for k, v := range tc.headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: Do: %v", tc.name, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Fatalf("%s: expected HTTP %d, got %d", tc.name, tc.want, resp.StatusCode)
		}
	}
}


