package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/elbourne12345/bedrock-guard/internal/capture"
	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"github.com/elbourne12345/bedrock-guard/internal/loopguard"
	"github.com/elbourne12345/bedrock-guard/internal/proxy"
	"github.com/elbourne12345/bedrock-guard/internal/router"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func waitForLogSubstring(t *testing.T, logs *syncBuffer, substr string, minCount int) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Count(logs.String(), substr) >= minCount {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d occurrence(s) of %q in logs:\n%s", minCount, substr, logs.String())
}

func allocateFreeLoopbackAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen 127.0.0.1:0: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestSIGHUPSubprocessStatusBudgetsCaptureScrubAndRestartOnlyGuards(t *testing.T) {
	root := repoRootDir(t)
	tmpDir := t.TempDir()

	binPath := filepath.Join(tmpDir, "bedrock-guard-sighup-test")
	buildCmd := exec.Command("go", "build", "-o", binPath, "./cmd/bedrock-guard")
	buildCmd.Dir = root
	if out, err := buildCmd.CombinedOutput(); err != nil {
		t.Fatalf("go build failed: %v\n%s", err, string(out))
	}

	listenAddr := allocateFreeLoopbackAddr(t)
	baseURL := "http://" + listenAddr
	cfgPath := filepath.Join(tmpDir, "config.yaml")
	capPath := filepath.Join(tmpDir, "capture.jsonl")

	initialYAML := fmt.Sprintf(`listen: %q
primary_region: "eu-west-2"
upstream_mode: "stub"
allow_unsigned_ingress: true
capture_jsonl_path: %q
capture_scrub_pii: false
state:
  backend: "memory"
scopes:
  default:
    hourly_usd: 0.05
    daily_usd: 100.0
  team-old:
    match_token: "bgk_team_old_secret_12345"
    hourly_usd: 1.0
    daily_usd: 10.0
`, listenAddr, capPath)

	if err := os.WriteFile(cfgPath, []byte(initialYAML), 0o600); err != nil {
		t.Fatalf("write initial config: %v", err)
	}

	proc := exec.Command(binPath, "serve", "-config", cfgPath)
	proc.Dir = root
	// Filter out any ambient BG_* variables so YAML drives config cleanly.
	var cleanEnv []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "BG_") {
			cleanEnv = append(cleanEnv, kv)
		}
	}
	proc.Env = cleanEnv
	logs := &syncBuffer{}
	proc.Stdout = logs
	proc.Stderr = logs
	if err := proc.Start(); err != nil {
		t.Fatalf("start bedrock-guard serve: %v", err)
	}
	t.Cleanup(func() {
		_ = proc.Process.Signal(syscall.SIGTERM)
		done := make(chan error, 1)
		go func() { done <- proc.Wait() }()
		select {
		case <-done:
		case <-time.After(3 * time.Second):
			_ = proc.Process.Kill()
		}
	})

	waitForLogSubstring(t, logs, "bedrock-guard listening", 1)

	// Wait until /healthz responds 200
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(baseURL + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Pre-reload capture with capture_scrub_pii=false retains synthetic email marker.
	preBody := `{"messages":[{"role":"user","content":[{"text":"contact pre.reload.marker@example.test please"}]}],"inferenceConfig":{"maxTokens":16}}`
	preResp, err := http.Post(baseURL+"/model/amazon.nova-lite-v1:0/converse", "application/json", strings.NewReader(preBody))
	if err != nil {
		t.Fatalf("pre-reload converse failed: %v", err)
	}
	_, _ = io.ReadAll(preResp.Body)
	_ = preResp.Body.Close()
	if preResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK pre-reload, got %d", preResp.StatusCode)
	}
	preCapBytes, err := os.ReadFile(capPath)
	if err != nil {
		t.Fatalf("read pre-reload capture: %v", err)
	}
	if !strings.Contains(string(preCapBytes), "pre.reload.marker@example.test") {
		t.Fatalf("expected raw marker when capture_scrub_pii=false, got:\n%s", string(preCapBytes))
	}

	// Reload 1: raise default hourly_usd 0.05 -> 25.0, remove team-old, add team-new, and enable capture_scrub_pii=true!
	reloadedYAML := fmt.Sprintf(`listen: %q
primary_region: "eu-west-2"
upstream_mode: "stub"
allow_unsigned_ingress: true
capture_jsonl_path: %q
capture_scrub_pii: true
state:
  backend: "memory"
scopes:
  default:
    hourly_usd: 25.0
    daily_usd: 100.0
  team-new:
    match_token: "bgk_team_new_secret_67890"
    hourly_usd: 3.5
    daily_usd: 35.0
`, listenAddr, capPath)

	if err := os.WriteFile(cfgPath, []byte(reloadedYAML), 0o600); err != nil {
		t.Fatalf("write reloaded config: %v", err)
	}
	if err := proc.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatalf("send SIGHUP 1: %v", err)
	}
	waitForLogSubstring(t, logs, "SIGHUP configuration reloaded cleanly", 1)

	// 1A. BEFORE ANY POST-RELOAD INFERENCE: GET /status must immediately report default=25.0, team-new=3.5, and NO team-old!
	stResp, err := http.Get(baseURL + "/status")
	if err != nil {
		t.Fatalf("GET /status after SIGHUP: %v", err)
	}
	var stDoc struct {
		StateBackend string               `json:"stateBackend"`
		Budgets      []ledger.ScopeStatus `json:"budgets"`
	}
	if err := json.NewDecoder(stResp.Body).Decode(&stDoc); err != nil {
		_ = stResp.Body.Close()
		t.Fatalf("decode /status: %v", err)
	}
	_ = stResp.Body.Close()
	if stDoc.StateBackend != "memory" {
		t.Fatalf("expected stateBackend=memory, got %q", stDoc.StateBackend)
	}
	byScope := make(map[string]ledger.ScopeStatus)
	for _, b := range stDoc.Budgets {
		byScope[b.Scope] = b
	}
	if _, stillHasOld := byScope["team-old"]; stillHasOld {
		t.Fatalf("expected removed scope team-old deleted from /status immediately after SIGHUP, got %+v", stDoc.Budgets)
	}
	if got := byScope["default"].HourlyLimitUSD; got != 25.0 {
		t.Fatalf("expected default hourlyLimitUsd=25.0 immediately after SIGHUP (before any inference), got %v", got)
	}
	if got := byScope["team-new"].HourlyLimitUSD; got != 3.5 {
		t.Fatalf("expected added scope team-new hourlyLimitUsd=3.5 immediately after SIGHUP, got %v", got)
	}

	// 1B. verify-live-endpoint.py preflight (--max-allowed-hourly-budget-usd 0.05) MUST abort pre-flight with 0 new requests!
	reqsBeforePreflight := fetchRequestsTotalMetric(t, baseURL)
	verifierScript := filepath.Join(root, "scripts", "verify-live-endpoint.py")
	vCmd := exec.Command(
		"python3",
		verifierScript,
		"--offline-against-stub-endpoint", baseURL,
		"--expect-backend", "memory",
		"--max-allowed-hourly-budget-usd", "0.05",
	)
	vCmd.Dir = root
	vOut, vErr := vCmd.CombinedOutput()
	if vErr == nil {
		t.Fatalf("expected verifier preflight to abort when SIGHUP raised hourly_usd to 25.0, but exited 0:\n%s", string(vOut))
	}
	if !strings.Contains(string(vOut), "SAFETY ABORT") {
		t.Fatalf("expected SAFETY ABORT from verifier preflight, got:\n%s", string(vOut))
	}
	if reqsAfterPreflight := fetchRequestsTotalMetric(t, baseURL); reqsAfterPreflight != reqsBeforePreflight {
		t.Fatalf("expected 0 inference requests during preflight abort, before=%q after=%q", reqsBeforePreflight, reqsAfterPreflight)
	}

	// 2. Post-reload capture with capture_scrub_pii=true must redact synthetic email across all 3 Converse calls!
	for i := 0; i < 3; i++ {
		postBody := fmt.Sprintf(`{"messages":[{"role":"user","content":[{"text":"turn %d contact post.reload.secret@example.test now"}]}],"inferenceConfig":{"maxTokens":16}}`, i)
		resp, cErr := http.Post(baseURL+"/model/amazon.nova-lite-v1:0/converse", "application/json", strings.NewReader(postBody))
		if cErr != nil {
			t.Fatalf("post-reload converse %d failed: %v", i, cErr)
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 OK on post-reload converse %d, got %d", i, resp.StatusCode)
		}
	}
	allCapBytes, err := os.ReadFile(capPath)
	if err != nil {
		t.Fatalf("read post-reload capture: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(string(allCapBytes)), "\n")
	if len(lines) != 4 {
		t.Fatalf("expected 4 total capture JSONL lines (1 pre + 3 post), got %d:\n%s", len(lines), string(allCapBytes))
	}
	for idx, line := range lines[1:] {
		if strings.Contains(line, "post.reload.secret@example.test") {
			t.Fatalf("post-reload capture line %d retained raw synthetic email after SIGHUP scrubPII=true:\n%s", idx+1, line)
		}
		if !strings.Contains(line, "@redacted.invalid") {
			t.Fatalf("post-reload capture line %d missing redacted pseudonym token:\n%s", idx+1, line)
		}
	}

	// 3. Reload 2: attempting to change state.backend memory -> dynamodb via SIGHUP MUST be rejected atomically,
	//    keeping /status stateBackend="memory" and keeping default hourlyLimitUsd=25.0 untouched!
	badBackendYAML := fmt.Sprintf(`listen: %q
primary_region: "eu-west-2"
upstream_mode: "stub"
allow_unsigned_ingress: true
capture_jsonl_path: %q
capture_scrub_pii: true
state:
  backend: "dynamodb"
  table: "bedrock-guard-should-reject"
scopes:
  default:
    hourly_usd: 0.01
    daily_usd: 100.0
`, listenAddr, capPath)

	if err := os.WriteFile(cfgPath, []byte(badBackendYAML), 0o600); err != nil {
		t.Fatalf("write bad backend config: %v", err)
	}
	if err := proc.Process.Signal(syscall.SIGHUP); err != nil {
		t.Fatalf("send SIGHUP 2: %v", err)
	}
	waitForLogSubstring(t, logs, "SIGHUP config reload rejected", 1)

	stResp2, err := http.Get(baseURL + "/status")
	if err != nil {
		t.Fatalf("GET /status after rejected SIGHUP: %v", err)
	}
	var stDoc2 struct {
		StateBackend string               `json:"stateBackend"`
		Budgets      []ledger.ScopeStatus `json:"budgets"`
	}
	if err := json.NewDecoder(stResp2.Body).Decode(&stDoc2); err != nil {
		_ = stResp2.Body.Close()
		t.Fatalf("decode /status 2: %v", err)
	}
	_ = stResp2.Body.Close()
	if stDoc2.StateBackend != "memory" {
		t.Fatalf("expected /status stateBackend to remain 'memory' after rejected SIGHUP, got %q", stDoc2.StateBackend)
	}
	for _, b := range stDoc2.Budgets {
		if b.Scope == "default" && b.HourlyLimitUSD != 25.0 {
			t.Fatalf("expected default hourlyLimitUsd to remain 25.0 after rejected SIGHUP, got %v", b.HourlyLimitUSD)
		}
	}
}

func fetchRequestsTotalMetric(t *testing.T, baseURL string) string {
	t.Helper()
	resp, err := http.Get(baseURL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "bedrock_guard_requests_total ") {
			return strings.TrimSpace(line)
		}
	}
	t.Fatalf("bedrock_guard_requests_total not found in /metrics:\n%s", string(raw))
	return ""
}

type blockingSeedDynamoMock struct {
	armBlock       bool
	mu             sync.Mutex
	enteredGetItem chan struct{}
	releaseGetItem chan struct{}
	once           sync.Once
}

func (b *blockingSeedDynamoMock) arm() {
	b.mu.Lock()
	b.armBlock = true
	b.mu.Unlock()
}

func (b *blockingSeedDynamoMock) GetItem(ctx context.Context, params *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	b.mu.Lock()
	armed := b.armBlock
	b.mu.Unlock()
	if armed {
		b.once.Do(func() {
			close(b.enteredGetItem)
			<-b.releaseGetItem
		})
	}
	return &dynamodb.GetItemOutput{}, nil
}

func (b *blockingSeedDynamoMock) TransactWriteItems(ctx context.Context, params *dynamodb.TransactWriteItemsInput, optFns ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	return &dynamodb.TransactWriteItemsOutput{}, nil
}

func (b *blockingSeedDynamoMock) UpdateItem(ctx context.Context, params *dynamodb.UpdateItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	return &dynamodb.UpdateItemOutput{}, nil
}

func TestStaleInFlightReservationAndRejectedReloadDoNotMutatePricingOrLimits(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Listen = "127.0.0.1:18080"
	cfg.PrimaryRegion = "eu-west-2"
	cfg.UpstreamMode = "stub"
	cfg.State = config.StateConfig{
		Backend:         "dynamodb",
		Table:           "test-table",
		FlushIntervalMS: 60_000,
	}
	cfg.Scopes = map[string]config.ScopeConfig{
		"default": {
			Ring:      "default",
			HourlyUSD: 0.05,
			DailyUSD:  100.0,
		},
		"team-old": {
			Ring:       "default",
			MatchToken: "tok_team_old_12345",
			HourlyUSD:  1.0,
			DailyUSD:   10.0,
			SessionUSD: 0.50,
		},
	}

	cat, err := catalog.Default()
	if err != nil {
		t.Fatalf("load catalog: %v", err)
	}
	origNovaEntry, ok := cat.Lookup("amazon.nova-lite-v1:0")
	if !ok {
		t.Fatalf("lookup nova-lite failed")
	}

	rtr, err := router.New(context.Background(), cfg, router.Options{})
	if err != nil {
		t.Fatalf("router.New: %v", err)
	}

	ddbMock := &blockingSeedDynamoMock{
		enteredGetItem: make(chan struct{}),
		releaseGetItem: make(chan struct{}),
	}
	ldg := ledger.NewWithDynamo(cfg, ddbMock, nil)
	defer ldg.Close()

	srv := proxy.NewServer(cfg, cat, rtr, ldg, loopguard.New(nil), nil)
	ts := httptest.NewServer(srv)
	defer ts.Close()

	// 1. Restart-only rejection MUST occur BEFORE pricing_overrides or capture mutations!
	symlinkTarget := filepath.Join(t.TempDir(), "real.jsonl")
	_ = os.WriteFile(symlinkTarget, nil, 0o600)
	symlinkPath := filepath.Join(t.TempDir(), "link.jsonl")
	if err := os.Symlink(symlinkTarget, symlinkPath); err != nil {
		t.Fatalf("create symlink: %v", err)
	}

	overrideRate := map[string]catalog.PricingRaw{
		"amazon.nova-lite-v1:0": {
			USDPerMillionInput:  "999.00",
			USDPerMillionOutput: "999.00",
		},
	}

	badChecks := []struct {
		name   string
		mutate func(c *config.Config)
	}{
		{
			name: "listen_change",
			mutate: func(c *config.Config) {
				c.Listen = "127.0.0.1:19999"
				c.PricingOverrides = overrideRate
			},
		},
		{
			name: "primary_region_change",
			mutate: func(c *config.Config) {
				c.PrimaryRegion = "us-east-1"
				c.PricingOverrides = overrideRate
			},
		},
		{
			name: "state_backend_change",
			mutate: func(c *config.Config) {
				c.State.Backend = "memory"
				c.PricingOverrides = overrideRate
			},
		},
		{
			name: "state_table_change",
			mutate: func(c *config.Config) {
				c.State.Table = "different-table"
				c.PricingOverrides = overrideRate
			},
		},
		{
			name: "symlink_capture_path",
			mutate: func(c *config.Config) {
				c.CaptureJSONLPath = symlinkPath
				c.PricingOverrides = overrideRate
			},
		},
	}

	for _, tc := range badChecks {
		cand := cfg
		tc.mutate(&cand)
		if rErr := srv.TryReloadConfig(cand); rErr == nil {
			t.Fatalf("%s: expected TryReloadConfig to reject invalid/restart-only reload", tc.name)
		}
		gotEntry, _ := cat.Lookup("amazon.nova-lite-v1:0")
		if gotEntry.Pricing.USDPerMillionInput != origNovaEntry.Pricing.USDPerMillionInput {
			t.Fatalf("%s: rejected reload mutated catalog pricing (%s -> %s)!",
				tc.name, origNovaEntry.Pricing.USDPerMillionInput, gotEntry.Pricing.USDPerMillionInput)
		}
	}

	// Verify capture.ReconfigureSink also works cleanly when toggling scrubPII and disabling path.
	tmpCap := filepath.Join(t.TempDir(), "cap.jsonl")
	s1, err := capture.ReconfigureSink(nil, tmpCap, false)
	if err != nil || s1 == nil || s1.ScrubPII() {
		t.Fatalf("expected non-scrub sink, got sink=%v err=%v", s1, err)
	}
	s2, err := capture.ReconfigureSink(s1, tmpCap, true)
	if err != nil || s2 == nil || !s2.ScrubPII() || s2.Path() != tmpCap {
		t.Fatalf("expected scrubbed reconfigured sink on same path, got sink=%v err=%v", s2, err)
	}
	s3, err := capture.ReconfigureSink(s2, "", true)
	if err != nil || s3 != nil {
		t.Fatalf("expected nil sink when capture_jsonl_path cleared, got sink=%v err=%v", s3, err)
	}

	// 2. Race test: launch an HTTP request under epoch 1 (for team-old, while default=0.05) that blocks
	//    inside reserveAsyncDynamo's GetItem seed; concurrently reload to epoch 2 (default=25.0, team-old removed,
	//    team-new=4.0 added), plus fire a direct stale ReserveRequest(ConfigEpoch=1, Scope="default", Hourly=$0.05)!
	ddbMock.arm()
	reqDone := make(chan error, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, ts.URL+"/model/amazon.nova-lite-v1:0/converse",
			strings.NewReader(`{"messages":[{"role":"user","content":[{"text":"in-flight before sighup"}]}],"inferenceConfig":{"maxTokens":16}}`))
		req.Header.Set("Authorization", "Bearer tok_team_old_12345")
		req.Header.Set("X-Bedrock-Session-Id", "sess-epoch1-inflight")
		req.Header.Set("Content-Type", "application/json")
		resp, hErr := http.DefaultClient.Do(req)
		if hErr != nil {
			reqDone <- hErr
			return
		}
		_, _ = io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			reqDone <- fmt.Errorf("unexpected status %d", resp.StatusCode)
			return
		}
		reqDone <- nil
	}()

	<-ddbMock.enteredGetItem

	nextCfg := cfg
	nextCfg.Scopes = map[string]config.ScopeConfig{
		"default": {
			Ring:      "default",
			HourlyUSD: 25.0,
			DailyUSD:  100.0,
		},
		"team-new": {
			Ring:       "default",
			MatchToken: "tok_team_new_67890",
			HourlyUSD:  4.0,
			DailyUSD:   40.0,
		},
	}
	if err := srv.TryReloadConfig(nextCfg); err != nil {
		close(ddbMock.releaseGetItem)
		t.Fatalf("TryReloadConfig failed: %v", err)
	}

	// Release the paused epoch-1 in-flight team-old request AND send a stale epoch-1 Reserve for default=$0.05!
	close(ddbMock.releaseGetItem)
	if hErr := <-reqDone; hErr != nil {
		t.Fatalf("in-flight pre-reload request failed: %v", hErr)
	}

	staleTicket, staleRej := ldg.Reserve(context.Background(), ledger.ReserveRequest{
		Scope:          "default",
		ReservedMicros: 100,
		Limits: ledger.Limits{
			HourlyMicros: 50_000, // Old $0.05 limit from epoch 1!
			DailyMicros:  100_000_000,
		},
		ConfigEpoch: 1,
	})
	if staleRej != nil {
		t.Fatalf("stale epoch-1 reserve unexpectedly rejected: %v", staleRej)
	}
	_ = staleTicket.Commit(50, 0)

	// Assert /status / BudgetSnapshot STILL reports default=25.0, team-new=4.0, and does NOT resurrect team-old!
	snap := srv.BudgetSnapshot()
	gotScopes := make(map[string]ledger.ScopeStatus, len(snap))
	for _, b := range snap {
		gotScopes[b.Scope] = b
	}
	if _, resurrected := gotScopes["team-old"]; resurrected {
		t.Fatalf("stale pre-reload request resurrected removed scope team-old in BudgetSnapshot: %+v", snap)
	}
	if got := gotScopes["default"].HourlyLimitUSD; got != 25.0 {
		t.Fatalf("stale pre-reload reservation restored old default hourlyLimitUsd=%v (want 25.0)!", got)
	}
	if got := gotScopes["team-new"].HourlyLimitUSD; got != 4.0 {
		t.Fatalf("expected added scope team-new hourlyLimitUsd=4.0, got %v", got)
	}
}
