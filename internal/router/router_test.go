package router

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/elbourne12345/bedrock-guard/internal/config"
)

func TestRouterTTFTFailoverDisarmsAfterHeadersAndPreservesReloadState(t *testing.T) {
	// Region 1 stalls before sending headers (exceeding 60ms TTFT timeout).
	slowPreHeader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(300 * time.Millisecond):
			w.WriteHeader(http.StatusOK)
		case <-r.Context().Done():
			return
		}
	}))
	defer slowPreHeader.Close()

	// Region 2 sends HTTP 200 headers immediately, then streams chunks slowly over 140ms
	// (longer than the 60ms TTFT timeout) to prove the pre-header timer disarms once headers arrive.
	var r2AuthHeader atomic.Value
	var r2Query atomic.Value
	var r2TraceHeader atomic.Value
	var r2GuardHeader atomic.Value
	fastHeaderSlowStream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r2AuthHeader.Store(r.Header.Get("Authorization"))
		r2Query.Store(r.URL.RawQuery)
		r2TraceHeader.Store(r.Header.Get("X-Amzn-Bedrock-Trace"))
		r2GuardHeader.Store(r.Header.Get("X-Bedrock-Guard-Scope"))

		w.Header().Set("Content-Type", "application/octet-stream")
		w.WriteHeader(http.StatusOK)
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		for i := 0; i < 3; i++ {
			time.Sleep(45 * time.Millisecond)
			_, _ = w.Write([]byte("chunk;"))
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
		}
	}))
	defer fastHeaderSlowStream.Close()

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 27, 17, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}

	cfg := config.Config{
		PrimaryRegion: "eu-west-2",
		ResidencyRings: map[string]config.RingConfig{
			"eu": {
				CooldownOn429: 30 * time.Second,
				TTFTTimeout:   60 * time.Millisecond,
				Targets: []config.TargetConfig{
					{Region: "eu-west-2", ModelRewrite: "prefix:eu", EndpointURL: slowPreHeader.URL},
					{Region: "eu-central-1", ModelRewrite: "prefix:eu", EndpointURL: fastHeaderSlowStream.URL},
				},
			},
		},
	}

	rtr, err := New(context.Background(), cfg, Options{
		CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATESTKEY123456789", "testSecretKey1234567890abcdef", ""),
		NowFn:               nowFn,
	})
	if err != nil {
		t.Fatalf("router.New: %v", err)
	}

	if _, err := rtr.Dispatch(context.Background(), DispatchInput{RingName: "nonexistent"}); err == nil {
		t.Fatalf("expected error for unknown residency ring")
	}

	fwd := make(http.Header)
	fwd.Set("Authorization", "AWS4-HMAC-SHA256 Credential=OLDCLIENT/...")
	fwd.Set("X-Amz-Date", "20200101T000000Z")
	fwd.Set("X-Bedrock-Guard-Scope", "internal-secret")
	fwd.Set("X-Amzn-Bedrock-Trace", "ENABLED")

	// First call triggers TTFT timeout on eu-west-2 (consecErrors=1) and fails over to eu-central-1.
	res, err := rtr.Dispatch(context.Background(), DispatchInput{
		RingName:       "eu",
		ModelID:        "anthropic.claude-sonnet-4-5-20250929-v1:0",
		OperationPath:  "converse-stream",
		RawQuery:       "qualifier=prod",
		ForwardHeaders: fwd,
		BuildBodyForID: func(id string) ([]byte, error) {
			return []byte(`{"model":"` + id + `"}`), nil
		},
	})
	if err != nil {
		t.Fatalf("Dispatch failed: %v", err)
	}
	if !res.FailoverOccurred || res.UsedRegion != "eu-central-1" || res.Attempts != 2 {
		t.Fatalf("unexpected failover result: %+v", res)
	}
	streamBytes, err := io.ReadAll(res.Response.Body)
	_ = res.Response.Body.Close()
	if err != nil {
		t.Fatalf("reading long stream after TTFT timer should succeed: %v", err)
	}
	if string(streamBytes) != "chunk;chunk;chunk;" {
		t.Fatalf("unexpected stream content: %q", string(streamBytes))
	}

	// Verify SigV4 re-signing replaced client signature, stripped X-Bedrock-Guard-*, kept X-Amzn-Bedrock-Trace & query string.
	authGot, _ := r2AuthHeader.Load().(string)
	if !strings.Contains(authGot, "/eu-central-1/bedrock/aws4_request") || strings.Contains(authGot, "OLDCLIENT") {
		t.Fatalf("expected fresh eu-central-1 SigV4 signature, got %q", authGot)
	}
	if qGot, _ := r2Query.Load().(string); qGot != "qualifier=prod" {
		t.Fatalf("expected preserved query string, got %q", qGot)
	}
	if trGot, _ := r2TraceHeader.Load().(string); trGot != "ENABLED" {
		t.Fatalf("expected X-Amzn-Bedrock-Trace forwarded, got %q", trGot)
	}
	if gGot, _ := r2GuardHeader.Load().(string); gGot != "" {
		t.Fatalf("expected X-Bedrock-Guard-* stripped, got %q", gGot)
	}

	// Second call hits second consecutive TTFT failure on eu-west-2, opening its circuit breaker!
	res2, err := rtr.Dispatch(context.Background(), DispatchInput{
		RingName:       "eu",
		ModelID:        "anthropic.claude-sonnet-4-5-20250929-v1:0",
		OperationPath:  "converse",
		UpstreamBearer: "bedrock-api-key-xyz",
		BuildBodyForID: func(id string) ([]byte, error) { return []byte(`{}`), nil },
	})
	if err != nil {
		t.Fatalf("second Dispatch failed: %v", err)
	}
	_, _ = io.ReadAll(res2.Response.Body)
	_ = res2.Response.Body.Close()
	if authBearer, _ := r2AuthHeader.Load().(string); authBearer != "Bearer bedrock-api-key-xyz" {
		t.Fatalf("expected UpstreamBearer auth header, got %q", authBearer)
	}

	// ReloadRings (simulating SIGHUP) must preserve open circuit breaker on eu-west-2.
	rtr.ReloadRings(cfg.ResidencyRings)
	snap := rtr.HealthSnapshot()
	if len(snap) != 2 || !snap[0].CircuitOpen {
		t.Fatalf("expected eu-west-2 circuit breaker to stay open across ReloadRings: %+v", snap)
	}
	if rtr.TotalFailovers() < 2 {
		t.Fatalf("expected >=2 total failovers, got %d", rtr.TotalFailovers())
	}
}

func TestSelectOrderedTargetsAllCoolingPicksEarliestExpiry(t *testing.T) {
	base := time.Date(2026, 12, 27, 18, 0, 0, 0, time.UTC)
	t1 := &targetState{cfg: config.TargetConfig{Region: "us-east-1"}, openUntil: base.Add(25 * time.Second)}
	t2 := &targetState{cfg: config.TargetConfig{Region: "us-west-2"}, openUntil: base.Add(5 * time.Second)}
	t3 := &targetState{cfg: config.TargetConfig{Region: "us-east-2"}, openUntil: base.Add(15 * time.Second)}

	ordered := selectOrderedTargets([]*targetState{t1, t2, t3}, base)
	if len(ordered) != 3 || ordered[0].cfg.Region != "us-west-2" {
		t.Fatalf("expected earliest-expiring target us-west-2 first when all circuits open, got %s", ordered[0].cfg.Region)
	}
}

func TestStalledFailoverBodyAbortsQuicklyAndFailsOver(t *testing.T) {
	// Primary sends HTTP 503 headers immediately, flushes, and stalls indefinitely on the body.
	stalledBodyPrimary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"message":"partial`))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		select {
		case <-time.After(5 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer stalledBodyPrimary.Close()

	healthySecondary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer healthySecondary.Close()

	cfg := config.Config{
		PrimaryRegion: "eu-west-2",
		ResidencyRings: map[string]config.RingConfig{
			"eu": {
				CooldownOn429: 30 * time.Second,
				TTFTTimeout:   3 * time.Second,
				Targets: []config.TargetConfig{
					{Region: "eu-west-2", ModelRewrite: "keep", EndpointURL: stalledBodyPrimary.URL},
					{Region: "eu-central-1", ModelRewrite: "prefix:eu", EndpointURL: healthySecondary.URL},
				},
			},
		},
	}

	rtr, err := New(context.Background(), cfg, Options{
		CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATEST", "secret", ""),
	})
	if err != nil {
		t.Fatalf("router.New: %v", err)
	}

	t0 := time.Now()
	res, err := rtr.Dispatch(context.Background(), DispatchInput{
		RingName:       "eu",
		ModelID:        "amazon.nova-micro-v1:0",
		OperationPath:  "converse",
		BuildBodyForID: func(id string) ([]byte, error) { return []byte(`{}`), nil },
	})
	elapsed := time.Since(t0)
	if err != nil {
		t.Fatalf("Dispatch failed on stalled failover body: %v", err)
	}
	defer res.Response.Body.Close()

	if !res.FailoverOccurred || res.UsedRegion != "eu-central-1" {
		t.Fatalf("expected failover to eu-central-1, got %+v", res)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("expected stalled 503 body drain aborted in ~50ms (<500ms), took %v", elapsed)
	}
}

