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

func findTargetHealth(t *testing.T, snap []TargetHealth, region string) TargetHealth {
	t.Helper()
	for _, th := range snap {
		if th.Region == region {
			return th
		}
	}
	t.Fatalf("region %q not found in HealthSnapshot %+v", region, snap)
	return TargetHealth{}
}

func TestStaleInFlightSuccessDoesNotClearNewerCooldownAndPreservesIntentionalProbes(t *testing.T) {
	const cooldown = 62 * time.Second

	t.Run("older_inflight_200_does_not_clear_newer_429_cooldown_until_exact_expiry", func(t *testing.T) {
		var eastHits atomic.Int64
		var westHits atomic.Int64
		aEnteredEast := make(chan struct{})
		releaseAOnEast := make(chan struct{})

		eastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := eastHits.Add(1)
			switch n {
			case 1:
				// Request A: hold before writing response headers until Request B has throttled on east.
				close(aEnteredEast)
				<-releaseAOnEast
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"req":"A"}`))
			case 2:
				// Request B: throttle with HTTP 429.
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"message":"Too many requests"}`))
			default:
				// Post-expiry recovery request(s): succeed with HTTP 200.
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"req":"recovered"}`))
			}
		}))
		defer eastSrv.Close()

		westSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			westHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"region":"west"}`))
		}))
		defer westSrv.Close()

		var clockMu sync.Mutex
		t0 := time.Date(2026, 12, 30, 22, 45, 0, 0, time.UTC)
		curNow := t0
		setNow := func(ts time.Time) {
			clockMu.Lock()
			curNow = ts
			clockMu.Unlock()
		}
		nowFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return curNow
		}

		cfg := config.Config{
			PrimaryRegion: "us-east-1",
			ResidencyRings: map[string]config.RingConfig{
				"us": {
					CooldownOn429: cooldown,
					TTFTTimeout:   5 * time.Second,
					Targets: []config.TargetConfig{
						{Region: "us-east-1", ModelRewrite: "prefix:us", EndpointURL: eastSrv.URL},
						{Region: "us-west-2", ModelRewrite: "prefix:us", EndpointURL: westSrv.URL},
					},
				},
			},
		}

		rtr, err := New(context.Background(), cfg, Options{
			CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATEST", "secret", ""),
			NowFn:               nowFn,
		})
		if err != nil {
			t.Fatalf("router.New: %v", err)
		}

		dispatchOne := func() (*DispatchResult, string, error) {
			res, err := rtr.Dispatch(context.Background(), DispatchInput{
				RingName:       "us",
				ModelID:        "us.amazon.nova-pro-v1:0",
				OperationPath:  "converse",
				BuildBodyForID: func(id string) ([]byte, error) { return []byte(`{}`), nil },
			})
			if err != nil {
				return nil, "", err
			}
			b, rErr := io.ReadAll(res.Response.Body)
			_ = res.Response.Body.Close()
			if rErr != nil {
				return nil, "", rErr
			}
			return res, string(b), nil
		}

		// 1. Start Request A and wait until it is held pre-header on us-east-1.
		type callOut struct {
			res  *DispatchResult
			body string
			err  error
		}
		aDone := make(chan callOut, 1)
		go func() {
			res, body, dErr := dispatchOne()
			aDone <- callOut{res: res, body: body, err: dErr}
		}()
		<-aEnteredEast

		// 2. Dispatch Request B at tThrottle: gets 429 from us-east-1 and 200 from us-west-2.
		tThrottle := t0.Add(100 * time.Millisecond)
		setNow(tThrottle)
		resB, _, err := dispatchOne()
		if err != nil {
			t.Fatalf("Request B failed: %v", err)
		}
		if resB.UsedRegion != "us-west-2" || !resB.FailoverOccurred {
			t.Fatalf("expected Request B to fail over to us-west-2, got %+v", resB)
		}
		eastAfterB := findTargetHealth(t, rtr.HealthSnapshot(), "us-east-1")
		if !eastAfterB.CircuitOpen || eastAfterB.TotalThrottled429 != 1 || eastAfterB.TotalRequests != 2 {
			t.Fatalf("expected us-east-1 circuitOpen=true, throttled=1, reqs=2 after B, got %+v", eastAfterB)
		}

		// 3. Release Request A with HTTP 200 after B's 429 and advance clock to cooldown - 1ns.
		setNow(tThrottle.Add(250 * time.Millisecond))
		close(releaseAOnEast)
		outA := <-aDone
		if outA.err != nil || outA.res.UsedRegion != "us-east-1" || outA.res.Response.StatusCode != http.StatusOK {
			t.Fatalf("expected Request A to complete 200 on us-east-1, got res=%+v err=%v", outA.res, outA.err)
		}

		setNow(tThrottle.Add(cooldown - time.Nanosecond))
		eastBeforeExpiry := findTargetHealth(t, rtr.HealthSnapshot(), "us-east-1")
		if !eastBeforeExpiry.CircuitOpen || eastBeforeExpiry.TotalRequests != 2 || eastBeforeExpiry.TotalThrottled429 != 1 {
			t.Fatalf("stale completion A cleared us-east-1 cooldown before expiry: %+v", eastBeforeExpiry)
		}

		// 4. Probe at 62s - 1ns MUST route directly to us-west-2 without a third hit to us-east-1.
		resC, _, err := dispatchOne()
		if err != nil {
			t.Fatalf("Request C failed: %v", err)
		}
		if resC.UsedRegion != "us-west-2" || resC.FailoverOccurred || eastHits.Load() != 2 || westHits.Load() != 2 {
			t.Fatalf("expected Request C at cooldown-1ns to route directly to us-west-2 (eastHits=2, westHits=2), got res=%+v eastHits=%d westHits=%d", resC, eastHits.Load(), westHits.Load())
		}

		// 5. Advance +1ns to exact cooldown expiry: next probe MUST return to us-east-1 and close the circuit cleanly.
		setNow(tThrottle.Add(cooldown))
		resD, _, err := dispatchOne()
		if err != nil {
			t.Fatalf("Request D at expiry failed: %v", err)
		}
		if resD.UsedRegion != "us-east-1" || resD.FailoverOccurred || eastHits.Load() != 3 {
			t.Fatalf("expected Request D at exact expiry to return to us-east-1 (eastHits=3), got res=%+v eastHits=%d", resD, eastHits.Load())
		}
		eastAfterRecovery := findTargetHealth(t, rtr.HealthSnapshot(), "us-east-1")
		if eastAfterRecovery.CircuitOpen || eastAfterRecovery.TotalRequests != 3 || eastAfterRecovery.TotalThrottled429 != 1 {
			t.Fatalf("expected us-east-1 circuitOpen=false, reqs=3, throttled=1 after expiry probe, got %+v", eastAfterRecovery)
		}
	})

	t.Run("older_inflight_200_does_not_reset_consecutive_500_counter", func(t *testing.T) {
		var eastHits atomic.Int64
		aEntered := make(chan struct{})
		releaseA := make(chan struct{})

		eastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch eastHits.Add(1) {
			case 1:
				close(aEntered)
				<-releaseA
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`{"ok":true}`))
			default:
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"message":"internal error"}`))
			}
		}))
		defer eastSrv.Close()

		westSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer westSrv.Close()

		t0 := time.Date(2026, 12, 30, 23, 0, 0, 0, time.UTC)
		cfg := config.Config{
			PrimaryRegion: "us-east-1",
			ResidencyRings: map[string]config.RingConfig{
				"us": {
					CooldownOn429: cooldown,
					TTFTTimeout:   5 * time.Second,
					Targets: []config.TargetConfig{
						{Region: "us-east-1", ModelRewrite: "keep", EndpointURL: eastSrv.URL},
						{Region: "us-west-2", ModelRewrite: "keep", EndpointURL: westSrv.URL},
					},
				},
			},
		}
		rtr, err := New(context.Background(), cfg, Options{
			CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATEST", "secret", ""),
			NowFn:               func() time.Time { return t0 },
		})
		if err != nil {
			t.Fatalf("router.New: %v", err)
		}

		aDone := make(chan error, 1)
		go func() {
			res, dErr := rtr.Dispatch(context.Background(), DispatchInput{
				RingName:       "us",
				ModelID:        "amazon.nova-pro-v1:0",
				OperationPath:  "converse",
				BuildBodyForID: func(id string) ([]byte, error) { return []byte(`{}`), nil },
			})
			if dErr == nil {
				_ = res.Response.Body.Close()
			}
			aDone <- dErr
		}()
		<-aEntered

		// B hits 1st 500 on east (consecErrors=1).
		resB, err := rtr.Dispatch(context.Background(), DispatchInput{
			RingName:       "us",
			ModelID:        "amazon.nova-pro-v1:0",
			OperationPath:  "converse",
			BuildBodyForID: func(id string) ([]byte, error) { return []byte(`{}`), nil },
		})
		if err != nil {
			t.Fatalf("B failed: %v", err)
		}
		_ = resB.Response.Body.Close()

		// Release older A (200 OK): must NOT wipe consecErrors=1.
		close(releaseA)
		if err := <-aDone; err != nil {
			t.Fatalf("A failed: %v", err)
		}

		// C hits 2nd consecutive 500 on east -> must open circuit breaker!
		resC, err := rtr.Dispatch(context.Background(), DispatchInput{
			RingName:       "us",
			ModelID:        "amazon.nova-pro-v1:0",
			OperationPath:  "converse",
			BuildBodyForID: func(id string) ([]byte, error) { return []byte(`{}`), nil },
		})
		if err != nil {
			t.Fatalf("C failed: %v", err)
		}
		_ = resC.Response.Body.Close()

		eastHealth := findTargetHealth(t, rtr.HealthSnapshot(), "us-east-1")
		if !eastHealth.CircuitOpen || eastHealth.TotalErrors != 2 {
			t.Fatalf("expected 2nd 500 after stale 200 to open circuit breaker (errors=2), got %+v", eastHealth)
		}
	})

	t.Run("intentional_all_cooling_recovery_probe_resets_breaker_immediately", func(t *testing.T) {
		var westMode atomic.Int32 // 0 = 429, 1 = 200
		eastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusTooManyRequests)
		}))
		defer eastSrv.Close()

		westSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if westMode.Load() == 0 {
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"recovered":true}`))
		}))
		defer westSrv.Close()

		var clockMu sync.Mutex
		curNow := time.Date(2026, 12, 30, 23, 10, 0, 0, time.UTC)
		cfg := config.Config{
			PrimaryRegion: "us-east-1",
			ResidencyRings: map[string]config.RingConfig{
				"us": {
					CooldownOn429: cooldown,
					TTFTTimeout:   5 * time.Second,
					Targets: []config.TargetConfig{
						{Region: "us-east-1", ModelRewrite: "keep", EndpointURL: eastSrv.URL},
						{Region: "us-west-2", ModelRewrite: "keep", EndpointURL: westSrv.URL},
					},
				},
			},
		}
		rtr, err := New(context.Background(), cfg, Options{
			CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATEST", "secret", ""),
			NowFn: func() time.Time {
				clockMu.Lock()
				defer clockMu.Unlock()
				return curNow
			},
		})
		if err != nil {
			t.Fatalf("router.New: %v", err)
		}

		// Open west at t0 (expires t0+62s), then advance 5s and open east at t0+5s (expires t0+67s):
		// first call tries east (429 at t0) -> west (429 at t0) so both are cooling.
		res1, err := rtr.Dispatch(context.Background(), DispatchInput{
			RingName:       "us",
			ModelID:        "amazon.nova-pro-v1:0",
			OperationPath:  "converse",
			BuildBodyForID: func(id string) ([]byte, error) { return []byte(`{}`), nil },
		})
		if err != nil {
			t.Fatalf("initial all-429 call failed: %v", err)
		}
		_ = res1.Response.Body.Close()

		// Both targets are now cooling; flip east/west or allow earliest-expiring target to recover on intentional probe before expiry!
		clockMu.Lock()
		curNow = curNow.Add(10 * time.Second)
		clockMu.Unlock()
		westMode.Store(1)

		// Even though both circuits are open at t0+10s (<62s), intentional all-cooling probe tries east (429) -> west (200)
		// and west was dispatched AFTER west's 429 generation, so west's CircuitOpen MUST reset to false!
		res2, err := rtr.Dispatch(context.Background(), DispatchInput{
			RingName:       "us",
			ModelID:        "amazon.nova-pro-v1:0",
			OperationPath:  "converse",
			BuildBodyForID: func(id string) ([]byte, error) { return []byte(`{}`), nil },
		})
		if err != nil {
			t.Fatalf("intentional probe failed: %v", err)
		}
		_ = res2.Response.Body.Close()
		if res2.UsedRegion != "us-west-2" || res2.Response.StatusCode != http.StatusOK {
			t.Fatalf("expected intentional probe to succeed on us-west-2, got %+v", res2)
		}
		westAfter := findTargetHealth(t, rtr.HealthSnapshot(), "us-west-2")
		if westAfter.CircuitOpen {
			t.Fatalf("expected intentional recovery probe on us-west-2 to close its circuit breaker, got %+v", westAfter)
		}
	})

	t.Run("blocked_build_body_redirects_to_healthy_alternative_without_sending_or_clearing_cooldown", func(t *testing.T) {
		var eastHits atomic.Int64
		var westHits atomic.Int64

		eastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := eastHits.Add(1)
			if n == 1 {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"message":"Too many requests"}`))
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"region":"east-recovered"}`))
		}))
		defer eastSrv.Close()

		westSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			westHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"region":"west"}`))
		}))
		defer westSrv.Close()

		var clockMu sync.Mutex
		t0 := time.Date(2026, 12, 30, 23, 20, 0, 0, time.UTC)
		curNow := t0
		setNow := func(ts time.Time) {
			clockMu.Lock()
			curNow = ts
			clockMu.Unlock()
		}
		nowFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return curNow
		}

		cfg := config.Config{
			PrimaryRegion: "us-east-1",
			ResidencyRings: map[string]config.RingConfig{
				"us": {
					CooldownOn429: cooldown,
					TTFTTimeout:   5 * time.Second,
					Targets: []config.TargetConfig{
						{Region: "us-east-1", ModelRewrite: "prefix:us", EndpointURL: eastSrv.URL},
						{Region: "us-west-2", ModelRewrite: "keep", EndpointURL: westSrv.URL},
					},
				},
			},
		}
		rtr, err := New(context.Background(), cfg, Options{
			CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATEST", "secret", ""),
			NowFn:               nowFn,
		})
		if err != nil {
			t.Fatalf("router.New: %v", err)
		}

		// 1. Block A inside its first BuildBodyForID callback after target selection (before any HTTP send).
		aInBuildBody := make(chan struct{})
		releaseABuildBody := make(chan struct{})
		var aBuiltModels []string
		var aModelsMu sync.Mutex

		type callOut struct {
			res *DispatchResult
			err error
		}
		aDone := make(chan callOut, 1)
		go func() {
			var blockOnce sync.Once
			res, dErr := rtr.Dispatch(context.Background(), DispatchInput{
				RingName:      "us",
				ModelID:       "amazon.nova-pro-v1:0",
				OperationPath: "converse",
				BuildBodyForID: func(rewritten string) ([]byte, error) {
					aModelsMu.Lock()
					aBuiltModels = append(aBuiltModels, rewritten)
					aModelsMu.Unlock()
					blockOnce.Do(func() {
						close(aInBuildBody)
						<-releaseABuildBody
					})
					return []byte(`{"model":"` + rewritten + `"}`), nil
				},
			})
			if dErr == nil {
				_, _ = io.ReadAll(res.Response.Body)
				_ = res.Response.Body.Close()
			}
			aDone <- callOut{res: res, err: dErr}
		}()
		<-aInBuildBody
		if eastHits.Load() != 0 {
			t.Fatalf("expected 0 HTTP hits on east while A is blocked in BuildBodyForID, got %d", eastHits.Load())
		}

		// 2. Dispatch B at tThrottle: east returns 429, west succeeds.
		tThrottle := t0.Add(50 * time.Millisecond)
		setNow(tThrottle)
		resB, err := rtr.Dispatch(context.Background(), DispatchInput{
			RingName:       "us",
			ModelID:        "amazon.nova-pro-v1:0",
			OperationPath:  "converse",
			BuildBodyForID: func(id string) ([]byte, error) { return []byte(`{}`), nil },
		})
		if err != nil {
			t.Fatalf("Request B failed: %v", err)
		}
		_, _ = io.ReadAll(resB.Response.Body)
		_ = resB.Response.Body.Close()
		if resB.UsedRegion != "us-west-2" || !resB.FailoverOccurred {
			t.Fatalf("expected B to fail over to us-west-2, got %+v", resB)
		}
		eastAfterB := findTargetHealth(t, rtr.HealthSnapshot(), "us-east-1")
		if !eastAfterB.CircuitOpen || eastAfterB.TotalThrottled429 != 1 || eastAfterB.TotalRequests != 1 {
			t.Fatalf("expected east open with throttled=1, reqs=1 after B, got %+v", eastAfterB)
		}

		// 3. Release A: pre-send revalidation must redirect A to healthy us-west-2 without sending to us-east-1.
		setNow(tThrottle.Add(100 * time.Millisecond))
		close(releaseABuildBody)
		outA := <-aDone
		if outA.err != nil {
			t.Fatalf("Request A failed: %v", outA.err)
		}
		if outA.res.UsedRegion != "us-west-2" || outA.res.UsedModelID != "amazon.nova-pro-v1:0" || outA.res.Attempts != 1 || outA.res.FailoverOccurred {
			t.Fatalf("expected Request A to redirect pre-send to us-west-2 (attempts=1, failover=false), got %+v", outA.res)
		}
		if eastHits.Load() != 1 || westHits.Load() != 2 {
			t.Fatalf("expected eastHits=1 (A never sent to east) and westHits=2, got eastHits=%d westHits=%d", eastHits.Load(), westHits.Load())
		}
		aModelsMu.Lock()
		gotModels := append([]string(nil), aBuiltModels...)
		aModelsMu.Unlock()
		if len(gotModels) != 2 || gotModels[0] != "us.amazon.nova-pro-v1:0" || gotModels[1] != "amazon.nova-pro-v1:0" {
			t.Fatalf("expected A to rebuild body for redirected target rewrite, got %v", gotModels)
		}

		// 4. At expiry minus 1ns, east MUST still report circuitOpen=true and probe C MUST hit west directly.
		setNow(tThrottle.Add(cooldown - time.Nanosecond))
		eastBeforeExpiry := findTargetHealth(t, rtr.HealthSnapshot(), "us-east-1")
		if !eastBeforeExpiry.CircuitOpen || eastBeforeExpiry.TotalRequests != 1 || eastBeforeExpiry.TotalThrottled429 != 1 {
			t.Fatalf("expected east still circuitOpen=true with reqs=1 at expiry-1ns, got %+v", eastBeforeExpiry)
		}
		resC, err := rtr.Dispatch(context.Background(), DispatchInput{
			RingName:       "us",
			ModelID:        "amazon.nova-pro-v1:0",
			OperationPath:  "converse",
			BuildBodyForID: func(id string) ([]byte, error) { return []byte(`{}`), nil },
		})
		if err != nil {
			t.Fatalf("Request C failed: %v", err)
		}
		_, _ = io.ReadAll(resC.Response.Body)
		_ = resC.Response.Body.Close()
		if resC.UsedRegion != "us-west-2" || resC.FailoverOccurred || eastHits.Load() != 1 || westHits.Load() != 3 {
			t.Fatalf("expected C at expiry-1ns to route to west (eastHits=1, westHits=3), got res=%+v eastHits=%d westHits=%d", resC, eastHits.Load(), westHits.Load())
		}

		// 5. At exact expiry, east recovers cleanly.
		setNow(tThrottle.Add(cooldown))
		resD, err := rtr.Dispatch(context.Background(), DispatchInput{
			RingName:       "us",
			ModelID:        "amazon.nova-pro-v1:0",
			OperationPath:  "converse",
			BuildBodyForID: func(id string) ([]byte, error) { return []byte(`{}`), nil },
		})
		if err != nil {
			t.Fatalf("Request D at expiry failed: %v", err)
		}
		_, _ = io.ReadAll(resD.Response.Body)
		_ = resD.Response.Body.Close()
		if resD.UsedRegion != "us-east-1" || eastHits.Load() != 2 {
			t.Fatalf("expected D at exact expiry to return to east (eastHits=2), got res=%+v eastHits=%d", resD, eastHits.Load())
		}
	})

	t.Run("blocked_build_body_without_healthy_alternative_retains_original_selection_gen_and_preserves_cooldown", func(t *testing.T) {
		var eastHits atomic.Int64
		eastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if eastHits.Add(1) == 1 {
				// First HTTP call to arrive is B (returns 429).
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			// Second HTTP call is A (no healthy alternative exists, returns 200).
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"ok":true}`))
		}))
		defer eastSrv.Close()

		var clockMu sync.Mutex
		t0 := time.Date(2026, 12, 30, 23, 25, 0, 0, time.UTC)
		curNow := t0
		setNow := func(ts time.Time) {
			clockMu.Lock()
			curNow = ts
			clockMu.Unlock()
		}
		nowFn := func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return curNow
		}

		cfg := config.Config{
			PrimaryRegion: "us-east-1",
			ResidencyRings: map[string]config.RingConfig{
				"us": {
					CooldownOn429: cooldown,
					TTFTTimeout:   5 * time.Second,
					Targets: []config.TargetConfig{
						{Region: "us-east-1", ModelRewrite: "keep", EndpointURL: eastSrv.URL},
					},
				},
			},
		}
		rtr, err := New(context.Background(), cfg, Options{
			CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATEST", "secret", ""),
			NowFn:               nowFn,
		})
		if err != nil {
			t.Fatalf("router.New: %v", err)
		}

		aInBuild := make(chan struct{})
		releaseABuild := make(chan struct{})
		aDone := make(chan error, 1)
		go func() {
			res, dErr := rtr.Dispatch(context.Background(), DispatchInput{
				RingName:      "us",
				ModelID:       "amazon.nova-pro-v1:0",
				OperationPath: "converse",
				BuildBodyForID: func(id string) ([]byte, error) {
					close(aInBuild)
					<-releaseABuild
					return []byte(`{}`), nil
				},
			})
			if dErr == nil {
				_ = res.Response.Body.Close()
			}
			aDone <- dErr
		}()
		<-aInBuild

		tThrottle := t0.Add(20 * time.Millisecond)
		setNow(tThrottle)
		resB, err := rtr.Dispatch(context.Background(), DispatchInput{
			RingName:       "us",
			ModelID:        "amazon.nova-pro-v1:0",
			OperationPath:  "converse",
			BuildBodyForID: func(id string) ([]byte, error) { return []byte(`{}`), nil },
		})
		if err != nil {
			t.Fatalf("B failed: %v", err)
		}
		_ = resB.Response.Body.Close()

		close(releaseABuild)
		if err := <-aDone; err != nil {
			t.Fatalf("A failed: %v", err)
		}

		setNow(tThrottle.Add(cooldown - time.Nanosecond))
		eastBeforeExpiry := findTargetHealth(t, rtr.HealthSnapshot(), "us-east-1")
		if !eastBeforeExpiry.CircuitOpen {
			t.Fatalf("expected pre-throttle selection A not to clear B's cooldown when no healthy alternative existed, got %+v", eastBeforeExpiry)
		}
	})
}


