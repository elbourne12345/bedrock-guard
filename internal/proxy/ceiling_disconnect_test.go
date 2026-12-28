package proxy_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awseventstream "github.com/aws/aws-sdk-go-v2/aws/protocol/eventstream"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"github.com/elbourne12345/bedrock-guard/internal/loopguard"
	"github.com/elbourne12345/bedrock-guard/internal/proxy"
	"github.com/elbourne12345/bedrock-guard/internal/router"
)

// sharedTxTable simulates a shared DynamoDB table across stateless proxy hosts with settlement-outage injection.
type sharedTxTable struct {
	mu         sync.Mutex
	spent      map[string]int64
	ops        map[string]bool
	failSettle bool
}

func newSharedTxTable() *sharedTxTable {
	return &sharedTxTable{
		spent: make(map[string]int64),
		ops:   make(map[string]bool),
	}
}

func (t *sharedTxTable) setFailSettle(v bool) {
	t.mu.Lock()
	t.failSettle = v
	t.mu.Unlock()
}

func (t *sharedTxTable) getSpent(pk string) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.spent[pk]
}

func (t *sharedTxTable) TransactWriteItems(_ context.Context, in *dynamodb.TransactWriteItemsInput, _ ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	isReserve := false
	for _, ti := range in.TransactItems {
		if ti.Update != nil {
			if _, ok := ti.Update.ExpressionAttributeValues[":max_prior"]; ok {
				isReserve = true
			}
		}
	}
	if !isReserve && t.failSettle {
		return nil, errors.New("AccessDeniedException: settlement outage")
	}

	reasons := make([]types.CancellationReason, len(in.TransactItems))
	failed := false
	for i, ti := range in.TransactItems {
		reasons[i] = types.CancellationReason{Code: aws.String("None")}
		if ti.Put != nil {
			opPK := ti.Put.Item["pk"].(*types.AttributeValueMemberS).Value
			if t.ops[opPK] {
				failed = true
				reasons[i] = types.CancellationReason{Code: aws.String("ConditionalCheckFailed")}
			}
		} else if ti.Update != nil {
			pk := ti.Update.Key["pk"].(*types.AttributeValueMemberS).Value
			if maxAttr, ok := ti.Update.ExpressionAttributeValues[":max_prior"]; ok {
				maxPrior, _ := strconv.ParseInt(maxAttr.(*types.AttributeValueMemberN).Value, 10, 64)
				if cur, exists := t.spent[pk]; exists && cur > maxPrior {
					failed = true
					reasons[i] = types.CancellationReason{
						Code: aws.String("ConditionalCheckFailed"),
						Item: map[string]types.AttributeValue{
							"pk":           &types.AttributeValueMemberS{Value: pk},
							"spent_micros": &types.AttributeValueMemberN{Value: strconv.FormatInt(cur, 10)},
						},
					}
				}
			}
		}
	}
	if failed {
		return nil, &types.TransactionCanceledException{
			Message:             aws.String("Transaction cancelled"),
			CancellationReasons: reasons,
		}
	}
	for _, ti := range in.TransactItems {
		if ti.Put != nil {
			t.ops[ti.Put.Item["pk"].(*types.AttributeValueMemberS).Value] = true
		} else if ti.Update != nil {
			pk := ti.Update.Key["pk"].(*types.AttributeValueMemberS).Value
			d, _ := strconv.ParseInt(ti.Update.ExpressionAttributeValues[":d"].(*types.AttributeValueMemberN).Value, 10, 64)
			t.spent[pk] += d
		}
	}
	return &dynamodb.TransactWriteItemsOutput{}, nil
}

func (t *sharedTxTable) UpdateItem(_ context.Context, _ *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	return &dynamodb.UpdateItemOutput{}, nil
}

func (t *sharedTxTable) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	pk := in.Key["pk"].(*types.AttributeValueMemberS).Value
	t.mu.Lock()
	defer t.mu.Unlock()
	if strings.HasPrefix(pk, "op#") {
		if t.ops[pk] {
			return &dynamodb.GetItemOutput{Item: map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: pk}}}, nil
		}
		return &dynamodb.GetItemOutput{}, nil
	}
	cur, ok := t.spent[pk]
	if !ok {
		return &dynamodb.GetItemOutput{}, nil
	}
	return &dynamodb.GetItemOutput{
		Item: map[string]types.AttributeValue{
			"pk":           &types.AttributeValueMemberS{Value: pk},
			"spent_micros": &types.AttributeValueMemberN{Value: strconv.FormatInt(cur, 10)},
		},
	}, nil
}

func TestHardCeilingRejectsUnsupportedAndProtectsStatelessMultiHostOutage(t *testing.T) {
	// Primary fails over (503) to expensive secondary target returning cacheWrite tokens!
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"message":"capacity unavailable"}`))
	}))
	defer primary.Close()

	secondary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// Expensive fallback returns 150 cache-write tokens + 100 output tokens (worst-case rate tier!)
		_, _ = w.Write([]byte(`{
			"output":{"message":{"role":"assistant","content":[{"text":"ok"}]}},
			"stopReason":"end_turn",
			"usage":{"inputTokens":10,"outputTokens":100,"cacheWriteInputTokens":150}
		}`))
	}))
	defer secondary.Close()

	cat, err := catalog.Default()
	if err != nil {
		t.Fatal(err)
	}

	fixedClock := func() time.Time { return time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC) }
	sharedDB := newSharedTxTable()

	makeHostCfg := func(journalDir string, targets []config.TargetConfig, capUSD float64) config.Config {
		cfg := config.DefaultConfig()
		cfg.AllowUnsignedIngress = true
		cfg.ReserveMaxOutputTokens = 512
		cfg.State = config.StateConfig{
			Backend:         "dynamodb",
			Table:           "stateless-ceiling",
			FlushIntervalMS: 0,
			JournalPath:     journalDir + "/wal.json",
		}
		cfg.ResidencyRings = map[string]config.RingConfig{
			"ring1": {
				CooldownOn429: 10 * time.Second,
				TTFTTimeout:   5 * time.Second,
				Targets:       targets,
			},
		}
		cfg.Scopes = map[string]config.ScopeConfig{
			"strict-team": {
				Ring:            "ring1",
				ReservationMode: "hard_ceiling",
				HourlyUSD:       capUSD,
				DailyUSD:        capUSD,
			},
		}
		return cfg
	}

	validTargets := []config.TargetConfig{
		{Region: "eu-west-2", ModelRewrite: "keep", EndpointURL: primary.URL},
		// Failover rewrites cheap Nova request to expensive Claude Opus 4.6 ($5 in / $6.25 cache-write / $25 out per MTok)!
		{Region: "eu-central-1", ModelRewrite: "model:anthropic.claude-opus-5-6-20261221-v1:0", EndpointURL: secondary.URL},
	}

	host1Disk, err := os.MkdirTemp("", "bg-host1-*")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(host1Disk)

	// Cap = $0.008000 (8,000 micro-USD)
	cfg1 := makeHostCfg(host1Disk, validTargets, 0.008)
	rtr1, err := router.New(context.Background(), cfg1, router.Options{CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATESTKEY123456789", "testsecretkey1234567890", "")})
	if err != nil {
		t.Fatal(err)
	}
	ldg1 := ledger.NewWithDynamo(cfg1, sharedDB, fixedClock)
	gw1 := httptest.NewServer(proxy.NewServer(cfg1, cat, rtr1, ldg1, loopguard.New(nil), nil))
	defer gw1.Close()

	// 1. Reject unsupported cases explicitly with 400 ValidationException ($0.00 reserved/spent):
	// 1a. Opaque non-Converse InvokeModel
	invResp, err := http.Post(gw1.URL+"/model/amazon.nova-2-lite-v1:0/invoke", "application/json", strings.NewReader(`{"inputText":"hi"}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = invResp.Body.Close()
	if invResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for raw InvokeModel in hard_ceiling mode, got %d", invResp.StatusCode)
	}

	// 1b. Missing maxTokens in Converse
	noMaxResp, err := http.Post(gw1.URL+"/model/amazon.nova-2-lite-v1:0/converse", "application/json",
		strings.NewReader(`{"messages":[{"role":"user","content":[{"text":"hi"}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = noMaxResp.Body.Close()
	if noMaxResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 when maxTokens omitted in hard_ceiling mode, got %d", noMaxResp.StatusCode)
	}

	// 1c. maxTokens exceeding ReserveMaxOutputTokens (1024 > 512)
	overMaxResp, err := http.Post(gw1.URL+"/model/amazon.nova-2-lite-v1:0/converse", "application/json",
		strings.NewReader(`{"inferenceConfig":{"maxTokens":1024},"messages":[{"role":"user","content":[{"text":"hi"}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = overMaxResp.Body.Close()
	if overMaxResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 when maxTokens exceeds ReserveMaxOutputTokens in hard_ceiling mode, got %d", overMaxResp.StatusCode)
	}

	// 1d. Multimodal image block in Converse
	imgResp, err := http.Post(gw1.URL+"/model/amazon.nova-2-lite-v1:0/converse", "application/json",
		strings.NewReader(`{"inferenceConfig":{"maxTokens":64},"messages":[{"role":"user","content":[{"image":{"format":"png"}}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = imgResp.Body.Close()
	if imgResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for image block in hard_ceiling mode, got %d", imgResp.StatusCode)
	}

	// 1e. Unknown target model in failover ring
	unknownCfg := makeHostCfg(t.TempDir(), []config.TargetConfig{
		{Region: "eu-west-2", ModelRewrite: "model:vendor.unpriced-custom-v9:0", EndpointURL: secondary.URL},
	}, 0.008)
	rtrUnk, _ := router.New(context.Background(), unknownCfg, router.Options{CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATESTKEY123456789", "testsecretkey1234567890", "")})
	ldgUnk := ledger.NewWithDynamo(unknownCfg, newSharedTxTable(), fixedClock)
	defer ldgUnk.Close()
	gwUnk := httptest.NewServer(proxy.NewServer(unknownCfg, cat, rtrUnk, ldgUnk, loopguard.New(nil), nil))
	defer gwUnk.Close()
	unkResp, err := http.Post(gwUnk.URL+"/model/amazon.nova-2-lite-v1:0/converse", "application/json",
		strings.NewReader(`{"inferenceConfig":{"maxTokens":64},"messages":[{"role":"user","content":[{"text":"hi"}]}]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = unkResp.Body.Close()
	if unkResp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for unknown target model in hard_ceiling mode, got %d", unkResp.StatusCode)
	}

	// 2. Stateless Multi-Host Outage + Permanent Disk Loss Test:
	// Block all settlement writes in DynamoDB, execute a valid hard_ceiling request on Host 1 (which fails over
	// from Nova to Opus 4.6 and consumes cache-write + output tokens), then lose Host 1 AND wipe Host 1's disk!
	sharedDB.setFailSettle(true)
	validBody := `{"inferenceConfig":{"maxTokens":160},"messages":[{"role":"user","content":[{"text":"hello stateless ceiling"}]}]}`
	okResp, err := http.Post(gw1.URL+"/model/amazon.nova-2-lite-v1:0/converse", "application/json", strings.NewReader(validBody))
	if err != nil {
		t.Fatal(err)
	}
	_ = okResp.Body.Close()
	if okResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on Host 1 hard_ceiling call, got %d", okResp.StatusCode)
	}

	// Actual spend on Opus 4.6 ($15/$75 per MTok in catalog or $5/$25): verify DynamoDB reserved >= actual spend!
	actualOpusMicros := cat.CostMicros("anthropic.claude-opus-5-6-20261221-v1:0", catalog.Usage{
		InputTokens:           10,
		OutputTokens:          100,
		CacheWriteInputTokens: 150,
	})
	reservedInDB := sharedDB.getSpent("strict-team|h|2026-01-01T12")
	if reservedInDB < actualOpusMicros {
		t.Fatalf("hard_ceiling violated: reservedInDB (%d) < actualOpusMicros (%d)", reservedInDB, actualOpusMicros)
	}

	// Host 1 shuts down while outage is STILL active (Close must surface error), and Host 1's disk is permanently destroyed!
	if err := ldg1.Close(); err == nil {
		// Note: if reservedInDB == actualOpusMicros (delta==0), Close is nil; here maxTokens=160 > 100 actual, so refund delta != 0 failed!
		t.Fatalf("expected Host 1 Close() to surface failed settlement flush during outage")
	}
	gw1.Close()
	if err := os.RemoveAll(host1Disk); err != nil {
		t.Fatal(err)
	}

	// Start completely independent stateless Host 2 on a fresh disk while settlement writes are STILL unavailable!
	host2Disk := t.TempDir()
	cfg2 := makeHostCfg(host2Disk, validTargets, 0.008) // 8,000 micro-USD cap
	rtr2, err := router.New(context.Background(), cfg2, router.Options{CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATESTKEY123456789", "testsecretkey1234567890", "")})
	if err != nil {
		t.Fatal(err)
	}
	ldg2 := ledger.NewWithDynamo(cfg2, sharedDB, fixedClock)
	defer func() { _ = ldg2.Close() }()
	gw2 := httptest.NewServer(proxy.NewServer(cfg2, cat, rtr2, ldg2, loopguard.New(nil), nil))
	defer gw2.Close()

	// Host 2 sends requests with maxTokens=160 (~4,900+ micros ceiling each against 8,000 cap):
	// Since Host 1's ceiling (~5,000+ micros) is still held in DynamoDB, Host 2 MUST reject with 429,
	// guaranteeing combined actual spend across stateless hosts never exceeds the 8,000 micro-USD cap!
	h2Resp, err := http.Post(gw2.URL+"/model/amazon.nova-2-lite-v1:0/converse", "application/json", strings.NewReader(validBody))
	if err != nil {
		t.Fatal(err)
	}
	_ = h2Resp.Body.Close()
	if h2Resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("expected independent stateless Host 2 to reject over-ceiling request with 429 during outage, got %d (reservedInDB=%d)", h2Resp.StatusCode, reservedInDB)
	}
}

func writeEventFrame(w io.Writer, enc *awseventstream.Encoder, evType string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return enc.Encode(w, awseventstream.Message{
		Headers: awseventstream.Headers{
			{Name: ":message-type", Value: awseventstream.StringValue("event")},
			{Name: ":event-type", Value: awseventstream.StringValue(evType)},
			{Name: ":content-type", Value: awseventstream.StringValue("application/json")},
		},
		Payload: raw,
	})
}

func TestMidStreamClientDisconnectBeforeMetadataWithConcurrentPricingReload(t *testing.T) {
	// Upstream streams messageStart + 2 text chunks, flushes them to the proxy, then waits for client disconnect
	// WITHOUT ever sending messageStop or metadata!
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
		w.WriteHeader(http.StatusOK)
		fl, _ := w.(http.Flusher)
		enc := awseventstream.NewEncoder()

		_ = writeEventFrame(w, enc, "messageStart", map[string]any{"role": "assistant"})
		_ = writeEventFrame(w, enc, "contentBlockDelta", map[string]any{
			"contentBlockIndex": 0,
			"delta":             map[string]any{"text": "partial "},
		})
		_ = writeEventFrame(w, enc, "contentBlockDelta", map[string]any{
			"contentBlockIndex": 0,
			"delta":             map[string]any{"text": "generation"},
		})
		if fl != nil {
			fl.Flush()
		}
		// Block until client disconnects (canceling r.Context()) before metadata is ever emitted.
		select {
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	}))
	defer upstream.Close()

	cat, err := catalog.Default()
	if err != nil {
		t.Fatal(err)
	}

	cfg := config.DefaultConfig()
	cfg.AllowUnsignedIngress = true
	cfg.ReserveMaxOutputTokens = 256
	cfg.ResidencyRings = map[string]config.RingConfig{
		"default": {
			CooldownOn429: 10 * time.Second,
			TTFTTimeout:   5 * time.Second,
			Targets: []config.TargetConfig{
				{Region: "eu-west-2", ModelRewrite: "keep", EndpointURL: upstream.URL},
			},
		},
	}
	cfg.Scopes = map[string]config.ScopeConfig{
		"default": {
			Ring:            "default",
			ReservationMode: "hard_ceiling",
			HourlyUSD:       50.0,
			DailyUSD:        50.0,
		},
	}

	rtr, err := router.New(context.Background(), cfg, router.Options{CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATESTKEY123456789", "testsecretkey1234567890", "")})
	if err != nil {
		t.Fatal(err)
	}
	ldg := ledger.NewMemory(cfg, nil)
	defer func() { _ = ldg.Close() }()
	srv := proxy.NewServer(cfg, cat, rtr, ldg, loopguard.New(nil), nil)
	gw := httptest.NewServer(srv)
	defer gw.Close()

	// Continuously reload pricing overrides (swinging Nova pricing 500x up and back to base) concurrently with active streams!
	stopReload := make(chan struct{})
	var reloadWG sync.WaitGroup
	reloadWG.Add(1)
	go func() {
		defer reloadWG.Done()
		for i := 0; ; i++ {
			select {
			case <-stopReload:
				return
			default:
			}
			if i%2 == 0 {
				_ = cat.WithOverrides(map[string]catalog.PricingRaw{
					"amazon.nova-2-lite-v1:0": {
						USDPerMillionInput:  "150.00",
						USDPerMillionOutput: "1250.00",
					},
				})
			} else {
				_ = cat.WithOverrides(nil)
			}
			time.Sleep(time.Millisecond)
		}
	}()

	// Launch 18 concurrent streaming requests across all 3 streaming routes (ConverseStream, OpenAI SSE, Anthropic SSE)
	// and abort each client connection right after reading the first streamed bytes (before metadata).
	var clientWG sync.WaitGroup
	for i := 0; i < 18; i++ {
		clientWG.Add(1)
		go func(idx int) {
			defer clientWG.Done()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var req *http.Request
			switch idx % 3 {
			case 0:
				req, _ = http.NewRequestWithContext(ctx, http.MethodPost, gw.URL+"/model/amazon.nova-2-lite-v1:0/converse-stream",
					bytes.NewBufferString(`{"inferenceConfig":{"maxTokens":32},"messages":[{"role":"user","content":[{"text":"stream test"}]}]}`))
				req.Header.Set("Content-Type", "application/json")
			case 1:
				req, _ = http.NewRequestWithContext(ctx, http.MethodPost, gw.URL+"/v1/chat/completions",
					bytes.NewBufferString(`{"model":"amazon.nova-2-lite-v1:0","stream":true,"max_tokens":32,"messages":[{"role":"user","content":"stream test"}]}`))
				req.Header.Set("Content-Type", "application/json")
			default:
				req, _ = http.NewRequestWithContext(ctx, http.MethodPost, gw.URL+"/v1/messages",
					bytes.NewBufferString(`{"model":"amazon.nova-2-lite-v1:0","stream":true,"max_tokens":32,"messages":[{"role":"user","content":"stream test"}]}`))
				req.Header.Set("Content-Type", "application/json")
			}

			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Errorf("request %d failed: %v", idx, err)
				return
			}
			buf := make([]byte, 64)
			_, _ = resp.Body.Read(buf)
			// Disconnect client mid-stream before metadata arrives!
			cancel()
			_ = resp.Body.Close()
		}(i)
	}
	clientWG.Wait()
	close(stopReload)
	reloadWG.Wait()

	// Wait briefly for server handler goroutines to finish deferred cleanup after client socket cancellation.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		snap := ldg.Snapshot()
		if len(snap) == 1 && snap[0].InFlightUSD == 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	snap := ldg.Snapshot()
	if len(snap) != 1 {
		t.Fatalf("expected 1 scope in snapshot, got %+v", snap)
	}
	if snap[0].InFlightUSD != 0 {
		t.Fatalf("expected 0 leaked InFlightUSD after 18 mid-stream disconnects, got %f", snap[0].InFlightUSD)
	}
	if snap[0].TotalSpentUSD <= 0 || snap[0].HourlySpentUSD <= 0 {
		t.Fatalf("expected positive settled spend for post-generation disconnects before metadata, got %+v", snap[0])
	}
}

func TestHardCeilingBreachRecordsObservedCostAndAlert(t *testing.T) {
	// Simulate an upstream model returning anomalous token usage larger than the pre-flight hard_ceiling reservation
	// (e.g., provider-side tokenizer discrepancy or unexpected system/cache billing).
	// Verify observed spend is NOT silently clamped to reservedMicros, and breach metrics/status counters fire.
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/converse-stream") {
			w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
			w.WriteHeader(http.StatusOK)
			enc := awseventstream.NewEncoder()
			_ = writeEventFrame(w, enc, "messageStart", map[string]any{"role": "assistant"})
			_ = writeEventFrame(w, enc, "contentBlockDelta", map[string]any{
				"contentBlockIndex": 0,
				"delta":             map[string]any{"text": "unexpectedly large usage"},
			})
			_ = writeEventFrame(w, enc, "messageStop", map[string]any{"stopReason": "end_turn"})
			_ = writeEventFrame(w, enc, "metadata", map[string]any{
				"usage": map[string]any{"inputTokens": 40000, "outputTokens": 10000},
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"output":{"message":{"role":"assistant","content":[{"text":"unexpectedly large usage"}]}},
			"stopReason":"end_turn",
			"usage":{"inputTokens":40000,"outputTokens":10000}
		}`))
	}))
	defer upstream.Close()

	cat, err := catalog.Default()
	if err != nil {
		t.Fatal(err)
	}
	fixedClock := func() time.Time { return time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC) }
	sharedDB := newSharedTxTable()

	cfg := config.DefaultConfig()
	cfg.AllowUnsignedIngress = true
	cfg.ReserveMaxOutputTokens = 256
	cfg.State = config.StateConfig{
		Backend:         "dynamodb",
		Table:           "ceiling-breach-test",
		FlushIntervalMS: 0,
		JournalPath:     t.TempDir() + "/wal.json",
	}
	cfg.ResidencyRings = map[string]config.RingConfig{
		"default": {
			CooldownOn429: 10 * time.Second,
			TTFTTimeout:   5 * time.Second,
			Targets: []config.TargetConfig{
				{Region: "eu-west-2", ModelRewrite: "keep", EndpointURL: upstream.URL},
			},
		},
	}
	cfg.Scopes = map[string]config.ScopeConfig{
		"default": {
			Ring:            "default",
			ReservationMode: "hard_ceiling",
			HourlyUSD:       1.0,
			DailyUSD:        1.0,
		},
	}

	rtr, err := router.New(context.Background(), cfg, router.Options{
		CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATESTKEY123456789", "testsecretkey1234567890", ""),
	})
	if err != nil {
		t.Fatal(err)
	}
	ldg := ledger.NewWithDynamo(cfg, sharedDB, fixedClock)
	defer func() { _ = ldg.Close() }()
	gw := httptest.NewServer(proxy.NewServer(cfg, cat, rtr, ldg, loopguard.New(nil), nil))
	defer gw.Close()

	// 1. Non-streaming Converse with maxTokens=32 (small pre-flight ceiling), upstream reports 40k in / 10k out.
	body := `{"inferenceConfig":{"maxTokens":32},"messages":[{"role":"user","content":[{"text":"hi"}]}]}`
	resp1, err := http.Post(gw.URL+"/model/amazon.nova-2-lite-v1:0/converse", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp1.Body)
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on non-stream call, got %d", resp1.StatusCode)
	}

	// 2. Streaming ConverseStream with maxTokens=32, upstream reports 40k in / 10k out.
	resp2, err := http.Post(gw.URL+"/model/amazon.nova-2-lite-v1:0/converse-stream", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on stream call, got %d", resp2.StatusCode)
	}

	expectedSingleMicros := cat.CostMicros("amazon.nova-2-lite-v1:0", catalog.Usage{
		InputTokens:  40000,
		OutputTokens: 10000,
	})
	expectedTotalMicros := 2 * expectedSingleMicros
	gotSpent := sharedDB.getSpent("default|h|2026-01-01T12")
	if gotSpent != expectedTotalMicros {
		t.Fatalf("expected full observed spend %d micro-USD committed (not clamped), got %d", expectedTotalMicros, gotSpent)
	}

	// Verify /status exposes hardCeilingBreaches == 2 and positive hardCeilingExcessUsd.
	stResp, err := http.Get(gw.URL + "/status")
	if err != nil {
		t.Fatal(err)
	}
	var st struct {
		HardCeilingBreaches  int64   `json:"hardCeilingBreaches"`
		HardCeilingExcessUSD float64 `json:"hardCeilingExcessUsd"`
	}
	if err := json.NewDecoder(stResp.Body).Decode(&st); err != nil {
		_ = stResp.Body.Close()
		t.Fatal(err)
	}
	_ = stResp.Body.Close()
	if st.HardCeilingBreaches != 2 || st.HardCeilingExcessUSD <= 0 {
		t.Fatalf("expected 2 hard_ceiling breach alerts and positive excess USD in /status, got %+v", st)
	}

	// Verify /metrics exposes Prometheus counters for operator alerting.
	mResp, err := http.Get(gw.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	mBytes, _ := io.ReadAll(mResp.Body)
	_ = mResp.Body.Close()
	metricsText := string(mBytes)
	if !strings.Contains(metricsText, "bedrock_guard_hard_ceiling_breaches_total 2\n") {
		t.Fatalf("expected bedrock_guard_hard_ceiling_breaches_total 2 in /metrics, got:\n%s", metricsText)
	}
}

type ttftCancelProbeTransport struct {
	base         http.RoundTripper
	hop0Host     string
	hop0Canceled *atomic.Int64
}

func (p *ttftCancelProbeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := p.base.RoundTrip(req)
	if err != nil && req.URL.Host == p.hop0Host && errors.Is(req.Context().Err(), context.Canceled) {
		p.hop0Canceled.Add(1)
	}
	return resp, err
}

func TestMultiHopTTFTFailoverSingleAuthLoopDecisionAndSingleSettlement(t *testing.T) {
	// Hop 0: hangs before writing headers until TTFTTimeout cancels the client attempt context.
	var hop0Hits, hop0Canceled atomic.Int64
	releaseHop0 := make(chan struct{})
	hop0 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hop0Hits.Add(1)
		select {
		case <-releaseHop0:
		case <-r.Context().Done():
		}
	}))
	defer hop0.Close()
	defer close(releaseHop0)

	// Hop 1: immediately throttles with 429.
	var hop1Hits atomic.Int64
	hop1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hop1Hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"message":"ThrottlingException: Rate exceeded"}`))
	}))
	defer hop1.Close()

	// Hop 2: succeeds with Claude Sonnet 4.6 pricing (supporting both Converse JSON and ConverseStream EventStream).
	var hop2Hits atomic.Int64
	hop2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hop2Hits.Add(1)
		if strings.HasSuffix(r.URL.Path, "/converse-stream") {
			w.Header().Set("Content-Type", "application/vnd.amazon.eventstream")
			w.WriteHeader(http.StatusOK)
			enc := awseventstream.NewEncoder()
			_ = writeEventFrame(w, enc, "messageStart", map[string]any{"role": "assistant"})
			_ = writeEventFrame(w, enc, "contentBlockDelta", map[string]any{
				"contentBlockIndex": 0,
				"delta":             map[string]any{"text": "recovered on hop 2"},
			})
			_ = writeEventFrame(w, enc, "messageStop", map[string]any{"stopReason": "end_turn"})
			_ = writeEventFrame(w, enc, "metadata", map[string]any{
				"usage": map[string]any{"inputTokens": 100, "outputTokens": 50},
			})
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"output":{"message":{"role":"assistant","content":[{"text":"recovered on hop 2"}]}},
			"stopReason":"end_turn",
			"usage":{"inputTokens":100,"outputTokens":50}
		}`))
	}))
	defer hop2.Close()

	cat, err := catalog.Default()
	if err != nil {
		t.Fatal(err)
	}
	fixedClock := func() time.Time { return time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC) }
	sharedDB := newSharedTxTable()

	cfg := config.DefaultConfig()
	cfg.AllowUnsignedIngress = false
	cfg.ReserveMaxOutputTokens = 256
	cfg.State = config.StateConfig{
		Backend:         "dynamodb",
		Table:           "multihop-ttft-ledger",
		FlushIntervalMS: 0,
		JournalPath:     t.TempDir() + "/wal.json",
	}
	cfg.ResidencyRings = map[string]config.RingConfig{
		"three-hop": {
			CooldownOn429: 5 * time.Millisecond,
			TTFTTimeout:   60 * time.Millisecond,
			Targets: []config.TargetConfig{
				{Region: "eu-west-2", ModelRewrite: "keep", EndpointURL: hop0.URL},
				{Region: "eu-central-1", ModelRewrite: "prefix:eu", EndpointURL: hop1.URL},
				{Region: "us-east-1", ModelRewrite: "model:anthropic.claude-sonnet-4-6-20260601-v1:0", EndpointURL: hop2.URL},
			},
		},
	}
	cfg.Scopes = map[string]config.ScopeConfig{
		"prod-agent": {
			MatchToken:      "bgk_multihop_secret",
			Ring:            "three-hop",
			ReservationMode: "hard_ceiling",
			HourlyUSD:       10.0,
			DailyUSD:        10.0,
			LoopBreaker: config.LoopBreakerConfig{
				MaxIdenticalToolCycles: 4,
				MaxTurnsPer60s:         2, // Exact 2 logical turns allowed per 60s window!
			},
		},
	}

	hop0Host := strings.TrimPrefix(hop0.URL, "http://")
	rtr, err := router.New(context.Background(), cfg, router.Options{
		CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATESTKEY123456789", "testsecretkey1234567890", ""),
		HTTPTransport: &ttftCancelProbeTransport{
			base:         http.DefaultTransport,
			hop0Host:     hop0Host,
			hop0Canceled: &hop0Canceled,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ldg := ledger.NewWithDynamo(cfg, sharedDB, fixedClock)
	defer func() { _ = ldg.Close() }()
	lg := loopguard.New(nil)
	gw := httptest.NewServer(proxy.NewServer(cfg, cat, rtr, ldg, lg, nil))
	defer gw.Close()

	// Pre-check: unauthenticated call is rejected once at ingress with 0 upstream hops and 0 ledger operations.
	unauthReq, _ := http.NewRequest(http.MethodPost, gw.URL+"/model/amazon.nova-2-lite-v1:0/converse",
		strings.NewReader(`{"inferenceConfig":{"maxTokens":64},"messages":[{"role":"user","content":[{"text":"hi"}]}]}`))
	unauthReq.Header.Set("Content-Type", "application/json")
	unauthResp, err := http.DefaultClient.Do(unauthReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = unauthResp.Body.Close()
	if unauthResp.StatusCode != http.StatusForbidden || hop0Hits.Load() != 0 {
		t.Fatalf("expected 403 pre-flight with 0 upstream hits, got status=%d hop0=%d", unauthResp.StatusCode, hop0Hits.Load())
	}

	// Logical Request 1 (Non-streaming Converse): traverses Hop 0 (TTFT cancel) -> Hop 1 (429) -> Hop 2 (200).
	req1, _ := http.NewRequest(http.MethodPost, gw.URL+"/model/amazon.nova-2-lite-v1:0/converse",
		strings.NewReader(`{"inferenceConfig":{"maxTokens":64},"messages":[{"role":"user","content":[{"text":"turn 1"}]}]}`))
	req1.Header.Set("Content-Type", "application/json")
	req1.Header.Set("Authorization", "Bearer bgk_multihop_secret")
	req1.Header.Set("X-Bedrock-Session-Id", "sess-multihop")
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, resp1.Body)
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on logical request 1 after 3-hop failover, got %d", resp1.StatusCode)
	}
	if resp1.Header.Get("X-Bedrock-Guard-Failover") != "true" || resp1.Header.Get("X-Bedrock-Guard-Region") != "us-east-1" {
		t.Fatalf("unexpected failover headers on request 1: %+v", resp1.Header)
	}

	// Wait past 5ms circuit cooldown so Logical Request 2 also traverses all 3 hops.
	time.Sleep(12 * time.Millisecond)

	// Logical Request 2 (Streaming OpenAI SSE): traverses Hop 0 (TTFT cancel) -> Hop 1 (429) -> Hop 2 (200 SSE).
	req2, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/chat/completions",
		strings.NewReader(`{"model":"amazon.nova-2-lite-v1:0","stream":true,"max_tokens":64,"messages":[{"role":"user","content":"turn 2"}]}`))
	req2.Header.Set("Content-Type", "application/json")
	req2.Header.Set("Authorization", "Bearer bgk_multihop_secret")
	req2.Header.Set("X-Bedrock-Session-Id", "sess-multihop")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	sseBytes, _ := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK || !strings.Contains(string(sseBytes), "[DONE]") {
		t.Fatalf("expected 200 complete SSE on logical request 2, got status=%d body=%q", resp2.StatusCode, string(sseBytes))
	}

	if hop0Hits.Load() != 2 || hop0Canceled.Load() != 2 || hop1Hits.Load() != 2 || hop2Hits.Load() != 2 || rtr.TotalFailovers() != 4 {
		t.Fatalf("expected 2 attempts across all 3 hops with 2 TTFT cancellations and 4 failovers, got hop0=%d (canceled=%d) hop1=%d hop2=%d failovers=%d",
			hop0Hits.Load(), hop0Canceled.Load(), hop1Hits.Load(), hop2Hits.Load(), rtr.TotalFailovers())
	}

	// Verify EXACT ONE reserve + EXACT ONE settlement per logical request across all 3 windows (hourly, daily, session):
	// 2 logical requests x 3 windows (h, d, s) x 2 phases (reserve, settle) = 12 op# records total across 6 upstream target hits.
	sharedDB.mu.Lock()
	totalOpRecords := len(sharedDB.ops)
	sharedDB.mu.Unlock()
	if totalOpRecords != 12 {
		t.Fatalf("expected exact 12 DynamoDB op# records (2 logical requests x [hourly+daily+session] x [reserve+settle]), got %d", totalOpRecords)
	}

	expectedSonnetTurnMicros := cat.CostMicros("anthropic.claude-sonnet-4-6-20260601-v1:0", catalog.Usage{
		InputTokens:  100,
		OutputTokens: 50,
	})
	gotHourly := sharedDB.getSpent("prod-agent|h|2026-01-01T12")
	gotDaily := sharedDB.getSpent("prod-agent|d|2026-01-01")
	gotSession := sharedDB.getSpent("prod-agent|s|sess-multihop")
	if gotHourly != 2*expectedSonnetTurnMicros || gotDaily != 2*expectedSonnetTurnMicros || gotSession != 2*expectedSonnetTurnMicros {
		t.Fatalf("expected exact 2 settled Sonnet 4.6 turns (%d micros), got hourly=%d daily=%d session=%d",
			2*expectedSonnetTurnMicros, gotHourly, gotDaily, gotSession)
	}
	snap := ldg.Snapshot()
	if len(snap) != 1 || snap[0].InFlightUSD != 0 {
		t.Fatalf("expected 0 InFlightUSD after 2 multi-hop requests, got %+v", snap)
	}

	// Logical Request 3 on the same session MUST now trip LoopGuard's MaxTurnsPer60s=2 velocity cap pre-flight,
	// proving LoopGuard evaluated once per logical request (not once per internal failover hop) and blocked Request 3 with 0 extra ledger writes!
	req3, _ := http.NewRequest(http.MethodPost, gw.URL+"/model/amazon.nova-2-lite-v1:0/converse",
		strings.NewReader(`{"inferenceConfig":{"maxTokens":64},"messages":[{"role":"user","content":[{"text":"turn 3"}]}]}`))
	req3.Header.Set("Content-Type", "application/json")
	req3.Header.Set("Authorization", "Bearer bgk_multihop_secret")
	req3.Header.Set("X-Bedrock-Session-Id", "sess-multihop")
	resp3, err := http.DefaultClient.Do(req3)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp3.Body.Close()
	if resp3.StatusCode != http.StatusTooManyRequests || resp3.Header.Get("X-Bedrock-Guard-Block-Reason") != "loop_breaker" {
		t.Fatalf("expected 3rd logical request to trip loop_breaker (429), got status=%d reason=%q",
			resp3.StatusCode, resp3.Header.Get("X-Bedrock-Guard-Block-Reason"))
	}
	sharedDB.mu.Lock()
	afterBlockOps := len(sharedDB.ops)
	sharedDB.mu.Unlock()
	if afterBlockOps != 12 || hop0Hits.Load() != 2 {
		t.Fatalf("expected 0 upstream hits and 0 ledger writes when loop_breaker blocks pre-flight, got ops=%d hop0=%d", afterBlockOps, hop0Hits.Load())
	}
}


type versionedConflictTable struct {
	mu     sync.Mutex
	spent  map[string]int64
	rev    map[string]int64
	epoch  map[string]string
	ops    map[string]bool
}

func newVersionedConflictTable() *versionedConflictTable {
	return &versionedConflictTable{
		spent: make(map[string]int64),
		rev:   make(map[string]int64),
		epoch: make(map[string]string),
		ops:   make(map[string]bool),
	}
}

func (t *versionedConflictTable) TransactWriteItems(_ context.Context, in *dynamodb.TransactWriteItemsInput, _ ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, ti := range in.TransactItems {
		if ti.Put != nil {
			opPK := ti.Put.Item["pk"].(*types.AttributeValueMemberS).Value
			t.ops[opPK] = true
		} else if ti.Update != nil {
			pk := ti.Update.Key["pk"].(*types.AttributeValueMemberS).Value
			d, _ := strconv.ParseInt(ti.Update.ExpressionAttributeValues[":d"].(*types.AttributeValueMemberN).Value, 10, 64)
			t.spent[pk] += d
			if rc, ok := ti.Update.ExpressionAttributeValues[":rev_inc"]; ok {
				inc, _ := strconv.ParseInt(rc.(*types.AttributeValueMemberN).Value, 10, 64)
				t.rev[pk] += inc
			}
			if ep, ok := ti.Update.ExpressionAttributeValues[":epoch"]; ok && t.epoch[pk] == "" {
				t.epoch[pk] = ep.(*types.AttributeValueMemberS).Value
			}
		}
	}
	return &dynamodb.TransactWriteItemsOutput{}, nil
}

func (t *versionedConflictTable) UpdateItem(_ context.Context, _ *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	return &dynamodb.UpdateItemOutput{}, nil
}

func (t *versionedConflictTable) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	pk := in.Key["pk"].(*types.AttributeValueMemberS).Value
	t.mu.Lock()
	defer t.mu.Unlock()
	if strings.HasPrefix(pk, "op#") {
		if t.ops[pk] {
			return &dynamodb.GetItemOutput{Item: map[string]types.AttributeValue{"pk": &types.AttributeValueMemberS{Value: pk}}}, nil
		}
		return &dynamodb.GetItemOutput{}, nil
	}
	cur, ok := t.spent[pk]
	if !ok {
		return &dynamodb.GetItemOutput{}, nil
	}
	item := map[string]types.AttributeValue{
		"pk":           &types.AttributeValueMemberS{Value: pk},
		"spent_micros": &types.AttributeValueMemberN{Value: strconv.FormatInt(cur, 10)},
	}
	if rv := t.rev[pk]; rv > 0 {
		item["rev"] = &types.AttributeValueMemberN{Value: strconv.FormatInt(rv, 10)}
	}
	if ep := t.epoch[pk]; ep != "" {
		item["epoch"] = &types.AttributeValueMemberS{Value: ep}
	}
	return &dynamodb.GetItemOutput{Item: item}, nil
}

func TestMixedVersionConflictMetricsAndStatusGauge(t *testing.T) {
	vdb := newVersionedConflictTable()
	cfg := config.DefaultConfig()
	cfg.UpstreamMode = "stub"
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "conflict-metrics"
	cfg.State.JournalPath = t.TempDir() + "/journal"
	cfg.State.FlushIntervalMS = 60000

	now := func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }
	cat, err := catalog.Default()
	if err != nil {
		t.Fatal(err)
	}
	led := ledger.NewWithDynamo(cfg, vdb, now)
	defer func() { _ = led.Close() }()
	rtr, err := router.New(context.Background(), cfg, router.Options{
		CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATESTKEY123456789", "testsecretkey1234567890", ""),
	})
	if err != nil {
		t.Fatal(err)
	}
	lg := loopguard.New(now)
	srv := proxy.NewServer(cfg, cat, rtr, led, lg, nil)
	gw := httptest.NewServer(srv)
	defer gw.Close()

	ctx := context.Background()
	tk, rej := led.Reserve(ctx, ledger.ReserveRequest{
		Scope:          "default",
		ReservedMicros: 27,
		Limits:         ledger.Limits{HourlyMicros: 100, DailyMicros: 100},
	})
	if rej != nil {
		t.Fatal(rej)
	}
	if err := tk.Commit(27, 0); err != nil {
		t.Fatal(err)
	}
	if err := led.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}

	// Simulate one legacy refund (27 -> 7) on the hourly bucket without rev increment, followed by 5 read-only polls.
	hKey := "default|h|2026-01-01T00"
	vdb.mu.Lock()
	vdb.spent[hKey] = 7
	vdb.mu.Unlock()
	for range 6 {
		if err := led.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
	}

	checkTelemetry := func(wantTotal int64, wantActive int) {
		t.Helper()
		stResp, err := http.Get(gw.URL + "/status")
		if err != nil {
			t.Fatal(err)
		}
		var st struct {
			Conflicts int64 `json:"ledgerMixedVersionConflicts"`
			Active    int   `json:"ledgerActiveMixedVersionConflictKeys"`
		}
		if err := json.NewDecoder(stResp.Body).Decode(&st); err != nil {
			_ = stResp.Body.Close()
			t.Fatal(err)
		}
		_ = stResp.Body.Close()
		if st.Conflicts != wantTotal || st.Active != wantActive {
			t.Fatalf("/status: got conflicts=%d active=%d, want conflicts=%d active=%d", st.Conflicts, st.Active, wantTotal, wantActive)
		}

		mResp, err := http.Get(gw.URL + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		mBytes, _ := io.ReadAll(mResp.Body)
		_ = mResp.Body.Close()
		text := string(mBytes)
		wantCounter := "bedrock_guard_ledger_mixed_version_conflicts_total " + strconv.FormatInt(wantTotal, 10) + "\n"
		wantGauge := "bedrock_guard_ledger_active_mixed_version_conflict_keys " + strconv.Itoa(wantActive) + "\n"
		if !strings.Contains(text, "# TYPE bedrock_guard_ledger_active_mixed_version_conflict_keys gauge\n") ||
			!strings.Contains(text, wantCounter) || !strings.Contains(text, wantGauge) {
			t.Fatalf("/metrics mismatch (want %q and %q):\n%s", wantCounter, wantGauge, text)
		}
	}

	checkTelemetry(1, 1)

	// Reconcile via versioned write (rev 1 -> 2): active gauge drops to 0 while cumulative counter remains 1.
	vdb.mu.Lock()
	vdb.spent[hKey] = 8
	vdb.rev[hKey]++
	vdb.mu.Unlock()
	if err := led.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}
	checkTelemetry(1, 0)
}

func TestQuarantinedAdjustmentsMetricsAndStrictRestart(t *testing.T) {
	shared := newSharedTxTable()
	dir := t.TempDir()
	cfg := config.DefaultConfig()
	cfg.UpstreamMode = "stub"
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "strict-quarantine-metrics"
	cfg.State.JournalPath = dir + "/journal"
	cfg.State.FlushIntervalMS = 0 // strict DynamoDB mode

	baseTime := time.Date(2026, 12, 31, 23, 0, 0, 0, time.UTC)
	cat, err := catalog.Default()
	if err != nil {
		t.Fatal(err)
	}

	led1 := ledger.NewWithDynamo(cfg, shared, func() time.Time { return baseTime })
	tk, rej := led1.Reserve(context.Background(), ledger.ReserveRequest{
		Scope:          "default",
		ReservedMicros: 40,
		Limits:         ledger.Limits{HourlyMicros: 100, DailyMicros: 100},
	})
	if rej != nil || tk == nil {
		t.Fatalf("reserve failed: %v", rej)
	}
	shared.setFailSettle(true)
	if err := tk.Commit(15, 0); err == nil {
		t.Fatal("expected settlement outage error")
	}
	_ = led1.Close()
	shared.setFailSettle(false)

	// First restart at +24h (86,400s): moves strict hourly & daily settlement entries into 0600 .quarantine.json.
	restart1 := baseTime.Add(86400 * time.Second)
	led2 := ledger.NewWithDynamo(cfg, shared, func() time.Time { return restart1 })
	if led2.QuarantinedAdjustments() != 2 || led2.Snapshot()[0].SyncError == "" {
		t.Fatalf("first expired restart: expected 2 quarantined adjustments and non-empty SyncError, got count=%d err=%q",
			led2.QuarantinedAdjustments(), led2.Snapshot()[0].SyncError)
	}
	_ = led2.Close()

	// Second restart 1 minute later against the SAME table & directory: telemetry & SyncError MUST survive!
	restart2 := restart1.Add(time.Minute)
	led3 := ledger.NewWithDynamo(cfg, shared, func() time.Time { return restart2 })
	defer func() { _ = led3.Close() }()

	rtr, err := router.New(context.Background(), cfg, router.Options{
		CredentialsProvider: credentials.NewStaticCredentialsProvider("AKIATESTKEY123456789", "testsecretkey1234567890", ""),
	})
	if err != nil {
		t.Fatal(err)
	}
	gw := httptest.NewServer(proxy.NewServer(cfg, cat, rtr, led3, loopguard.New(func() time.Time { return restart2 }), nil))
	defer gw.Close()

	stResp, err := http.Get(gw.URL + "/status")
	if err != nil {
		t.Fatal(err)
	}
	var st struct {
		Quarantined int `json:"ledgerQuarantinedAdjustments"`
		Budgets     []struct {
			SyncError string `json:"syncError"`
		} `json:"budgets"`
	}
	if err := json.NewDecoder(stResp.Body).Decode(&st); err != nil {
		_ = stResp.Body.Close()
		t.Fatal(err)
	}
	_ = stResp.Body.Close()
	if st.Quarantined != 2 || len(st.Budgets) == 0 || st.Budgets[0].SyncError == "" {
		t.Fatalf("/status after second restart: expected ledgerQuarantinedAdjustments=2 and non-empty syncError, got %+v", st)
	}

	mResp, err := http.Get(gw.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	mBytes, _ := io.ReadAll(mResp.Body)
	_ = mResp.Body.Close()
	text := string(mBytes)
	if !strings.Contains(text, "# TYPE bedrock_guard_ledger_quarantined_adjustments gauge\n") ||
		!strings.Contains(text, "bedrock_guard_ledger_quarantined_adjustments 2\n") {
		t.Fatalf("expected bedrock_guard_ledger_quarantined_adjustments 2 in /metrics:\n%s", text)
	}
}
