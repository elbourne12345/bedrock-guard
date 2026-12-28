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
