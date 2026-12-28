package ledger_test

import (
	"context"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"sync/atomic"
	"testing"
	"time"
)

func TestMixedOverlapReview(t *testing.T) {
	for _, mode := range []string{"sequential", "overlap", "rollover"} {
		t.Run(mode, func(t *testing.T) {
			d := &invertedReads{reviewTransport: &reviewTransport{retryWire: newRetryWire("none")}, before: make(chan struct{}), after: make(chan struct{}), send: make(chan struct{}), deliver: make(chan struct{})}
			client := dynamodb.New(dynamodb.Options{HTTPClient: d, Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""), Retryer: retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond)})
			cfg := config.DefaultConfig()
			cfg.State.Backend = "dynamodb"
			cfg.State.Table = "review"
			cfg.State.JournalPath = t.TempDir() + "/journal"
			cfg.State.FlushIntervalMS = 60000
			var hour atomic.Int32
			m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, int(hour.Load()), 0, 0, 0, time.UTC) })
			defer m.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			reserve := func(n int64) *ledger.Ticket {
				tk, _ := m.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: n, Limits: ledger.Limits{HourlyMicros: 100}})
				return tk
			}
			flush := func() {
				if e := m.FlushNow(ctx); e != nil {
					t.Fatal(e)
				}
			}
			const key = "default|h|2026-01-01T00"
			legacy := func(v int64) { d.mu.Lock(); d.rows[key] = v; d.mu.Unlock() }
			tk := reserve(27)
			if tk == nil {
				t.Fatal("setup")
			}
			if e := tk.Commit(27, 0); e != nil {
				t.Fatal(e)
			}
			flush()
			legacy(7)
			if mode == "rollover" {
				flush()
				if m.ActiveMixedVersionConflictKeys() != 1 {
					t.Fatal("missing conflict")
				}
				hour.Store(1)
				flush()
				if got := m.ActiveMixedVersionConflictKeys(); got != 0 {
					t.Errorf("active after rollover: %d", got)
				}
				return
			}
			if mode == "overlap" {
				d.armed.Store(true)
				one, two := make(chan *ledger.Ticket, 1), make(chan *ledger.Ticket, 1)
				go func() { one <- reserve(90) }()
				select {
				case <-d.before:
				case <-ctx.Done():
					t.Fatal("R1 missing")
				}
				go func() { two <- reserve(90) }()
				select {
				case <-d.after:
				case <-ctx.Done():
					t.Fatal("R2 missing")
				}
				close(d.deliver)
				if <-two != nil {
					t.Fatal("R2 admitted")
				}
				legacy(47)
				close(d.send)
				if <-one != nil {
					t.Fatal("R1 admitted")
				}
			} else {
				flush()
				legacy(47)
				flush()
			}
			if got := m.Snapshot()[0].HourlySpentUSD; got != 0.000047 {
				t.Errorf("floor %v want 0.000047", got)
			}
			if next := reserve(70); next != nil {
				if e := next.Commit(70, 0); e != nil {
					t.Fatal(e)
				}
				flush()
				d.mu.Lock()
				defer d.mu.Unlock()
				t.Errorf("admitted 70 after 47, final hourly=%d", d.rows[key])
			}
		})
	}
}

func TestMixedRolloverPreservesSessionJournalAndCounter(t *testing.T) {
	wire := newRetryWire("none")
	client := newWireSDKClient(wire)
	cfg := config.DefaultConfig()
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "review-rollover-preserve"
	cfg.State.JournalPath = t.TempDir() + "/journal"
	cfg.State.FlushIntervalMS = 60000
	var dayOffset atomic.Int32
	var hourOffset atomic.Int32
	m := ledger.NewWithDynamo(cfg, client, func() time.Time {
		return time.Date(2026, 1, 1+int(dayOffset.Load()), int(hourOffset.Load()), 0, 0, 0, time.UTC)
	})
	defer func() { _ = m.Close() }()
	ctx := context.Background()

	// Seed hourly, daily, and live session buckets at 30 micro-USD (rev=1).
	tk, rej := m.Reserve(ctx, ledger.ReserveRequest{
		Scope:          "default",
		SessionID:      "sess-live",
		ReservedMicros: 30,
		Limits:         ledger.Limits{HourlyMicros: 100, DailyMicros: 100, SessionMicros: 100},
	})
	if rej != nil || tk == nil {
		t.Fatalf("initial reserve failed: %v", rej)
	}
	if err := tk.Commit(30, 0); err != nil {
		t.Fatal(err)
	}
	if err := m.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}

	// Simulate legacy unversioned mutations across hourly, daily, and session buckets.
	wire.mu.Lock()
	wire.rows["default|h|2026-01-01T00"] = 10
	wire.rows["default|d|2026-01-01"] = 10
	wire.rows["default|s|sess-live"] = 10
	wire.mu.Unlock()
	if err := m.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}
	if m.ActiveMixedVersionConflictKeys() != 3 || m.MixedVersionConflicts() != 3 {
		t.Fatalf("expected 3 active conflict keys (h, d, s) and counter=3, got active=%d counter=%d",
			m.ActiveMixedVersionConflictKeys(), m.MixedVersionConflicts())
	}

	// Queue an un-flushed local journal settlement (+15) in hour 00 on a sibling scope BEFORE rolling the clock to hour 01,
	// so default|d|2026-01-01 stays untouched by versioned writes until day rollover.
	tkPending, rej := m.Reserve(ctx, ledger.ReserveRequest{
		Scope:          "batchscope",
		ReservedMicros: 15,
		Limits:         ledger.Limits{HourlyMicros: 100},
	})
	if rej != nil || tkPending == nil {
		t.Fatalf("pending reserve failed: %v", rej)
	}
	if err := tkPending.Commit(15, 0); err != nil {
		t.Fatal(err)
	}

	// 1. Advance clock by +1 hour (same day): hourly conflict retires (3 -> 2), while daily + live session remain active,
	// cumulative counter stays 3, and queued hour-00 delta (+15) still flushes cleanly to DynamoDB!
	hourOffset.Store(1)
	if got := m.ActiveMixedVersionConflictKeys(); got != 2 {
		t.Fatalf("expected immediate active gauge=2 (daily + session) on hour rollover before flush, got %d", got)
	}
	if err := m.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}
	if m.ActiveMixedVersionConflictKeys() != 2 || m.MixedVersionConflicts() != 3 {
		t.Fatalf("after hour rollover flush: expected active=2 (daily + session) and cumulative counter=3, got active=%d counter=%d",
			m.ActiveMixedVersionConflictKeys(), m.MixedVersionConflicts())
	}
	wire.mu.Lock()
	h00Spent := wire.rows["batchscope|h|2026-01-01T00"]
	wire.mu.Unlock()
	if h00Spent != 15 {
		t.Fatalf("expected pending hour-00 batch (+15) preserved across rollover, got %d", h00Spent)
	}

	// 2. Advance clock by +1 day: daily conflict also retires (2 -> 1), while live session conflict and cumulative counter remain!
	dayOffset.Store(1)
	if err := m.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}
	if m.ActiveMixedVersionConflictKeys() != 1 || m.MixedVersionConflicts() != 3 {
		t.Fatalf("after day rollover flush: expected active=1 (live session) and cumulative counter=3, got active=%d counter=%d",
			m.ActiveMixedVersionConflictKeys(), m.MixedVersionConflicts())
	}
}
