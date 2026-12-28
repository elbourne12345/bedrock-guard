package ledger_test

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
)

type invertedReads struct {
	*reviewTransport
	armed                        atomic.Bool
	count                        atomic.Int32
	before, after, send, deliver chan struct{}
}

func (d *invertedReads) Do(r *http.Request) (*http.Response, error) {
	if !d.armed.Load() || !strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".GetItem") {
		return d.reviewTransport.Do(r)
	}
	switch d.count.Add(1) {
	case 1:
		close(d.before)
		select {
		case <-d.send:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	case 2:
		res, err := d.reviewTransport.Do(r)
		close(d.after)
		select {
		case <-d.deliver:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
		return res, err
	}
	return d.reviewTransport.Do(r)
}

func TestPeerReadInversion(t *testing.T) {
	for _, mode := range []string{"control", "inverted"} {
		t.Run(mode, func(t *testing.T) {
			shared := &reviewTransport{retryWire: newRetryWire("none")}
			d := &invertedReads{reviewTransport: shared, before: make(chan struct{}), after: make(chan struct{}), send: make(chan struct{}), deliver: make(chan struct{})}
			replica := func(w dynamodb.HTTPClient) *ledger.MemoryLedger {
				client := dynamodb.New(dynamodb.Options{HTTPClient: w, Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""), Retryer: retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond)})
				cfg := config.DefaultConfig()
				cfg.State.Table = "review"
				cfg.State.Backend = "dynamodb"
				cfg.State.JournalPath = t.TempDir() + "/journal"
				cfg.State.FlushIntervalMS = 60000
				m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
				t.Cleanup(func() { m.Close() })
				return m
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			reserve := func(m *ledger.MemoryLedger, n int64) *ledger.Ticket {
				tk, _ := m.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: n, Limits: ledger.Limits{HourlyMicros: 100}})
				return tk
			}
			flush := func(m *ledger.MemoryLedger) {
				if e := m.FlushNow(ctx); e != nil {
					t.Fatal(e)
				}
			}
			b := replica(shared)
			first := reserve(b, 20)
			if first == nil {
				t.Fatal("setup")
			}
			flush(b)
			a := replica(d)
			if e := first.Commit(7, 0); e != nil {
				t.Fatal(e)
			}
			flush(b)
			d.armed.Store(true)
			one, two := make(chan *ledger.Ticket, 1), make(chan *ledger.Ticket, 1)
			go func() { one <- reserve(a, 90) }()
			select {
			case <-d.before:
			case <-ctx.Done():
				t.Fatal("R1 missing")
			}
			add := func() {
				tk := reserve(b, 20)
				if tk == nil {
					t.Fatal("peer rejected")
				}
				if e := tk.Commit(20, 0); e != nil {
					t.Fatal(e)
				}
				flush(b)
			}
			if mode == "control" {
				add()
			}
			go func() { two <- reserve(a, 90) }()
			select {
			case <-d.after:
			case <-ctx.Done():
				t.Fatal("R2 missing")
			}
			if mode == "inverted" {
				add()
			}
			close(d.send)
			if <-one != nil || a.Snapshot()[0].HourlySpentUSD != 0.000027 {
				t.Fatal("R1 did not publish 27")
			}
			close(d.deliver)
			if tk := <-two; tk != nil {
				if e := tk.Commit(90, 0); e != nil {
					t.Fatal(e)
				}
				flush(a)
				shared.mu.Lock()
				defer shared.mu.Unlock()
				t.Errorf("accepted 90 after observing 27 against 100: %v", shared.rows)
			}
		})
	}
}

func TestPeerReadInversionPreservesNewerRefundAndEpochRollover(t *testing.T) {
	t.Run("inverted_pre_refund_high_read_rejected_preserving_newer_peer_refund", func(t *testing.T) {
		// B reserves & flushes 30 (rev=1). A starts with 30 (rev=1).
		// On A, R1 is held BEFORE reaching table; R2 hits table FIRST reading (30, rev=1) and its response is held.
		// B refunds 30 -> 7 (rev=2).
		// Release R1: R1 hits table SECOND, reads (7, rev=2), publishes 7, and admits 40 (7+40=47 <= 100)!
		// Release R2: R2 arrives with (30, rev=1) and higher client readSeq, MUST be rejected because rev 1 < rev 2,
		// so Request 2 for 50 ALSO fits against 7 + 40 = 47 (47 + 50 = 97 <= 100, whereas stale 30 + 40 + 50 = 120 > 100 would reject)!
		shared := &reviewTransport{retryWire: newRetryWire("none")}
		d := &invertedReads{
			reviewTransport: shared,
			before:          make(chan struct{}),
			after:           make(chan struct{}),
			send:            make(chan struct{}),
			deliver:         make(chan struct{}),
		}
		replica := func(w dynamodb.HTTPClient) *ledger.MemoryLedger {
			client := dynamodb.New(dynamodb.Options{
				HTTPClient:  w,
				Region:      "us-east-1",
				Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
				Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
			})
			cfg := config.DefaultConfig()
			cfg.State.Table = "review-inv-refund"
			cfg.State.Backend = "dynamodb"
			cfg.State.JournalPath = t.TempDir() + "/journal"
			cfg.State.FlushIntervalMS = 60000
			m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
			t.Cleanup(func() { _ = m.Close() })
			return m
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		reserve := func(m *ledger.MemoryLedger, n int64) *ledger.Ticket {
			tk, _ := m.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: n, Limits: ledger.Limits{HourlyMicros: 100}})
			return tk
		}

		b := replica(shared)
		first := reserve(b, 30)
		if first == nil {
			t.Fatal("setup failed")
		}
		if err := b.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
		a := replica(d)
		d.armed.Store(true)

		r1Ch, r2Ch := make(chan *ledger.Ticket, 1), make(chan *ledger.Ticket, 1)
		go func() { r1Ch <- reserve(a, 75) }() // 30 + 75 = 105 > 100 -> triggers R1
		select {
		case <-d.before:
		case <-ctx.Done():
			t.Fatal("R1 missing")
		}

		go func() { r2Ch <- reserve(a, 75) }() // 30 + 75 = 105 > 100 -> triggers R2 (reads 30, rev=1)
		select {
		case <-d.after:
		case <-ctx.Done():
			t.Fatal("R2 missing")
		}

		// Now B refunds 30 -> 7 (rev=2)!
		if err := first.Commit(7, 0); err != nil {
			t.Fatal(err)
		}
		if err := b.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}

		// Release R1: reads (7, rev=2), publishes 7, admits 75 (7 + 75 = 82 <= 100)!
		close(d.send)
		tk1 := <-r1Ch
		if tk1 == nil {
			t.Fatal("expected R1 to observe newer refund (7, rev=2) and admit 75")
		}
		// Settle tk1 to 10 (local pendingDelta = +10, so effective spend at rev=2 is 7 + 10 = 17; if stale 30 overwrote 7, it would be 30 + 10 = 40!).
		if err := tk1.Commit(10, 0); err != nil {
			t.Fatal(err)
		}

		// Release R2 (stale 30, rev=1): MUST be rejected because rev 1 < rev 2!
		// Therefore Request 2 for 75 sees 7 + 10 = 17 -> 17 + 75 = 92 <= 100 and SUCCEEDS (whereas stale 30 + 10 + 75 = 115 > 100 would fail!).
		close(d.deliver)
		tk2 := <-r2Ch
		if tk2 == nil {
			t.Fatal("stale inverted R2 (30, rev=1) overwrote newer refund (7, rev=2) and falsely denied Request 2")
		}
		_ = tk2.Commit(75, 0)
		if err := a.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
		shared.mu.Lock()
		gotH := shared.rows["default|h|2026-01-01T00"]
		shared.mu.Unlock()
		if gotH != 92 {
			t.Fatalf("expected 7 + 10 + 75 = 92 micros, got %d", gotH)
		}
	})

	t.Run("epoch_rollover_adopts_new_epoch_and_rejects_retired_epoch", func(t *testing.T) {
		shared := &reviewTransport{retryWire: newRetryWire("none")}
		d := &invertedReads{
			reviewTransport: shared,
			before:          make(chan struct{}),
			after:           make(chan struct{}),
			send:            make(chan struct{}),
			deliver:         make(chan struct{}),
		}
		replica := func(w dynamodb.HTTPClient) *ledger.MemoryLedger {
			client := dynamodb.New(dynamodb.Options{
				HTTPClient:  w,
				Region:      "us-east-1",
				Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
				Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
			})
			cfg := config.DefaultConfig()
			cfg.State.Table = "review-epoch-roll"
			cfg.State.Backend = "dynamodb"
			cfg.State.JournalPath = t.TempDir() + "/journal"
			cfg.State.FlushIntervalMS = 60000
			m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
			t.Cleanup(func() { _ = m.Close() })
			return m
		}

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		reserve := func(m *ledger.MemoryLedger, n int64) *ledger.Ticket {
			tk, _ := m.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: n, Limits: ledger.Limits{HourlyMicros: 100}})
			return tk
		}

		// Epoch 1 reaches rev=2 with spend=15.
		b := replica(shared)
		tk := reserve(b, 20)
		_ = b.FlushNow(ctx)
		a := replica(d)
		_ = tk.Commit(15, 0)
		_ = b.FlushNow(ctx)

		d.armed.Store(true)
		r1Ch, r2Ch := make(chan *ledger.Ticket, 1), make(chan *ledger.Ticket, 1)
		go func() { r1Ch <- reserve(a, 90) }()
		<-d.before

		// R2 reads Epoch 1 (spent=15, rev=2) and is held.
		go func() { r2Ch <- reserve(a, 90) }()
		<-d.after

		// Simulate TTL expiry / table row recreation under a brand-new epoch with rev=1 and spent=35!
		shared.mu.Lock()
		delete(shared.rows, "default|h|2026-01-01T00")
		delete(shared.revs, "default|h|2026-01-01T00")
		delete(shared.epochs, "default|h|2026-01-01T00")
		shared.mu.Unlock()

		tkNew := reserve(b, 35)
		_ = tkNew.Commit(35, 0)
		_ = b.FlushNow(ctx)

		// Release R1: reads new Epoch 2 (spent=35, rev=1), retires Epoch 1, denies 90 (35+90 > 100)!
		close(d.send)
		if <-r1Ch != nil || a.Snapshot()[0].HourlySpentUSD != 0.000035 {
			t.Fatalf("expected R1 to adopt new epoch at 35 micros, got %v", a.Snapshot()[0].HourlySpentUSD)
		}

		// Release R2 (carrying retired Epoch 1 with higher rev=2 and lower spent=15): MUST be rejected!
		close(d.deliver)
		if tk2 := <-r2Ch; tk2 != nil {
			t.Fatalf("retired Epoch 1 read (rev=2, spent=15) resurrected over newer Epoch 2 (rev=1, spent=35)")
		}
	})
}
