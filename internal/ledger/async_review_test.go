package ledger_test

import (
	"context"
	"net/http"
	"os"
	"path/filepath"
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

func TestAsyncReview(t *testing.T) {
	for _, mode := range []string{"control", "restart", "readFailure"} {
		t.Run(mode, func(t *testing.T) {
			d := &reviewTransport{retryWire: newRetryWire("none")}
			client := dynamodb.New(dynamodb.Options{HTTPClient: d, Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""), Retryer: retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond)})
			cfg := config.DefaultConfig()
			cfg.State.Table = "review"
			cfg.State.Backend = "dynamodb"
			cfg.State.JournalPath = t.TempDir() + "/journal"
			cfg.State.FlushIntervalMS = 60000
			start := func() *ledger.MemoryLedger {
				return ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
			}
			m := start()
			defer func() { m.Close() }()
			charge := func(n int64) {
				tk, r := reviewReserve(m, 20)
				if r != nil {
					t.Fatal(r)
				}
				if err := tk.Commit(n, 0); err != nil {
					t.Fatal(err)
				}
			}
			ctx := context.Background()
			charge(7)
			if mode == "readFailure" {
				d.blockReads.Store(true)
				err := m.FlushNow(ctx)
				_, r := reviewReserve(m, 94)
				d.blockReads.Store(false)
				if err == nil {
					t.Errorf("expected post-write balance read failure to surface from FlushNow")
				}
				if r == nil {
					t.Errorf("accepted 94 after 7 against 100; flush error %v", err)
				}
				return
			}
			d.blockTx.Store(true)
			if m.FlushNow(ctx) == nil {
				t.Fatal("fault missed")
			}
			charge(10)
			if mode == "restart" {
				if m.Close() == nil {
					t.Fatal("fault missed on shutdown")
				}
				d.blockTx.Store(false)
				m = start()
			} else {
				d.blockTx.Store(false)
			}
			if err := m.FlushNow(ctx); err != nil {
				t.Fatal(err)
			}
			d.mu.Lock()
			defer d.mu.Unlock()
			h, v := d.rows["default|h|2026-01-01T00"], d.rows["default|d|2026-01-01"]
			if h != 17 || v != 17 {
				t.Errorf("hour/day %d/%d expected 17/17", h, v)
			}
		})
	}
}

func TestAsyncMultipleQueuedChargesAndRefundsAcrossRestart(t *testing.T) {
	d := &reviewTransport{retryWire: newRetryWire("none")}
	client := dynamodb.New(dynamodb.Options{
		HTTPClient:  d,
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
	})
	cfg := config.DefaultConfig()
	cfg.State.Table = "review-multi-queue"
	cfg.State.Backend = "dynamodb"
	cfg.State.JournalPath = t.TempDir() + "/journal"
	cfg.State.FlushIntervalMS = 60000
	clock := func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }
	start := func() *ledger.MemoryLedger { return ledger.NewWithDynamo(cfg, client, clock) }

	ctx := context.Background()
	m := start()
	defer func() { _ = m.Close() }()

	// 1. Reserve 30 while DynamoDB is healthy and flush +30 baseline to DynamoDB BEFORE settling!
	tk1, r := reviewReserve(m, 30)
	if r != nil {
		t.Fatal(r)
	}
	if err := m.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}

	// 2. Block writes; settle tk1 to 12 (Batch 1 = -18 refund) and flush (sealed & journaled, delivery fails).
	d.blockTx.Store(true)
	if err := tk1.Commit(12, 0); err != nil {
		t.Fatal(err)
	}
	if err := m.FlushNow(ctx); err == nil {
		t.Fatal("expected FlushNow failure on batch 1 (-18)")
	}

	// 3. Queue Batch 2 = +15 charge and flush while still blocked (sealed & journaled behind Batch 1).
	tk2, r := reviewReserve(m, 20)
	if r != nil {
		t.Fatal(r)
	}
	if err := tk2.Commit(15, 0); err != nil {
		t.Fatal(err)
	}
	if err := m.FlushNow(ctx); err == nil {
		t.Fatal("expected FlushNow failure on batch 2 (+15)")
	}

	// 4. Queue Batch 3: reserve 20, flush (+20), then settle to 14 (-6 refund on Close) across two restarts during outage!
	tk3, r := reviewReserve(m, 20)
	if r != nil {
		t.Fatal(r)
	}
	if err := m.FlushNow(ctx); err == nil {
		t.Fatal("expected FlushNow failure on batch 3 (+20)")
	}
	if err := tk3.Commit(14, 0); err != nil {
		t.Fatal(err)
	}
	// Close seals Batch 4 (-6 refund) while writes are still blocked!
	if err := m.Close(); err == nil {
		t.Fatal("expected Close() to report unresolved batches during outage")
	}

	// 5. Reopen WHILE writes are STILL blocked, add Batch 5 (+9 charge), and Close again while still blocked!
	m = start()
	tk4, r := reviewReserve(m, 15)
	if r != nil {
		t.Fatal(r)
	}
	if err := tk4.Commit(9, 0); err != nil {
		t.Fatal(err)
	}
	if err := m.Close(); err == nil {
		t.Fatal("expected second Close() during outage to report failure")
	}

	// 6. Restore writes and reopen: expect 30 - 18 + 15 + 20 - 6 + 9 = 50/50 across both windows!
	d.blockTx.Store(false)
	m = start()
	if err := m.FlushNow(ctx); err != nil {
		t.Fatalf("expected clean recovery after outage, got %v", err)
	}

	d.mu.Lock()
	h, v := d.rows["default|h|2026-01-01T00"], d.rows["default|d|2026-01-01"]
	d.mu.Unlock()
	if h != 50 || v != 50 {
		t.Fatalf("hour/day %d/%d, expected 50/50", h, v)
	}
}

func TestAsyncJournalWriteFailureSurfacedAndFailClosed(t *testing.T) {
	d := &reviewTransport{retryWire: newRetryWire("none")}
	client := dynamodb.New(dynamodb.Options{
		HTTPClient:  d,
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
	})
	cfg := config.DefaultConfig()
	cfg.State.Table = "review-async-bad-journal"
	cfg.State.Backend = "dynamodb"
	cfg.State.FlushIntervalMS = 60000
	// Point JournalPath at an existing directory so upsertJournalEntries deterministically fails.
	badJournalDir := filepath.Join(t.TempDir(), "not-a-regular-file")
	if err := os.MkdirAll(badJournalDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cfg.State.JournalPath = badJournalDir

	m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
	defer func() { _ = m.Close() }()
	ctx := context.Background()

	// 1. Even when DynamoDB is healthy, journal write failure is surfaced on FlushNow.
	tk1, r := reviewReserve(m, 20)
	if r != nil {
		t.Fatal(r)
	}
	if err := tk1.Commit(7, 0); err != nil {
		t.Fatal(err)
	}
	if err := m.FlushNow(ctx); err == nil || !strings.Contains(err.Error(), "journal") {
		t.Fatalf("expected FlushNow to surface journal write failure, got %v", err)
	}

	// 2. When BOTH DynamoDB writes and the journal fail, new capped admissions fail closed (Uncertain: true)
	// until DynamoDB recovers and commits the unpersisted batch.
	d.blockTx.Store(true)
	tk2, r := reviewReserve(m, 20)
	if r != nil {
		t.Fatal(r)
	}
	if err := tk2.Commit(10, 0); err != nil {
		t.Fatal(err)
	}
	if err := m.FlushNow(ctx); err == nil {
		t.Fatal("expected combined journal + DynamoDB failure")
	}
	if _, rej := reviewReserve(m, 10); rej == nil || !rej.Uncertain {
		t.Fatalf("expected fail-closed Uncertain rejection while unpersisted async batch is unreconciled, got %+v", rej)
	}

	// Once DynamoDB recovers, FlushNow delivers the unpersisted batch (0 new batches to persist) and unblocks admissions at 17/17.
	d.blockTx.Store(false)
	if err := m.FlushNow(ctx); err != nil {
		// Note: batch was still unpersisted before delivery, so upsertJournalEntries fails once more while delivery succeeds
		// and clears unpersistedKeys! A follow-up FlushNow with 0 remaining batches returns nil.
		if err2 := m.FlushNow(ctx); err2 != nil {
			t.Fatalf("expected clean convergence once in-memory batch delivered, got %v (prior %v)", err2, err)
		}
	}
	tk3, rej := reviewReserve(m, 83)
	if rej != nil || tk3 == nil {
		t.Fatalf("expected Reserve(83) to succeed after reconciliation (17+83=100), got %v", rej)
	}
	_ = tk3.Rollback()
}

type txCountingTransport struct {
	*reviewTransport
	txCalls atomic.Int64
}

func (c *txCountingTransport) Do(r *http.Request) (*http.Response, error) {
	if strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".TransactWriteItems") {
		c.txCalls.Add(1)
	}
	return c.reviewTransport.Do(r)
}

func TestAsyncReadFailureSurfacesErrorWithoutReplayingWrite(t *testing.T) {
	base := &reviewTransport{retryWire: newRetryWire("none")}
	counter := &txCountingTransport{reviewTransport: base}
	client := dynamodb.New(dynamodb.Options{
		HTTPClient:  counter,
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
	})
	cfg := config.DefaultConfig()
	cfg.State.Table = "review-no-replay"
	cfg.State.Backend = "dynamodb"
	cfg.State.JournalPath = t.TempDir() + "/journal"
	cfg.State.FlushIntervalMS = 60000

	m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
	defer func() { _ = m.Close() }()
	ctx := context.Background()

	// Reserve 20, flush +20 while reads are UP so remoteSynced = 20.
	tk, r := reviewReserve(m, 20)
	if r != nil {
		t.Fatal(r)
	}
	if err := m.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}

	// Now block GetItem reads and settle tk to 7 (-13 refund):
	// Write (-13) succeeds (DynamoDB = 7), post-write GetItem fails!
	base.blockReads.Store(true)
	if err := tk.Commit(7, 0); err != nil {
		t.Fatal(err)
	}
	if err := m.FlushNow(ctx); err == nil {
		t.Fatal("expected FlushNow to surface post-write GetItem failure")
	}
	txAfterCommit := counter.txCalls.Load()

	// Conservative local floor (20 while refund read is unverified) rejects 81 (20 + 81 > 100)!
	if _, rej := reviewReserve(m, 81); rej == nil {
		t.Fatal("expected conservative floor 20 to reject 81 while post-refund GetItem is down")
	}

	// Calling FlushNow again while reads are still down continues to surface the read error WITHOUT replaying TransactWriteItems!
	if err := m.FlushNow(ctx); err == nil {
		t.Fatal("expected repeated FlushNow during read outage to continue surfacing read error")
	}
	if got := counter.txCalls.Load(); got != txAfterCommit {
		t.Fatalf("expected 0 replayed TransactWriteItems calls, got %d -> %d", txAfterCommit, got)
	}

	// Restore reads: FlushNow reconciles via GetItem (observing 7/7) with ZERO TransactWriteItems replays!
	base.blockReads.Store(false)
	if err := m.FlushNow(ctx); err != nil {
		t.Fatalf("expected FlushNow to clear once GetItem recovers, got %v", err)
	}
	if got := counter.txCalls.Load(); got != txAfterCommit {
		t.Fatalf("expected 0 replayed TransactWriteItems calls on read recovery, got %d -> %d", txAfterCommit, got)
	}

	// Now authoritative balance is 7/7: Reserve(93) fits (7+93=100), Reserve(1) more rejects!
	tk93, rej := reviewReserve(m, 93)
	if rej != nil || tk93 == nil {
		t.Fatalf("expected Reserve(93) to succeed once GetItem reconciled 7/7, got %v", rej)
	}
	_ = tk93.Rollback()

	base.mu.Lock()
	h, v := base.rows["default|h|2026-01-01T00"], base.rows["default|d|2026-01-01"]
	base.mu.Unlock()
	if h != 7 || v != 7 {
		t.Fatalf("hour/day %d/%d, expected 7/7", h, v)
	}
}
