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

type heldBalance struct {
	*reviewTransport
	hold          atomic.Bool
	read, release chan struct{}
}

func (d *heldBalance) Do(r *http.Request) (*http.Response, error) {
	res, e := d.reviewTransport.Do(r)
	if strings.HasSuffix(r.Header.Get("X-Amz-Target"), ".GetItem") && d.hold.Swap(false) {
		close(d.read)
		select {
		case <-d.release:
		case <-r.Context().Done():
		}
	}
	return res, e
}

func TestAsyncOrderReview(t *testing.T) {
	for _, mode := range []string{"control", "lateRead", "pendingRefund"} {
		t.Run(mode, func(t *testing.T) {
			d := &heldBalance{reviewTransport: &reviewTransport{retryWire: newRetryWire("none")}, read: make(chan struct{}), release: make(chan struct{})}
			client := dynamodb.New(dynamodb.Options{HTTPClient: d, Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""), Retryer: retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond)})
			cfg := config.DefaultConfig()
			cfg.State.Table = "review"
			cfg.State.Backend = "dynamodb"
			cfg.State.JournalPath = t.TempDir() + "/journal"
			cfg.State.FlushIntervalMS = 60000
			m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
			defer m.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			reserve := func(n int64) (*ledger.Ticket, *ledger.Rejection) {
				return m.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: n, Limits: ledger.Limits{HourlyMicros: 100}})
			}
			tk, r := reserve(20)
			if r != nil {
				t.Fatal(r)
			}
			if mode == "pendingRefund" {
				if e := m.FlushNow(ctx); e != nil {
					t.Fatal(e)
				}
			}
			if e := tk.Commit(7, 0); e != nil {
				t.Fatal(e)
			}
			if mode == "lateRead" {
				d.hold.Store(true)
				done := make(chan bool, 1)
				go func() { _, rej := reserve(95); done <- rej != nil }()
				select {
				case <-d.read:
				case <-ctx.Done():
					t.Fatal("no refresh")
				}
				e := m.FlushNow(ctx)
				close(d.release)
				if e != nil {
					t.Fatal(e)
				}
				if !<-done {
					t.Fatal("95 accepted")
				}
			} else if mode == "pendingRefund" {
				d.dropAllTxRsp.Store(true)
				d.blockReads.Store(true)
				if m.FlushNow(ctx) == nil {
					t.Fatal("no outage")
				}
				d.dropAllTxRsp.Store(false)
				d.blockReads.Store(false)
			} else if e := m.FlushNow(ctx); e != nil {
				t.Fatal(e)
			}
			next, rej := reserve(94)
			if rej == nil {
				if e := next.Commit(94, 0); e != nil {
					t.Fatal(e)
				}
				if e := m.FlushNow(ctx); e != nil {
					t.Fatal(e)
				}
				d.mu.Lock()
				defer d.mu.Unlock()
				t.Errorf("accepted 94 after 7 against hourly 100; rows=%v", d.rows)
			}
		})
	}
}

func TestAsyncLateReadDoesNotClearStaleReadFloor(t *testing.T) {
	d := &heldBalance{
		reviewTransport: &reviewTransport{retryWire: newRetryWire("none")},
		read:            make(chan struct{}),
		release:         make(chan struct{}),
	}
	client := dynamodb.New(dynamodb.Options{
		HTTPClient:  d,
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
	})
	cfg := config.DefaultConfig()
	cfg.State.Table = "review-floor-guard"
	cfg.State.Backend = "dynamodb"
	cfg.State.JournalPath = t.TempDir() + "/journal"
	cfg.State.FlushIntervalMS = 60000

	m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
	defer func() { _ = m.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	reserve := func(n int64) (*ledger.Ticket, *ledger.Rejection) {
		return m.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: n, Limits: ledger.Limits{HourlyMicros: 100}})
	}

	tk, r := reserve(20)
	if r != nil {
		t.Fatal(r)
	}
	if err := tk.Commit(7, 0); err != nil {
		t.Fatal(err)
	}

	// Hold pre-flush GetItem response (0) from concurrent Reserve(95)
	d.hold.Store(true)
	done := make(chan bool, 1)
	go func() {
		_, rej := reserve(95)
		done <- rej != nil
	}()
	select {
	case <-d.read:
	case <-ctx.Done():
		t.Fatal("timed out waiting for held GetItem")
	}

	// Now block GetItem reads and run FlushNow: +7 commits in DynamoDB, post-write GetItem fails,
	// establishing conservative floor = 7 and staleReadKeys = true.
	d.blockReads.Store(true)
	if err := m.FlushNow(ctx); err == nil {
		t.Fatal("expected FlushNow to surface post-write read failure")
	}

	// Release the old pre-flush HTTP 200 GetItem (0)! It MUST NOT clear staleReadKeys or overwrite floor = 7!
	close(d.release)
	if !<-done {
		t.Fatal("stale GetItem overwrote newer conservative floor and admitted 95")
	}

	// While reads remain down, FlushNow must still know staleReadKeys is unresolved, and 94 must still be rejected!
	if err := m.FlushNow(ctx); err == nil {
		t.Fatal("expected staleReadKeys to remain flagged after discarding stale GetItem")
	}
	if _, rej := reserve(94); rej == nil {
		t.Fatal("expected 94 rejected after 7 against cap 100")
	}

	// Restore reads and verify clean convergence to 7/7.
	d.blockReads.Store(false)
	if err := m.FlushNow(ctx); err != nil {
		t.Fatalf("expected clean convergence once reads restored, got %v", err)
	}
}

func TestAsyncUncertainRefundUnappliedAndRestartReconciliation(t *testing.T) {
	clock := func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }

	t.Run("unapplied_refund_withheld_during_read_outage_then_granted_once_on_op_check", func(t *testing.T) {
		d := &reviewTransport{retryWire: newRetryWire("none")}
		client := dynamodb.New(dynamodb.Options{
			HTTPClient:  d,
			Region:      "us-east-1",
			Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
			Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
		})
		cfg := config.DefaultConfig()
		cfg.State.Table = "review-unapplied-refund"
		cfg.State.Backend = "dynamodb"
		cfg.State.JournalPath = t.TempDir() + "/journal"
		cfg.State.FlushIntervalMS = 60000

		m := ledger.NewWithDynamo(cfg, client, clock)
		defer func() { _ = m.Close() }()
		ctx := context.Background()
		reserve := func(n int64) (*ledger.Ticket, *ledger.Rejection) {
			return m.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: n, Limits: ledger.Limits{HourlyMicros: 100}})
		}

		// Flush +20, settle to 7 (-13), then fail BOTH writes and reads so -13 does NOT land in DynamoDB (DynamoDB=20)
		// and its outcome is uncertain (Attempted=true).
		tk, r := reserve(20)
		if r != nil {
			t.Fatal(r)
		}
		if err := m.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
		if err := tk.Commit(7, 0); err != nil {
			t.Fatal(err)
		}
		d.blockTx.Store(true)
		d.blockReads.Store(true)
		if err := m.FlushNow(ctx); err == nil {
			t.Fatal("expected outage on FlushNow")
		}

		// While reads are still blocked, uncertain -13 refund MUST be withheld (20 + 85 = 105 > 100 rejected!).
		if _, rej := reserve(85); rej == nil {
			t.Fatal("expected uncertain refund to be withheld while reads are down")
		}

		// Restore reads while writes are STILL blocked: ConsistentRead GetItem("op#...") proves -13 never landed,
		// so effective spend is 20 - 13 = 7: 94 rejects (7+94=101), 93 succeeds (7+93=100)!
		d.blockReads.Store(false)
		if _, rej := reserve(94); rej == nil {
			t.Fatal("expected 94 rejected after 7 against 100")
		}
		tk93, rej := reserve(93)
		if rej != nil || tk93 == nil {
			t.Fatalf("expected 93 admitted once ConsistentRead proved -13 not yet in DynamoDB, got %v", rej)
		}
		_ = tk93.Commit(93, 0)
		d.blockTx.Store(false)
		if err := m.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
		d.mu.Lock()
		gotH := d.rows["default|h|2026-01-01T00"]
		d.mu.Unlock()
		if gotH != 100 {
			t.Fatalf("expected exact 100 hourly spend (7 + 93), got %d", gotH)
		}
	})

	t.Run("landed_refund_persisted_across_crash_never_double_counted_on_restart", func(t *testing.T) {
		d := &reviewTransport{retryWire: newRetryWire("none")}
		client := dynamodb.New(dynamodb.Options{
			HTTPClient:  d,
			Region:      "us-east-1",
			Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
			Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
		})
		cfg := config.DefaultConfig()
		cfg.State.Table = "review-restart-refund"
		cfg.State.Backend = "dynamodb"
		cfg.State.JournalPath = t.TempDir() + "/journal"
		cfg.State.FlushIntervalMS = 60000
		start := func() *ledger.MemoryLedger { return ledger.NewWithDynamo(cfg, client, clock) }

		m := start()
		ctx := context.Background()
		reserveOn := func(l *ledger.MemoryLedger, n int64) (*ledger.Ticket, *ledger.Rejection) {
			return l.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: n, Limits: ledger.Limits{HourlyMicros: 100}})
		}

		tk, r := reserveOn(m, 20)
		if r != nil {
			t.Fatal(r)
		}
		if err := m.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
		if err := tk.Commit(7, 0); err != nil {
			t.Fatal(err)
		}

		// Let -13 land in DynamoDB (DynamoDB=7) while dropping tx replies & blocking reads, and shut down during outage!
		d.dropAllTxRsp.Store(true)
		d.blockReads.Store(true)
		if err := m.Close(); err == nil {
			t.Fatal("expected Close failure during outage")
		}

		// Restart while BOTH writes and reads are still blocked (so journaled -13 stays unresolved in asyncBatches),
		// then restore connectivity and request 94 BEFORE next flush!
		d.dropAllTxRsp.Store(false)
		d.blockTx.Store(true)
		m2 := start()
		defer func() { _ = m2.Close() }()

		d.blockTx.Store(false)
		d.blockReads.Store(false)
		if _, rej := reserveOn(m2, 94); rej == nil {
			t.Fatal("expected restarted replica to reconcile op#<id> and reject 94 after 7 against 100")
		}
	})
}
