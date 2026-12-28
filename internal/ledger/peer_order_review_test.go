package ledger_test

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
)

func TestPeerReadOrder(t *testing.T) {
	for _, hold := range []bool{false, true} {
		name := "control"
		if hold {
			name = "late"
		}
		t.Run(name, func(t *testing.T) {
			d := &heldBalance{reviewTransport: &reviewTransport{retryWire: newRetryWire("none")}, read: make(chan struct{}), release: make(chan struct{})}
			client := dynamodb.New(dynamodb.Options{HTTPClient: d, Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""), Retryer: retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond)})
			newReplica := func() *ledger.MemoryLedger {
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
			reserve := func(m *ledger.MemoryLedger, n int64) (*ledger.Ticket, *ledger.Rejection) {
				return m.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: n, Limits: ledger.Limits{HourlyMicros: 100}})
			}
			b := newReplica()
			first, rej := reserve(b, 20)
			if rej != nil {
				t.Fatal(rej)
			}
			flush := func(m *ledger.MemoryLedger) {
				if err := m.FlushNow(ctx); err != nil {
					t.Fatal(err)
				}
			}
			flush(b)
			a := newReplica()
			if err := first.Commit(7, 0); err != nil {
				t.Fatal(err)
			}
			flush(b)
			done := make(chan *ledger.Ticket, 1)
			if hold {
				d.hold.Store(true)
				go func() { tk, _ := reserve(a, 90); done <- tk }()
				select {
				case <-d.read:
				case <-ctx.Done():
					t.Fatal("refresh missing")
				}
			}
			second, r := reserve(b, 20)
			if r != nil {
				t.Fatal(r)
			}
			if err := second.Commit(20, 0); err != nil {
				t.Fatal(err)
			}
			flush(b)
			flush(a)
			if got := a.Snapshot()[0].HourlySpentUSD; got != 0.000027 {
				t.Fatalf("expected 27 micros before release, got %v", got)
			}
			if hold {
				close(d.release)
			} else {
				tk, _ := reserve(a, 90)
				done <- tk
			}
			if tk := <-done; tk != nil {
				if err := tk.Commit(90, 0); err != nil {
					t.Fatal(err)
				}
				flush(a)
				d.mu.Lock()
				defer d.mu.Unlock()
				t.Errorf("admitted 90 after observing 27 against 100: %v", d.rows)
			}
		})
	}
}

func TestPeerReadOrderOppositeArrivalAndGenuineLaterRefunds(t *testing.T) {
	t.Run("opposite_response_arrival_newer_delayed_read_publishes_27_over_earlier_7", func(t *testing.T) {
		// Opposite response arrival order: R1 (seq=1) reads 7 and finishes FIRST;
		// B commits +20 (27); R2 (seq=2) starts AFTER R1, reads 27, is HELD, and finishes SECOND.
		// R2 MUST publish 27 so A denies 90!
		d := &heldBalance{reviewTransport: &reviewTransport{retryWire: newRetryWire("none")}, read: make(chan struct{}), release: make(chan struct{})}
		client := dynamodb.New(dynamodb.Options{HTTPClient: d, Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""), Retryer: retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond)})
		newReplica := func() *ledger.MemoryLedger {
			cfg := config.DefaultConfig()
			cfg.State.Table = "review-opp-1"
			cfg.State.Backend = "dynamodb"
			cfg.State.JournalPath = t.TempDir() + "/journal"
			cfg.State.FlushIntervalMS = 60000
			m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
			t.Cleanup(func() { _ = m.Close() })
			return m
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		reserve := func(m *ledger.MemoryLedger, n int64) (*ledger.Ticket, *ledger.Rejection) {
			return m.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: n, Limits: ledger.Limits{HourlyMicros: 100}})
		}

		b := newReplica()
		first, rej := reserve(b, 20)
		if rej != nil {
			t.Fatal(rej)
		}
		if err := b.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
		a := newReplica()
		if err := first.Commit(7, 0); err != nil {
			t.Fatal(err)
		}
		if err := b.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}

		// R1 on A finishes FIRST and observes 7.
		if err := a.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
		if got := a.Snapshot()[0].HourlySpentUSD; got != 0.000007 {
			t.Fatalf("expected 7 micros after R1, got %v", got)
		}

		// B commits +20 (shared balance = 27).
		second, rej := reserve(b, 20)
		if rej != nil {
			t.Fatal(rej)
		}
		if err := second.Commit(20, 0); err != nil {
			t.Fatal(err)
		}
		if err := b.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}

		// R2 on A is HELD on the wire, then released (finishing SECOND).
		d.hold.Store(true)
		flushDone := make(chan error, 1)
		go func() { flushDone <- a.FlushNow(ctx) }()
		select {
		case <-d.read:
		case <-ctx.Done():
			t.Fatal("R2 refresh missing")
		}
		close(d.release)
		if err := <-flushDone; err != nil {
			t.Fatal(err)
		}
		if got := a.Snapshot()[0].HourlySpentUSD; got != 0.000027 {
			t.Fatalf("expected newer R2 response to publish 27 micros, got %v", got)
		}
		if tk, r := reserve(a, 90); r == nil || tk != nil {
			t.Fatalf("expected 90 denied after R2 published 27 against 100")
		}
	})

	t.Run("genuine_later_peer_refund_preserved_and_delayed_pre_refund_high_read_rejected", func(t *testing.T) {
		// B reserves & flushes 30. A starts with 30.
		// A requests 90 -> R1 (seq=1) reads pre-refund 30 and is HELD.
		// B settles 30 -> 7 (genuine later refund -23!) and flushes.
		// A refreshes via FlushNow (R2, seq=2) -> A's snapshot MUST drop from 30 to 7!
		// Release R1 (seq=1, val=30) -> stale higher balance 30 MUST be rejected, preserving 7 so A's 90 is admitted!
		d := &heldBalance{reviewTransport: &reviewTransport{retryWire: newRetryWire("none")}, read: make(chan struct{}), release: make(chan struct{})}
		client := dynamodb.New(dynamodb.Options{HTTPClient: d, Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""), Retryer: retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond)})
		newReplica := func() *ledger.MemoryLedger {
			cfg := config.DefaultConfig()
			cfg.State.Table = "review-opp-2"
			cfg.State.Backend = "dynamodb"
			cfg.State.JournalPath = t.TempDir() + "/journal"
			cfg.State.FlushIntervalMS = 60000
			m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
			t.Cleanup(func() { _ = m.Close() })
			return m
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		reserve := func(m *ledger.MemoryLedger, n int64) (*ledger.Ticket, *ledger.Rejection) {
			return m.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: n, Limits: ledger.Limits{HourlyMicros: 100}})
		}

		b := newReplica()
		first, rej := reserve(b, 30)
		if rej != nil {
			t.Fatal(rej)
		}
		if err := b.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
		a := newReplica()
		if got := a.Snapshot()[0].HourlySpentUSD; got != 0.000030 {
			t.Fatalf("expected initial 30 micros on A, got %v", got)
		}

		// Hold A's pre-rejection GetItem (reading pre-refund 30).
		d.hold.Store(true)
		done := make(chan *ledger.Ticket, 1)
		go func() {
			tk, _ := reserve(a, 90)
			done <- tk
		}()
		select {
		case <-d.read:
		case <-ctx.Done():
			t.Fatal("refresh missing")
		}

		// B settles 30 -> 7 (genuine later refund) and flushes; A refreshes via FlushNow (R2 reads 7).
		if err := first.Commit(7, 0); err != nil {
			t.Fatal(err)
		}
		if err := b.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
		if err := a.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
		if got := a.Snapshot()[0].HourlySpentUSD; got != 0.000007 {
			t.Fatalf("expected genuine later refund to lower A's snapshot to 7 micros, got %v", got)
		}

		// Release R1 (stale 30): A must reject stale 30, preserve 7, and admit the waiting 90 (7 + 90 = 97 <= 100)!
		close(d.release)
		tk := <-done
		if tk == nil {
			t.Fatal("expected waiting 90 admitted after genuine peer refund lowered spend to 7 (stale 30 must not overwrite 7)")
		}
		if err := tk.Commit(90, 0); err != nil {
			t.Fatal(err)
		}
		if err := a.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
		d.mu.Lock()
		gotH := d.rows["default|h|2026-01-01T00"]
		d.mu.Unlock()
		if gotH != 97 {
			t.Fatalf("expected exact 97 micros (7 + 90) in DynamoDB, got %d", gotH)
		}
	})
}
