package ledger_test

import (
	"context"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"testing"
	"time"
)

func TestConflictPollReview(t *testing.T) {
	for _, mode := range []string{"charge", "refund"} {
		t.Run(mode, func(t *testing.T) {
			d := newRetryWire("none")
			cfg := config.DefaultConfig()
			cfg.State.Backend = "dynamodb"
			cfg.State.Table = "review"
			cfg.State.JournalPath = t.TempDir() + "/journal"
			cfg.State.FlushIntervalMS = 60000
			m := ledger.NewWithDynamo(cfg, newWireSDKClient(d), func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
			defer m.Close()
			flush := func() {
				if e := m.FlushNow(context.Background()); e != nil {
					t.Fatal(e)
				}
			}
			tk, r := reviewReserve(m, 27)
			if r != nil {
				t.Fatal(r)
			}
			if err := tk.Commit(27, 0); err != nil {
				t.Fatal(err)
			}
			flush()
			// Simulate exactly one legacy hourly mutation. No further writes.
			d.mu.Lock()
			key := "default|h|2026-01-01T00"
			if mode == "charge" {
				d.rows[key] += 20
			} else {
				d.rows[key] -= 20
			}
			d.mu.Unlock()
			flush()
			initial := m.MixedVersionConflicts()
			if initial != 1 || m.ActiveMixedVersionConflictKeys() != 1 {
				t.Fatalf("initial count %d, active %d", initial, m.ActiveMixedVersionConflictKeys())
			}
			for range 5 {
				flush()
			}
			if got := m.MixedVersionConflicts(); got != initial {
				t.Errorf("one legacy mutation, counter went from %d to %d across five read-only polls", initial, got)
			}
			if m.ActiveMixedVersionConflictKeys() != 1 {
				t.Error("active conflict cleared without revision change")
			}
			if _, r := reviewReserve(m, 90); r == nil {
				t.Error("lost conservative floor")
			}
		})
	}
}

func TestConflictPollMultiMutationAndReconciliation(t *testing.T) {
	d := newRetryWire("none")
	client := newWireSDKClient(d)
	cfg := config.DefaultConfig()
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "review"
	cfg.State.JournalPath = t.TempDir() + "/journal"
	cfg.State.FlushIntervalMS = 60000
	m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
	defer func() { _ = m.Close() }()
	ctx := context.Background()
	flush := func() {
		if err := m.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
	}

	tk, r := reviewReserve(m, 27)
	if r != nil {
		t.Fatal(r)
	}
	if err := tk.Commit(27, 0); err != nil {
		t.Fatal(err)
	}
	flush()

	// 1. Legacy refund #1: 27 -> 7 at fixed (epoch, rev=1).
	key := "default|h|2026-01-01T00"
	d.mu.Lock()
	d.rows[key] = 7
	d.mu.Unlock()
	flush()
	if m.MixedVersionConflicts() != 1 || m.ActiveMixedVersionConflictKeys() != 1 {
		t.Fatalf("after mutation #1: expected conflicts=1 active=1, got conflicts=%d active=%d",
			m.MixedVersionConflicts(), m.ActiveMixedVersionConflictKeys())
	}
	for range 5 {
		flush()
	}
	if m.MixedVersionConflicts() != 1 || m.ActiveMixedVersionConflictKeys() != 1 {
		t.Fatalf("after 5 read-only polls of mutation #1: expected conflicts=1 active=1, got conflicts=%d active=%d",
			m.MixedVersionConflicts(), m.ActiveMixedVersionConflictKeys())
	}

	// 2. Legacy mutation #2 on the same key: 7 -> 15 (still below retained floor 27) at fixed (epoch, rev=1).
	d.mu.Lock()
	d.rows[key] = 15
	d.mu.Unlock()
	flush()
	if m.MixedVersionConflicts() != 2 || m.ActiveMixedVersionConflictKeys() != 1 {
		t.Fatalf("after mutation #2: expected conflicts=2 active=1, got conflicts=%d active=%d",
			m.MixedVersionConflicts(), m.ActiveMixedVersionConflictKeys())
	}
	for range 5 {
		flush()
	}
	if m.MixedVersionConflicts() != 2 || m.ActiveMixedVersionConflictKeys() != 1 {
		t.Fatalf("after 5 read-only polls of mutation #2: expected conflicts=2 active=1, got conflicts=%d active=%d",
			m.MixedVersionConflicts(), m.ActiveMixedVersionConflictKeys())
	}
	if _, rej := m.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: 80, Limits: ledger.Limits{HourlyMicros: 100}}); rej == nil {
		t.Fatal("expected retained conservative floor 27 to reject 80 (27+80>100)")
	}

	// 3. Versioned write advances rev (1 -> 2) with spend = 16: active gauge returns to 0 while cumulative counter stays 2.
	d.mu.Lock()
	d.rows[key] = 16
	d.revs[key]++
	d.mu.Unlock()
	flush()
	if m.ActiveMixedVersionConflictKeys() != 0 {
		t.Fatalf("expected active conflict gauge 0 after rev=2 reconciliation, got %d", m.ActiveMixedVersionConflictKeys())
	}
	if m.MixedVersionConflicts() != 2 {
		t.Fatalf("expected cumulative conflict counter to remain 2 after reconciliation, got %d", m.MixedVersionConflicts())
	}
	tk80, rej := m.Reserve(ctx, ledger.ReserveRequest{Scope: "default", ReservedMicros: 80, Limits: ledger.Limits{HourlyMicros: 100}})
	if rej != nil || tk80 == nil {
		t.Fatalf("expected Reserve(80) to succeed against reconciled spend 16 (16+80=96<=100), got %v", rej)
	}
	_ = tk80.Rollback()
}
