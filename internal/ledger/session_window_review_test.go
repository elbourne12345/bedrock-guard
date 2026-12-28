package ledger_test

import (
	"context"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"sync/atomic"
	"testing"
	"time"
)

func TestSessionWindowReview(t *testing.T) {
	for _, id := range []string{"plain", "team|h|live", "team|d|live", "team|h|2026-01-01T00"} {
		t.Run(id, func(t *testing.T) {
			d := newRetryWire("none")
			cfg := config.DefaultConfig()
			cfg.State.Backend = "dynamodb"
			cfg.State.Table = "review"
			cfg.State.JournalPath = t.TempDir() + "/journal"
			cfg.State.FlushIntervalMS = 60000
			var hour atomic.Int32
			m := ledger.NewWithDynamo(cfg, newWireSDKClient(d), func() time.Time { return time.Date(2026, 1, 1, int(hour.Load()), 0, 0, 0, time.UTC) })
			defer m.Close()
			ctx := context.Background()
			flush := func() {
				if e := m.FlushNow(ctx); e != nil {
					t.Fatal(e)
				}
			}
			req := ledger.ReserveRequest{Scope: "default", SessionID: id, ReservedMicros: 27, Limits: ledger.Limits{SessionMicros: 100}}
			tk, r := m.Reserve(ctx, req)
			if r != nil {
				t.Fatal(r)
			}
			if e := tk.Commit(27, 0); e != nil {
				t.Fatal(e)
			}
			flush()
			d.mu.Lock()
			d.rows["default|s|"+id] = 7
			d.mu.Unlock()
			flush()
			if got := m.MixedVersionConflicts(); got != 1 {
				t.Fatalf("detected %d conflicts", got)
			}
			for _, h := range []int32{0, 1, 24} {
				hour.Store(h)
				flush()
				if got := m.ActiveMixedVersionConflictKeys(); got != 1 {
					t.Errorf("hour %d: live session gauge=%d want 1", h, got)
				}
			}
			req.ReservedMicros = 90
			if _, r := m.Reserve(ctx, req); r == nil {
				t.Error("lost session floor")
			}
		})
	}
}

func TestSessionWindowDelimiterScopeAndReconciliation(t *testing.T) {
	// Verify explicit window-kind tracking even when both dynamic Scope and opaque SessionID contain
	// "|h|" / "|d|" markers, and verify a versioned session write reconciles the active session conflict.
	d := newRetryWire("none")
	client := newWireSDKClient(d)
	cfg := config.DefaultConfig()
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "review-delim-scope"
	cfg.State.JournalPath = t.TempDir() + "/journal"
	cfg.State.FlushIntervalMS = 60000
	var hour atomic.Int32
	m := ledger.NewWithDynamo(cfg, client, func() time.Time {
		return time.Date(2026, 1, 1, int(hour.Load()), 0, 0, 0, time.UTC)
	})
	defer func() { _ = m.Close() }()
	ctx := context.Background()

	scope := "org|h|2026-01-01T00"
	sessID := "sess|h|2026-01-01T00|d|2026-01-01"
	req := ledger.ReserveRequest{
		Scope:          scope,
		SessionID:      sessID,
		ReservedMicros: 30,
		Limits:         ledger.Limits{SessionMicros: 100},
	}
	tk, rej := m.Reserve(ctx, req)
	if rej != nil || tk == nil {
		t.Fatalf("reserve failed: %v", rej)
	}
	if err := tk.Commit(30, 0); err != nil {
		t.Fatal(err)
	}
	if err := m.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}

	sKey := scope + "|s|" + sessID
	d.mu.Lock()
	d.rows[sKey] = 8
	d.mu.Unlock()
	if err := m.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}
	if m.MixedVersionConflicts() != 1 || m.ActiveMixedVersionConflictKeys() != 1 {
		t.Fatalf("expected conflicts=1 active=1, got conflicts=%d active=%d",
			m.MixedVersionConflicts(), m.ActiveMixedVersionConflictKeys())
	}

	// Advancing +1h and +25h must NOT expire the live session conflict even though both scope and sessionID embed "|h|2026-01-01T00"!
	for _, h := range []int32{1, 25} {
		hour.Store(h)
		if err := m.FlushNow(ctx); err != nil {
			t.Fatal(err)
		}
		if got := m.ActiveMixedVersionConflictKeys(); got != 1 {
			t.Fatalf("hour %d: expected active session conflict=1, got %d", h, got)
		}
	}

	// Advancing rev on the session row reconciles the session floor (30 -> 9) and clears the active gauge!
	d.mu.Lock()
	d.rows[sKey] = 9
	d.revs[sKey]++
	d.mu.Unlock()
	if err := m.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}
	if m.ActiveMixedVersionConflictKeys() != 0 || m.MixedVersionConflicts() != 1 {
		t.Fatalf("after rev=2 session reconciliation: expected active=0 conflicts=1, got active=%d conflicts=%d",
			m.ActiveMixedVersionConflictKeys(), m.MixedVersionConflicts())
	}
	req.ReservedMicros = 85
	tk2, rej2 := m.Reserve(ctx, req)
	if rej2 != nil || tk2 == nil {
		t.Fatalf("expected Reserve(85) against reconciled session spend 9 to succeed, got %v", rej2)
	}
	_ = tk2.Rollback()
}
