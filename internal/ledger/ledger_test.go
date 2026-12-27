package ledger_test

import (
	"context"
	"testing"
	"time"

	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
)

func TestLedgerWindowRolloverSessionCapsAndIdempotentSettlement(t *testing.T) {
	now := time.Date(2026, 12, 27, 14, 30, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	cfg := config.DefaultConfig()
	ldg := ledger.NewMemory(cfg, clock)
	defer ldg.Close()

	lims := ledger.Limits{
		HourlyMicros:  10_000, // $0.01
		DailyMicros:   25_000, // $0.025
		SessionMicros: 8_000,  // $0.008 per session
	}

	// 1. Session cap exceeded
	if _, rej := ldg.Reserve(context.Background(), ledger.ReserveRequest{
		Scope:          "default",
		SessionID:      "sess-1",
		ReservedMicros: 9_000,
		Limits:         lims,
	}); rej == nil || rej.Window != "session" {
		t.Fatalf("expected session budget rejection, got %v", rej)
	}

	// 2. Reserve 7,000 -> commit 4,000 (and verify double-commit / rollback is a safe no-op)
	tk1, rej := ldg.Reserve(context.Background(), ledger.ReserveRequest{
		Scope:          "default",
		SessionID:      "sess-1",
		ReservedMicros: 7_000,
		Limits:         lims,
	})
	if rej != nil {
		t.Fatalf("unexpected rejection: %v", rej)
	}
	tk1.Commit(4_000, 1_500)
	tk1.Commit(99_000, 0) // Must be ignored (idempotent)
	tk1.Rollback()        // Must be ignored (idempotent)

	// Remaining hourly capacity is 10,000 - 4,000 = 6,000. Requesting 7,000 on sess-2 must hit hourly limit.
	if _, rej := ldg.Reserve(context.Background(), ledger.ReserveRequest{
		Scope:          "default",
		SessionID:      "sess-2",
		ReservedMicros: 7_000,
		Limits:         lims,
	}); rej == nil || rej.Window != "hourly" {
		t.Fatalf("expected hourly budget rejection, got %v", rej)
	}

	// Advance clock by 1 hour -> hourly bucket resets, daily bucket still holds 4,000!
	now = now.Add(1 * time.Hour)
	tk2, rej := ldg.Reserve(context.Background(), ledger.ReserveRequest{
		Scope:          "default",
		SessionID:      "sess-2",
		ReservedMicros: 7_000,
		Limits:         lims,
	})
	if rej != nil {
		t.Fatalf("expected reservation to pass after hour rollover, got %v", rej)
	}
	tk2.Rollback() // Releases all 7,000

	snap := ldg.Snapshot()
	if len(snap) != 1 || snap[0].HourlySpentUSD != 0 || snap[0].DailySpentUSD != 0.004 {
		t.Fatalf("unexpected snapshot after hour rollover & rollback: %+v", snap)
	}
}
