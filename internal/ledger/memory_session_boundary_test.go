package ledger

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/elbourne12345/bedrock-guard/internal/config"
)

func TestMemoryCappedSessionAuthoritativeBalanceAtCapacityAndAmortizedPruning(t *testing.T) {
	cfg := config.DefaultConfig()
	var clockMu sync.Mutex
	t0 := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	curNow := t0
	setNow := func(ts time.Time) {
		clockMu.Lock()
		curNow = ts
		clockMu.Unlock()
	}
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curNow
	}

	m := NewMemory(cfg, nowFn)
	ctx := context.Background()

	// 1. Reserve and commit 100 micro-USD for session "old" with SessionMicros=100; confirm +1 is rejected.
	tkOld, rej := m.Reserve(ctx, ReserveRequest{
		Scope:          "default",
		SessionID:      "old",
		ReservedMicros: 100,
		Limits:         Limits{SessionMicros: 100},
	})
	if rej != nil || tkOld == nil {
		t.Fatalf("initial reserve for 'old' failed: %v", rej)
	}
	if err := tkOld.Commit(100, 0); err != nil {
		t.Fatalf("commit for 'old' failed: %v", err)
	}
	if _, rej := m.Reserve(ctx, ReserveRequest{
		Scope:          "default",
		SessionID:      "old",
		ReservedMicros: 1,
		Limits:         Limits{SessionMicros: 100},
	}); rej == nil || rej.Uncertain || rej.Window != "session" || rej.CurrentMicros != 100 {
		t.Fatalf("expected confirmed session budget rejection on 'old' before seeding, got %+v", rej)
	}

	// 2. Advance 1s and directly seed 16,384 newer settled session entries under m.mu (exact peer-review fixture:
	//    1 micro each, matching keyWindows and keyLastActive, no active tickets, no se.capped flag set).
	t1 := t0.Add(time.Second)
	setNow(t1)
	m.mu.Lock()
	for i := 0; i < maxMemoryCappedSessions; i++ {
		sid := fmt.Sprintf("seeded-%05d", i)
		pk := "default|s|" + sid
		m.sessions[pk] = &sessionEntry{micros: 1, updatedAt: t1}
		m.keyWindows[pk] = bucketKeyMeta{scope: "default", kind: 's', bucket: sid}
		m.keyLastActive[pk] = t1
	}
	m.mu.Unlock()

	// 3. Reserve another 1 for "old": MUST still reject on authoritative 100-micro balance (never pruned!).
	if _, rej := m.Reserve(ctx, ReserveRequest{
		Scope:          "default",
		SessionID:      "old",
		ReservedMicros: 1,
		Limits:         Limits{SessionMicros: 100},
	}); rej == nil || rej.Uncertain || rej.Window != "session" || rej.CurrentMicros != 100 {
		t.Fatalf("expected 'old' to retain authoritative 100-micro spend and reject +1 after 16,384 newer sessions, got %+v", rej)
	}

	m.mu.Lock()
	sweepsAfterFirst := m.pruneSweepCount
	sessionsBeforePressure := len(m.sessions)
	windowsBeforePressure := len(m.keyWindows)
	m.mu.Unlock()

	// 4. Verify existing under-budget capped sessions continue working under pressure with O(1) amortized pruning (0 extra sweeps!).
	for i := 0; i < 500; i++ {
		sid := fmt.Sprintf("seeded-%05d", i%250)
		tk, rej := m.Reserve(ctx, ReserveRequest{
			Scope:          "default",
			SessionID:      sid,
			ReservedMicros: 1,
			Limits:         Limits{SessionMicros: 100},
		})
		if rej != nil || tk == nil {
			t.Fatalf("expected existing capped session %q to succeed under pressure, got %v", sid, rej)
		}
		if err := tk.Commit(1, 0); err != nil {
			t.Fatalf("commit %q failed: %v", sid, err)
		}
	}

	// 5. Verify brand-new capped session IDs at capacity are rejected explicitly in O(1) without evicting existing sessions or polluting maps!
	for i := 0; i < 500; i++ {
		_, rej := m.Reserve(ctx, ReserveRequest{
			Scope:          "default",
			SessionID:      fmt.Sprintf("brand-new-%04d", i),
			ReservedMicros: 1,
			Limits:         Limits{SessionMicros: 100},
		})
		if rej == nil || !rej.Uncertain || rej.Window != "session" || !errors.Is(rej, ErrSessionTableAtCapacity) {
			t.Fatalf("expected explicit ErrSessionTableAtCapacity rejection for brand-new session %d, got %+v", i, rej)
		}
	}

	// Re-verify "old" STILL holds its 100-micro balance and 0 extra full-table prune sweeps ran across the 1,000 reservations!
	if _, rej := m.Reserve(ctx, ReserveRequest{
		Scope:          "default",
		SessionID:      "old",
		ReservedMicros: 1,
		Limits:         Limits{SessionMicros: 100},
	}); rej == nil || rej.Uncertain || rej.CurrentMicros != 100 {
		t.Fatalf("expected 'old' still rejected at 100 micros after 500 rejected new-session attempts, got %+v", rej)
	}

	m.mu.Lock()
	sweepsAfterThousand := m.pruneSweepCount
	sessionsAfterPressure := len(m.sessions)
	windowsAfterPressure := len(m.keyWindows)
	m.mu.Unlock()

	if sweepsAfterThousand != sweepsAfterFirst {
		t.Fatalf("expected 0 full-key prune sweeps across 1,000 steady/rejected calls above 2,048 keys, got %d -> %d",
			sweepsAfterFirst, sweepsAfterThousand)
	}
	if sessionsAfterPressure != sessionsBeforePressure || windowsAfterPressure != windowsBeforePressure {
		t.Fatalf("rejected capacity calls mutated map sizes: sessions %d -> %d, keyWindows %d -> %d",
			sessionsBeforePressure, sessionsAfterPressure, windowsBeforePressure, windowsAfterPressure)
	}

	// 6. Advance past 24h session window: expired capped sessions prune and brand-new session is admitted cleanly.
	setNow(t1.Add(24*time.Hour + time.Second))
	tkNew, rejNew := m.Reserve(ctx, ReserveRequest{
		Scope:          "default",
		SessionID:      "brand-new-after-expiry",
		ReservedMicros: 10,
		Limits:         Limits{SessionMicros: 100},
	})
	if rejNew != nil || tkNew == nil {
		t.Fatalf("expected brand-new capped session to succeed once 24h window expired, got %v", rejNew)
	}
	if err := tkNew.Commit(10, 0); err != nil {
		t.Fatalf("commit brand-new-after-expiry failed: %v", err)
	}
}
