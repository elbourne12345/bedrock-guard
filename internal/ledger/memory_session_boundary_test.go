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

func TestMemoryZeroBalanceRollbackReclamationAndInvariants(t *testing.T) {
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

	ctx := context.Background()
	lim := Limits{SessionMicros: 100}

	// 1. Exact peer reproduction via public API only: 16,384 Reserve(1)+Rollback() pairs leave 0 retained sessions,
	//    and advancing 1h admits a fresh SessionID cleanly instead of returning ErrSessionTableAtCapacity.
	m := NewMemory(config.DefaultConfig(), nowFn)
	for i := 0; i < maxMemoryCappedSessions; i++ {
		tk, rej := m.Reserve(ctx, ReserveRequest{
			Scope:          "default",
			SessionID:      fmt.Sprintf("rb-%05d", i),
			ReservedMicros: 1,
			Limits:         lim,
		})
		if rej != nil || tk == nil {
			t.Fatalf("Reserve %d failed: %v", i, rej)
		}
		if err := tk.Rollback(); err != nil {
			t.Fatalf("Rollback %d failed: %v", i, err)
		}
	}

	m.mu.Lock()
	if len(m.sessions) != 0 || len(m.activeTickets) != 0 {
		m.mu.Unlock()
		t.Fatalf("expected 0 retained sessions and 0 active tickets after 16,384 full rollbacks, got sessions=%d active=%d",
			len(m.sessions), len(m.activeTickets))
	}
	m.mu.Unlock()

	setNow(t0.Add(time.Hour))
	tkFresh, rejFresh := m.Reserve(ctx, ReserveRequest{
		Scope:          "default",
		SessionID:      "fresh-after-16384-rollbacks",
		ReservedMicros: 1,
		Limits:         lim,
	})
	if rejFresh != nil || tkFresh == nil {
		t.Fatalf("expected fresh session reservation after 16,384 rollbacks to succeed, got %+v", rejFresh)
	}
	if err := tkFresh.Rollback(); err != nil {
		t.Fatalf("fresh rollback failed: %v", err)
	}

	// 2. Commit(0, 0) (from both ReservedMicros=1 and ReservedMicros=0) also reclaims zero-balance sessions immediately.
	for idx, resMicros := range []int64{1, 0} {
		tkZero, rejZero := m.Reserve(ctx, ReserveRequest{
			Scope:          "default",
			SessionID:      fmt.Sprintf("commit-zero-%d", idx),
			ReservedMicros: resMicros,
			Limits:         lim,
		})
		if rejZero != nil || tkZero == nil {
			t.Fatalf("Reserve commit-zero-%d failed: %v", idx, rejZero)
		}
		if err := tkZero.Commit(0, 0); err != nil {
			t.Fatalf("Commit(0,0) %d failed: %v", idx, err)
		}
	}
	m.mu.Lock()
	if len(m.sessions) != 0 {
		m.mu.Unlock()
		t.Fatalf("expected 0 retained sessions after Commit(0,0), got %d", len(m.sessions))
	}
	m.mu.Unlock()

	// 3a. Overlapping tickets on one key (both rolled back): session remains protected until the LAST ticket settles, then reclaims.
	tkOv1, rej := m.Reserve(ctx, ReserveRequest{Scope: "default", SessionID: "overlap-rb", ReservedMicros: 10, Limits: lim})
	if rej != nil || tkOv1 == nil {
		t.Fatalf("overlap-rb tk1 failed: %v", rej)
	}
	tkOv2, rej := m.Reserve(ctx, ReserveRequest{Scope: "default", SessionID: "overlap-rb", ReservedMicros: 15, Limits: lim})
	if rej != nil || tkOv2 == nil {
		t.Fatalf("overlap-rb tk2 failed: %v", rej)
	}
	if err := tkOv1.Rollback(); err != nil {
		t.Fatalf("overlap-rb tk1 rollback failed: %v", err)
	}
	// While tkOv2 (15 reserved) is still active, 86 more (15 + 86 = 101 > 100) MUST reject!
	if _, overRej := m.Reserve(ctx, ReserveRequest{Scope: "default", SessionID: "overlap-rb", ReservedMicros: 86, Limits: lim}); overRej == nil || overRej.CurrentMicros != 15 {
		t.Fatalf("expected in-flight tkOv2 reservation (15) to remain protected after tkOv1 rollback, got %+v", overRej)
	}
	if err := tkOv2.Rollback(); err != nil {
		t.Fatalf("overlap-rb tk2 rollback failed: %v", err)
	}
	m.mu.Lock()
	_, overlapRBExists := m.sessions["default|s|overlap-rb"]
	m.mu.Unlock()
	if overlapRBExists {
		t.Fatalf("expected overlap-rb session to be reclaimed once last active ticket rolled back to zero")
	}

	// 3b. Overlapping tickets on one key where active ticket had ReservedMicros=0 (balance temporarily 0 while in-flight) and later commits positive spend!
	tkZeroRes1, rej := m.Reserve(ctx, ReserveRequest{Scope: "default", SessionID: "overlap-zero-res", ReservedMicros: 5, Limits: lim})
	if rej != nil || tkZeroRes1 == nil {
		t.Fatalf("overlap-zero-res tk1 failed: %v", rej)
	}
	tkZeroRes2, rej := m.Reserve(ctx, ReserveRequest{Scope: "default", SessionID: "overlap-zero-res", ReservedMicros: 0, Limits: lim})
	if rej != nil || tkZeroRes2 == nil {
		t.Fatalf("overlap-zero-res tk2 failed: %v", rej)
	}
	if err := tkZeroRes1.Rollback(); err != nil {
		t.Fatalf("overlap-zero-res tk1 rollback failed: %v", err)
	}
	// Balance is 0 while tkZeroRes2 is still active; committing 45 on tkZeroRes2 MUST preserve authoritative 45 balance!
	if err := tkZeroRes2.Commit(45, 0); err != nil {
		t.Fatalf("overlap-zero-res tk2 commit(45,0) failed: %v", err)
	}
	if _, overRej := m.Reserve(ctx, ReserveRequest{Scope: "default", SessionID: "overlap-zero-res", ReservedMicros: 56, Limits: lim}); overRej == nil || overRej.CurrentMicros != 45 {
		t.Fatalf("expected overlap-zero-res to retain committed 45 micros, got %+v", overRej)
	}

	// 4. Rollback on a previously charged key MUST keep the positive prior spend protected!
	tkCharged1, rej := m.Reserve(ctx, ReserveRequest{Scope: "default", SessionID: "charged-key", ReservedMicros: 20, Limits: lim})
	if rej != nil || tkCharged1 == nil {
		t.Fatalf("charged-key tk1 failed: %v", rej)
	}
	if err := tkCharged1.Commit(35, 0); err != nil {
		t.Fatalf("charged-key tk1 commit(35,0) failed: %v", err)
	}
	tkCharged2, rej := m.Reserve(ctx, ReserveRequest{Scope: "default", SessionID: "charged-key", ReservedMicros: 40, Limits: lim})
	if rej != nil || tkCharged2 == nil {
		t.Fatalf("charged-key tk2 failed: %v", rej)
	}
	if err := tkCharged2.Rollback(); err != nil {
		t.Fatalf("charged-key tk2 rollback failed: %v", err)
	}
	if _, overRej := m.Reserve(ctx, ReserveRequest{Scope: "default", SessionID: "charged-key", ReservedMicros: 66, Limits: lim}); overRej == nil || overRej.Uncertain || overRej.CurrentMicros != 35 {
		t.Fatalf("expected charged-key to preserve prior 35 micros after subsequent rollback, got %+v", overRej)
	}

	// 5. Cached full-table horizon invalidation: hold 16,384 in-flight tickets simultaneously so a 16,385th hits
	//    ErrSessionTableAtCapacity (caching cappedCapacityFullUntil), then Rollback ONE ticket and confirm a new ID is admitted immediately!
	mFull := NewMemory(config.DefaultConfig(), nowFn)
	inFlight := make([]*Ticket, maxMemoryCappedSessions)
	for i := 0; i < maxMemoryCappedSessions; i++ {
		tk, rej := mFull.Reserve(ctx, ReserveRequest{
			Scope:          "default",
			SessionID:      fmt.Sprintf("live-%05d", i),
			ReservedMicros: 1,
			Limits:         lim,
		})
		if rej != nil || tk == nil {
			t.Fatalf("mFull Reserve %d failed: %v", i, rej)
		}
		inFlight[i] = tk
	}
	if _, capRej := mFull.Reserve(ctx, ReserveRequest{
		Scope:          "default",
		SessionID:      "blocked-while-all-in-flight",
		ReservedMicros: 1,
		Limits:         lim,
	}); capRej == nil || !errors.Is(capRej, ErrSessionTableAtCapacity) {
		t.Fatalf("expected ErrSessionTableAtCapacity when 16,384 reservations are simultaneously in-flight, got %+v", capRej)
	}
	if err := inFlight[0].Rollback(); err != nil {
		t.Fatalf("rollback of inFlight[0] failed: %v", err)
	}
	tkAdmitted, rejAdmitted := mFull.Reserve(ctx, ReserveRequest{
		Scope:          "default",
		SessionID:      "admitted-after-single-rollback",
		ReservedMicros: 1,
		Limits:         lim,
	})
	if rejAdmitted != nil || tkAdmitted == nil {
		t.Fatalf("expected cached full-table state to invalidate on zero-balance rollback and admit fresh session, got %+v", rejAdmitted)
	}
	_ = tkAdmitted.Rollback()
	for i := 1; i < len(inFlight); i++ {
		_ = inFlight[i].Rollback()
	}
}
