package ledger_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
)

type countingDynamoTable struct {
	*mockDynamoTable
	mu          sync.Mutex
	getByKey    map[string]int
	sessionGets int
}

func newCountingDynamoTable() *countingDynamoTable {
	return &countingDynamoTable{
		mockDynamoTable: newMockDynamoTable(),
		getByKey:        make(map[string]int),
	}
}

func (c *countingDynamoTable) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if pkAttr, ok := in.Key["pk"].(*types.AttributeValueMemberS); ok {
		c.mu.Lock()
		c.getByKey[pkAttr.Value]++
		if strings.Contains(pkAttr.Value, "|s|") {
			c.sessionGets++
		}
		c.mu.Unlock()
	}
	return c.mockDynamoTable.GetItem(ctx, in, opts...)
}

func (c *countingDynamoTable) resetGetCounts() {
	c.mu.Lock()
	c.getByKey = make(map[string]int)
	c.sessionGets = 0
	c.mu.Unlock()
}

func (c *countingDynamoTable) sessionGetCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessionGets
}

func TestAsyncDynamoUncappedSessionsDoNotPollAndPruneCleanly(t *testing.T) {
	db := newCountingDynamoTable()
	cfg := config.DefaultConfig()
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "test-uncapped-session-pruning"
	cfg.State.JournalPath = t.TempDir() + "/journal.json"
	cfg.State.FlushIntervalMS = 60000 // manual FlushNow control

	var clockMu sync.Mutex
	curNow := time.Date(2026, 12, 30, 22, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curNow
	}

	m := ledger.NewWithDynamo(cfg, db, nowFn)
	defer func() { _ = m.Close() }()
	ctx := context.Background()

	// Issue 5,000 unique uncapped session reservations (mirroring headerless boto3/SDK traffic where
	// each unique prompt derives default|s|conv-<sha256> while SessionUSD == 0).
	const totalReqs = 5000
	for i := 0; i < totalReqs; i++ {
		sessID := fmt.Sprintf("conv-%06d", i)
		tk, rej := m.Reserve(ctx, ledger.ReserveRequest{
			Scope:          "default",
			SessionID:      sessID,
			ReservedMicros: 30,
			Limits: ledger.Limits{
				HourlyMicros:  50_000_000,
				DailyMicros:   200_000_000,
				SessionMicros: 0, // uncapped session
			},
		})
		if rej != nil || tk == nil {
			t.Fatalf("Reserve %d failed: %v", i, rej)
		}
		if err := tk.Commit(25, 0); err != nil {
			t.Fatalf("Commit %d failed: %v", i, err)
		}
	}

	if err := m.FlushNow(ctx); err != nil {
		t.Fatalf("FlushNow after %d uncapped sessions failed: %v", totalReqs, err)
	}

	// Verify exact DynamoDB durability on hourly, daily, and individual session rows.
	if got := db.balance("default|h|2026-12-30T22"); got != totalReqs*25 {
		t.Fatalf("expected hourly balance %d, got %d", totalReqs*25, got)
	}
	if got := db.balance("default|s|conv-000042"); got != 25 {
		t.Fatalf("expected session conv-000042 balance 25 in DynamoDB, got %d", got)
	}

	// Verify all quiescent uncapped session keys were pruned from MemoryLedger maps.
	tracked, windows, remoteSynced, keyLocks, activeTickets := m.DebugStatsForTest()
	if tracked != 2 || windows != 2 || remoteSynced != 2 || keyLocks != 0 || activeTickets != 0 {
		t.Fatalf("expected O(1) quiescent map footprint (2 time-window keys, 0 locks/tickets), got tracked=%d windows=%d remoteSynced=%d keyLocks=%d activeTickets=%d",
			tracked, windows, remoteSynced, keyLocks, activeTickets)
	}

	// Verify background polling issues ZERO GetItem calls for uncapped session keys.
	db.resetGetCounts()
	for cycle := 0; cycle < 3; cycle++ {
		if err := m.FlushNow(ctx); err != nil {
			t.Fatalf("background FlushNow cycle %d failed: %v", cycle, err)
		}
	}
	if sGets := db.sessionGetCount(); sGets != 0 {
		t.Fatalf("expected 0 background GetItem polls for uncapped session keys, got %d", sGets)
	}

	// Verify SIGHUP enabling SessionUSD > 0 re-seeds the pruned session's durable DynamoDB spend (25 micros) on demand!
	m.ReloadScopes(map[string]config.ScopeConfig{
		"default": {
			HourlyUSD:  50.0,
			DailyUSD:   200.0,
			SessionUSD: 0.000100, // 100 micro-USD cap
		},
	})
	// Reserving 80 micro-USD on conv-000042 (25 + 80 = 105 > 100) MUST reject after re-seeding 25 from DynamoDB!
	if _, rej := m.Reserve(ctx, ledger.ReserveRequest{
		Scope:          "default",
		SessionID:      "conv-000042",
		ReservedMicros: 80,
		Limits: ledger.Limits{
			HourlyMicros:  50_000_000,
			DailyMicros:   200_000_000,
			SessionMicros: 100,
		},
	}); rej == nil || rej.Window != "session" {
		t.Fatalf("expected session cap rejection after re-seeding 25 micros from DynamoDB, got %v", rej)
	}

	// Reserving 70 micro-USD on conv-000042 (25 + 70 = 95 <= 100) MUST succeed!
	tkAllowed, rejAllowed := m.Reserve(ctx, ledger.ReserveRequest{
		Scope:          "default",
		SessionID:      "conv-000042",
		ReservedMicros: 70,
		Limits: ledger.Limits{
			HourlyMicros:  50_000_000,
			DailyMicros:   200_000_000,
			SessionMicros: 100,
		},
	})
	if rejAllowed != nil || tkAllowed == nil {
		t.Fatalf("expected 70-micro reserve under 100-micro session cap (prior 25) to succeed, got %v", rejAllowed)
	}
	_ = tkAllowed.Rollback()

	// Advance clock across hour boundary and flush: expired hour key 2026-12-30T22 must also prune cleanly!
	clockMu.Lock()
	curNow = curNow.Add(65 * time.Minute)
	clockMu.Unlock()
	if err := m.FlushNow(ctx); err != nil {
		t.Fatalf("post-hour-rollover FlushNow failed: %v", err)
	}
}

func TestAsyncDynamoCappedSessionLRUBoundsCacheAndReSeedsOnDemand(t *testing.T) {
	db := newCountingDynamoTable()
	cfg := config.DefaultConfig()
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "test-capped-session-lru"
	cfg.State.JournalPath = t.TempDir() + "/journal.json"
	cfg.State.FlushIntervalMS = 60000

	var clockMu sync.Mutex
	curNow := time.Date(2026, 12, 30, 23, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curNow
	}

	m := ledger.NewWithDynamo(cfg, db, nowFn)
	defer func() { _ = m.Close() }()
	ctx := context.Background()

	m.ReloadScopes(map[string]config.ScopeConfig{
		"default": {
			HourlyUSD:  50.0,
			DailyUSD:   200.0,
			SessionUSD: 0.000100, // 100 micro-USD cap
		},
	})

	for i := 0; i < 320; i++ {
		clockMu.Lock()
		curNow = curNow.Add(10 * time.Millisecond)
		clockMu.Unlock()
		tk, rej := m.Reserve(ctx, ledger.ReserveRequest{
			Scope:          "default",
			SessionID:      fmt.Sprintf("capped-%04d", i),
			ReservedMicros: 40,
			Limits: ledger.Limits{
				HourlyMicros:  50_000_000,
				DailyMicros:   200_000_000,
				SessionMicros: 100,
			},
		})
		if rej != nil || tk == nil {
			t.Fatalf("Reserve capped-%04d failed: %v", i, rej)
		}
		if err := tk.Commit(40, 0); err != nil {
			t.Fatalf("Commit capped-%04d failed: %v", i, err)
		}
	}

	// Advance +2 minutes past the 60s seeding grace window and flush.
	clockMu.Lock()
	curNow = curNow.Add(2 * time.Minute)
	clockMu.Unlock()
	if err := m.FlushNow(ctx); err != nil {
		t.Fatalf("FlushNow failed: %v", err)
	}

	tracked, windows, _, _, _ := m.DebugStatsForTest()
	if tracked > 258 || windows > 258 {
		t.Fatalf("expected capped session cache bounded to <= 258 keys (256 sessions + h + d), got tracked=%d windows=%d", tracked, windows)
	}

	// Evicted oldest session capped-0000 spent 40 micros in DynamoDB; reserving 70 (40+70=110 > 100) must re-seed and reject!
	if _, rej := m.Reserve(ctx, ledger.ReserveRequest{
		Scope:          "default",
		SessionID:      "capped-0000",
		ReservedMicros: 70,
		Limits: ledger.Limits{
			HourlyMicros:  50_000_000,
			DailyMicros:   200_000_000,
			SessionMicros: 100,
		},
	}); rej == nil || rej.Window != "session" {
		t.Fatalf("expected evicted capped-0000 to re-seed 40 micros from DynamoDB and reject +70, got %v", rej)
	}
}

type delayedDynamoTable struct {
	*mockDynamoTable
	delay time.Duration
}

func (d *delayedDynamoTable) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	select {
	case <-time.After(d.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return d.mockDynamoTable.TransactWriteItems(ctx, in, opts...)
}

func (d *delayedDynamoTable) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	select {
	case <-time.After(d.delay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return d.mockDynamoTable.GetItem(ctx, in, opts...)
}

func TestHighConcurrencyDynamoSoakNoBacklog(t *testing.T) {
	for _, tc := range []struct {
		name            string
		flushIntervalMS int
		delay           time.Duration
		sessions        int
		turnsPerSession int
	}{
		{name: "async_32_sessions_35ms_rtt", flushIntervalMS: 250, delay: 35 * time.Millisecond, sessions: 32, turnsPerSession: 4},
		{name: "strict_16_sessions_10ms_rtt", flushIntervalMS: 0, delay: 10 * time.Millisecond, sessions: 16, turnsPerSession: 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &delayedDynamoTable{mockDynamoTable: newMockDynamoTable(), delay: tc.delay}
			cfg := config.DefaultConfig()
			cfg.State.Backend = "dynamodb"
			cfg.State.Table = "soak-no-backlog-" + tc.name
			cfg.State.JournalPath = t.TempDir() + "/wal.json"
			cfg.State.FlushIntervalMS = tc.flushIntervalMS

			m := ledger.NewWithDynamo(cfg, db, nil)
			defer func() { _ = m.Close() }()
			ctx := context.Background()

			var wg sync.WaitGroup
			for s := 0; s < tc.sessions; s++ {
				wg.Add(1)
				go func(sessIdx int) {
					defer wg.Done()
					sid := fmt.Sprintf("soak-session-%02d", sessIdx)
					for turn := 0; turn < tc.turnsPerSession; turn++ {
						tk, rej := m.Reserve(ctx, ledger.ReserveRequest{
							Scope:          "default",
							SessionID:      sid,
							ReservedMicros: 10,
							Limits: ledger.Limits{
								HourlyMicros:  10_000_000,
								DailyMicros:   50_000_000,
								SessionMicros: 0,
							},
						})
						if rej != nil || tk == nil {
							t.Errorf("Reserve(%s, %d) failed: %v", sid, turn, rej)
							return
						}
						if err := tk.Commit(4, 0); err != nil {
							t.Errorf("Commit(%s, %d) failed: %v", sid, turn, err)
							return
						}
					}
				}(s)
			}
			wg.Wait()

			flushCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if err := m.FlushNow(flushCtx); err != nil {
				t.Fatalf("FlushNow failed: %v", err)
			}
			if err := m.Err(); err != nil {
				t.Fatalf("expected nil ledger sync error after high-concurrency RTT burst, got %v", err)
			}
			snap := m.Snapshot()
			if len(snap) != 1 || snap[0].PendingAdjustmentUSD != 0 || snap[0].SyncError != "" {
				t.Fatalf("expected 0 pending adjustments and empty syncError, got %+v", snap)
			}
		})
	}
}
