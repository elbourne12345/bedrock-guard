package ledger_test

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
)

type mockDynamoTable struct {
	mu    sync.Mutex
	items map[string]int64
}

func newMockDynamoTable() *mockDynamoTable {
	return &mockDynamoTable{items: make(map[string]int64)}
}

func (db *mockDynamoTable) balance(pk string) int64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.items[pk]
}

func (db *mockDynamoTable) UpdateItem(_ context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	pk := in.Key["pk"].(*types.AttributeValueMemberS).Value
	deltaStr := in.ExpressionAttributeValues[":d"].(*types.AttributeValueMemberN).Value
	delta, _ := strconv.ParseInt(deltaStr, 10, 64)

	db.mu.Lock()
	defer db.mu.Unlock()

	cur, exists := db.items[pk]
	if in.ConditionExpression != nil {
		maxPriorStr := in.ExpressionAttributeValues[":max_prior"].(*types.AttributeValueMemberN).Value
		maxPrior, _ := strconv.ParseInt(maxPriorStr, 10, 64)
		if exists && cur > maxPrior {
			var oldItem map[string]types.AttributeValue
			if in.ReturnValuesOnConditionCheckFailure == types.ReturnValuesOnConditionCheckFailureAllOld {
				oldItem = map[string]types.AttributeValue{
					"pk":           &types.AttributeValueMemberS{Value: pk},
					"spent_micros": &types.AttributeValueMemberN{Value: strconv.FormatInt(cur, 10)},
				}
			}
			return nil, &types.ConditionalCheckFailedException{
				Message: aws.String("ConditionalCheckFailedException"),
				Item:    oldItem,
			}
		}
	}

	next := cur + delta
	db.items[pk] = next
	return &dynamodb.UpdateItemOutput{
		Attributes: map[string]types.AttributeValue{
			"pk":           &types.AttributeValueMemberS{Value: pk},
			"spent_micros": &types.AttributeValueMemberN{Value: strconv.FormatInt(next, 10)},
		},
	}, nil
}

func (db *mockDynamoTable) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	pk := in.Key["pk"].(*types.AttributeValueMemberS).Value
	db.mu.Lock()
	defer db.mu.Unlock()
	cur, exists := db.items[pk]
	if !exists {
		return &dynamodb.GetItemOutput{}, nil
	}
	return &dynamodb.GetItemOutput{
		Item: map[string]types.AttributeValue{
			"pk":           &types.AttributeValueMemberS{Value: pk},
			"spent_micros": &types.AttributeValueMemberN{Value: strconv.FormatInt(cur, 10)},
		},
	}, nil
}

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

func TestStrictDynamoDBRejectedReservationsNeverDecrementSharedBalances(t *testing.T) {
	fixedNow := time.Date(2026, 12, 27, 21, 0, 0, 0, time.UTC)
	clock := func() time.Time { return fixedNow }
	hKey := "team|h|2026-12-27T21"
	dKey := "team|d|2026-12-27"

	// Run 25 concurrent multi-replica simulations (3 replicas, 36 concurrent requests of 1 micro-USD against limit 10).
	for sim := 0; sim < 25; sim++ {
		db := newMockDynamoTable()
		cfg := config.DefaultConfig()
		cfg.State.Backend = "dynamodb"
		cfg.State.Table = "ledger-sim"
		cfg.State.FlushIntervalMS = 0

		replicas := []*ledger.MemoryLedger{
			ledger.NewWithDynamo(cfg, db, clock),
			ledger.NewWithDynamo(cfg, db, clock),
			ledger.NewWithDynamo(cfg, db, clock),
		}

		const totalGoroutines = 36
		var accepted atomic.Int64
		var rejected atomic.Int64
		startGate := make(chan struct{})
		var wg sync.WaitGroup

		for i := 0; i < totalGoroutines; i++ {
			wg.Add(1)
			rep := replicas[i%len(replicas)]
			go func(r *ledger.MemoryLedger) {
				defer wg.Done()
				<-startGate
				tk, rej := r.Reserve(context.Background(), ledger.ReserveRequest{
					Scope:          "team",
					ReservedMicros: 1,
					Limits:         ledger.Limits{HourlyMicros: 10, DailyMicros: 10},
				})
				if rej != nil {
					rejected.Add(1)
					return
				}
				accepted.Add(1)
				tk.Commit(1, 0)
			}(rep)
		}
		close(startGate)
		wg.Wait()

		for _, r := range replicas {
			r.Close()
		}

		if accepted.Load() != 10 || rejected.Load() != 26 {
			t.Fatalf("sim %d: expected exact 10 accepted / 26 rejected, got accepted=%d rejected=%d (h=%d d=%d)",
				sim, accepted.Load(), rejected.Load(), db.balance(hKey), db.balance(dKey))
		}
		if db.balance(hKey) != 10 || db.balance(dKey) != 10 {
			t.Fatalf("sim %d: expected both windows unchanged at 10, got h=%d d=%d",
				sim, db.balance(hKey), db.balance(dKey))
		}
	}

	// Partial-window failure check: Hourly has room (limit 100, current 3), Daily is full (limit 5, current 5).
	// 20 rejected attempts must leave BOTH hourly (3) and daily (5) completely unchanged.
	db := newMockDynamoTable()
	db.items[hKey] = 3
	db.items[dKey] = 5

	cfg := config.DefaultConfig()
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "ledger-partial"
	cfg.State.FlushIntervalMS = 0
	rep := ledger.NewWithDynamo(cfg, db, clock)
	defer rep.Close()

	for i := 0; i < 20; i++ {
		tk, rej := rep.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "team",
			ReservedMicros: 2,
			Limits:         ledger.Limits{HourlyMicros: 100, DailyMicros: 5},
		})
		if tk != nil || rej == nil || rej.Window != "daily" {
			t.Fatalf("expected daily rejection, got tk=%v rej=%v", tk, rej)
		}
	}
	if db.balance(hKey) != 3 || db.balance(dKey) != 5 {
		t.Fatalf("expected hourly=3 and daily=5 unchanged after 20 daily rejections, got h=%d d=%d",
			db.balance(hKey), db.balance(dKey))
	}
}

func TestDelayedRefundsPropagateAcrossReplicasInStrictAndAsyncModes(t *testing.T) {
	fixedNow := time.Date(2026, 12, 27, 21, 15, 0, 0, time.UTC)
	clock := func() time.Time { return fixedNow }
	lims := ledger.Limits{HourlyMicros: 10, DailyMicros: 20}

	for _, flushMS := range []int{0, 20} {
		db := newMockDynamoTable()
		cfg := config.DefaultConfig()
		cfg.State.Backend = "dynamodb"
		cfg.State.Table = "ledger-refunds"
		cfg.State.FlushIntervalMS = flushMS

		repA := ledger.NewWithDynamo(cfg, db, clock)
		repB := ledger.NewWithDynamo(cfg, db, clock)

		// Replica A reserves conservative 9 out of 10
		tkA, rej := repA.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "shared",
			ReservedMicros: 9,
			Limits:         lims,
		})
		if rej != nil {
			t.Fatalf("flushMS=%d: repA reserve failed: %v", flushMS, rej)
		}
		repA.FlushNow(context.Background())

		// Replica B attempts to reserve 4 -> must reject while 9 is in flight (9 + 4 > 10)
		if _, rejB := repB.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "shared",
			ReservedMicros: 4,
			Limits:         lims,
		}); rejB == nil {
			t.Fatalf("flushMS=%d: expected repB rejection while 9/10 reserved on repA", flushMS)
		}

		// Delayed refund: Replica A finishes streaming having consumed only 2 micro-USD (refunds -7!)
		tkA.Commit(2, 0)
		repA.FlushNow(context.Background())

		// Replica B immediately retries 4 -> 2 + 4 <= 10, so Replica B MUST succeed without stale high-water lock!
		tkB, rejB2 := repB.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "shared",
			ReservedMicros: 4,
			Limits:         lims,
		})
		if rejB2 != nil || tkB == nil {
			t.Fatalf("flushMS=%d: expected repB to succeed after delayed refund on repA, got rej=%v", flushMS, rejB2)
		}
		tkB.Commit(4, 0)
		repB.FlushNow(context.Background())

		repA.Close()
		repB.Close()

		if got := db.balance("shared|h|2026-12-27T21"); got != 6 {
			t.Fatalf("flushMS=%d: expected final shared DynamoDB balance 6 (2+4), got %d", flushMS, got)
		}
	}
}
