package ledger_test

import (
	"context"
	"errors"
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

type mockDynamoItem struct {
	spent      int64
	rev        int64
	epoch      string
	kind       string
	appliedAdj map[string]bool
}

type mockDynamoTable struct {
	mu               sync.Mutex
	items            map[string]*mockDynamoItem
	failAdjustmentFn func(pk string) error // Invoked on settlement adjustment writes
}

func newMockDynamoTable() *mockDynamoTable {
	return &mockDynamoTable{items: make(map[string]*mockDynamoItem)}
}

func (db *mockDynamoTable) setFailAdjustment(fn func(pk string) error) {
	db.mu.Lock()
	db.failAdjustmentFn = fn
	db.mu.Unlock()
}

func (db *mockDynamoTable) balance(pk string) int64 {
	db.mu.Lock()
	defer db.mu.Unlock()
	if it, ok := db.items[pk]; ok {
		return it.spent
	}
	return 0
}

func (db *mockDynamoTable) setBalance(pk string, v int64) {
	db.mu.Lock()
	defer db.mu.Unlock()
	it, ok := db.items[pk]
	if !ok {
		it = &mockDynamoItem{appliedAdj: make(map[string]bool)}
		db.items[pk] = it
	}
	it.spent = v
	it.rev++
}

func encodeMockItemAttrs(pk string, it *mockDynamoItem) map[string]types.AttributeValue {
	if it == nil {
		return nil
	}
	attrs := map[string]types.AttributeValue{
		"pk":           &types.AttributeValueMemberS{Value: pk},
		"spent_micros": &types.AttributeValueMemberN{Value: strconv.FormatInt(it.spent, 10)},
	}
	if it.rev > 0 {
		attrs["rev"] = &types.AttributeValueMemberN{Value: strconv.FormatInt(it.rev, 10)}
	}
	if it.epoch != "" {
		attrs["epoch"] = &types.AttributeValueMemberS{Value: it.epoch}
	}
	if it.kind != "" {
		attrs["kind"] = &types.AttributeValueMemberS{Value: it.kind}
	}
	if len(it.appliedAdj) > 0 {
		ss := make([]string, 0, len(it.appliedAdj))
		for id := range it.appliedAdj {
			ss = append(ss, id)
		}
		attrs["applied_adj"] = &types.AttributeValueMemberSS{Value: ss}
	}
	return attrs
}

func (db *mockDynamoTable) UpdateItem(_ context.Context, in *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	pk := in.Key["pk"].(*types.AttributeValueMemberS).Value
	deltaStr := in.ExpressionAttributeValues[":d"].(*types.AttributeValueMemberN).Value
	delta, _ := strconv.ParseInt(deltaStr, 10, 64)
	_, isReservation := in.ExpressionAttributeValues[":max_prior"]

	db.mu.Lock()
	defer db.mu.Unlock()

	if !isReservation && db.failAdjustmentFn != nil {
		if err := db.failAdjustmentFn(pk); err != nil {
			return nil, err
		}
	}

	it, exists := db.items[pk]
	if isReservation {
		maxPriorStr := in.ExpressionAttributeValues[":max_prior"].(*types.AttributeValueMemberN).Value
		maxPrior, _ := strconv.ParseInt(maxPriorStr, 10, 64)
		if exists && it.spent > maxPrior {
			var oldItem map[string]types.AttributeValue
			if in.ReturnValuesOnConditionCheckFailure == types.ReturnValuesOnConditionCheckFailureAllOld {
				oldItem = encodeMockItemAttrs(pk, it)
			}
			return nil, &types.ConditionalCheckFailedException{
				Message: aws.String("ConditionalCheckFailedException"),
				Item:    oldItem,
			}
		}
	} else if adjAttr, hasDedupCond := in.ExpressionAttributeValues[":adj_id"]; hasDedupCond && in.ConditionExpression != nil {
		adjID := adjAttr.(*types.AttributeValueMemberS).Value
		if exists && it.appliedAdj[adjID] {
			var oldItem map[string]types.AttributeValue
			if in.ReturnValuesOnConditionCheckFailure == types.ReturnValuesOnConditionCheckFailureAllOld {
				oldItem = encodeMockItemAttrs(pk, it)
			}
			return nil, &types.ConditionalCheckFailedException{
				Message: aws.String("ConditionalCheckFailedException: adjustment already applied"),
				Item:    oldItem,
			}
		}
	}

	if !exists {
		it = &mockDynamoItem{appliedAdj: make(map[string]bool)}
		db.items[pk] = it
	}
	it.spent += delta
	if revAttr, ok := in.ExpressionAttributeValues[":rev_inc"].(*types.AttributeValueMemberN); ok {
		if rInc, rErr := strconv.ParseInt(revAttr.Value, 10, 64); rErr == nil {
			it.rev += rInc
		}
	}
	if epAttr, ok := in.ExpressionAttributeValues[":epoch"].(*types.AttributeValueMemberS); ok && it.epoch == "" {
		it.epoch = epAttr.Value
	}
	if setAttr, ok := in.ExpressionAttributeValues[":adj_set"].(*types.AttributeValueMemberSS); ok {
		for _, id := range setAttr.Value {
			it.appliedAdj[id] = true
		}
	}

	return &dynamodb.UpdateItemOutput{
		Attributes: encodeMockItemAttrs(pk, it),
	}, nil
}

func (db *mockDynamoTable) TransactWriteItems(_ context.Context, in *dynamodb.TransactWriteItemsInput, _ ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	db.mu.Lock()
	defer db.mu.Unlock()

	isReservation := false
	var targetPK string
	for _, ti := range in.TransactItems {
		if ti.Update != nil {
			targetPK = ti.Update.Key["pk"].(*types.AttributeValueMemberS).Value
			if _, ok := ti.Update.ExpressionAttributeValues[":max_prior"]; ok {
				isReservation = true
			}
		}
	}
	if !isReservation && db.failAdjustmentFn != nil {
		if err := db.failAdjustmentFn(targetPK); err != nil {
			return nil, err
		}
	}

	reasons := make([]types.CancellationReason, len(in.TransactItems))
	anyFailed := false
	for i, ti := range in.TransactItems {
		reasons[i] = types.CancellationReason{Code: aws.String("None")}
		if ti.Put != nil {
			pk := ti.Put.Item["pk"].(*types.AttributeValueMemberS).Value
			if ti.Put.ConditionExpression != nil {
				if _, exists := db.items[pk]; exists {
					anyFailed = true
					reasons[i] = types.CancellationReason{
						Code:    aws.String("ConditionalCheckFailed"),
						Message: aws.String("operation record already exists"),
					}
				}
			}
		} else if ti.Update != nil {
			pk := ti.Update.Key["pk"].(*types.AttributeValueMemberS).Value
			it, exists := db.items[pk]
			if maxAttr, hasMax := ti.Update.ExpressionAttributeValues[":max_prior"]; hasMax && ti.Update.ConditionExpression != nil {
				maxPrior, _ := strconv.ParseInt(maxAttr.(*types.AttributeValueMemberN).Value, 10, 64)
				if exists && it.spent > maxPrior {
					anyFailed = true
					var oldItem map[string]types.AttributeValue
					if ti.Update.ReturnValuesOnConditionCheckFailure == types.ReturnValuesOnConditionCheckFailureAllOld {
						oldItem = encodeMockItemAttrs(pk, it)
					}
					reasons[i] = types.CancellationReason{
						Code:    aws.String("ConditionalCheckFailed"),
						Message: aws.String("budget limit exceeded"),
						Item:    oldItem,
					}
				}
			}
		}
	}
	if anyFailed {
		return nil, &types.TransactionCanceledException{
			Message:             aws.String("Transaction cancelled, please refer cancellation reasons for specific reasons"),
			CancellationReasons: reasons,
		}
	}

	// Commit all items atomically.
	for _, ti := range in.TransactItems {
		if ti.Put != nil {
			pk := ti.Put.Item["pk"].(*types.AttributeValueMemberS).Value
			var kind string
			if kAttr, ok := ti.Put.Item["kind"].(*types.AttributeValueMemberS); ok {
				kind = kAttr.Value
			}
			db.items[pk] = &mockDynamoItem{kind: kind, appliedAdj: make(map[string]bool)}
		} else if ti.Update != nil {
			pk := ti.Update.Key["pk"].(*types.AttributeValueMemberS).Value
			deltaStr := ti.Update.ExpressionAttributeValues[":d"].(*types.AttributeValueMemberN).Value
			delta, _ := strconv.ParseInt(deltaStr, 10, 64)
			it, exists := db.items[pk]
			if !exists {
				it = &mockDynamoItem{appliedAdj: make(map[string]bool)}
				db.items[pk] = it
			}
			it.spent += delta
			if revAttr, ok := ti.Update.ExpressionAttributeValues[":rev_inc"].(*types.AttributeValueMemberN); ok {
				if rInc, rErr := strconv.ParseInt(revAttr.Value, 10, 64); rErr == nil {
					it.rev += rInc
				}
			}
			if epAttr, ok := ti.Update.ExpressionAttributeValues[":epoch"].(*types.AttributeValueMemberS); ok && it.epoch == "" {
				it.epoch = epAttr.Value
			}
		}
	}
	return &dynamodb.TransactWriteItemsOutput{}, nil
}

func (db *mockDynamoTable) GetItem(_ context.Context, in *dynamodb.GetItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	pk := in.Key["pk"].(*types.AttributeValueMemberS).Value
	db.mu.Lock()
	defer db.mu.Unlock()
	it, exists := db.items[pk]
	if !exists {
		return &dynamodb.GetItemOutput{}, nil
	}
	return &dynamodb.GetItemOutput{
		Item: encodeMockItemAttrs(pk, it),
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
	db.setBalance(hKey, 3)
	db.setBalance(dKey, 5)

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

func TestStrictDynamoSettlementOutagePartialFailureSurchargeAndRestart(t *testing.T) {
	fixedNow := time.Date(2026, 12, 27, 23, 0, 0, 0, time.UTC)
	clock := func() time.Time { return fixedNow }
	hKey := "default|h|2026-12-27T23"
	dKey := "default|d|2026-12-27"
	caps := ledger.Limits{HourlyMicros: 100, DailyMicros: 100}
	errAccessDenied := errors.New("AccessDeniedException: simulated settlement write outage")

	newStrictCfg := func() config.Config {
		cfg := config.DefaultConfig()
		cfg.State.Backend = "dynamodb"
		cfg.State.Table = "ledger-strict-recovery"
		cfg.State.FlushIntervalMS = 0
		sc := cfg.Scopes["default"]
		sc.HourlyUSD = 0.0001 // 100 micro-USD
		sc.DailyUSD = 0.0001  // 100 micro-USD
		cfg.Scopes["default"] = sc
		return cfg
	}

	// 1. Both adjustment writes fail with AccessDenied during Commit(7, 0) -> restore -> FlushNow + repeat Commit -> both converge to 7 once.
	t.Run("both_writes_fail_then_recover_via_FlushNow_and_repeat_Commit", func(t *testing.T) {
		db := newMockDynamoTable()
		ldg := ledger.NewWithDynamo(newStrictCfg(), db, clock)
		defer ldg.Close()

		tk, rej := ldg.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "default",
			ReservedMicros: 20,
			Limits:         caps,
		})
		if rej != nil {
			t.Fatalf("Reserve(20) failed: %v", rej)
		}

		db.setFailAdjustment(func(pk string) error { return errAccessDenied })
		if err := tk.Commit(7, 0); err == nil {
			t.Fatalf("expected Commit(7, 0) to surface AccessDenied error")
		}
		if ldg.Err() == nil {
			t.Fatalf("expected ldg.Err() to report unresolved settlement failure")
		}
		if snap := ldg.Snapshot(); len(snap) != 1 || snap[0].SyncError == "" {
			t.Fatalf("expected ScopeStatus.SyncError populated during outage: %+v", snap)
		}
		// Shared DynamoDB rows are still at 20 while outage is active
		if db.balance(hKey) != 20 || db.balance(dKey) != 20 {
			t.Fatalf("expected shared rows at 20 during outage, got h=%d d=%d", db.balance(hKey), db.balance(dKey))
		}

		// Restore writes, call FlushNow, and repeat Commit(7, 0)
		db.setFailAdjustment(nil)
		if err := ldg.FlushNow(context.Background()); err != nil {
			t.Fatalf("FlushNow after restoring writes failed: %v", err)
		}
		if err := tk.Commit(7, 0); err != nil {
			t.Fatalf("repeat Commit(7, 0) failed: %v", err)
		}
		if ldg.Err() != nil {
			t.Fatalf("expected ldg.Err() cleared after recovery, got %v", ldg.Err())
		}
		if db.balance(hKey) != 7 || db.balance(dKey) != 7 {
			t.Fatalf("expected both shared rows converged to 7 exactly once, got h=%d d=%d", db.balance(hKey), db.balance(dKey))
		}
	})

	// 2. Partial failure: hKey succeeds (20 -> 7), ONLY dKey fails with AccessDenied (stays 20) -> restore -> both converge to 7 once.
	t.Run("single_write_failure_recovers_without_double_adjusting_succeeded_window", func(t *testing.T) {
		db := newMockDynamoTable()
		ldg := ledger.NewWithDynamo(newStrictCfg(), db, clock)
		defer ldg.Close()

		tk, rej := ldg.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "default",
			ReservedMicros: 20,
			Limits:         caps,
		})
		if rej != nil {
			t.Fatalf("Reserve(20) failed: %v", rej)
		}

		db.setFailAdjustment(func(pk string) error {
			if pk == dKey {
				return errAccessDenied
			}
			return nil
		})
		if err := tk.Commit(7, 0); err == nil {
			t.Fatalf("expected partial Commit(7, 0) failure to surface error")
		}
		if db.balance(hKey) != 7 || db.balance(dKey) != 20 {
			t.Fatalf("expected hKey=7 and dKey=20 after partial failure, got h=%d d=%d", db.balance(hKey), db.balance(dKey))
		}

		// Restore writes and invoke repeat Commit directly (and FlushNow) -> hKey must remain 7, dKey becomes 7!
		db.setFailAdjustment(nil)
		if err := tk.Commit(7, 0); err != nil {
			t.Fatalf("repeat Commit recovery failed: %v", err)
		}
		if err := ldg.FlushNow(context.Background()); err != nil {
			t.Fatalf("FlushNow failed: %v", err)
		}
		if db.balance(hKey) != 7 || db.balance(dKey) != 7 {
			t.Fatalf("expected both rows converged to 7 exactly once, got h=%d d=%d", db.balance(hKey), db.balance(dKey))
		}
	})

	// 3. Actual charge ABOVE reservation (Reserve 20 -> Commit 35 -> +15 surcharge) + outage + graceful Close/Restart!
	t.Run("actual_charge_above_reservation_and_ledger_restart", func(t *testing.T) {
		db := newMockDynamoTable()
		cfg := newStrictCfg()
		rep1 := ledger.NewWithDynamo(cfg, db, clock)

		tk, rej := rep1.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "default",
			ReservedMicros: 20,
			Limits:         caps,
		})
		if rej != nil {
			t.Fatalf("Reserve(20) failed: %v", rej)
		}

		// Fail the +15 surcharge write initially
		db.setFailAdjustment(func(pk string) error { return errAccessDenied })
		if err := tk.Commit(35, 0); err == nil {
			t.Fatalf("expected surcharge Commit(35, 0) during outage to return error")
		}

		// Even while DynamoDB still shows 20, rep1 knows +15 surcharge is pending (effective 35),
		// so attempting to Reserve(70) against cap 100 on rep1 MUST reject (35 + 70 = 105 > 100)!
		if _, overRej := rep1.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "default",
			ReservedMicros: 70,
			Limits:         caps,
		}); overRej == nil || overRej.LimitMicros != 100 || overRej.CurrentMicros != 35 {
			t.Fatalf("expected pending +15 surcharge to block Reserve(70) with Limit=100 Current=35, got %+v", overRej)
		}

		// Restore writes and shut down rep1 (Close flushes pending +15 surcharge -> db rows become 35)
		db.setFailAdjustment(nil)
		rep1.Close()
		if db.balance(hKey) != 35 || db.balance(dKey) != 35 {
			t.Fatalf("expected Close() to flush +15 surcharge to 35, got h=%d d=%d", db.balance(hKey), db.balance(dKey))
		}

		// Simulate process restart: new ledger instance attaches to existing DynamoDB table
		rep2 := ledger.NewWithDynamo(cfg, db, clock)
		defer rep2.Close()

		// Snapshot immediately after restart must reflect persisted 35 micro-USD ($0.000035)
		snap2 := rep2.Snapshot()
		if len(snap2) != 1 || snap2[0].HourlySpentUSD != 0.000035 || snap2[0].DailySpentUSD != 0.000035 {
			t.Fatalf("expected restarted Snapshot() to seed 35 micro-USD from DynamoDB, got %+v", snap2)
		}

		// Restarted instance must reject 66 (35 + 66 > 100) and accept 65 (35 + 65 == 100)
		if _, rRej := rep2.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "default",
			ReservedMicros: 66,
			Limits:         caps,
		}); rRej == nil {
			t.Fatalf("expected restarted instance to reject 66 against remaining 65 capacity")
		}
		tkFinal, rOK := rep2.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "default",
			ReservedMicros: 65,
			Limits:         caps,
		})
		if rOK != nil || tkFinal == nil {
			t.Fatalf("expected restarted instance to accept exact remaining 65 capacity, got %v", rOK)
		}
		if err := tkFinal.Commit(65, 0); err != nil {
			t.Fatalf("final Commit(65, 0) failed: %v", err)
		}
		if db.balance(hKey) != 100 || db.balance(dKey) != 100 {
			t.Fatalf("expected final shared rows at 100, got h=%d d=%d", db.balance(hKey), db.balance(dKey))
		}
	})

	// 4. Surcharge pushing spend ABOVE cap (Reserve 20 -> Commit 120 -> +100 surcharge) with single-write failure + restart!
	t.Run("surcharge_above_cap_partial_failure_and_restart", func(t *testing.T) {
		db := newMockDynamoTable()
		cfg := newStrictCfg()
		rep1 := ledger.NewWithDynamo(cfg, db, clock)

		tk, rej := rep1.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "default",
			ReservedMicros: 20,
			Limits:         caps,
		})
		if rej != nil {
			t.Fatalf("Reserve(20) failed: %v", rej)
		}

		// Fail ONLY hKey on +100 surcharge; dKey advances to 120 immediately while hKey stays 20
		db.setFailAdjustment(func(pk string) error {
			if pk == hKey {
				return errAccessDenied
			}
			return nil
		})
		if err := tk.Commit(120, 0); err == nil {
			t.Fatalf("expected partial surcharge Commit(120, 0) to surface error")
		}
		if db.balance(hKey) != 20 || db.balance(dKey) != 120 {
			t.Fatalf("expected hKey=20 and dKey=120 during partial surcharge outage, got h=%d d=%d", db.balance(hKey), db.balance(dKey))
		}

		// Restore writes, FlushNow, and repeat Commit(120, 0) -> both converge to 120 once
		db.setFailAdjustment(nil)
		if err := rep1.FlushNow(context.Background()); err != nil {
			t.Fatalf("FlushNow failed: %v", err)
		}
		if err := tk.Commit(120, 0); err != nil {
			t.Fatalf("repeat Commit(120, 0) failed: %v", err)
		}
		if db.balance(hKey) != 120 || db.balance(dKey) != 120 {
			t.Fatalf("expected both rows converged to 120 once, got h=%d d=%d", db.balance(hKey), db.balance(dKey))
		}
		rep1.Close()

		// Restart into rep2: Snapshot shows 120 micros ($0.000120) and any new reservation > 0 is immediately rejected
		rep2 := ledger.NewWithDynamo(cfg, db, clock)
		defer rep2.Close()
		if _, rRej := rep2.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "default",
			ReservedMicros: 1,
			Limits:         caps,
		}); rRej == nil || rRej.CurrentMicros != 120 {
			t.Fatalf("expected restarted instance to reject Reserve(1) with CurrentMicros=120, got %+v", rRej)
		}
	})
}

