package ledger_test

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
)

// Wrap the repository's existing mock so an error can occur AFTER a write.
type reviewFaultTable struct {
	*mockDynamoTable
	lost             atomic.Bool
	lostAnyAdj       atomic.Bool // Also supports losing acks on conditional retry attempts
	failNextOpGet    atomic.Bool // Simulates transport drop also failing the immediate GetItem probe so deferred FlushNow recovery is tested
	started, release chan struct{}
	once             sync.Once
}

func isReservationTx(in *dynamodb.TransactWriteItemsInput) bool {
	for _, ti := range in.TransactItems {
		if ti.Update != nil {
			if _, ok := ti.Update.ExpressionAttributeValues[":max_prior"]; ok {
				return true
			}
		}
	}
	return false
}

func (db *reviewFaultTable) TransactWriteItems(ctx context.Context, in *dynamodb.TransactWriteItemsInput, opts ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error) {
	isRes := isReservationTx(in)
	if !isRes && db.started != nil {
		db.once.Do(func() {
			close(db.started)
			select {
			case <-db.release:
			case <-ctx.Done():
			}
		})
	}
	out, err := db.mockDynamoTable.TransactWriteItems(ctx, in, opts...)
	if err == nil && !isRes && db.lost.Swap(false) {
		db.failNextOpGet.Store(true)
		return nil, errors.New("ack lost after successful transaction")
	}
	if err == nil && !isRes && db.lostAnyAdj.Swap(false) {
		db.failNextOpGet.Store(true)
		return nil, errors.New("ack lost after retry transaction")
	}
	return out, err
}

func (db *reviewFaultTable) GetItem(ctx context.Context, in *dynamodb.GetItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error) {
	if db.failNextOpGet.Swap(false) {
		return nil, errors.New("read unavailable during transport drop")
	}
	return db.mockDynamoTable.GetItem(ctx, in, opts...)
}

func (db *reviewFaultTable) UpdateItem(ctx context.Context, in *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error) {
	_, isReserve := in.ExpressionAttributeValues[":max_prior"]
	if !isReserve && db.started != nil {
		db.once.Do(func() {
			close(db.started)
			select {
			case <-db.release:
			case <-ctx.Done():
			}
		})
	}
	out, err := db.mockDynamoTable.UpdateItem(ctx, in, opts...)
	if err == nil && !isReserve && db.lost.Swap(false) {
		return nil, errors.New("ack lost after successful update")
	}
	if err == nil && !isReserve && db.lostAnyAdj.Swap(false) {
		return nil, errors.New("ack lost after conditional retry update")
	}
	return out, err
}

func reviewStrict(db ledger.DynamoAPI) *ledger.MemoryLedger {
	cfg := config.DefaultConfig()
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "review"
	cfg.State.FlushIntervalMS = 0
	return ledger.NewWithDynamo(cfg, db, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
}

func reviewReserve(m *ledger.MemoryLedger, n int64) (*ledger.Ticket, *ledger.Rejection) {
	return m.Reserve(context.Background(), ledger.ReserveRequest{Scope: "default", ReservedMicros: n, Limits: ledger.Limits{HourlyMicros: 100, DailyMicros: 100}})
}

func reviewStart(t *testing.T, m *ledger.MemoryLedger) *ledger.Ticket {
	t.Helper()
	tk, r := reviewReserve(m, 20)
	if r != nil {
		t.Fatal(r)
	}
	return tk
}

func reviewRows(t *testing.T, db *mockDynamoTable, want int64) {
	t.Helper()
	h, d := db.balance("default|h|2026-01-01T00"), db.balance("default|d|2026-01-01")
	if h != want || d != want {
		t.Errorf("hour/day %d/%d, expected %d/%d", h, d, want, want)
	}
}

func TestBoundaryLostAck(t *testing.T) {
	db := &reviewFaultTable{mockDynamoTable: newMockDynamoTable()}
	m := reviewStrict(db)
	defer m.Close()
	tk := reviewStart(t, m)
	db.lost.Store(true)
	if tk.Commit(7, 0) == nil {
		t.Fatal("fault did not surface")
	}
	if err := m.FlushNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	reviewRows(t, db.mockDynamoTable, 7)
}

func TestBoundaryRestartDuringOutage(t *testing.T) {
	db := newMockDynamoTable()
	m := reviewStrict(db)
	tk := reviewStart(t, m)
	db.setFailAdjustment(func(string) error { return errors.New("unavailable") })
	if tk.Commit(35, 0) == nil {
		t.Fatal("fault did not surface")
	}
	if err := m.Close(); err == nil {
		t.Fatal("expected Close() to surface failed shutdown flush")
	}
	db.setFailAdjustment(nil)
	next := reviewStrict(db)
	defer next.Close()
	if err := next.FlushNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	reviewRows(t, db, 35)
	if _, r := reviewReserve(next, 66); r == nil {
		t.Error("admitted 66 after spend of 35 against cap 100")
	}
}

func TestBoundaryPendingSurcharge(t *testing.T) {
	db := &reviewFaultTable{mockDynamoTable: newMockDynamoTable(), started: make(chan struct{}), release: make(chan struct{})}
	m := reviewStrict(db)
	defer m.Close()
	tk := reviewStart(t, m)
	done := make(chan error, 1)
	go func() { done <- tk.Commit(35, 0) }()
	select {
	case <-db.started:
	case <-time.After(time.Second):
		close(db.release)
		t.Fatal("no settlement")
	}
	result := make(chan *ledger.Rejection, 1)
	go func() { _, r := reviewReserve(m, 66); result <- r }()
	select {
	case r := <-result:
		close(db.release)
		if r == nil {
			t.Error("admitted 66 during settlement to 35")
		}
	case <-time.After(200 * time.Millisecond):
		close(db.release)
		if <-result == nil {
			t.Error("admitted 66 after release")
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	reviewRows(t, db.mockDynamoTable, 35)
}

func TestBoundaryReservationOverflow(t *testing.T) {
	m := ledger.NewMemory(config.DefaultConfig(), nil)
	defer m.Close()
	tk := reviewStart(t, m)
	if err := tk.Commit(1, 0); err != nil {
		t.Fatal(err)
	}
	if _, r := reviewReserve(m, math.MaxInt64); r == nil {
		t.Error("admitted MaxInt64 after spend of 1 against cap 100")
	}
}

// Additional coverage requested in Issue #1 review:
// - Surcharges (as well as refunds) after ambiguous/lost acknowledgements, including lost ack on a retry attempt
// - Unwritable journal fail-closed admission blocking until reconciliation
// - Same-key paused surcharge (hourly-only cap) and independent replicas
// - Overflow checks across async DynamoDB mode, strict DynamoDB mode, and MaxInt64 limits

func TestBoundaryLostAckSurchargeAndMultiAttempt(t *testing.T) {
	// 1. Surcharge (20 -> 35) loses ack on Attempt 1 -> FlushNow + repeat Commit converge to 35/35 once.
	db := &reviewFaultTable{mockDynamoTable: newMockDynamoTable()}
	m := reviewStrict(db)
	defer m.Close()

	tk := reviewStart(t, m)
	db.lost.Store(true)
	if err := tk.Commit(35, 0); err == nil {
		t.Fatal("expected lost-ack surcharge Commit(35, 0) to surface error")
	}
	if err := m.FlushNow(context.Background()); err != nil {
		t.Fatalf("FlushNow failed: %v", err)
	}
	if err := tk.Commit(35, 0); err != nil {
		t.Fatalf("repeat Commit(35, 0) failed: %v", err)
	}
	reviewRows(t, db.mockDynamoTable, 35)

	// 2. Attempt 1 fails before mutation (unavailable), Attempt 2 mutates then loses ack, Attempt 3 deduplicates cleanly.
	db2 := &reviewFaultTable{mockDynamoTable: newMockDynamoTable()}
	m2 := reviewStrict(db2)
	defer m2.Close()

	tk2 := reviewStart(t, m2)
	db2.setFailAdjustment(func(string) error { return errors.New("unavailable") })
	if err := tk2.Commit(35, 0); err == nil {
		t.Fatal("expected unavailable error on attempt 1")
	}
	db2.setFailAdjustment(nil)
	db2.lostAnyAdj.Store(true)
	if err := m2.FlushNow(context.Background()); err == nil {
		t.Fatal("expected lost-ack error on conditional retry attempt 2")
	}
	if err := m2.FlushNow(context.Background()); err != nil {
		t.Fatalf("attempt 3 FlushNow failed: %v", err)
	}
	reviewRows(t, db2.mockDynamoTable, 35)
}

func TestBoundaryUnwritableJournalBlocksAdmissionUntilReconciled(t *testing.T) {
	db := newMockDynamoTable()
	cfg := config.DefaultConfig()
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "review-unwritable"
	cfg.State.FlushIntervalMS = 0
	// Point journal_path at an existing directory so journal writes fail deterministically without root/chmod tricks.
	cfg.State.JournalPath = filepath.Join(t.TempDir(), "dir-not-a-regular-file")
	// Create directory at JournalPath so ensureNotSymlink rejects it as non-regular file.
	if err := os.MkdirAll(cfg.State.JournalPath, 0o700); err != nil {
		t.Fatal(err)
	}

	m := ledger.NewWithDynamo(cfg, db, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
	defer m.Close()

	tk := reviewStart(t, m)
	db.setFailAdjustment(func(string) error { return errors.New("unavailable") })
	if err := tk.Commit(35, 0); err == nil {
		t.Fatal("expected combined DynamoDB + journal error")
	}
	// Even a tiny reservation (10) that would otherwise fit (35 + 10 <= 100) must fail closed while unpersisted surcharge is unreconciled!
	if _, r := reviewReserve(m, 10); r == nil {
		t.Fatal("expected admission blocked while unpersisted surcharge is unreconciled")
	}
	// Once DynamoDB recovers and FlushNow reconciles, admissions resume with balance = 35.
	db.setFailAdjustment(nil)
	if err := m.FlushNow(context.Background()); err != nil {
		t.Fatalf("FlushNow recovery failed: %v", err)
	}
	reviewRows(t, db, 35)
	tkNext, r := reviewReserve(m, 65)
	if r != nil || tkNext == nil {
		t.Fatalf("expected Reserve(65) to succeed after reconciliation (35+65=100), got %v", r)
	}
	_ = tkNext.Commit(65, 0)
	reviewRows(t, db, 100)
}

func TestBoundaryPausedHourlyKeyAndIndependentReplicas(t *testing.T) {
	// 1. Hourly-only cap (DailyMicros=0) forces the paused first adjustment to be hKey itself, verifying lockKey(hKey) serialization.
	db := &reviewFaultTable{mockDynamoTable: newMockDynamoTable(), started: make(chan struct{}), release: make(chan struct{})}
	m := reviewStrict(db)
	defer m.Close()

	hourlyOnly := ledger.Limits{HourlyMicros: 100, DailyMicros: 0}
	tk, r := m.Reserve(context.Background(), ledger.ReserveRequest{Scope: "default", ReservedMicros: 20, Limits: hourlyOnly})
	if r != nil {
		t.Fatal(r)
	}
	done := make(chan error, 1)
	go func() { done <- tk.Commit(35, 0) }()
	<-db.started

	resCh := make(chan *ledger.Rejection, 1)
	go func() {
		_, rej := m.Reserve(context.Background(), ledger.ReserveRequest{Scope: "default", ReservedMicros: 66, Limits: hourlyOnly})
		resCh <- rej
	}()
	select {
	case rej := <-resCh:
		close(db.release)
		if rej == nil {
			t.Fatal("admitted 66 while hKey surcharge was paused")
		}
	case <-time.After(80 * time.Millisecond):
		close(db.release)
		if <-resCh == nil {
			t.Fatal("admitted 66 after hKey surcharge released")
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	// 2. Independent replicas sharing DynamoDB: repA settles 20 -> 35 (including across partial failure + FlushNow), repB must reject 66 and admit 65.
	sharedDB := newMockDynamoTable()
	repA := reviewStrict(sharedDB)
	repB := reviewStrict(sharedDB)
	defer repA.Close()
	defer repB.Close()

	tkA := reviewStart(t, repA)
	// Fail only uncapped/second window or daily window while hourly succeeds to 35
	sharedDB.setFailAdjustment(func(pk string) error {
		if pk == "default|d|2026-01-01" {
			return errors.New("transient daily write failure")
		}
		return nil
	})
	if err := tkA.Commit(35, 0); err == nil {
		t.Fatal("expected partial error on daily window")
	}
	// Sibling replica repB immediately sees hourly=35 in shared DynamoDB and rejects 66!
	if _, rejB := reviewReserve(repB, 66); rejB == nil {
		t.Fatal("independent replica repB admitted 66 after repA hourly surcharge landed at 35")
	}
	sharedDB.setFailAdjustment(nil)
	if err := repA.FlushNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	reviewRows(t, sharedDB, 35)

	tkB, rejB := reviewReserve(repB, 65)
	if rejB != nil || tkB == nil {
		t.Fatalf("expected repB to admit exact remaining 65, got %v", rejB)
	}
	if err := tkB.Commit(65, 0); err != nil {
		t.Fatal(err)
	}
	reviewRows(t, sharedDB, 100)
}

func TestBoundaryOverflowAcrossAllModes(t *testing.T) {
	clock := func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }

	// 1. Memory mode with LimitMicros == math.MaxInt64 and 10 already spent
	mem := ledger.NewMemory(config.DefaultConfig(), clock)
	defer mem.Close()
	maxLim := ledger.Limits{HourlyMicros: math.MaxInt64, DailyMicros: math.MaxInt64, SessionMicros: math.MaxInt64}
	tk, r := mem.Reserve(context.Background(), ledger.ReserveRequest{Scope: "default", SessionID: "s1", ReservedMicros: 10, Limits: maxLim})
	if r != nil {
		t.Fatal(r)
	}
	_ = tk.Commit(10, 0)
	if _, r := mem.Reserve(context.Background(), ledger.ReserveRequest{Scope: "default", SessionID: "s1", ReservedMicros: math.MaxInt64, Limits: maxLim}); r == nil {
		t.Fatal("memory mode admitted MaxInt64 with 10 already spent against MaxInt64 cap")
	}

	// 2. Async DynamoDB mode with 1 spent + MaxInt64 reservation against cap 100
	asyncCfg := config.DefaultConfig()
	asyncCfg.State.Backend = "dynamodb"
	asyncCfg.State.Table = "review-async-overflow"
	asyncCfg.State.FlushIntervalMS = 250
	asyncDB := newMockDynamoTable()
	asyncLdg := ledger.NewWithDynamo(asyncCfg, asyncDB, clock)
	defer asyncLdg.Close()

	tkAsync := reviewStart(t, asyncLdg)
	_ = tkAsync.Commit(1, 0)
	if _, r := reviewReserve(asyncLdg, math.MaxInt64); r == nil {
		t.Fatal("async DynamoDB mode admitted MaxInt64 after spend of 1 against cap 100")
	}

	// 3. Strict DynamoDB mode with 1 spent + MaxInt64 reservation against cap 100
	strictDB := newMockDynamoTable()
	strictLdg := reviewStrict(strictDB)
	defer strictLdg.Close()

	tkStrict := reviewStart(t, strictLdg)
	if err := tkStrict.Commit(1, 0); err != nil {
		t.Fatal(err)
	}
	if _, r := reviewReserve(strictLdg, math.MaxInt64); r == nil {
		t.Fatal("strict DynamoDB mode admitted MaxInt64 after spend of 1 against cap 100")
	}
}
