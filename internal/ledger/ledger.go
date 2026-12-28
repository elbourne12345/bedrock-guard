package ledger

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/elbourne12345/bedrock-guard/internal/catalog"
	"github.com/elbourne12345/bedrock-guard/internal/config"
)

// DynamoAPI abstracts the DynamoDB operations used by the distributed budget ledger,
// enabling deterministic multi-replica simulation in unit tests as well as live AWS DynamoDB.
type DynamoAPI interface {
	UpdateItem(ctx context.Context, params *dynamodb.UpdateItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.UpdateItemOutput, error)
	GetItem(ctx context.Context, params *dynamodb.GetItemInput, optFns ...func(*dynamodb.Options)) (*dynamodb.GetItemOutput, error)
}

type Limits struct {
	HourlyMicros  int64
	DailyMicros   int64
	SessionMicros int64
}

type ReserveRequest struct {
	Scope          string
	SessionID      string
	ReservedMicros int64
	Limits         Limits
}

type Rejection struct {
	Scope          string
	Window         string // "hourly", "daily", "session"
	LimitMicros    int64
	CurrentMicros  int64
	ReservedMicros int64
	RetryAfterSec  int
}

func (r *Rejection) Error() string {
	return fmt.Sprintf(
		"bedrock-guard: %s budget limit %s exceeded for scope %q (current %s + estimated %s)",
		r.Window,
		catalog.FormatMicrosUSD(r.LimitMicros),
		r.Scope,
		catalog.FormatMicrosUSD(r.CurrentMicros),
		catalog.FormatMicrosUSD(r.ReservedMicros),
	)
}

type ScopeStatus struct {
	Scope                string  `json:"scope"`
	HourBucket           string  `json:"hourBucket"`
	HourlySpentUSD       float64 `json:"hourlySpentUsd"`
	HourlyLimitUSD       float64 `json:"hourlyLimitUsd"`
	DayBucket            string  `json:"dayBucket"`
	DailySpentUSD        float64 `json:"dailySpentUsd"`
	DailyLimitUSD        float64 `json:"dailyLimitUsd"`
	InFlightUSD          float64 `json:"inFlightUsd"`
	TotalSpentUSD        float64 `json:"totalSpentUsd"`
	CacheSavedUSD        float64 `json:"cacheSavedUsd"`
	RejectedRequests     int64   `json:"rejectedRequests"`
	PendingAdjustmentUSD float64 `json:"pendingAdjustmentUsd,omitempty"`
	SyncError            string  `json:"syncError,omitempty"`
}

type Ticket struct {
	settled        atomic.Bool
	ledger         *MemoryLedger
	scope          string
	hourKey        string
	dayKey         string
	sessionKey     string
	reservedMicros int64
	strictDynamo   bool
}

// Commit settles the reservation with exact observed micro-USD cost and optional prompt-cache savings.
// It is idempotent: the first call records the settlement adjustment once; if a DynamoDB settlement
// write fails transiently, the failed per-window adjustment is preserved and retried on repeat Commit,
// FlushNow, background sync, pre-Reserve, or Close, returning any still-unresolved sync error.
func (t *Ticket) Commit(actualMicros, cacheSavedMicros int64) error {
	if t == nil || t.ledger == nil {
		return nil
	}
	if !t.settled.CompareAndSwap(false, true) {
		if t.strictDynamo && t.ledger.ddbClient != nil {
			t.ledger.mu.Lock()
			needsRetry := len(t.ledger.pendingStrict) > 0 || len(t.ledger.keySyncErrs) > 0 || t.ledger.lastSyncErr != nil
			t.ledger.mu.Unlock()
			if needsRetry {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				return t.ledger.flushStrictPending(ctx)
			}
		}
		return nil
	}
	if actualMicros < 0 {
		actualMicros = 0
	}
	return t.ledger.settle(t, actualMicros, cacheSavedMicros)
}

// Rollback releases the entire pre-flight reservation when an upstream call fails without consuming tokens.
func (t *Ticket) Rollback() error {
	return t.Commit(0, 0)
}

type sessionEntry struct {
	micros    int64
	updatedAt time.Time
}

type MemoryLedger struct {
	mu            sync.Mutex
	flushMu       sync.Mutex // Serializes DynamoDB flush/recovery passes so concurrent callers never double-apply or observe half-flushed state
	nowFn         func() time.Time
	scopeLimits   map[string]Limits
	hourly        map[string]int64 // Pure-memory or strict-mode mirror: key = scope + "|h|" + YYYY-MM-DDTHH
	daily         map[string]int64 // Pure-memory or strict-mode mirror: key = scope + "|d|" + YYYY-MM-DD
	sessions      map[string]*sessionEntry
	inFlight      map[string]int64
	totalSpent    map[string]int64
	cacheSaved    map[string]int64
	rejected      map[string]int64
	pendingDelta  map[string]int64 // Unflushed local delta in async DynamoDB mode
	flushingDelta map[string]int64 // In-flight flush delta in async DynamoDB mode
	remoteSynced  map[string]int64 // Latest authoritative DynamoDB balance observed in async mode
	trackedKeys   map[string]bool  // Active keys polled in async mode so delayed refunds propagate to idle replicas
	seededKeys    map[string]bool  // Keys that have completed initial remote balance seed

	pendingStrict map[string]int64 // Failed per-key adjustments in strict DynamoDB mode preserved for idempotent retry
	keySyncErrs   map[string]error // Unresolved per-key DynamoDB sync errors
	lastSyncErr   error            // Most recent unresolved DynamoDB sync error across any key

	ddbClient DynamoAPI
	ddbTable  string
	ddbStrict bool
	stopCh    chan struct{}
}

func NewMemory(cfg config.Config, nowFn func() time.Time) *MemoryLedger {
	if nowFn == nil {
		nowFn = func() time.Time { return time.Now().UTC() }
	}
	limits := make(map[string]Limits, len(cfg.Scopes))
	for name, sc := range cfg.Scopes {
		limits[name] = Limits{
			HourlyMicros:  catalog.USDToMicros(sc.HourlyUSD),
			DailyMicros:   catalog.USDToMicros(sc.DailyUSD),
			SessionMicros: catalog.USDToMicros(sc.SessionUSD),
		}
	}
	return &MemoryLedger{
		nowFn:         nowFn,
		scopeLimits:   limits,
		hourly:        make(map[string]int64),
		daily:         make(map[string]int64),
		sessions:      make(map[string]*sessionEntry),
		inFlight:      make(map[string]int64),
		totalSpent:    make(map[string]int64),
		cacheSaved:    make(map[string]int64),
		rejected:      make(map[string]int64),
		pendingDelta:  make(map[string]int64),
		flushingDelta: make(map[string]int64),
		remoteSynced:  make(map[string]int64),
		trackedKeys:   make(map[string]bool),
		seededKeys:    make(map[string]bool),
		pendingStrict: make(map[string]int64),
		keySyncErrs:   make(map[string]error),
		stopCh:        make(chan struct{}),
	}
}

// NewWithDynamo constructs a ledger backed by a custom or mock DynamoAPI implementation.
func NewWithDynamo(cfg config.Config, ddb DynamoAPI, nowFn func() time.Time) *MemoryLedger {
	m := NewMemory(cfg, ddbNowOrDefault(nowFn))
	if ddb == nil {
		return m
	}
	m.ddbClient = ddb
	m.ddbTable = cfg.State.Table
	m.ddbStrict = cfg.State.FlushIntervalMS <= 0

	// Seed existing hourly/daily balances for configured scopes so a restarted replica immediately
	// reflects shared DynamoDB spend in Snapshot() before any new traffic arrives.
	seedCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	m.seedConfiguredScopes(seedCtx)
	cancel()

	interval := time.Duration(cfg.State.FlushIntervalMS) * time.Millisecond
	if interval <= 0 {
		interval = 250 * time.Millisecond
	}
	go m.backgroundFlushLoop(interval)
	return m
}

func ddbNowOrDefault(nowFn func() time.Time) func() time.Time {
	if nowFn != nil {
		return nowFn
	}
	return func() time.Time { return time.Now().UTC() }
}

func (m *MemoryLedger) seedConfiguredScopes(ctx context.Context) {
	if m.ddbClient == nil {
		return
	}
	now := m.nowFn().UTC()
	hourBucket := now.Format("2006-01-02T15")
	dayBucket := now.Format("2006-01-02")

	m.mu.Lock()
	scopes := make([]string, 0, len(m.scopeLimits))
	for s := range m.scopeLimits {
		scopes = append(scopes, s)
	}
	m.mu.Unlock()

	for _, scope := range scopes {
		hKey := scope + "|h|" + hourBucket
		dKey := scope + "|d|" + dayBucket
		if m.ddbStrict {
			if hv, ok, err := m.getDynamoBalance(ctx, hKey); err == nil && ok {
				m.updateStrictMirror(hKey, maxZero(hv))
			}
			if dv, ok, err := m.getDynamoBalance(ctx, dKey); err == nil && ok {
				m.updateStrictMirror(dKey, maxZero(dv))
			}
		} else {
			m.mu.Lock()
			m.trackedKeys[hKey] = true
			m.trackedKeys[dKey] = true
			m.seededKeys[hKey] = true
			m.seededKeys[dKey] = true
			m.mu.Unlock()
			m.refreshRemoteKeys(ctx, []string{hKey, dKey})
		}
	}
}

func New(ctx context.Context, cfg config.Config, nowFn func() time.Time) (*MemoryLedger, error) {
	if cfg.State.Backend != "dynamodb" {
		return NewMemory(cfg, nowFn), nil
	}
	reg := cfg.State.Region
	if reg == "" {
		reg = cfg.PrimaryRegion
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(reg))
	if err != nil {
		return nil, fmt.Errorf("load aws config for dynamodb ledger: %w", err)
	}
	return NewWithDynamo(cfg, dynamodb.NewFromConfig(awsCfg), nowFn), nil
}

func (m *MemoryLedger) Close() {
	select {
	case <-m.stopCh:
	default:
		close(m.stopCh)
	}
	if m.ddbClient != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = m.FlushNow(ctx)
	}
}

// Err returns any currently unresolved DynamoDB settlement or flush synchronization error, or nil when all shared balances have converged.
func (m *MemoryLedger) Err() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.keySyncErrs) == 0 {
		return m.lastSyncErr
	}
	keys := make([]string, 0, len(m.keySyncErrs))
	for k := range m.keySyncErrs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	errs := make([]error, 0, len(keys))
	for _, k := range keys {
		errs = append(errs, fmt.Errorf("%s: %w", k, m.keySyncErrs[k]))
	}
	return errors.Join(errs...)
}

// FlushNow forces an immediate synchronous flush of any pending adjustments (in both strict and async DynamoDB modes),
// returning nil once all pending deltas have been confirmed by DynamoDB or an error if any write remains unresolved.
func (m *MemoryLedger) FlushNow(ctx context.Context) error {
	if m.ddbClient == nil {
		return nil
	}
	if m.ddbStrict {
		return m.flushStrictPending(ctx)
	}
	return m.flushPendingToDynamo(ctx)
}

func (m *MemoryLedger) Reserve(ctx context.Context, req ReserveRequest) (*Ticket, *Rejection) {
	now := m.nowFn().UTC()
	hourBucket := now.Format("2006-01-02T15")
	dayBucket := now.Format("2006-01-02")
	hKey := req.Scope + "|h|" + hourBucket
	dKey := req.Scope + "|d|" + dayBucket
	sKey := ""
	if req.SessionID != "" {
		sKey = req.Scope + "|s|" + req.SessionID
	}

	reserve := req.ReservedMicros
	if reserve < 0 {
		reserve = 0
	}

	// 1. Strict DynamoDB mode: DynamoDB conditional updates are the sole gatekeeper.
	// Rejected reservations never create a Ticket and never decrement shared balances.
	if m.ddbClient != nil && m.ddbStrict {
		m.mu.Lock()
		m.scopeLimits[req.Scope] = req.Limits
		hasPendingStrict := len(m.pendingStrict) > 0
		m.mu.Unlock()

		// Best-effort drain of any previously failed settlement adjustments before evaluating new strict limits.
		if hasPendingStrict {
			_ = m.flushStrictPending(ctx)
		}

		rej := m.strictDynamoReserve(ctx, req, reserve, hKey, dKey, sKey, now)
		if rej != nil {
			m.mu.Lock()
			m.rejected[req.Scope]++
			m.mu.Unlock()
			return nil, rej
		}

		m.mu.Lock()
		m.inFlight[req.Scope] += reserve
		m.mu.Unlock()

		return &Ticket{
			ledger:         m,
			scope:          req.Scope,
			hourKey:        hKey,
			dayKey:         dKey,
			sessionKey:     sKey,
			reservedMicros: reserve,
			strictDynamo:   true,
		}, nil
	}

	// 2. Async Batched DynamoDB mode: refresh remote balance on-demand before rejecting so
	// delayed refunds flushed by sibling replicas unblock this replica immediately.
	if m.ddbClient != nil && !m.ddbStrict {
		return m.reserveAsyncDynamo(ctx, req, reserve, hKey, dKey, sKey, now)
	}

	// 3. Pure In-Memory mode.
	m.mu.Lock()
	m.scopeLimits[req.Scope] = req.Limits

	if req.Limits.HourlyMicros > 0 {
		cur := m.hourly[hKey]
		if cur+reserve > req.Limits.HourlyMicros {
			m.rejected[req.Scope]++
			m.mu.Unlock()
			return nil, &Rejection{
				Scope:          req.Scope,
				Window:         "hourly",
				LimitMicros:    req.Limits.HourlyMicros,
				CurrentMicros:  cur,
				ReservedMicros: reserve,
				RetryAfterSec:  hourlyRetryAfter(now),
			}
		}
	}
	if req.Limits.DailyMicros > 0 {
		cur := m.daily[dKey]
		if cur+reserve > req.Limits.DailyMicros {
			m.rejected[req.Scope]++
			m.mu.Unlock()
			return nil, &Rejection{
				Scope:          req.Scope,
				Window:         "daily",
				LimitMicros:    req.Limits.DailyMicros,
				CurrentMicros:  cur,
				ReservedMicros: reserve,
				RetryAfterSec:  dailyRetryAfter(now),
			}
		}
	}
	if sKey != "" && req.Limits.SessionMicros > 0 {
		var cur int64
		if se, ok := m.sessions[sKey]; ok {
			cur = se.micros
		}
		if cur+reserve > req.Limits.SessionMicros {
			m.rejected[req.Scope]++
			m.mu.Unlock()
			return nil, &Rejection{
				Scope:          req.Scope,
				Window:         "session",
				LimitMicros:    req.Limits.SessionMicros,
				CurrentMicros:  cur,
				ReservedMicros: reserve,
				RetryAfterSec:  3600,
			}
		}
	}

	m.hourly[hKey] += reserve
	m.daily[dKey] += reserve
	m.inFlight[req.Scope] += reserve
	if sKey != "" {
		m.addLocalSessionLocked(sKey, reserve, now)
	}
	m.mu.Unlock()

	return &Ticket{
		ledger:         m,
		scope:          req.Scope,
		hourKey:        hKey,
		dayKey:         dKey,
		sessionKey:     sKey,
		reservedMicros: reserve,
	}, nil
}

func (m *MemoryLedger) reserveAsyncDynamo(ctx context.Context, req ReserveRequest, reserve int64, hKey, dKey, sKey string, now time.Time) (*Ticket, *Rejection) {
	refreshedOnce := false
	for {
		m.mu.Lock()
		m.scopeLimits[req.Scope] = req.Limits
		m.trackedKeys[hKey] = true
		m.trackedKeys[dKey] = true
		var unseeded []string
		if !m.seededKeys[hKey] {
			m.seededKeys[hKey] = true
			unseeded = append(unseeded, hKey)
		}
		if !m.seededKeys[dKey] {
			m.seededKeys[dKey] = true
			unseeded = append(unseeded, dKey)
		}
		if sKey != "" {
			m.trackedKeys[sKey] = true
			if !m.seededKeys[sKey] {
				m.seededKeys[sKey] = true
				unseeded = append(unseeded, sKey)
			}
		}
		if len(unseeded) > 0 {
			m.mu.Unlock()
			refreshedOnce = true
			m.refreshRemoteKeys(ctx, unseeded)
			continue
		}

		hCur := m.effectiveAsyncLocked(hKey)
		dCur := m.effectiveAsyncLocked(dKey)
		sCur := int64(0)
		if sKey != "" {
			sCur = m.effectiveAsyncLocked(sKey)
		}

		wouldRejectWindow := ""
		if req.Limits.HourlyMicros > 0 && hCur+reserve > req.Limits.HourlyMicros {
			wouldRejectWindow = "hourly"
		} else if req.Limits.DailyMicros > 0 && dCur+reserve > req.Limits.DailyMicros {
			wouldRejectWindow = "daily"
		} else if sKey != "" && req.Limits.SessionMicros > 0 && sCur+reserve > req.Limits.SessionMicros {
			wouldRejectWindow = "session"
		}

		if wouldRejectWindow != "" && !refreshedOnce {
			m.mu.Unlock()
			refreshedOnce = true
			keys := []string{hKey, dKey}
			if sKey != "" {
				keys = append(keys, sKey)
			}
			m.refreshRemoteKeys(ctx, keys)
			continue
		}

		if wouldRejectWindow != "" {
			m.rejected[req.Scope]++
			m.mu.Unlock()
			switch wouldRejectWindow {
			case "hourly":
				return nil, &Rejection{
					Scope:          req.Scope,
					Window:         "hourly",
					LimitMicros:    req.Limits.HourlyMicros,
					CurrentMicros:  hCur,
					ReservedMicros: reserve,
					RetryAfterSec:  hourlyRetryAfter(now),
				}
			case "daily":
				return nil, &Rejection{
					Scope:          req.Scope,
					Window:         "daily",
					LimitMicros:    req.Limits.DailyMicros,
					CurrentMicros:  dCur,
					ReservedMicros: reserve,
					RetryAfterSec:  dailyRetryAfter(now),
				}
			default:
				return nil, &Rejection{
					Scope:          req.Scope,
					Window:         "session",
					LimitMicros:    req.Limits.SessionMicros,
					CurrentMicros:  sCur,
					ReservedMicros: reserve,
					RetryAfterSec:  3600,
				}
			}
		}

		m.pendingDelta[hKey] += reserve
		m.pendingDelta[dKey] += reserve
		if sKey != "" {
			m.pendingDelta[sKey] += reserve
		}
		m.hourly[hKey] = m.effectiveAsyncLocked(hKey)
		m.daily[dKey] = m.effectiveAsyncLocked(dKey)
		m.inFlight[req.Scope] += reserve
		m.mu.Unlock()

		return &Ticket{
			ledger:         m,
			scope:          req.Scope,
			hourKey:        hKey,
			dayKey:         dKey,
			sessionKey:     sKey,
			reservedMicros: reserve,
		}, nil
	}
}

func (m *MemoryLedger) effectiveAsyncLocked(pk string) int64 {
	return maxZero(m.remoteSynced[pk] + m.flushingDelta[pk] + m.pendingDelta[pk])
}

func (m *MemoryLedger) addLocalSessionLocked(sKey string, reserve int64, now time.Time) {
	se, ok := m.sessions[sKey]
	if !ok {
		if len(m.sessions) > 10000 {
			m.evictOldSessionsLocked(now)
		}
		se = &sessionEntry{}
		m.sessions[sKey] = se
	}
	se.micros += reserve
	se.updatedAt = now
}

func (m *MemoryLedger) settle(t *Ticket, actualMicros, cacheSavedMicros int64) error {
	delta := actualMicros - t.reservedMicros

	if t.strictDynamo && m.ddbClient != nil {
		m.mu.Lock()
		m.inFlight[t.scope] = maxZero(m.inFlight[t.scope] - t.reservedMicros)
		if actualMicros > 0 {
			m.totalSpent[t.scope] += actualMicros
		}
		if cacheSavedMicros > 0 {
			m.cacheSaved[t.scope] += cacheSavedMicros
		}
		if delta != 0 {
			m.queueStrictDeltaLocked(t.hourKey, delta)
			m.queueStrictDeltaLocked(t.dayKey, delta)
			if t.sessionKey != "" {
				m.queueStrictDeltaLocked(t.sessionKey, delta)
			}
			m.hourly[t.hourKey] = maxZero(m.hourly[t.hourKey] + delta)
			m.daily[t.dayKey] = maxZero(m.daily[t.dayKey] + delta)
		}
		hasPending := len(m.pendingStrict) > 0
		m.mu.Unlock()

		if delta == 0 && !hasPending {
			return m.Err()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		return m.flushStrictPending(ctx)
	}

	m.mu.Lock()
	m.inFlight[t.scope] = maxZero(m.inFlight[t.scope] - t.reservedMicros)
	if m.ddbClient != nil && !m.ddbStrict {
		if delta != 0 {
			m.pendingDelta[t.hourKey] += delta
			m.pendingDelta[t.dayKey] += delta
			if t.sessionKey != "" {
				m.pendingDelta[t.sessionKey] += delta
			}
		}
		m.hourly[t.hourKey] = m.effectiveAsyncLocked(t.hourKey)
		m.daily[t.dayKey] = m.effectiveAsyncLocked(t.dayKey)
	} else {
		m.hourly[t.hourKey] = maxZero(m.hourly[t.hourKey] + delta)
		m.daily[t.dayKey] = maxZero(m.daily[t.dayKey] + delta)
		if t.sessionKey != "" {
			if se, ok := m.sessions[t.sessionKey]; ok {
				se.micros = maxZero(se.micros + delta)
				se.updatedAt = m.nowFn().UTC()
			}
		}
	}
	if actualMicros > 0 {
		m.totalSpent[t.scope] += actualMicros
	}
	if cacheSavedMicros > 0 {
		m.cacheSaved[t.scope] += cacheSavedMicros
	}
	m.mu.Unlock()
	return nil
}

func (m *MemoryLedger) queueStrictDeltaLocked(pk string, delta int64) {
	if delta == 0 {
		return
	}
	next := m.pendingStrict[pk] + delta
	if next == 0 {
		delete(m.pendingStrict, pk)
		delete(m.keySyncErrs, pk)
	} else {
		m.pendingStrict[pk] = next
	}
}

// flushStrictPending drains all queued strict-mode adjustments to DynamoDB one key at a time under flushMu.
// Keys whose UpdateItem succeeds are removed permanently; keys that fail are re-queued atomically so
// subsequent FlushNow / repeat Commit / background retries apply each failed adjustment exactly once.
func (m *MemoryLedger) flushStrictPending(ctx context.Context) error {
	m.flushMu.Lock()
	defer m.flushMu.Unlock()

	m.mu.Lock()
	if len(m.pendingStrict) == 0 {
		m.lastSyncErr = nil
		m.mu.Unlock()
		return nil
	}
	keys := make([]string, 0, len(m.pendingStrict))
	batch := make(map[string]int64, len(m.pendingStrict))
	for pk, d := range m.pendingStrict {
		if d == 0 {
			delete(m.pendingStrict, pk)
			delete(m.keySyncErrs, pk)
			continue
		}
		keys = append(keys, pk)
		batch[pk] = d
	}
	m.pendingStrict = make(map[string]int64)
	m.mu.Unlock()

	sort.Strings(keys)
	ttl := m.nowFn().UTC().Add(7 * 24 * time.Hour).Unix()
	var errs []error

	for _, pk := range keys {
		delta := batch[pk]
		newVal, err := m.addDynamoDelta(ctx, pk, delta, ttl)
		m.mu.Lock()
		if err != nil {
			m.queueStrictDeltaLocked(pk, delta)
			m.keySyncErrs[pk] = err
			m.lastSyncErr = err
			errs = append(errs, fmt.Errorf("%s: %w", pk, err))
			m.mu.Unlock()
			continue
		}
		delete(m.keySyncErrs, pk)
		// Reconcile local mirror with authoritative DynamoDB value plus any brand-new strict delta queued concurrently.
		effective := maxZero(newVal + m.pendingStrict[pk])
		if stringsContainsWindow(pk, "|h|") {
			m.hourly[pk] = effective
		} else if stringsContainsWindow(pk, "|d|") {
			m.daily[pk] = effective
		}
		if len(m.pendingStrict) == 0 && len(m.keySyncErrs) == 0 {
			m.lastSyncErr = nil
		}
		m.mu.Unlock()
	}

	return errors.Join(errs...)
}

func (m *MemoryLedger) Snapshot() []ScopeStatus {
	now := m.nowFn().UTC()
	hourBucket := now.Format("2006-01-02T15")
	dayBucket := now.Format("2006-01-02")

	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]ScopeStatus, 0, len(m.scopeLimits))
	for scope, lim := range m.scopeLimits {
		hKey := scope + "|h|" + hourBucket
		dKey := scope + "|d|" + dayBucket
		var hSpent, dSpent int64
		if m.ddbClient != nil && !m.ddbStrict {
			hSpent = m.effectiveAsyncLocked(hKey)
			dSpent = m.effectiveAsyncLocked(dKey)
		} else {
			hSpent = m.hourly[hKey]
			dSpent = m.daily[dKey]
		}
		var pendingMicros int64
		var syncErrMsg string
		if m.ddbStrict {
			pendingMicros = m.pendingStrict[hKey]
			if pendingMicros == 0 {
				pendingMicros = m.pendingStrict[dKey]
			}
			if e := m.keySyncErrs[hKey]; e != nil {
				syncErrMsg = e.Error()
			} else if e := m.keySyncErrs[dKey]; e != nil {
				syncErrMsg = e.Error()
			}
		} else if m.lastSyncErr != nil {
			syncErrMsg = m.lastSyncErr.Error()
		}
		out = append(out, ScopeStatus{
			Scope:                scope,
			HourBucket:           hourBucket,
			HourlySpentUSD:       float64(hSpent) / float64(catalog.MicrosPerUSD),
			HourlyLimitUSD:       float64(lim.HourlyMicros) / float64(catalog.MicrosPerUSD),
			DayBucket:            dayBucket,
			DailySpentUSD:        float64(dSpent) / float64(catalog.MicrosPerUSD),
			DailyLimitUSD:        float64(lim.DailyMicros) / float64(catalog.MicrosPerUSD),
			InFlightUSD:          float64(m.inFlight[scope]) / float64(catalog.MicrosPerUSD),
			TotalSpentUSD:        float64(m.totalSpent[scope]) / float64(catalog.MicrosPerUSD),
			CacheSavedUSD:        float64(m.cacheSaved[scope]) / float64(catalog.MicrosPerUSD),
			RejectedRequests:     m.rejected[scope],
			PendingAdjustmentUSD: float64(pendingMicros) / float64(catalog.MicrosPerUSD),
			SyncError:            syncErrMsg,
		})
	}
	return out
}

func (m *MemoryLedger) evictOldSessionsLocked(now time.Time) {
	cutoff := now.Add(-24 * time.Hour)
	for k, v := range m.sessions {
		if v.updatedAt.Before(cutoff) {
			delete(m.sessions, k)
		}
	}
}

func (m *MemoryLedger) backgroundFlushLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			if m.ddbStrict {
				m.mu.Lock()
				hasPending := len(m.pendingStrict) > 0
				m.mu.Unlock()
				if hasPending {
					_ = m.flushStrictPending(ctx)
				}
			} else {
				_ = m.flushPendingToDynamo(ctx)
			}
			cancel()
		}
	}
}

func (m *MemoryLedger) flushPendingToDynamo(ctx context.Context) error {
	m.flushMu.Lock()
	defer m.flushMu.Unlock()

	now := m.nowFn().UTC()
	hourSuffix := "|h|" + now.Format("2006-01-02T15")
	daySuffix := "|d|" + now.Format("2006-01-02")

	m.mu.Lock()
	batch := make(map[string]int64, len(m.pendingDelta))
	for k, v := range m.pendingDelta {
		if v != 0 {
			batch[k] = v
			m.flushingDelta[k] += v
		}
	}
	m.pendingDelta = make(map[string]int64)

	var pollKeys []string
	for k := range m.trackedKeys {
		if !stringsContainsWindow(k, hourSuffix) && !stringsContainsWindow(k, daySuffix) && !stringsContainsWindow(k, "|s|") {
			delete(m.trackedKeys, k)
			continue
		}
		if _, inBatch := batch[k]; !inBatch {
			pollKeys = append(pollKeys, k)
		}
	}
	m.mu.Unlock()

	ttl := now.Add(7 * 24 * time.Hour).Unix()
	var errs []error
	for pk, delta := range batch {
		globalVal, err := m.addDynamoDelta(ctx, pk, delta, ttl)
		m.mu.Lock()
		m.flushingDelta[pk] -= delta
		if m.flushingDelta[pk] == 0 {
			delete(m.flushingDelta, pk)
		}
		if err != nil {
			m.pendingDelta[pk] += delta
			m.keySyncErrs[pk] = err
			m.lastSyncErr = err
			errs = append(errs, fmt.Errorf("%s: %w", pk, err))
			m.mu.Unlock()
			continue
		}
		delete(m.keySyncErrs, pk)
		m.remoteSynced[pk] = maxZero(globalVal)
		m.syncLocalMirrorLocked(pk)
		if len(m.keySyncErrs) == 0 {
			m.lastSyncErr = nil
		}
		m.mu.Unlock()
	}

	if len(pollKeys) > 0 {
		m.refreshRemoteKeys(ctx, pollKeys)
	}
	return errors.Join(errs...)
}

func (m *MemoryLedger) refreshRemoteKeys(ctx context.Context, keys []string) {
	for _, pk := range keys {
		val, ok, err := m.getDynamoBalance(ctx, pk)
		if err != nil {
			continue
		}
		m.mu.Lock()
		if ok {
			m.remoteSynced[pk] = maxZero(val)
		} else {
			m.remoteSynced[pk] = 0
		}
		m.syncLocalMirrorLocked(pk)
		m.mu.Unlock()
	}
}

func (m *MemoryLedger) syncLocalMirrorLocked(pk string) {
	eff := m.effectiveAsyncLocked(pk)
	if stringsContainsWindow(pk, "|h|") {
		m.hourly[pk] = eff
	} else if stringsContainsWindow(pk, "|d|") {
		m.daily[pk] = eff
	}
}

type strictWindowSpec struct {
	window     string
	pk         string
	limit      int64
	pendingPos int64
	retry      int
}

func (m *MemoryLedger) strictDynamoReserve(ctx context.Context, req ReserveRequest, reserve int64, hKey, dKey, sKey string, now time.Time) *Rejection {
	ttl := now.Add(7 * 24 * time.Hour).Unix()

	// Account for any positive unapplied local surcharge on this replica so an outage during a
	// surcharge Commit cannot let subsequent reservations exceed the cap before the surcharge flushes.
	m.mu.Lock()
	hPendingPos := maxZero(m.pendingStrict[hKey])
	dPendingPos := maxZero(m.pendingStrict[dKey])
	sPendingPos := int64(0)
	if sKey != "" {
		sPendingPos = maxZero(m.pendingStrict[sKey])
	}
	m.mu.Unlock()

	if req.Limits.HourlyMicros > 0 && reserve+hPendingPos > req.Limits.HourlyMicros {
		cur, _, _ := m.getDynamoBalance(ctx, hKey)
		return &Rejection{
			Scope:          req.Scope,
			Window:         "hourly",
			LimitMicros:    req.Limits.HourlyMicros,
			CurrentMicros:  maxZero(cur + hPendingPos),
			ReservedMicros: reserve,
			RetryAfterSec:  hourlyRetryAfter(now),
		}
	}
	if req.Limits.DailyMicros > 0 && reserve+dPendingPos > req.Limits.DailyMicros {
		cur, _, _ := m.getDynamoBalance(ctx, dKey)
		return &Rejection{
			Scope:          req.Scope,
			Window:         "daily",
			LimitMicros:    req.Limits.DailyMicros,
			CurrentMicros:  maxZero(cur + dPendingPos),
			ReservedMicros: reserve,
			RetryAfterSec:  dailyRetryAfter(now),
		}
	}
	if sKey != "" && req.Limits.SessionMicros > 0 && reserve+sPendingPos > req.Limits.SessionMicros {
		cur, _, _ := m.getDynamoBalance(ctx, sKey)
		return &Rejection{
			Scope:          req.Scope,
			Window:         "session",
			LimitMicros:    req.Limits.SessionMicros,
			CurrentMicros:  maxZero(cur + sPendingPos),
			ReservedMicros: reserve,
			RetryAfterSec:  3600,
		}
	}

	var limited []strictWindowSpec
	var unlimited []string

	if req.Limits.HourlyMicros > 0 {
		limited = append(limited, strictWindowSpec{window: "hourly", pk: hKey, limit: req.Limits.HourlyMicros, pendingPos: hPendingPos, retry: hourlyRetryAfter(now)})
	} else {
		unlimited = append(unlimited, hKey)
	}
	if req.Limits.DailyMicros > 0 {
		limited = append(limited, strictWindowSpec{window: "daily", pk: dKey, limit: req.Limits.DailyMicros, pendingPos: dPendingPos, retry: dailyRetryAfter(now)})
	} else {
		unlimited = append(unlimited, dKey)
	}
	if sKey != "" {
		if req.Limits.SessionMicros > 0 {
			limited = append(limited, strictWindowSpec{window: "session", pk: sKey, limit: req.Limits.SessionMicros, pendingPos: sPendingPos, retry: 3600})
		} else {
			unlimited = append(unlimited, sKey)
		}
	}

	type appliedKey struct {
		pk     string
		newVal int64
	}
	applied := make([]appliedKey, 0, len(limited))

	// Phase 1: Conditionally reserve ONLY across limited windows first.
	// If window K rejects, windows K..N were never incremented in DynamoDB, and we roll back ONLY 0..K-1.
	// If a rollback write itself fails transiently, preserve the negative rollback delta in pendingStrict for recovery.
	for _, spec := range limited {
		maxPrior := spec.limit - spec.pendingPos - reserve
		ok, newVal, curVal := m.conditionalDynamoAdd(ctx, spec.pk, reserve, maxPrior, ttl)
		if !ok {
			if len(applied) > 0 && reserve != 0 {
				rbCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				for _, prev := range applied {
					if v, err := m.addDynamoDelta(rbCtx, prev.pk, -reserve, ttl); err == nil {
						m.updateStrictMirror(prev.pk, maxZero(v))
					} else {
						m.mu.Lock()
						m.queueStrictDeltaLocked(prev.pk, -reserve)
						m.keySyncErrs[prev.pk] = err
						m.lastSyncErr = err
						m.mu.Unlock()
					}
				}
				cancel()
			}
			m.updateStrictMirror(spec.pk, maxZero(curVal))
			return &Rejection{
				Scope:          req.Scope,
				Window:         spec.window,
				LimitMicros:    spec.limit,
				CurrentMicros:  maxZero(curVal + spec.pendingPos),
				ReservedMicros: reserve,
				RetryAfterSec:  spec.retry,
			}
		}
		applied = append(applied, appliedKey{pk: spec.pk, newVal: newVal})
	}

	// Phase 2: All limited windows succeeded; record spend in any unlimited tracking windows.
	// If an unlimited tracking write fails transiently, queue it in pendingStrict for recovery.
	for _, pk := range unlimited {
		if reserve != 0 {
			if v, err := m.addDynamoDelta(ctx, pk, reserve, ttl); err == nil {
				m.updateStrictMirror(pk, maxZero(v))
			} else {
				m.mu.Lock()
				m.queueStrictDeltaLocked(pk, reserve)
				m.keySyncErrs[pk] = err
				m.lastSyncErr = err
				m.mu.Unlock()
			}
		}
	}
	for _, ap := range applied {
		m.updateStrictMirror(ap.pk, maxZero(ap.newVal))
	}
	return nil
}

func (m *MemoryLedger) updateStrictMirror(pk string, val int64) {
	m.mu.Lock()
	eff := maxZero(val + m.pendingStrict[pk])
	if stringsContainsWindow(pk, "|h|") {
		m.hourly[pk] = eff
	} else if stringsContainsWindow(pk, "|d|") {
		m.daily[pk] = eff
	}
	m.mu.Unlock()
}

func (m *MemoryLedger) conditionalDynamoAdd(ctx context.Context, pk string, delta, maxPrior, ttl int64) (ok bool, newVal int64, curVal int64) {
	if maxPrior < 0 {
		cur, _, _ := m.getDynamoBalance(ctx, pk)
		return false, 0, cur
	}
	out, err := m.ddbClient.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(m.ddbTable),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: pk},
		},
		UpdateExpression:    aws.String("ADD spent_micros :d SET #ttl = :ttl"),
		ConditionExpression: aws.String("attribute_not_exists(spent_micros) OR spent_micros <= :max_prior"),
		ExpressionAttributeNames: map[string]string{
			"#ttl": "ttl",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":d":         &types.AttributeValueMemberN{Value: strconv.FormatInt(delta, 10)},
			":max_prior": &types.AttributeValueMemberN{Value: strconv.FormatInt(maxPrior, 10)},
			":ttl":       &types.AttributeValueMemberN{Value: strconv.FormatInt(ttl, 10)},
		},
		ReturnValues:                        types.ReturnValueUpdatedNew,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	if err != nil {
		var ccf *types.ConditionalCheckFailedException
		if errors.As(err, &ccf) && len(ccf.Item) > 0 {
			if v, parsed := parseSpentAttr(ccf.Item); parsed {
				return false, 0, v
			}
		}
		if cur, found, gErr := m.getDynamoBalance(ctx, pk); gErr == nil && found {
			return false, 0, cur
		}
		return false, 0, maxPrior + 1
	}
	if v, parsed := parseSpentAttr(out.Attributes); parsed {
		return true, v, v
	}
	return true, delta, delta
}

func (m *MemoryLedger) addDynamoDelta(ctx context.Context, pk string, delta, ttl int64) (int64, error) {
	out, err := m.ddbClient.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(m.ddbTable),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: pk},
		},
		UpdateExpression: aws.String("ADD spent_micros :d SET #ttl = :ttl"),
		ExpressionAttributeNames: map[string]string{
			"#ttl": "ttl",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":d":   &types.AttributeValueMemberN{Value: strconv.FormatInt(delta, 10)},
			":ttl": &types.AttributeValueMemberN{Value: strconv.FormatInt(ttl, 10)},
		},
		ReturnValues: types.ReturnValueUpdatedNew,
	})
	if err != nil {
		return 0, err
	}
	v, _ := parseSpentAttr(out.Attributes)
	return v, nil
}

func (m *MemoryLedger) getDynamoBalance(ctx context.Context, pk string) (int64, bool, error) {
	out, err := m.ddbClient.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(m.ddbTable),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: pk},
		},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return 0, false, err
	}
	if len(out.Item) == 0 {
		return 0, false, nil
	}
	v, ok := parseSpentAttr(out.Item)
	return v, ok, nil
}

func parseSpentAttr(attrs map[string]types.AttributeValue) (int64, bool) {
	if attrs == nil {
		return 0, false
	}
	attr, ok := attrs["spent_micros"].(*types.AttributeValueMemberN)
	if !ok {
		return 0, false
	}
	v, err := strconv.ParseInt(attr.Value, 10, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}

func hourlyRetryAfter(now time.Time) int {
	return int(now.Truncate(time.Hour).Add(time.Hour).Sub(now).Seconds()) + 1
}

func dailyRetryAfter(now time.Time) int {
	nextDay := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, time.UTC)
	return int(nextDay.Sub(now).Seconds()) + 1
}

func stringsContainsWindow(pk, marker string) bool {
	for i := 0; i+len(marker) <= len(pk); i++ {
		if pk[i:i+len(marker)] == marker {
			return true
		}
	}
	return false
}

func maxZero(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}
