package ledger

import (
	"context"
	"errors"
	"fmt"
	"math"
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
	id             string
	ledger         *MemoryLedger
	scope          string
	hourKey        string
	dayKey         string
	sessionKey     string
	rowEpochs      map[string]string
	cappedKeys     map[string]bool
	reservedMicros int64
	strictDynamo   bool
}

// Commit settles the reservation with exact observed micro-USD cost and optional prompt-cache savings.
// Each non-zero adjustment carries a durable per-adjustment identity atomically recorded in DynamoDB
// so ambiguous/lost write acknowledgements, retries, and post-crash journal replays converge at most once.
func (t *Ticket) Commit(actualMicros, cacheSavedMicros int64) error {
	if t == nil || t.ledger == nil {
		return nil
	}
	if !t.settled.CompareAndSwap(false, true) {
		if t.strictDynamo && t.ledger.ddbClient != nil {
			t.ledger.mu.Lock()
			needsRetry := len(t.ledger.strictPending) > 0 || len(t.ledger.keySyncErrs) > 0 || t.ledger.lastSyncErr != nil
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
	flushMu       sync.Mutex // Serializes full-batch flush passes
	keyLocksMu    sync.Mutex
	keyLocks      map[string]chan struct{} // Per-key mutexes coordinating strict admissions and in-flight settlement writes
	closeOnce     sync.Once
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

	strictPending   map[string]*strictAdjustment // Active & failed strict adjustments keyed by durable adjustment ID
	unpersistedKeys map[string]bool              // Keys whose surcharge failed both DynamoDB and local disk journal (fail-closed)
	keySyncErrs     map[string]error             // Unresolved per-key DynamoDB/journal sync errors
	lastSyncErr     error                        // Most recent unresolved sync error across any key
	closeErr        error                        // Any error encountered while flushing during Close()

	ddbClient   DynamoAPI
	ddbTable    string
	ddbStrict   bool
	journalPath string
	stopCh      chan struct{}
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
		nowFn:           nowFn,
		keyLocks:        make(map[string]chan struct{}),
		scopeLimits:     limits,
		hourly:          make(map[string]int64),
		daily:           make(map[string]int64),
		sessions:        make(map[string]*sessionEntry),
		inFlight:        make(map[string]int64),
		totalSpent:      make(map[string]int64),
		cacheSaved:      make(map[string]int64),
		rejected:        make(map[string]int64),
		pendingDelta:    make(map[string]int64),
		flushingDelta:   make(map[string]int64),
		remoteSynced:    make(map[string]int64),
		trackedKeys:     make(map[string]bool),
		seededKeys:      make(map[string]bool),
		strictPending:   make(map[string]*strictAdjustment),
		unpersistedKeys: make(map[string]bool),
		keySyncErrs:     make(map[string]error),
		stopCh:          make(chan struct{}),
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
	m.journalPath = cfg.State.JournalPath
	if m.journalPath == "" && m.ddbTable != "" {
		m.journalPath = defaultJournalPath(m.ddbTable)
	}

	seedCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	if m.ddbStrict {
		m.loadStrictJournalOnStartup(seedCtx)
	}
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

func (m *MemoryLedger) loadStrictJournalOnStartup(ctx context.Context) {
	entries, err := loadJournalEntries(m.journalPath, m.ddbTable)
	if err != nil {
		m.mu.Lock()
		m.lastSyncErr = err
		m.mu.Unlock()
		return
	}
	if len(entries) == 0 {
		return
	}
	m.mu.Lock()
	for _, e := range entries {
		m.strictPending[e.ID] = e
	}
	m.mu.Unlock()
	_ = m.flushStrictPending(ctx)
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

// Close stops background synchronization and performs a final synchronous flush of any pending adjustments,
// returning any unresolved flush error so shutdown failures are surfaced to callers and logs.
func (m *MemoryLedger) Close() error {
	m.closeOnce.Do(func() {
		close(m.stopCh)
	})
	if m.ddbClient != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		err := m.FlushNow(ctx)
		m.mu.Lock()
		m.closeErr = err
		m.mu.Unlock()
		return err
	}
	return nil
}

// CloseErr returns any error encountered during Close().
func (m *MemoryLedger) CloseErr() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.closeErr
}

// Err returns any currently unresolved DynamoDB settlement, journal, or shutdown flush error, or nil when converged.
func (m *MemoryLedger) Err() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.keySyncErrs) == 0 {
		if m.lastSyncErr != nil {
			return m.lastSyncErr
		}
		return m.closeErr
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
		// Also pick up any newly persisted crash-journal entries written by a prior terminated instance on this host.
		m.importNewJournalEntries()
		return m.flushStrictPending(ctx)
	}
	return m.flushPendingToDynamo(ctx)
}

func (m *MemoryLedger) importNewJournalEntries() {
	if m.journalPath == "" {
		return
	}
	entries, err := loadJournalEntries(m.journalPath, m.ddbTable)
	if err != nil || len(entries) == 0 {
		return
	}
	m.mu.Lock()
	for _, e := range entries {
		if _, exists := m.strictPending[e.ID]; !exists {
			m.strictPending[e.ID] = e
		}
	}
	m.mu.Unlock()
}

func (m *MemoryLedger) getKeyLock(pk string) chan struct{} {
	m.keyLocksMu.Lock()
	ch, ok := m.keyLocks[pk]
	if !ok {
		ch = make(chan struct{}, 1)
		m.keyLocks[pk] = ch
	}
	m.keyLocksMu.Unlock()
	return ch
}

func (m *MemoryLedger) lockKey(ctx context.Context, pk string) bool {
	ch := m.getKeyLock(pk)
	select {
	case ch <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (m *MemoryLedger) unlockKey(pk string) {
	ch := m.getKeyLock(pk)
	<-ch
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

	// 1. Strict DynamoDB mode: DynamoDB conditional updates + per-key settlement barriers are the sole gatekeeper.
	if m.ddbClient != nil && m.ddbStrict {
		m.mu.Lock()
		m.scopeLimits[req.Scope] = req.Limits
		hasPendingStrict := len(m.strictPending) > 0
		m.mu.Unlock()

		// Non-blocking drain if idle; if a flush is currently in-flight, per-key lockKey/pendingPos coordinates directly.
		if hasPendingStrict {
			m.tryFlushStrictPending(ctx)
		}

		rowEpochs, cappedKeys, rej := m.strictDynamoReserve(ctx, req, reserve, hKey, dKey, sKey, now)
		if rej != nil {
			m.mu.Lock()
			m.rejected[req.Scope]++
			m.mu.Unlock()
			return nil, rej
		}

		m.mu.Lock()
		m.inFlight[req.Scope] = satAdd(m.inFlight[req.Scope], reserve)
		m.mu.Unlock()

		return &Ticket{
			id:             newCompactID(),
			ledger:         m,
			scope:          req.Scope,
			hourKey:        hKey,
			dayKey:         dKey,
			sessionKey:     sKey,
			rowEpochs:      rowEpochs,
			cappedKeys:     cappedKeys,
			reservedMicros: reserve,
			strictDynamo:   true,
		}, nil
	}

	// 2. Async Batched DynamoDB mode.
	if m.ddbClient != nil && !m.ddbStrict {
		return m.reserveAsyncDynamo(ctx, req, reserve, hKey, dKey, sKey, now)
	}

	// 3. Pure In-Memory mode (checked against signed int64 overflow).
	m.mu.Lock()
	m.scopeLimits[req.Scope] = req.Limits

	if req.Limits.HourlyMicros > 0 {
		cur := m.hourly[hKey]
		if exceedsLimit(cur, reserve, req.Limits.HourlyMicros) {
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
		if exceedsLimit(cur, reserve, req.Limits.DailyMicros) {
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
		if exceedsLimit(cur, reserve, req.Limits.SessionMicros) {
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

	m.hourly[hKey] = satAdd(m.hourly[hKey], reserve)
	m.daily[dKey] = satAdd(m.daily[dKey], reserve)
	m.inFlight[req.Scope] = satAdd(m.inFlight[req.Scope], reserve)
	if sKey != "" {
		m.addLocalSessionLocked(sKey, reserve, now)
	}
	m.mu.Unlock()

	return &Ticket{
		id:             newCompactID(),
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
		if req.Limits.HourlyMicros > 0 && exceedsLimit(hCur, reserve, req.Limits.HourlyMicros) {
			wouldRejectWindow = "hourly"
		} else if req.Limits.DailyMicros > 0 && exceedsLimit(dCur, reserve, req.Limits.DailyMicros) {
			wouldRejectWindow = "daily"
		} else if sKey != "" && req.Limits.SessionMicros > 0 && exceedsLimit(sCur, reserve, req.Limits.SessionMicros) {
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

		m.pendingDelta[hKey] = satAdd(m.pendingDelta[hKey], reserve)
		m.pendingDelta[dKey] = satAdd(m.pendingDelta[dKey], reserve)
		if sKey != "" {
			m.pendingDelta[sKey] = satAdd(m.pendingDelta[sKey], reserve)
		}
		m.hourly[hKey] = m.effectiveAsyncLocked(hKey)
		m.daily[dKey] = m.effectiveAsyncLocked(dKey)
		m.inFlight[req.Scope] = satAdd(m.inFlight[req.Scope], reserve)
		m.mu.Unlock()

		return &Ticket{
			id:             newCompactID(),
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
	return maxZero(satAdd(satAdd(m.remoteSynced[pk], m.flushingDelta[pk]), m.pendingDelta[pk]))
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
	se.micros = satAdd(se.micros, reserve)
	se.updatedAt = now
}

func (m *MemoryLedger) settle(t *Ticket, actualMicros, cacheSavedMicros int64) error {
	delta := actualMicros - t.reservedMicros

	if t.strictDynamo && m.ddbClient != nil {
		var newAdjs []*strictAdjustment
		m.mu.Lock()
		m.inFlight[t.scope] = maxZero(satSub(m.inFlight[t.scope], t.reservedMicros))
		if actualMicros > 0 {
			m.totalSpent[t.scope] = satAdd(m.totalSpent[t.scope], actualMicros)
		}
		if cacheSavedMicros > 0 {
			m.cacheSaved[t.scope] = satAdd(m.cacheSaved[t.scope], cacheSavedMicros)
		}
		if delta != 0 {
			hAdj := &strictAdjustment{
				ID:       t.id + "|h",
				Table:    m.ddbTable,
				PK:       t.hourKey,
				Scope:    t.scope,
				RowEpoch: t.rowEpochs[t.hourKey],
				Delta:    delta,
				Capped:   t.cappedKeys[t.hourKey],
			}
			dAdj := &strictAdjustment{
				ID:       t.id + "|d",
				Table:    m.ddbTable,
				PK:       t.dayKey,
				Scope:    t.scope,
				RowEpoch: t.rowEpochs[t.dayKey],
				Delta:    delta,
				Capped:   t.cappedKeys[t.dayKey],
			}
			m.strictPending[hAdj.ID] = hAdj
			m.strictPending[dAdj.ID] = dAdj
			newAdjs = append(newAdjs, hAdj.clone(), dAdj.clone())
			if t.sessionKey != "" {
				sAdj := &strictAdjustment{
					ID:       t.id + "|s",
					Table:    m.ddbTable,
					PK:       t.sessionKey,
					Scope:    t.scope,
					RowEpoch: t.rowEpochs[t.sessionKey],
					Delta:    delta,
					Capped:   t.cappedKeys[t.sessionKey],
				}
				m.strictPending[sAdj.ID] = sAdj
				newAdjs = append(newAdjs, sAdj.clone())
			}
			m.hourly[t.hourKey] = maxZero(satAdd(m.hourly[t.hourKey], delta))
			m.daily[t.dayKey] = maxZero(satAdd(m.daily[t.dayKey], delta))
		}
		hasPending := len(m.strictPending) > 0
		m.mu.Unlock()

		var journalErr error
		if len(newAdjs) > 0 {
			journalErr = upsertJournalEntries(m.journalPath, newAdjs)
		}

		if delta == 0 && !hasPending {
			return m.Err()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		flushErr := m.flushStrictPending(ctx)
		if flushErr != nil && journalErr != nil {
			combined := errors.Join(flushErr, fmt.Errorf("persist ledger journal: %w", journalErr))
			m.mu.Lock()
			for _, a := range newAdjs {
				if _, still := m.strictPending[a.ID]; still && a.Delta > 0 {
					m.unpersistedKeys[a.PK] = true
				}
			}
			m.lastSyncErr = combined
			m.mu.Unlock()
			return combined
		}
		return flushErr
	}

	m.mu.Lock()
	m.inFlight[t.scope] = maxZero(satSub(m.inFlight[t.scope], t.reservedMicros))
	if m.ddbClient != nil && !m.ddbStrict {
		if delta != 0 {
			m.pendingDelta[t.hourKey] = satAdd(m.pendingDelta[t.hourKey], delta)
			m.pendingDelta[t.dayKey] = satAdd(m.pendingDelta[t.dayKey], delta)
			if t.sessionKey != "" {
				m.pendingDelta[t.sessionKey] = satAdd(m.pendingDelta[t.sessionKey], delta)
			}
		}
		m.hourly[t.hourKey] = m.effectiveAsyncLocked(t.hourKey)
		m.daily[t.dayKey] = m.effectiveAsyncLocked(t.dayKey)
	} else {
		m.hourly[t.hourKey] = maxZero(satAdd(m.hourly[t.hourKey], delta))
		m.daily[t.dayKey] = maxZero(satAdd(m.daily[t.dayKey], delta))
		if t.sessionKey != "" {
			if se, ok := m.sessions[t.sessionKey]; ok {
				se.micros = maxZero(satAdd(se.micros, delta))
				se.updatedAt = m.nowFn().UTC()
			}
		}
	}
	if actualMicros > 0 {
		m.totalSpent[t.scope] = satAdd(m.totalSpent[t.scope], actualMicros)
	}
	if cacheSavedMicros > 0 {
		m.cacheSaved[t.scope] = satAdd(m.cacheSaved[t.scope], cacheSavedMicros)
	}
	m.mu.Unlock()
	return nil
}

func (m *MemoryLedger) sumPendingStrictLocked(pk string) int64 {
	var total int64
	for _, adj := range m.strictPending {
		if adj.PK == pk && !adj.VerifyEpoch {
			total = satAdd(total, adj.Delta)
		}
	}
	return total
}

func (m *MemoryLedger) pendingPositiveStrictLocked(pk string) int64 {
	var pos int64
	for _, adj := range m.strictPending {
		if adj.PK == pk && !adj.VerifyEpoch && adj.Delta > 0 {
			pos = satAdd(pos, adj.Delta)
		}
	}
	return pos
}

func (m *MemoryLedger) hasPendingForKeyLocked(pk string) bool {
	for _, adj := range m.strictPending {
		if adj.PK == pk {
			return true
		}
	}
	return false
}

func (m *MemoryLedger) hasUnverifiedOrUnpersistedForKeyLocked(pk string) bool {
	if m.unpersistedKeys[pk] {
		return true
	}
	for _, adj := range m.strictPending {
		if adj.PK == pk && adj.VerifyEpoch {
			return true
		}
	}
	return false
}

func (m *MemoryLedger) tryFlushStrictPending(ctx context.Context) {
	if !m.flushMu.TryLock() {
		return
	}
	defer m.flushMu.Unlock()
	_ = m.flushStrictPendingLocked(ctx)
}

func (m *MemoryLedger) flushStrictPending(ctx context.Context) error {
	m.flushMu.Lock()
	defer m.flushMu.Unlock()
	return m.flushStrictPendingLocked(ctx)
}

// flushStrictPendingLocked drains queued strict adjustments one key at a time while holding flushMu.
// Each key's adjustment remains visible in m.strictPending AND serialized under lockKey(pk) until DynamoDB
// confirms application (or proves prior application via applied_adj conditional check), preventing both
// lost-ack double adjustments and concurrent surcharge over-admission.
func (m *MemoryLedger) flushStrictPendingLocked(ctx context.Context) error {
	m.mu.Lock()
	if len(m.strictPending) == 0 {
		m.lastSyncErr = nil
		m.mu.Unlock()
		return nil
	}
	list := make([]*strictAdjustment, 0, len(m.strictPending))
	for _, adj := range m.strictPending {
		list = append(list, adj)
	}
	m.mu.Unlock()

	sort.Slice(list, func(i, j int) bool {
		if list[i].Capped != list[j].Capped {
			return list[i].Capped
		}
		if list[i].PK != list[j].PK {
			return list[i].PK < list[j].PK
		}
		return list[i].ID < list[j].ID
	})

	ttl := m.nowFn().UTC().Add(7 * 24 * time.Hour).Unix()
	var errs []error
	var removedIDs []string

	for _, candidate := range list {
		if !m.lockKey(ctx, candidate.PK) {
			err := ctx.Err()
			if err == nil {
				err = context.Canceled
			}
			errs = append(errs, fmt.Errorf("%s: %w", candidate.PK, err))
			break
		}

		m.mu.Lock()
		curAdj, exists := m.strictPending[candidate.ID]
		if !exists {
			m.mu.Unlock()
			m.unlockKey(candidate.PK)
			continue
		}
		snapAdj := curAdj.clone()
		m.mu.Unlock()

		// Verify startup journal entries against the live DynamoDB row before replaying so stale entries
		// from wiped/recreated tables are discarded while genuine crash entries replay atomically.
		if snapAdj.VerifyEpoch {
			meta, gErr := m.getDynamoItemMeta(ctx, snapAdj.PK)
			if gErr != nil {
				m.mu.Lock()
				m.keySyncErrs[snapAdj.PK] = gErr
				m.lastSyncErr = gErr
				m.mu.Unlock()
				errs = append(errs, fmt.Errorf("%s: %w", snapAdj.PK, gErr))
				m.unlockKey(candidate.PK)
				continue
			}
			stale := (!meta.Found && snapAdj.RowEpoch != "") ||
				(meta.Found && meta.Epoch != "" && snapAdj.RowEpoch != "" && meta.Epoch != snapAdj.RowEpoch)
			if stale {
				m.mu.Lock()
				delete(m.strictPending, snapAdj.ID)
				if !m.hasPendingForKeyLocked(snapAdj.PK) {
					delete(m.keySyncErrs, snapAdj.PK)
				}
				if len(m.strictPending) == 0 && len(m.keySyncErrs) == 0 {
					m.lastSyncErr = nil
				}
				m.mu.Unlock()
				removedIDs = append(removedIDs, snapAdj.ID)
				m.unlockKey(candidate.PK)
				continue
			}
			if meta.Found && meta.AppliedAdj[snapAdj.ID] {
				m.mu.Lock()
				delete(m.strictPending, snapAdj.ID)
				delete(m.unpersistedKeys, snapAdj.PK)
				if !m.hasPendingForKeyLocked(snapAdj.PK) {
					delete(m.keySyncErrs, snapAdj.PK)
				}
				effective := maxZero(satAdd(meta.Spent, m.sumPendingStrictLocked(snapAdj.PK)))
				m.setLocalMirrorLocked(snapAdj.PK, effective)
				if len(m.strictPending) == 0 && len(m.keySyncErrs) == 0 {
					m.lastSyncErr = nil
				}
				m.mu.Unlock()
				removedIDs = append(removedIDs, snapAdj.ID)
				m.unlockKey(candidate.PK)
				continue
			}
			m.mu.Lock()
			if live, ok := m.strictPending[snapAdj.ID]; ok {
				live.VerifyEpoch = false
				snapAdj.VerifyEpoch = false
			}
			m.mu.Unlock()
		}

		newVal, err := m.applyStrictAdjustmentToDynamo(ctx, snapAdj, ttl)
		if err != nil {
			m.mu.Lock()
			var persistCopy *strictAdjustment
			if live, ok := m.strictPending[snapAdj.ID]; ok {
				live.Attempts++
				persistCopy = live.clone()
			}
			m.keySyncErrs[snapAdj.PK] = err
			m.lastSyncErr = err
			m.mu.Unlock()

			if persistCopy != nil {
				if jErr := upsertJournalEntries(m.journalPath, []*strictAdjustment{persistCopy}); jErr != nil {
					err = errors.Join(err, fmt.Errorf("persist ledger journal: %w", jErr))
					m.mu.Lock()
					if persistCopy.Delta > 0 {
						m.unpersistedKeys[snapAdj.PK] = true
					}
					m.keySyncErrs[snapAdj.PK] = err
					m.lastSyncErr = err
					m.mu.Unlock()
				}
			}
			errs = append(errs, fmt.Errorf("%s: %w", snapAdj.PK, err))
			m.unlockKey(candidate.PK)
			continue
		}

		m.mu.Lock()
		delete(m.strictPending, snapAdj.ID)
		delete(m.unpersistedKeys, snapAdj.PK)
		if !m.hasPendingForKeyLocked(snapAdj.PK) {
			delete(m.keySyncErrs, snapAdj.PK)
		}
		effective := maxZero(satAdd(newVal, m.sumPendingStrictLocked(snapAdj.PK)))
		m.setLocalMirrorLocked(snapAdj.PK, effective)
		if len(m.strictPending) == 0 && len(m.keySyncErrs) == 0 {
			m.lastSyncErr = nil
		}
		m.mu.Unlock()

		removedIDs = append(removedIDs, snapAdj.ID)
		m.unlockKey(candidate.PK)
	}

	if len(removedIDs) > 0 {
		_ = removeJournalEntries(m.journalPath, removedIDs)
	}
	return errors.Join(errs...)
}

func (m *MemoryLedger) setLocalMirrorLocked(pk string, effective int64) {
	if stringsContainsWindow(pk, "|h|") {
		m.hourly[pk] = effective
	} else if stringsContainsWindow(pk, "|d|") {
		m.daily[pk] = effective
	}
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
			pendingMicros = m.sumPendingStrictLocked(hKey)
			if pendingMicros == 0 {
				pendingMicros = m.sumPendingStrictLocked(dKey)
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
				hasPending := len(m.strictPending) > 0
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
			m.flushingDelta[k] = satAdd(m.flushingDelta[k], v)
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
		globalVal, err := m.addDynamoDeltaAsync(ctx, pk, delta, ttl)
		m.mu.Lock()
		m.flushingDelta[pk] = satSub(m.flushingDelta[pk], delta)
		if m.flushingDelta[pk] == 0 {
			delete(m.flushingDelta, pk)
		}
		if err != nil {
			m.pendingDelta[pk] = satAdd(m.pendingDelta[pk], delta)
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
	m.setLocalMirrorLocked(pk, eff)
}

type strictWindowSpec struct {
	window string
	pk     string
	limit  int64
	retry  int
}

func (m *MemoryLedger) strictDynamoReserve(
	ctx context.Context,
	req ReserveRequest,
	reserve int64,
	hKey, dKey, sKey string,
	now time.Time,
) (map[string]string, map[string]bool, *Rejection) {
	ttl := now.Add(7 * 24 * time.Hour).Unix()
	freshEpoch := newCompactID()

	var limited []strictWindowSpec
	var unlimited []string
	cappedKeys := make(map[string]bool, 3)
	rowEpochs := make(map[string]string, 3)

	if req.Limits.HourlyMicros > 0 {
		limited = append(limited, strictWindowSpec{window: "hourly", pk: hKey, limit: req.Limits.HourlyMicros, retry: hourlyRetryAfter(now)})
		cappedKeys[hKey] = true
	} else {
		unlimited = append(unlimited, hKey)
	}
	if req.Limits.DailyMicros > 0 {
		limited = append(limited, strictWindowSpec{window: "daily", pk: dKey, limit: req.Limits.DailyMicros, retry: dailyRetryAfter(now)})
		cappedKeys[dKey] = true
	} else {
		unlimited = append(unlimited, dKey)
	}
	if sKey != "" {
		if req.Limits.SessionMicros > 0 {
			limited = append(limited, strictWindowSpec{window: "session", pk: sKey, limit: req.Limits.SessionMicros, retry: 3600})
			cappedKeys[sKey] = true
		} else {
			unlimited = append(unlimited, sKey)
		}
	}

	type appliedKey struct {
		pk     string
		newVal int64
		epoch  string
	}
	applied := make([]appliedKey, 0, len(limited))

	rollbackApplied := func() {
		if len(applied) == 0 || reserve == 0 {
			return
		}
		rbCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		for _, prev := range applied {
			rbAdj := &strictAdjustment{
				ID:       newCompactID() + "|rb",
				Table:    m.ddbTable,
				PK:       prev.pk,
				Scope:    req.Scope,
				RowEpoch: prev.epoch,
				Delta:    -reserve,
				Capped:   true,
			}
			if !m.lockKey(rbCtx, prev.pk) {
				rbAdj.Attempts = 1
				m.recordFailedAuxAdjustment(rbAdj, rbCtx.Err())
				continue
			}
			v, err := m.applyStrictAdjustmentToDynamo(rbCtx, rbAdj, ttl)
			if err == nil {
				m.updateStrictMirror(prev.pk, maxZero(v))
			} else {
				rbAdj.Attempts = 1
				m.recordFailedAuxAdjustment(rbAdj, err)
			}
			m.unlockKey(prev.pk)
		}
	}

	// Phase 1: Conditionally reserve across limited windows one key at a time under lockKey(spec.pk).
	for _, spec := range limited {
		if !m.lockKey(ctx, spec.pk) {
			rollbackApplied()
			return nil, nil, &Rejection{
				Scope:          req.Scope,
				Window:         spec.window,
				LimitMicros:    spec.limit,
				CurrentMicros:  spec.limit,
				ReservedMicros: reserve,
				RetryAfterSec:  1,
			}
		}

		m.mu.Lock()
		blocked := m.hasUnverifiedOrUnpersistedForKeyLocked(spec.pk)
		pendingPos := m.pendingPositiveStrictLocked(spec.pk)
		m.mu.Unlock()

		if blocked {
			cur, _, _ := m.getDynamoBalance(ctx, spec.pk)
			m.unlockKey(spec.pk)
			rollbackApplied()
			return nil, nil, &Rejection{
				Scope:          req.Scope,
				Window:         spec.window,
				LimitMicros:    spec.limit,
				CurrentMicros:  maxZero(satAdd(cur, pendingPos)),
				ReservedMicros: reserve,
				RetryAfterSec:  1,
			}
		}

		if exceedsLimit(pendingPos, reserve, spec.limit) {
			cur, _, _ := m.getDynamoBalance(ctx, spec.pk)
			m.unlockKey(spec.pk)
			rollbackApplied()
			return nil, nil, &Rejection{
				Scope:          req.Scope,
				Window:         spec.window,
				LimitMicros:    spec.limit,
				CurrentMicros:  maxZero(satAdd(cur, pendingPos)),
				ReservedMicros: reserve,
				RetryAfterSec:  spec.retry,
			}
		}

		maxPrior := spec.limit - pendingPos - reserve
		ok, newVal, curVal, rowEpoch := m.conditionalDynamoAdd(ctx, spec.pk, reserve, maxPrior, ttl, freshEpoch)
		m.unlockKey(spec.pk)

		if !ok {
			rollbackApplied()
			m.updateStrictMirror(spec.pk, maxZero(curVal))
			return nil, nil, &Rejection{
				Scope:          req.Scope,
				Window:         spec.window,
				LimitMicros:    spec.limit,
				CurrentMicros:  maxZero(satAdd(curVal, pendingPos)),
				ReservedMicros: reserve,
				RetryAfterSec:  spec.retry,
			}
		}
		rowEpochs[spec.pk] = rowEpoch
		applied = append(applied, appliedKey{pk: spec.pk, newVal: newVal, epoch: rowEpoch})
	}

	// Phase 2: All limited windows succeeded; record spend in any unlimited tracking windows using conditional reservation format.
	for _, pk := range unlimited {
		if reserve != 0 {
			if m.lockKey(ctx, pk) {
				ok, newVal, _, rowEpoch := m.conditionalDynamoAdd(ctx, pk, reserve, math.MaxInt64, ttl, freshEpoch)
				m.unlockKey(pk)
				if ok {
					rowEpochs[pk] = rowEpoch
					m.updateStrictMirror(pk, maxZero(newVal))
				} else {
					uAdj := &strictAdjustment{
						ID:       newCompactID() + "|u",
						Table:    m.ddbTable,
						PK:       pk,
						Scope:    req.Scope,
						Delta:    reserve,
						Capped:   false,
						Attempts: 1,
					}
					m.recordFailedAuxAdjustment(uAdj, errors.New("unlimited reservation tracking write failed"))
				}
			} else {
				uAdj := &strictAdjustment{
					ID:       newCompactID() + "|u",
					Table:    m.ddbTable,
					PK:       pk,
					Scope:    req.Scope,
					Delta:    reserve,
					Capped:   false,
					Attempts: 1,
				}
				m.recordFailedAuxAdjustment(uAdj, ctx.Err())
			}
		}
	}
	for _, ap := range applied {
		m.updateStrictMirror(ap.pk, maxZero(ap.newVal))
	}
	return rowEpochs, cappedKeys, nil
}

func (m *MemoryLedger) recordFailedAuxAdjustment(adj *strictAdjustment, err error) {
	if err == nil {
		err = errors.New("auxiliary adjustment failed")
	}
	jErr := upsertJournalEntries(m.journalPath, []*strictAdjustment{adj})
	if jErr != nil {
		err = errors.Join(err, fmt.Errorf("persist ledger journal: %w", jErr))
	}
	m.mu.Lock()
	m.strictPending[adj.ID] = adj
	if jErr != nil && adj.Delta > 0 {
		m.unpersistedKeys[adj.PK] = true
	}
	m.keySyncErrs[adj.PK] = err
	m.lastSyncErr = err
	m.mu.Unlock()
}

func (m *MemoryLedger) updateStrictMirror(pk string, val int64) {
	m.mu.Lock()
	eff := maxZero(satAdd(val, m.sumPendingStrictLocked(pk)))
	m.setLocalMirrorLocked(pk, eff)
	m.mu.Unlock()
}

func (m *MemoryLedger) conditionalDynamoAdd(ctx context.Context, pk string, delta, maxPrior, ttl int64, freshEpoch string) (ok bool, newVal int64, curVal int64, rowEpoch string) {
	if maxPrior < 0 {
		cur, _, _ := m.getDynamoBalance(ctx, pk)
		return false, 0, cur, ""
	}
	out, err := m.ddbClient.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(m.ddbTable),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: pk},
		},
		UpdateExpression:    aws.String("ADD spent_micros :d SET #ttl = :ttl, #epoch = if_not_exists(#epoch, :epoch)"),
		ConditionExpression: aws.String("attribute_not_exists(spent_micros) OR spent_micros <= :max_prior"),
		ExpressionAttributeNames: map[string]string{
			"#ttl":   "ttl",
			"#epoch": "epoch",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":d":         &types.AttributeValueMemberN{Value: strconv.FormatInt(delta, 10)},
			":max_prior": &types.AttributeValueMemberN{Value: strconv.FormatInt(maxPrior, 10)},
			":ttl":       &types.AttributeValueMemberN{Value: strconv.FormatInt(ttl, 10)},
			":epoch":     &types.AttributeValueMemberS{Value: freshEpoch},
		},
		ReturnValues:                        types.ReturnValueAllNew,
		ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
	})
	if err != nil {
		var ccf *types.ConditionalCheckFailedException
		if errors.As(err, &ccf) && len(ccf.Item) > 0 {
			if v, parsed := parseSpentAttr(ccf.Item); parsed {
				return false, 0, v, parseEpochAttr(ccf.Item)
			}
		}
		if cur, found, gErr := m.getDynamoBalance(ctx, pk); gErr == nil && found {
			return false, 0, cur, ""
		}
		return false, 0, satAdd(maxPrior, 1), ""
	}
	ep := parseEpochAttr(out.Attributes)
	if v, parsed := parseSpentAttr(out.Attributes); parsed {
		return true, v, v, ep
	}
	return true, delta, delta, ep
}

// applyStrictAdjustmentToDynamo atomically records adj.ID in applied_adj alongside ADD spent_micros :d.
// On Attempt 0 (freshly created ticket adjustment ID), ConditionExpression is nil; on any retry or journal
// replay (Attempts > 0), ConditionExpression enforces NOT contains(applied_adj, :adj_id) so an ambiguous or
// lost-acknowledgement write that already landed is never applied a second time.
func (m *MemoryLedger) applyStrictAdjustmentToDynamo(ctx context.Context, adj *strictAdjustment, ttl int64) (int64, error) {
	exprValues := map[string]types.AttributeValue{
		":d":       &types.AttributeValueMemberN{Value: strconv.FormatInt(adj.Delta, 10)},
		":adj_set": &types.AttributeValueMemberSS{Value: []string{adj.ID}},
		":ttl":     &types.AttributeValueMemberN{Value: strconv.FormatInt(ttl, 10)},
	}
	input := &dynamodb.UpdateItemInput{
		TableName: aws.String(m.ddbTable),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: adj.PK},
		},
		UpdateExpression: aws.String("ADD spent_micros :d, applied_adj :adj_set SET #ttl = :ttl"),
		ExpressionAttributeNames: map[string]string{
			"#ttl": "ttl",
		},
		ExpressionAttributeValues: exprValues,
		ReturnValues:              types.ReturnValueUpdatedNew,
	}
	if adj.Attempts > 0 {
		exprValues[":adj_id"] = &types.AttributeValueMemberS{Value: adj.ID}
		input.ConditionExpression = aws.String("attribute_not_exists(applied_adj) OR NOT contains(applied_adj, :adj_id)")
		input.ReturnValuesOnConditionCheckFailure = types.ReturnValuesOnConditionCheckFailureAllOld
	}

	out, err := m.ddbClient.UpdateItem(ctx, input)
	if err != nil {
		if adj.Attempts > 0 {
			var ccf *types.ConditionalCheckFailedException
			if errors.As(err, &ccf) {
				if v, parsed := parseSpentAttr(ccf.Item); parsed {
					return v, nil
				}
				if cur, found, gErr := m.getDynamoBalance(ctx, adj.PK); gErr == nil && found {
					return cur, nil
				}
				return 0, nil
			}
		}
		return 0, err
	}
	v, _ := parseSpentAttr(out.Attributes)
	return v, nil
}

func (m *MemoryLedger) addDynamoDeltaAsync(ctx context.Context, pk string, delta, ttl int64) (int64, error) {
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

type dynamoItemMeta struct {
	Found      bool
	Spent      int64
	Epoch      string
	AppliedAdj map[string]bool
}

func (m *MemoryLedger) getDynamoItemMeta(ctx context.Context, pk string) (dynamoItemMeta, error) {
	out, err := m.ddbClient.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(m.ddbTable),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: pk},
		},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return dynamoItemMeta{}, err
	}
	if len(out.Item) == 0 {
		return dynamoItemMeta{Found: false}, nil
	}
	v, _ := parseSpentAttr(out.Item)
	return dynamoItemMeta{
		Found:      true,
		Spent:      v,
		Epoch:      parseEpochAttr(out.Item),
		AppliedAdj: parseAppliedAdjAttr(out.Item),
	}, nil
}

func (m *MemoryLedger) getDynamoBalance(ctx context.Context, pk string) (int64, bool, error) {
	meta, err := m.getDynamoItemMeta(ctx, pk)
	if err != nil {
		return 0, false, err
	}
	return meta.Spent, meta.Found, nil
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

func parseEpochAttr(attrs map[string]types.AttributeValue) string {
	if attrs == nil {
		return ""
	}
	if attr, ok := attrs["epoch"].(*types.AttributeValueMemberS); ok {
		return attr.Value
	}
	return ""
}

func parseAppliedAdjAttr(attrs map[string]types.AttributeValue) map[string]bool {
	if attrs == nil {
		return nil
	}
	ss, ok := attrs["applied_adj"].(*types.AttributeValueMemberSS)
	if !ok || len(ss.Value) == 0 {
		return nil
	}
	out := make(map[string]bool, len(ss.Value))
	for _, id := range ss.Value {
		out[id] = true
	}
	return out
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
