package ledger

import (
	"context"
	"errors"
	"fmt"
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
	Scope            string  `json:"scope"`
	HourBucket       string  `json:"hourBucket"`
	HourlySpentUSD   float64 `json:"hourlySpentUsd"`
	HourlyLimitUSD   float64 `json:"hourlyLimitUsd"`
	DayBucket        string  `json:"dayBucket"`
	DailySpentUSD    float64 `json:"dailySpentUsd"`
	DailyLimitUSD    float64 `json:"dailyLimitUsd"`
	InFlightUSD      float64 `json:"inFlightUsd"`
	TotalSpentUSD    float64 `json:"totalSpentUsd"`
	CacheSavedUSD    float64 `json:"cacheSavedUsd"`
	RejectedRequests int64   `json:"rejectedRequests"`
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
func (t *Ticket) Commit(actualMicros, cacheSavedMicros int64) {
	if t == nil || !t.settled.CompareAndSwap(false, true) {
		return
	}
	if actualMicros < 0 {
		actualMicros = 0
	}
	t.ledger.settle(t, actualMicros, cacheSavedMicros)
}

// Rollback releases the entire pre-flight reservation when an upstream call fails without consuming tokens.
func (t *Ticket) Rollback() {
	t.Commit(0, 0)
}

type sessionEntry struct {
	micros    int64
	updatedAt time.Time
}

type MemoryLedger struct {
	mu            sync.Mutex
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
		stopCh:        make(chan struct{}),
	}
}

// NewWithDynamo constructs a ledger backed by a custom or mock DynamoAPI implementation.
func NewWithDynamo(cfg config.Config, ddb DynamoAPI, nowFn func() time.Time) *MemoryLedger {
	m := NewMemory(cfg, nowFn)
	if ddb == nil {
		return m
	}
	m.ddbClient = ddb
	m.ddbTable = cfg.State.Table
	m.ddbStrict = cfg.State.FlushIntervalMS <= 0
	if !m.ddbStrict {
		interval := time.Duration(cfg.State.FlushIntervalMS) * time.Millisecond
		go m.backgroundFlushLoop(interval)
	}
	return m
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
	if m.ddbClient != nil && !m.ddbStrict {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		m.flushPendingToDynamo(ctx)
	}
}

// FlushNow forces an immediate synchronous flush and remote balance refresh in async DynamoDB mode.
func (m *MemoryLedger) FlushNow(ctx context.Context) {
	if m.ddbClient != nil && !m.ddbStrict {
		m.flushPendingToDynamo(ctx)
	}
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
		m.mu.Unlock()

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

func (m *MemoryLedger) settle(t *Ticket, actualMicros, cacheSavedMicros int64) {
	delta := actualMicros - t.reservedMicros

	if t.strictDynamo && m.ddbClient != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		ttl := m.nowFn().UTC().Add(7 * 24 * time.Hour).Unix()

		var hNew, dNew int64
		var hUpdated, dUpdated bool
		if delta != 0 {
			if v, err := m.addDynamoDelta(ctx, t.hourKey, delta, ttl); err == nil {
				hNew = maxZero(v)
				hUpdated = true
			}
			if v, err := m.addDynamoDelta(ctx, t.dayKey, delta, ttl); err == nil {
				dNew = maxZero(v)
				dUpdated = true
			}
			if t.sessionKey != "" {
				_, _ = m.addDynamoDelta(ctx, t.sessionKey, delta, ttl)
			}
		}

		m.mu.Lock()
		m.inFlight[t.scope] = maxZero(m.inFlight[t.scope] - t.reservedMicros)
		if hUpdated {
			m.hourly[t.hourKey] = hNew
		} else if delta != 0 {
			m.hourly[t.hourKey] = maxZero(m.hourly[t.hourKey] + delta)
		}
		if dUpdated {
			m.daily[t.dayKey] = dNew
		} else if delta != 0 {
			m.daily[t.dayKey] = maxZero(m.daily[t.dayKey] + delta)
		}
		if actualMicros > 0 {
			m.totalSpent[t.scope] += actualMicros
		}
		if cacheSavedMicros > 0 {
			m.cacheSaved[t.scope] += cacheSavedMicros
		}
		m.mu.Unlock()
		return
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
		out = append(out, ScopeStatus{
			Scope:            scope,
			HourBucket:       hourBucket,
			HourlySpentUSD:   float64(hSpent) / float64(catalog.MicrosPerUSD),
			HourlyLimitUSD:   float64(lim.HourlyMicros) / float64(catalog.MicrosPerUSD),
			DayBucket:        dayBucket,
			DailySpentUSD:    float64(dSpent) / float64(catalog.MicrosPerUSD),
			DailyLimitUSD:    float64(lim.DailyMicros) / float64(catalog.MicrosPerUSD),
			InFlightUSD:      float64(m.inFlight[scope]) / float64(catalog.MicrosPerUSD),
			TotalSpentUSD:    float64(m.totalSpent[scope]) / float64(catalog.MicrosPerUSD),
			CacheSavedUSD:    float64(m.cacheSaved[scope]) / float64(catalog.MicrosPerUSD),
			RejectedRequests: m.rejected[scope],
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
			m.flushPendingToDynamo(ctx)
			cancel()
		}
	}
}

func (m *MemoryLedger) flushPendingToDynamo(ctx context.Context) {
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
	for pk, delta := range batch {
		globalVal, err := m.addDynamoDelta(ctx, pk, delta, ttl)
		m.mu.Lock()
		m.flushingDelta[pk] -= delta
		if m.flushingDelta[pk] == 0 {
			delete(m.flushingDelta, pk)
		}
		if err != nil {
			m.pendingDelta[pk] += delta
			m.mu.Unlock()
			continue
		}
		m.remoteSynced[pk] = maxZero(globalVal)
		m.syncLocalMirrorLocked(pk)
		m.mu.Unlock()
	}

	if len(pollKeys) > 0 {
		m.refreshRemoteKeys(ctx, pollKeys)
	}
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
	window string
	pk     string
	limit  int64
	retry  int
}

func (m *MemoryLedger) strictDynamoReserve(ctx context.Context, req ReserveRequest, reserve int64, hKey, dKey, sKey string, now time.Time) *Rejection {
	ttl := now.Add(7 * 24 * time.Hour).Unix()

	// Fast pre-check if a single request's estimated cost exceeds any configured window limit:
	// reject without writing anything to DynamoDB so shared balances stay completely untouched.
	if req.Limits.HourlyMicros > 0 && reserve > req.Limits.HourlyMicros {
		cur, _, _ := m.getDynamoBalance(ctx, hKey)
		return &Rejection{
			Scope:          req.Scope,
			Window:         "hourly",
			LimitMicros:    req.Limits.HourlyMicros,
			CurrentMicros:  maxZero(cur),
			ReservedMicros: reserve,
			RetryAfterSec:  hourlyRetryAfter(now),
		}
	}
	if req.Limits.DailyMicros > 0 && reserve > req.Limits.DailyMicros {
		cur, _, _ := m.getDynamoBalance(ctx, dKey)
		return &Rejection{
			Scope:          req.Scope,
			Window:         "daily",
			LimitMicros:    req.Limits.DailyMicros,
			CurrentMicros:  maxZero(cur),
			ReservedMicros: reserve,
			RetryAfterSec:  dailyRetryAfter(now),
		}
	}
	if sKey != "" && req.Limits.SessionMicros > 0 && reserve > req.Limits.SessionMicros {
		cur, _, _ := m.getDynamoBalance(ctx, sKey)
		return &Rejection{
			Scope:          req.Scope,
			Window:         "session",
			LimitMicros:    req.Limits.SessionMicros,
			CurrentMicros:  maxZero(cur),
			ReservedMicros: reserve,
			RetryAfterSec:  3600,
		}
	}

	var limited []strictWindowSpec
	var unlimited []string

	if req.Limits.HourlyMicros > 0 {
		limited = append(limited, strictWindowSpec{window: "hourly", pk: hKey, limit: req.Limits.HourlyMicros, retry: hourlyRetryAfter(now)})
	} else {
		unlimited = append(unlimited, hKey)
	}
	if req.Limits.DailyMicros > 0 {
		limited = append(limited, strictWindowSpec{window: "daily", pk: dKey, limit: req.Limits.DailyMicros, retry: dailyRetryAfter(now)})
	} else {
		unlimited = append(unlimited, dKey)
	}
	if sKey != "" {
		if req.Limits.SessionMicros > 0 {
			limited = append(limited, strictWindowSpec{window: "session", pk: sKey, limit: req.Limits.SessionMicros, retry: 3600})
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
	for _, spec := range limited {
		maxPrior := spec.limit - reserve
		ok, newVal, curVal := m.conditionalDynamoAdd(ctx, spec.pk, reserve, maxPrior, ttl)
		if !ok {
			if len(applied) > 0 && reserve != 0 {
				rbCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				for _, prev := range applied {
					if v, err := m.addDynamoDelta(rbCtx, prev.pk, -reserve, ttl); err == nil {
						m.updateStrictMirror(prev.pk, maxZero(v))
					}
				}
				cancel()
			}
			m.updateStrictMirror(spec.pk, maxZero(curVal))
			return &Rejection{
				Scope:          req.Scope,
				Window:         spec.window,
				LimitMicros:    spec.limit,
				CurrentMicros:  maxZero(curVal),
				ReservedMicros: reserve,
				RetryAfterSec:  spec.retry,
			}
		}
		applied = append(applied, appliedKey{pk: spec.pk, newVal: newVal})
	}

	// Phase 2: All limited windows succeeded; record spend in any unlimited tracking windows.
	for _, pk := range unlimited {
		if reserve != 0 {
			if v, err := m.addDynamoDelta(ctx, pk, reserve, ttl); err == nil {
				m.updateStrictMirror(pk, maxZero(v))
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
	if stringsContainsWindow(pk, "|h|") {
		m.hourly[pk] = val
	} else if stringsContainsWindow(pk, "|d|") {
		m.daily[pk] = val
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
