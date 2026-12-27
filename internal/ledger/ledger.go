package ledger

import (
	"context"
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
	mu           sync.Mutex
	nowFn        func() time.Time
	scopeLimits  map[string]Limits
	hourly       map[string]int64 // key: scope + "|" + YYYY-MM-DDTHH
	daily        map[string]int64 // key: scope + "|" + YYYY-MM-DD
	sessions     map[string]*sessionEntry
	inFlight     map[string]int64
	totalSpent   map[string]int64
	cacheSaved   map[string]int64
	rejected     map[string]int64
	pendingDelta map[string]int64 // Used when DynamoDB async sync is attached

	ddbClient *dynamodb.Client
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
		nowFn:        nowFn,
		scopeLimits:  limits,
		hourly:       make(map[string]int64),
		daily:        make(map[string]int64),
		sessions:     make(map[string]*sessionEntry),
		inFlight:     make(map[string]int64),
		totalSpent:   make(map[string]int64),
		cacheSaved:   make(map[string]int64),
		rejected:     make(map[string]int64),
		pendingDelta: make(map[string]int64),
		stopCh:       make(chan struct{}),
	}
}

func New(ctx context.Context, cfg config.Config, nowFn func() time.Time) (*MemoryLedger, error) {
	m := NewMemory(cfg, nowFn)
	if cfg.State.Backend != "dynamodb" {
		return m, nil
	}
	reg := cfg.State.Region
	if reg == "" {
		reg = cfg.PrimaryRegion
	}
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(reg))
	if err != nil {
		return nil, fmt.Errorf("load aws config for dynamodb ledger: %w", err)
	}
	m.ddbClient = dynamodb.NewFromConfig(awsCfg)
	m.ddbTable = cfg.State.Table
	m.ddbStrict = cfg.State.FlushIntervalMS <= 0
	if !m.ddbStrict {
		interval := time.Duration(cfg.State.FlushIntervalMS) * time.Millisecond
		go m.backgroundFlushLoop(interval)
	}
	return m, nil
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

	m.mu.Lock()
	m.scopeLimits[req.Scope] = req.Limits

	if req.Limits.HourlyMicros > 0 {
		cur := m.hourly[hKey]
		if cur+reserve > req.Limits.HourlyMicros {
			m.rejected[req.Scope]++
			m.mu.Unlock()
			retrySec := int(now.Truncate(time.Hour).Add(time.Hour).Sub(now).Seconds()) + 1
			return nil, &Rejection{
				Scope:          req.Scope,
				Window:         "hourly",
				LimitMicros:    req.Limits.HourlyMicros,
				CurrentMicros:  cur,
				ReservedMicros: reserve,
				RetryAfterSec:  retrySec,
			}
		}
	}
	if req.Limits.DailyMicros > 0 {
		cur := m.daily[dKey]
		if cur+reserve > req.Limits.DailyMicros {
			m.rejected[req.Scope]++
			m.mu.Unlock()
			nextDay := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, time.UTC)
			retrySec := int(nextDay.Sub(now).Seconds()) + 1
			return nil, &Rejection{
				Scope:          req.Scope,
				Window:         "daily",
				LimitMicros:    req.Limits.DailyMicros,
				CurrentMicros:  cur,
				ReservedMicros: reserve,
				RetryAfterSec:  retrySec,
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
	if m.ddbClient != nil && !m.ddbStrict {
		m.pendingDelta[hKey] += reserve
		m.pendingDelta[dKey] += reserve
	}
	m.mu.Unlock()

	if m.ddbClient != nil && m.ddbStrict {
		if rej := m.strictDynamoReserve(ctx, req, hKey, dKey, now); rej != nil {
			// Undo local reservation on strict DynamoDB conditional rejection.
			t := &Ticket{ledger: m, scope: req.Scope, hourKey: hKey, dayKey: dKey, sessionKey: sKey, reservedMicros: reserve}
			t.Rollback()
			m.mu.Lock()
			m.rejected[req.Scope]++
			m.mu.Unlock()
			return nil, rej
		}
	}

	return &Ticket{
		ledger:         m,
		scope:          req.Scope,
		hourKey:        hKey,
		dayKey:         dKey,
		sessionKey:     sKey,
		reservedMicros: reserve,
	}, nil
}

func (m *MemoryLedger) settle(t *Ticket, actualMicros, cacheSavedMicros int64) {
	delta := actualMicros - t.reservedMicros
	m.mu.Lock()
	m.hourly[t.hourKey] = maxZero(m.hourly[t.hourKey] + delta)
	m.daily[t.dayKey] = maxZero(m.daily[t.dayKey] + delta)
	m.inFlight[t.scope] = maxZero(m.inFlight[t.scope] - t.reservedMicros)
	if t.sessionKey != "" {
		if se, ok := m.sessions[t.sessionKey]; ok {
			se.micros = maxZero(se.micros + delta)
			se.updatedAt = m.nowFn().UTC()
		}
	}
	if actualMicros > 0 {
		m.totalSpent[t.scope] += actualMicros
	}
	if cacheSavedMicros > 0 {
		m.cacheSaved[t.scope] += cacheSavedMicros
	}
	if m.ddbClient != nil && !m.ddbStrict && delta != 0 {
		m.pendingDelta[t.hourKey] += delta
		m.pendingDelta[t.dayKey] += delta
	}
	m.mu.Unlock()

	if m.ddbClient != nil && m.ddbStrict && delta != 0 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		ttl := m.nowFn().UTC().Add(7 * 24 * time.Hour).Unix()
		_ = m.addDynamoDelta(ctx, t.hourKey, delta, ttl)
		_ = m.addDynamoDelta(ctx, t.dayKey, delta, ttl)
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
		hSpent := m.hourly[scope+"|h|"+hourBucket]
		dSpent := m.daily[scope+"|d|"+dayBucket]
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
	m.mu.Lock()
	if len(m.pendingDelta) == 0 {
		m.mu.Unlock()
		return
	}
	batch := make(map[string]int64, len(m.pendingDelta))
	for k, v := range m.pendingDelta {
		if v != 0 {
			batch[k] = v
		}
	}
	m.pendingDelta = make(map[string]int64)
	m.mu.Unlock()

	ttl := m.nowFn().UTC().Add(7 * 24 * time.Hour).Unix()
	for pk, delta := range batch {
		out, err := m.ddbClient.UpdateItem(ctx, &dynamodb.UpdateItemInput{
			TableName: aws.String(m.ddbTable),
			Key: map[string]types.AttributeValue{
				"pk": &types.AttributeValueMemberS{Value: pk},
			},
			UpdateExpression: aws.String("ADD spent_micros :d SET expires_at = :ttl"),
			ExpressionAttributeValues: map[string]types.AttributeValue{
				":d":   &types.AttributeValueMemberN{Value: strconv.FormatInt(delta, 10)},
				":ttl": &types.AttributeValueMemberN{Value: strconv.FormatInt(ttl, 10)},
			},
			ReturnValues: types.ReturnValueUpdatedNew,
		})
		if err != nil {
			// Re-queue delta on transient DynamoDB error.
			m.mu.Lock()
			m.pendingDelta[pk] += delta
			m.mu.Unlock()
			continue
		}
		if attr, ok := out.Attributes["spent_micros"].(*types.AttributeValueMemberN); ok {
			if globalVal, pErr := strconv.ParseInt(attr.Value, 10, 64); pErr == nil {
				m.mu.Lock()
				if stringsContainsWindow(pk, "|h|") && globalVal > m.hourly[pk] {
					m.hourly[pk] = globalVal
				} else if stringsContainsWindow(pk, "|d|") && globalVal > m.daily[pk] {
					m.daily[pk] = globalVal
				}
				m.mu.Unlock()
			}
		}
	}
}

func (m *MemoryLedger) strictDynamoReserve(ctx context.Context, req ReserveRequest, hKey, dKey string, now time.Time) *Rejection {
	ttl := now.Add(7 * 24 * time.Hour).Unix()
	if req.Limits.HourlyMicros > 0 {
		maxPrior := req.Limits.HourlyMicros - req.ReservedMicros
		if ok, cur := m.conditionalDynamoAdd(ctx, hKey, req.ReservedMicros, maxPrior, ttl); !ok {
			retrySec := int(now.Truncate(time.Hour).Add(time.Hour).Sub(now).Seconds()) + 1
			return &Rejection{
				Scope:          req.Scope,
				Window:         "hourly",
				LimitMicros:    req.Limits.HourlyMicros,
				CurrentMicros:  cur,
				ReservedMicros: req.ReservedMicros,
				RetryAfterSec:  retrySec,
			}
		}
	}
	if req.Limits.DailyMicros > 0 {
		maxPrior := req.Limits.DailyMicros - req.ReservedMicros
		if ok, cur := m.conditionalDynamoAdd(ctx, dKey, req.ReservedMicros, maxPrior, ttl); !ok {
			if req.Limits.HourlyMicros > 0 {
				_ = m.addDynamoDelta(ctx, hKey, -req.ReservedMicros, ttl)
			}
			nextDay := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, time.UTC)
			retrySec := int(nextDay.Sub(now).Seconds()) + 1
			return &Rejection{
				Scope:          req.Scope,
				Window:         "daily",
				LimitMicros:    req.Limits.DailyMicros,
				CurrentMicros:  cur,
				ReservedMicros: req.ReservedMicros,
				RetryAfterSec:  retrySec,
			}
		}
	}
	return nil
}

func (m *MemoryLedger) conditionalDynamoAdd(ctx context.Context, pk string, delta, maxPrior, ttl int64) (bool, int64) {
	if maxPrior < 0 {
		return false, 0
	}
	_, err := m.ddbClient.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(m.ddbTable),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: pk},
		},
		UpdateExpression:    aws.String("ADD spent_micros :d SET expires_at = :ttl"),
		ConditionExpression: aws.String("attribute_not_exists(spent_micros) OR spent_micros <= :max_prior"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":d":         &types.AttributeValueMemberN{Value: strconv.FormatInt(delta, 10)},
			":max_prior": &types.AttributeValueMemberN{Value: strconv.FormatInt(maxPrior, 10)},
			":ttl":       &types.AttributeValueMemberN{Value: strconv.FormatInt(ttl, 10)},
		},
	})
	return err == nil, maxPrior
}

func (m *MemoryLedger) addDynamoDelta(ctx context.Context, pk string, delta, ttl int64) error {
	_, err := m.ddbClient.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(m.ddbTable),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: pk},
		},
		UpdateExpression: aws.String("ADD spent_micros :d SET expires_at = :ttl"),
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":d":   &types.AttributeValueMemberN{Value: strconv.FormatInt(delta, 10)},
			":ttl": &types.AttributeValueMemberN{Value: strconv.FormatInt(ttl, 10)},
		},
	})
	return err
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
