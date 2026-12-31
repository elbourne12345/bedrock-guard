package ledger

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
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
// enabling deterministic multi-replica and wire-retry simulation as well as live AWS DynamoDB.
type DynamoAPI interface {
	TransactWriteItems(ctx context.Context, params *dynamodb.TransactWriteItemsInput, optFns ...func(*dynamodb.Options)) (*dynamodb.TransactWriteItemsOutput, error)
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
	ConfigEpoch    uint64 // Monotonic config generation from Server; prevents pre-reload requests from restoring stale limits
}

type Rejection struct {
	Scope          string
	Window         string // "hourly", "daily", "session"
	LimitMicros    int64
	CurrentMicros  int64
	ReservedMicros int64
	RetryAfterSec  int
	Uncertain      bool  // True when DynamoDB write/read outcome was unavailable/uncertain rather than a confirmed cap breach
	Cause          error // Underlying DynamoDB transport/read error when Uncertain == true
}

func (r *Rejection) Error() string {
	if r.Uncertain {
		return fmt.Sprintf(
			"bedrock-guard: %s budget reservation uncertain for scope %q (ledger unavailable: %v)",
			r.Window,
			r.Scope,
			r.Cause,
		)
	}
	return fmt.Sprintf(
		"bedrock-guard: %s budget limit %s exceeded for scope %q (current %s + estimated %s)",
		r.Window,
		catalog.FormatMicrosUSD(r.LimitMicros),
		r.Scope,
		catalog.FormatMicrosUSD(r.CurrentMicros),
		catalog.FormatMicrosUSD(r.ReservedMicros),
	)
}

func (r *Rejection) Unwrap() error {
	return r.Cause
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
	reserveOpIDs   map[string]string
	rowEpochs      map[string]string
	cappedKeys     map[string]bool
	reservedMicros int64
	strictDynamo   bool
}

// Commit settles the reservation with exact observed micro-USD cost and optional prompt-cache savings.
// Every strict adjustment executes via TransactWriteItems with a conditional operation record (op#<id>)
// from Attempt 0 (plus consistent-read operation-record reconciliation on ambiguous transport errors)
// so internal AWS SDK HTTP retries, FlushNow retries, and crash-journal replays converge at most once.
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

// ErrSessionTableAtCapacity is returned inside an Uncertain Rejection when the pure in-memory
// ledger already holds maxMemoryCappedSessions nonexpired (<= 24h) capped session balances and
// cannot admit a brand-new capped SessionID without forgetting an active capped session's spend.
var ErrSessionTableAtCapacity = errors.New("in-memory capped session table at capacity; configure DynamoDB backend or wait for active 24h session windows to expire")

type sessionEntry struct {
	micros    int64
	updatedAt time.Time
	capped    bool
}

type bucketKeyMeta struct {
	scope  string
	kind   byte   // 'h' (hourly), 'd' (daily), or 's' (opaque session)
	bucket string // YYYY-MM-DDTHH for 'h', YYYY-MM-DD for 'd', or opaque sessionID for 's'
}

type keyLockEntry struct {
	ch   chan struct{}
	refs int
}

type MemoryLedger struct {
	mu                      sync.Mutex
	flushMu                 sync.Mutex // Serializes full-batch flush passes
	keyLocksMu              sync.Mutex
	keyLocks                map[string]*keyLockEntry // Refcounted per-key mutexes coordinating strict admissions and in-flight settlement writes
	closeOnce               sync.Once
	nowFn                   func() time.Time
	limitsEpoch             uint64
	scopeLimits             map[string]Limits
	knownScopes             map[string]Limits        // Append-only historical scope registry for structural WAL/quarantine key parsing
	keyWindows              map[string]bucketKeyMeta // Explicit per-key window classification so opaque session IDs with '|' are never misparsed
	activeTickets           map[string]int           // In-flight unsettled Ticket refcount per bucket key
	keyLastActive           map[string]time.Time     // Last Reserve/settle timestamp per bucket key for bounded idle session eviction
	pruneNextKeyCount       int                      // High-water mark amortizing reservation-path pruning to O(1)
	lastPruneAt             time.Time                // Timestamp of last opportunistic prune pass
	pruneSweepCount         uint64                   // Total pruneQuiescentKeysLocked sweeps executed (for O(1) amortization verification)
	cappedCapacityFullUntil time.Time                // Earliest 24h expiry horizon when in-memory capped session table is at capacity
	cappedCapacityCheckedAt time.Time                // Clock timestamp at which cappedCapacityFullUntil was computed
	hourly                  map[string]int64         // Pure-memory or strict-mode mirror: key = scope + "|h|" + YYYY-MM-DDTHH
	daily                   map[string]int64         // Pure-memory or strict-mode mirror: key = scope + "|d|" + YYYY-MM-DD
	sessions                map[string]*sessionEntry
	inFlight                map[string]int64
	totalSpent              map[string]int64
	cacheSaved              map[string]int64
	rejected                map[string]int64
	pendingDelta           map[string]int64           // Unsealed new local delta in async DynamoDB mode
	asyncBatches           []*strictAdjustment        // Sealed immutable async batches with stable op#<id> across SDK and app retries
	remoteSynced           map[string]int64           // Latest authoritative (or conservatively advanced) DynamoDB balance in async mode
	asyncLastObservedSpent map[string]int64           // Latest raw DynamoDB spent_micros observed at (asyncRemoteEpoch, asyncRemoteRev), tracked separately from retained floor
	asyncRemoteEpoch       map[string]string          // Authoritative DynamoDB bucket epoch currently published in remoteSynced
	asyncRemoteRev         map[string]int64           // Authoritative DynamoDB bucket revision within asyncRemoteEpoch
	asyncRetiredEpochs     map[string]map[string]bool // Superseded bucket epochs per key (prevents zombie reads from resurrecting old epochs)
	asyncConflictKeys      map[string]bool            // Keys holding a conservative floor after detecting an unversioned mixed-writer spend change
	asyncConflictGen       map[string]uint64          // Monotonic per-key conflict generation preventing pre-conflict in-flight reads from double-counting
	asyncReadFloor         map[string]int64           // Conservative local spend floor retained across failed post-write reads or mixed-writer conflicts
	staleReadKeys          map[string]bool            // Keys whose post-write GetItem failed and await balance read reconciliation without write replay
	asyncKeyGen            map[string]uint64          // Monotonic per-key mutation generation preventing stale GetItem responses from overwriting newer local writes
	asyncReadSeqNext       map[string]uint64          // Monotonic per-key read ticket counter assigned before issuing GetItem balance reads
	asyncPublishedReadSeq  map[string]uint64          // Highest per-key read sequence published to remoteSynced (fallback when mock omits rev)
	asyncWriteInFlight     map[string]int             // Count of active in-flight async batch writes per key
	trackedKeys            map[string]bool            // Active keys polled in async mode so delayed refunds propagate to idle replicas
	seededKeys             map[string]bool            // Keys that have completed at least one confirmed remote balance read
	mixedVersionConflicts  atomic.Int64               // Cumulative distinct same-(epoch,rev) balance changes observed from legacy unversioned writers

	strictPending               map[string]*strictAdjustment // Active & failed strict adjustments/compensations keyed by durable ID
	quarantined                 map[string]*strictAdjustment // Expired (>=24h) WAL entries preserved in .quarantine.json awaiting manual reconciliation
	quarantinedByScope          map[string]int               // Per-scope unresolved quarantine entry counts
	quarantinedUnscoped         int                          // Count of quarantined entries whose scope could not be classified
	quarantineMembershipUnknown bool                         // True when .quarantine.json could not be read; defers WAL replay and cleanup until repaired
	quarantineDirUnsynced       bool                         // True when quarantine persistence or parent-dir fsync failed; blocks trusting/cleaning until dir fsync succeeds
	quarantineStorageErr        error                        // Unscoped storage failure reading or writing .quarantine.json
	quarantineErr               error                        // Concise aggregate quarantine error surfaced via Err()
	unpersistedKeys             map[string]bool              // Keys whose positive batch/surcharge failed local disk journal (fail-closed)
	keySyncErrs                 map[string]error             // Unresolved per-key DynamoDB/journal sync errors
	lastSyncErr                 error                        // Most recent unresolved sync error across any key
	closeErr                    error                        // Any error encountered while flushing during Close()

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
	known := make(map[string]Limits, len(cfg.Scopes))
	for name, sc := range cfg.Scopes {
		lim := Limits{
			HourlyMicros:  catalog.USDToMicros(sc.HourlyUSD),
			DailyMicros:   catalog.USDToMicros(sc.DailyUSD),
			SessionMicros: catalog.USDToMicros(sc.SessionUSD),
		}
		limits[name] = lim
		known[name] = lim
	}
	return &MemoryLedger{
		nowFn:                  nowFn,
		keyLocks:               make(map[string]*keyLockEntry),
		scopeLimits:            limits,
		knownScopes:            known,
		keyWindows:             make(map[string]bucketKeyMeta),
		activeTickets:          make(map[string]int),
		keyLastActive:          make(map[string]time.Time),
		pruneNextKeyCount:      2048,
		hourly:                 make(map[string]int64),
		daily:                  make(map[string]int64),
		sessions:               make(map[string]*sessionEntry),
		inFlight:               make(map[string]int64),
		totalSpent:             make(map[string]int64),
		cacheSaved:             make(map[string]int64),
		rejected:               make(map[string]int64),
		pendingDelta:           make(map[string]int64),
		remoteSynced:           make(map[string]int64),
		asyncLastObservedSpent: make(map[string]int64),
		asyncRemoteEpoch:       make(map[string]string),
		asyncRemoteRev:         make(map[string]int64),
		asyncRetiredEpochs:     make(map[string]map[string]bool),
		asyncConflictKeys:      make(map[string]bool),
		asyncConflictGen:       make(map[string]uint64),
		asyncReadFloor:         make(map[string]int64),
		staleReadKeys:          make(map[string]bool),
		asyncKeyGen:            make(map[string]uint64),
		asyncReadSeqNext:       make(map[string]uint64),
		asyncPublishedReadSeq:  make(map[string]uint64),
		asyncWriteInFlight:     make(map[string]int),
		trackedKeys:            make(map[string]bool),
		seededKeys:             make(map[string]bool),
		strictPending:          make(map[string]*strictAdjustment),
		quarantined:            make(map[string]*strictAdjustment),
		quarantinedByScope:     make(map[string]int),
		unpersistedKeys:        make(map[string]bool),
		keySyncErrs:            make(map[string]error),
		stopCh:                 make(chan struct{}),
	}
}

// Backend returns the active state backend ("dynamodb" or "memory") wired into this ledger instance.
func (m *MemoryLedger) Backend() string {
	if m != nil && m.ddbClient != nil {
		return "dynamodb"
	}
	return "memory"
}

// ReloadScopes publishes an updated scope budget table immediately (including added and removed scopes)
// so /status, /metrics, and /mcp reflect SIGHUP reloads before any subsequent inference call.
func (m *MemoryLedger) ReloadScopes(scopes map[string]config.ScopeConfig) {
	if m == nil {
		return
	}
	m.mu.Lock()
	nextEpoch := m.limitsEpoch + 1
	m.mu.Unlock()
	m.ReloadScopesWithEpoch(nextEpoch, scopes)
}

// ReloadScopesWithEpoch atomically applies scope limits at a monotonic config generation epoch.
// Any already-running request that snapshotted an older ConfigEpoch (< epoch) cannot overwrite
// the reloaded limits or resurrect removed scopes when its Reserve() executes.
func (m *MemoryLedger) ReloadScopesWithEpoch(epoch uint64, scopes map[string]config.ScopeConfig) {
	if m == nil {
		return
	}
	now := m.nowFn().UTC()
	hourBucket := now.Format("2006-01-02T15")
	dayBucket := now.Format("2006-01-02")

	m.mu.Lock()
	defer m.mu.Unlock()
	if epoch == 0 {
		epoch = m.limitsEpoch + 1
	}
	if epoch < m.limitsEpoch {
		return
	}
	m.limitsEpoch = epoch
	next := make(map[string]Limits, len(scopes))
	for name, sc := range scopes {
		lim := Limits{
			HourlyMicros:  catalog.USDToMicros(sc.HourlyUSD),
			DailyMicros:   catalog.USDToMicros(sc.DailyUSD),
			SessionMicros: catalog.USDToMicros(sc.SessionUSD),
		}
		next[name] = lim
		m.knownScopes[name] = lim
		hKey := name + "|h|" + hourBucket
		dKey := name + "|d|" + dayBucket
		m.recordTicketWindowsLocked(name, hKey, hourBucket, dKey, dayBucket, "", "")
		if m.ddbClient != nil && !m.ddbStrict {
			m.trackedKeys[hKey] = true
			m.trackedKeys[dKey] = true
			if lim.SessionMicros <= 0 {
				for pk := range m.trackedKeys {
					if wm, ok := m.lookupKeyWindowLocked(pk); ok && wm.scope == name && wm.kind == 's' {
						delete(m.trackedKeys, pk)
					}
				}
			}
		}
	}
	m.scopeLimits = next
	m.cappedCapacityFullUntil = time.Time{}
	m.cappedCapacityCheckedAt = time.Time{}
}

func (m *MemoryLedger) syncReserveLimitsLocked(req ReserveRequest) {
	m.knownScopes[req.Scope] = req.Limits
	prev := m.scopeLimits[req.Scope]
	if m.limitsEpoch > 0 {
		if req.ConfigEpoch > m.limitsEpoch {
			m.scopeLimits[req.Scope] = req.Limits
			if (prev.SessionMicros > 0) != (req.Limits.SessionMicros > 0) {
				m.cappedCapacityFullUntil = time.Time{}
				m.cappedCapacityCheckedAt = time.Time{}
			}
		}
		return
	}
	m.scopeLimits[req.Scope] = req.Limits
	if (prev.SessionMicros > 0) != (req.Limits.SessionMicros > 0) {
		m.cappedCapacityFullUntil = time.Time{}
		m.cappedCapacityCheckedAt = time.Time{}
	}
}

// MixedVersionConflicts returns the cumulative number of distinct observed DynamoDB bucket spend changes
// under an unchanged nonzero (epoch, rev) during a rolling upgrade. As a monotonic counter, repeated
// read-only polls of the same unchanged balance do not re-increment it, and reconciliation does not reset it.
func (m *MemoryLedger) MixedVersionConflicts() int64 {
	return m.mixedVersionConflicts.Load()
}

// QuarantinedAdjustments returns the number of unresolved expired (>= 24h) WAL entries durably
// preserved in QuarantineJournalPath(journalPath) awaiting manual DynamoDB reconciliation.
func (m *MemoryLedger) QuarantinedAdjustments() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.quarantined)
}

func formatScopedExpiredErr(scope string) error {
	if scope != "" {
		return fmt.Errorf("%w (scope %q awaiting manual reconciliation)", ErrExpiredAdjustmentReplay, scope)
	}
	return fmt.Errorf("%w (awaiting manual reconciliation)", ErrExpiredAdjustmentReplay)
}

func (m *MemoryLedger) prepareQuarantineCopy(src *strictAdjustment, now time.Time) *strictAdjustment {
	cp := src.clone()
	if cp.OpKey == "" {
		cp.OpKey = "op#" + cp.ID
	}
	if cp.QuarantinedAtUnix == 0 {
		cp.QuarantinedAtUnix = now.UTC().Unix()
	}
	if cp.Scope == "" || cp.WindowKind == "" {
		m.mu.Lock()
		if wm, ok := m.lookupKeyWindowLocked(cp.PK); ok {
			if cp.Scope == "" {
				cp.Scope = wm.scope
			}
			if cp.WindowKind == "" {
				cp.WindowKind = string(wm.kind)
				cp.WindowBucket = wm.bucket
			}
		}
		m.mu.Unlock()
	}
	return cp
}

func (m *MemoryLedger) entryScopeLocked(e *strictAdjustment) string {
	if e == nil {
		return ""
	}
	if e.Scope != "" {
		return e.Scope
	}
	if wm, ok := m.lookupKeyWindowLocked(e.PK); ok {
		return wm.scope
	}
	return ""
}

func (m *MemoryLedger) rebuildQuarantineCountsLocked() {
	m.quarantinedByScope = make(map[string]int)
	m.quarantinedUnscoped = 0
	for _, e := range m.quarantined {
		sc := m.entryScopeLocked(e)
		if sc != "" {
			m.quarantinedByScope[sc]++
		} else {
			m.quarantinedUnscoped++
		}
	}
	m.refreshQuarantineErrLocked()
}

func (m *MemoryLedger) refreshQuarantineErrLocked() {
	var parts []error
	if m.quarantineStorageErr != nil {
		parts = append(parts, m.quarantineStorageErr)
	}
	if len(m.quarantined) > 0 {
		parts = append(parts, fmt.Errorf(
			"%w (%d unresolved expired adjustment(s) awaiting manual reconciliation)",
			ErrExpiredAdjustmentReplay,
			len(m.quarantined),
		))
	}
	m.quarantineErr = errors.Join(parts...)
}

func (m *MemoryLedger) scopeSyncErrorMsgLocked(scope, hKey, dKey string) string {
	if e := m.keySyncErrs[hKey]; e != nil {
		return e.Error()
	}
	if e := m.keySyncErrs[dKey]; e != nil {
		return e.Error()
	}
	if len(m.keySyncErrs) > 0 {
		otherKeys := make([]string, 0, len(m.keySyncErrs))
		for k := range m.keySyncErrs {
			if wm, ok := m.lookupKeyWindowLocked(k); ok && wm.scope == scope {
				otherKeys = append(otherKeys, k)
			}
		}
		if len(otherKeys) > 0 {
			sort.Strings(otherKeys)
			return m.keySyncErrs[otherKeys[0]].Error()
		}
	} else if m.lastSyncErr != nil {
		return m.lastSyncErr.Error()
	}
	if m.quarantineStorageErr != nil {
		return m.quarantineStorageErr.Error()
	}
	if cnt := m.quarantinedByScope[scope]; cnt > 0 {
		return fmt.Sprintf("%s (%d unresolved expired adjustment(s) awaiting manual reconciliation)", ErrExpiredAdjustmentReplay.Error(), cnt)
	}
	if m.quarantinedUnscoped > 0 {
		return fmt.Sprintf("%s (%d unscoped unresolved expired adjustment(s) awaiting manual reconciliation)", ErrExpiredAdjustmentReplay.Error(), m.quarantinedUnscoped)
	}
	return ""
}

func (m *MemoryLedger) redactKeyLabelLocked(pk string) (scope, windowKind, label string) {
	if wm, ok := m.lookupKeyWindowLocked(pk); ok {
		if wm.kind == 's' {
			return wm.scope, "s", wm.scope + "|s|[redacted]"
		}
		return wm.scope, string(wm.kind), pk
	}
	return "", "", "[unclassified]"
}

func (m *MemoryLedger) redactKeyLabel(pk string) string {
	m.mu.Lock()
	_, _, lbl := m.redactKeyLabelLocked(pk)
	m.mu.Unlock()
	return lbl
}

func (m *MemoryLedger) quarantineBlockReplayLocked() error {
	if m.quarantineMembershipUnknown || m.quarantineDirUnsynced {
		if m.quarantineStorageErr != nil {
			return m.quarantineStorageErr
		}
		return errors.New("quarantine journal membership unverified; deferring WAL replay and cleanup")
	}
	return nil
}

func (m *MemoryLedger) quarantineBlockReplay() error {
	m.mu.Lock()
	err := m.quarantineBlockReplayLocked()
	m.mu.Unlock()
	return err
}

func (m *MemoryLedger) loadQuarantineOnStartup() {
	if m.journalPath == "" {
		return
	}
	m.mu.Lock()
	needDirSync := m.quarantineDirUnsynced
	m.mu.Unlock()
	if needDirSync {
		if dErr := verifyQuarantineDirSynced(m.journalPath); dErr != nil {
			m.mu.Lock()
			m.quarantineStorageErr = dErr
			m.refreshQuarantineErrLocked()
			m.mu.Unlock()
			return
		}
	}
	entries, err := loadQuarantineEntries(m.journalPath, m.ddbTable)
	m.mu.Lock()
	defer m.mu.Unlock()
	if err != nil {
		m.quarantineMembershipUnknown = true
		m.quarantineStorageErr = sanitizeStorageErr("load quarantine journal", err)
		m.refreshQuarantineErrLocked()
		return
	}
	m.quarantineDirUnsynced = false
	m.quarantineMembershipUnknown = false
	m.quarantineStorageErr = nil
	m.quarantined = make(map[string]*strictAdjustment, len(entries))
	for _, e := range entries {
		m.quarantined[e.ID] = e
	}
	m.rebuildQuarantineCountsLocked()
}

func (m *MemoryLedger) syncQuarantineFromDisk() {
	if m.journalPath == "" {
		return
	}
	m.mu.Lock()
	hadQuarantine := len(m.quarantined) > 0 || m.quarantineStorageErr != nil || m.quarantineErr != nil || m.quarantineMembershipUnknown || m.quarantineDirUnsynced
	m.mu.Unlock()
	if !hadQuarantine {
		return
	}
	m.loadQuarantineOnStartup()
}

// ActiveMixedVersionConflictKeys returns the current number of active bucket keys holding a conservative
// mixed-version spend floor awaiting reconciliation by a versioned write or window rollover. Expired
// hourly/daily windows are retired automatically while preserving live sessions, pending journal work,
// and the cumulative MixedVersionConflicts counter.
func (m *MemoryLedger) ActiveMixedVersionConflictKeys() int {
	now := m.nowFn().UTC()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.retireExpiredWindowConflictsLocked(now)
	return len(m.asyncConflictKeys)
}

func (m *MemoryLedger) recordTicketWindowsLocked(scope, hKey, hourBucket, dKey, dayBucket, sKey, sessionID string) {
	m.keyWindows[hKey] = bucketKeyMeta{scope: scope, kind: 'h', bucket: hourBucket}
	m.keyWindows[dKey] = bucketKeyMeta{scope: scope, kind: 'd', bucket: dayBucket}
	if sKey != "" {
		m.keyWindows[sKey] = bucketKeyMeta{scope: scope, kind: 's', bucket: sessionID}
	}
}

func (m *MemoryLedger) lookupKeyWindowLocked(pk string) (bucketKeyMeta, bool) {
	if wm, ok := m.keyWindows[pk]; ok {
		return wm, true
	}
	wm, ok := parseStructuralBucketKey(pk, m.knownScopes)
	if ok {
		m.keyWindows[pk] = wm
	}
	return wm, ok
}

// parseStructuralBucketKey parses only the structural "<scope>|(h|d|s)|<bucket_or_opaque_session_id>" prefix,
// leaving opaque session IDs (even those containing "|h|" or "|d|") intact without scanning inside them.
func parseStructuralBucketKey(pk string, knownScopes map[string]Limits) (bucketKeyMeta, bool) {
	bestLen := -1
	var bestMeta bucketKeyMeta
	for sc := range knownScopes {
		pfx := sc + "|"
		if strings.HasPrefix(pk, pfx) && len(pk) >= len(pfx)+2 && pk[len(pfx)+1] == '|' {
			kind := pk[len(pfx)]
			if (kind == 'h' || kind == 'd' || kind == 's') && len(sc) > bestLen {
				bestLen = len(sc)
				bestMeta = bucketKeyMeta{
					scope:  sc,
					kind:   kind,
					bucket: pk[len(pfx)+2:],
				}
			}
		}
	}
	if bestLen >= 0 {
		return bestMeta, true
	}
	sep := strings.IndexByte(pk, '|')
	if sep <= 0 || len(pk) < sep+3 || pk[sep+2] != '|' {
		return bucketKeyMeta{}, false
	}
	kind := pk[sep+1]
	if kind != 'h' && kind != 'd' && kind != 's' {
		return bucketKeyMeta{}, false
	}
	return bucketKeyMeta{
		scope:  pk[:sep],
		kind:   kind,
		bucket: pk[sep+3:],
	}, true
}

func (m *MemoryLedger) isExpiredTimeWindowKeyLocked(pk, curHourBucket, curDayBucket string) bool {
	wm, ok := m.lookupKeyWindowLocked(pk)
	if !ok {
		return false
	}
	switch wm.kind {
	case 'h':
		return wm.bucket != curHourBucket
	case 'd':
		return wm.bucket != curDayBucket
	default:
		// 's' (opaque session ID): live sessions do not expire on hour/day window rollovers.
		return false
	}
}

func (m *MemoryLedger) isExpiredTimeWindowKeyNowLocked(pk string) bool {
	now := m.nowFn().UTC()
	return m.isExpiredTimeWindowKeyLocked(pk, now.Format("2006-01-02T15"), now.Format("2006-01-02"))
}

func (m *MemoryLedger) retireExpiredWindowConflictsLocked(now time.Time) {
	if len(m.asyncConflictKeys) == 0 {
		return
	}
	hourBucket := now.Format("2006-01-02T15")
	dayBucket := now.Format("2006-01-02")
	for k := range m.asyncConflictKeys {
		if m.isExpiredTimeWindowKeyLocked(k, hourBucket, dayBucket) {
			delete(m.asyncConflictKeys, k)
			if !m.staleReadKeys[k] && !m.hasAsyncBatchForKeyLocked(k) && m.pendingDelta[k] == 0 {
				delete(m.asyncReadFloor, k)
			}
		}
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
	m.loadQuarantineOnStartup()
	m.loadJournalOnStartup(seedCtx)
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

func (m *MemoryLedger) loadJournalOnStartup(ctx context.Context) {
	entries, err := loadJournalEntries(m.journalPath, m.ddbTable)
	if err != nil {
		sErr := sanitizeStorageErr("load ledger journal", err)
		m.mu.Lock()
		m.lastSyncErr = sErr
		m.mu.Unlock()
		return
	}
	if len(entries) == 0 {
		return
	}
	var alreadyQuarantinedIDs []string
	m.mu.Lock()
	replayBlocked := m.quarantineBlockReplayLocked() != nil
	hasStrict := false
	hasAsync := false
	for _, e := range entries {
		if len(e.WindowKind) == 1 && (e.WindowKind[0] == 'h' || e.WindowKind[0] == 'd' || e.WindowKind[0] == 's') {
			m.keyWindows[e.PK] = bucketKeyMeta{
				scope:  e.Scope,
				kind:   e.WindowKind[0],
				bucket: e.WindowBucket,
			}
		} else {
			_, _ = m.lookupKeyWindowLocked(e.PK)
		}
		if !replayBlocked {
			if _, alreadyQuarantined := m.quarantined[e.ID]; alreadyQuarantined {
				alreadyQuarantinedIDs = append(alreadyQuarantinedIDs, e.ID)
				continue
			}
		}
		if e.Kind == "async" && !m.ddbStrict {
			m.asyncBatches = append(m.asyncBatches, e)
			m.trackedKeys[e.PK] = true
			hasAsync = true
		} else if m.ddbStrict && e.Kind != "async" {
			m.strictPending[e.ID] = e
			hasStrict = true
		}
	}
	for _, e := range m.asyncBatches {
		m.syncLocalMirrorLocked(e.PK)
	}
	m.mu.Unlock()

	if replayBlocked {
		return
	}
	if len(alreadyQuarantinedIDs) > 0 {
		if rErr := removeJournalEntries(m.journalPath, alreadyQuarantinedIDs); rErr != nil {
			rWrap := sanitizeStorageErr("clean quarantined ledger journal entries", rErr)
			m.mu.Lock()
			m.lastSyncErr = rWrap
			m.mu.Unlock()
		}
	}
	if hasStrict {
		_ = m.flushStrictPending(ctx)
	}
	if hasAsync {
		_ = m.flushPendingToDynamo(ctx)
	}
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
		m.mu.Lock()
		m.recordTicketWindowsLocked(scope, hKey, hourBucket, dKey, dayBucket, "", "")
		m.mu.Unlock()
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
			m.mu.Unlock()
			_, _ = m.refreshRemoteKeys(ctx, []string{hKey, dKey})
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

// Err returns any currently unresolved DynamoDB settlement, journal, quarantine, or shutdown flush error, or nil when converged.
func (m *MemoryLedger) Err() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var errs []error
	if len(m.keySyncErrs) == 0 {
		if m.lastSyncErr != nil {
			errs = append(errs, m.lastSyncErr)
		} else if m.closeErr != nil {
			errs = append(errs, m.closeErr)
		}
	} else {
		keys := make([]string, 0, len(m.keySyncErrs))
		for k := range m.keySyncErrs {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			_, _, lbl := m.redactKeyLabelLocked(k)
			errs = append(errs, fmt.Errorf("%s: %w", lbl, m.keySyncErrs[k]))
		}
	}
	if m.quarantineErr != nil {
		errs = append(errs, m.quarantineErr)
	}
	return errors.Join(errs...)
}

// FlushNow forces an immediate synchronous flush of any pending adjustments (in both strict and async DynamoDB modes),
// returning nil once all pending deltas have been confirmed by DynamoDB or an error if any write remains unresolved.
func (m *MemoryLedger) FlushNow(ctx context.Context) error {
	if m.ddbClient == nil {
		return nil
	}
	m.syncQuarantineFromDisk()
	if m.ddbStrict {
		m.importNewJournalEntries()
		return m.flushStrictPending(ctx)
	}
	return m.flushPendingToDynamo(ctx)
}

func (m *MemoryLedger) importNewJournalEntries() {
	if m.journalPath == "" || m.quarantineBlockReplay() != nil {
		return
	}
	entries, err := loadJournalEntries(m.journalPath, m.ddbTable)
	if err != nil || len(entries) == 0 {
		return
	}
	var alreadyQuarantinedIDs []string
	m.mu.Lock()
	if m.quarantineBlockReplayLocked() != nil {
		m.mu.Unlock()
		return
	}
	for _, e := range entries {
		if e.Kind == "async" {
			continue
		}
		if _, alreadyQuarantined := m.quarantined[e.ID]; alreadyQuarantined {
			alreadyQuarantinedIDs = append(alreadyQuarantinedIDs, e.ID)
			continue
		}
		if _, exists := m.strictPending[e.ID]; !exists {
			m.strictPending[e.ID] = e
		}
	}
	m.mu.Unlock()
	if len(alreadyQuarantinedIDs) > 0 {
		_ = removeJournalEntries(m.journalPath, alreadyQuarantinedIDs)
	}
}

func (m *MemoryLedger) releaseKeyLockRef(pk string, ent *keyLockEntry) {
	m.keyLocksMu.Lock()
	ent.refs--
	if ent.refs <= 0 {
		delete(m.keyLocks, pk)
	}
	m.keyLocksMu.Unlock()
}

func (m *MemoryLedger) lockKey(ctx context.Context, pk string) bool {
	m.keyLocksMu.Lock()
	ent, ok := m.keyLocks[pk]
	if !ok {
		ent = &keyLockEntry{ch: make(chan struct{}, 1)}
		m.keyLocks[pk] = ent
	}
	ent.refs++
	m.keyLocksMu.Unlock()

	select {
	case ent.ch <- struct{}{}:
		return true
	case <-ctx.Done():
		m.releaseKeyLockRef(pk, ent)
		return false
	}
}

func (m *MemoryLedger) unlockKey(pk string) {
	m.keyLocksMu.Lock()
	ent := m.keyLocks[pk]
	m.keyLocksMu.Unlock()
	if ent == nil {
		return
	}
	<-ent.ch
	m.releaseKeyLockRef(pk, ent)
}

func (m *MemoryLedger) markTicketIssuedLocked(hKey, dKey, sKey string, now time.Time) {
	m.activeTickets[hKey]++
	m.keyLastActive[hKey] = now
	m.activeTickets[dKey]++
	m.keyLastActive[dKey] = now
	if sKey != "" {
		m.activeTickets[sKey]++
		m.keyLastActive[sKey] = now
	}
}

func (m *MemoryLedger) markTicketSettledLocked(t *Ticket, now time.Time) {
	for _, k := range [3]string{t.hourKey, t.dayKey, t.sessionKey} {
		if k == "" {
			continue
		}
		if n := m.activeTickets[k] - 1; n > 0 {
			m.activeTickets[k] = n
		} else {
			delete(m.activeTickets, k)
		}
		m.keyLastActive[k] = now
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

	// 1. Strict DynamoDB mode: TransactWriteItems conditional operation records + per-key barriers are the sole gatekeeper.
	if m.ddbClient != nil && m.ddbStrict {
		m.mu.Lock()
		m.syncReserveLimitsLocked(req)
		if m.shouldOpportunisticPruneLocked(now) {
			m.pruneQuiescentKeysLocked(now, hourBucket, dayBucket)
		}
		m.recordTicketWindowsLocked(req.Scope, hKey, hourBucket, dKey, dayBucket, sKey, req.SessionID)
		hasPendingStrict := len(m.strictPending) > 0
		m.mu.Unlock()

		if hasPendingStrict {
			m.tryFlushStrictPending(ctx)
		}

		ticketID := newCompactID()
		reserveOpIDs, rowEpochs, cappedKeys, rej := m.strictDynamoReserve(ctx, ticketID, req, reserve, hKey, dKey, sKey, now)
		if rej != nil {
			m.mu.Lock()
			m.rejected[req.Scope]++
			m.mu.Unlock()
			return nil, rej
		}

		m.mu.Lock()
		m.inFlight[req.Scope] = satAdd(m.inFlight[req.Scope], reserve)
		m.markTicketIssuedLocked(hKey, dKey, sKey, now)
		m.mu.Unlock()

		return &Ticket{
			id:             ticketID,
			ledger:         m,
			scope:          req.Scope,
			hourKey:        hKey,
			dayKey:         dKey,
			sessionKey:     sKey,
			reserveOpIDs:   reserveOpIDs,
			rowEpochs:      rowEpochs,
			cappedKeys:     cappedKeys,
			reservedMicros: reserve,
			strictDynamo:   true,
		}, nil
	}

	// 2. Async Batched DynamoDB mode.
	if m.ddbClient != nil && !m.ddbStrict {
		return m.reserveAsyncDynamo(ctx, req, reserve, hKey, hourBucket, dKey, dayBucket, sKey, now)
	}

	// 3. Pure In-Memory mode (checked against signed int64 overflow).
	m.mu.Lock()
	m.syncReserveLimitsLocked(req)
	if m.shouldOpportunisticPruneLocked(now) {
		m.pruneQuiescentKeysLocked(now, hourBucket, dayBucket)
	}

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
		se, exists := m.sessions[sKey]
		if exists {
			lastActive := m.sessionLastActiveLocked(sKey, se)
			if m.activeTickets[sKey] == 0 && (se.micros <= 0 || (!lastActive.IsZero() && lastActive.Before(now.Add(-24*time.Hour)))) {
				m.deleteQuiescentKeyLocked(sKey)
				m.cappedCapacityFullUntil = time.Time{}
				m.cappedCapacityCheckedAt = time.Time{}
				se = nil
				exists = false
			}
		}
		if !exists && len(m.sessions) >= maxMemoryCappedSessions {
			if m.isCappedMemorySessionTableAtCapacityLocked(now, hourBucket, dayBucket) {
				retrySec := 60
				if rem := int(m.cappedCapacityFullUntil.Sub(now).Seconds()); rem > 0 && rem < 3600 {
					retrySec = rem
				}
				m.rejected[req.Scope]++
				m.mu.Unlock()
				return nil, &Rejection{
					Scope:          req.Scope,
					Window:         "session",
					LimitMicros:    req.Limits.SessionMicros,
					CurrentMicros:  0,
					ReservedMicros: reserve,
					RetryAfterSec:  retrySec,
					Uncertain:      true,
					Cause:          ErrSessionTableAtCapacity,
				}
			}
		}
		var cur int64
		if exists {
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

	m.recordTicketWindowsLocked(req.Scope, hKey, hourBucket, dKey, dayBucket, sKey, req.SessionID)
	m.hourly[hKey] = satAdd(m.hourly[hKey], reserve)
	m.daily[dKey] = satAdd(m.daily[dKey], reserve)
	m.inFlight[req.Scope] = satAdd(m.inFlight[req.Scope], reserve)
	if sKey != "" {
		m.addLocalSessionLocked(sKey, reserve, req.Limits.SessionMicros > 0, now)
	}
	m.markTicketIssuedLocked(hKey, dKey, sKey, now)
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

func (m *MemoryLedger) reserveAsyncDynamo(ctx context.Context, req ReserveRequest, reserve int64, hKey, hourBucket, dKey, dayBucket, sKey string, now time.Time) (*Ticket, *Rejection) {
	refreshedOnce := false
	attemptedSeed := false
	var lastSeedErr error
	for {
		m.mu.Lock()
		m.syncReserveLimitsLocked(req)
		if m.shouldOpportunisticPruneLocked(now) {
			m.pruneQuiescentKeysLocked(now, hourBucket, dayBucket)
		}
		m.recordTicketWindowsLocked(req.Scope, hKey, hourBucket, dKey, dayBucket, sKey, req.SessionID)
		m.keyLastActive[hKey] = now
		m.keyLastActive[dKey] = now
		m.trackedKeys[hKey] = true
		m.trackedKeys[dKey] = true
		if sKey != "" {
			m.keyLastActive[sKey] = now
			if req.Limits.SessionMicros > 0 {
				m.trackedKeys[sKey] = true
			}
		}

		if !attemptedSeed {
			var unseeded []string
			if !m.seededKeys[hKey] {
				unseeded = append(unseeded, hKey)
			}
			if !m.seededKeys[dKey] {
				unseeded = append(unseeded, dKey)
			}
			if sKey != "" && req.Limits.SessionMicros > 0 && !m.seededKeys[sKey] {
				unseeded = append(unseeded, sKey)
			}
			if len(unseeded) > 0 {
				m.mu.Unlock()
				attemptedSeed = true
				refreshedOnce = true
				_, lastSeedErr = m.refreshRemoteKeys(ctx, unseeded)
				continue
			}
		}

		hCur := m.effectiveAsyncAdmissionLocked(hKey)
		dCur := m.effectiveAsyncAdmissionLocked(dKey)
		sCur := int64(0)
		if sKey != "" {
			sCur = m.effectiveAsyncAdmissionLocked(sKey)
		}

		// Fail closed on capped windows when initial remote seeding failed or an unpersisted batch could not write to journal.
		if req.Limits.HourlyMicros > 0 && (!m.seededKeys[hKey] || m.unpersistedKeys[hKey]) {
			cause := lastSeedErr
			if cause == nil {
				cause = m.keySyncErrs[hKey]
			}
			if cause == nil {
				cause = errors.New("async ledger key pending remote or journal reconciliation")
			}
			m.rejected[req.Scope]++
			m.mu.Unlock()
			return nil, &Rejection{
				Scope:          req.Scope,
				Window:         "hourly",
				LimitMicros:    req.Limits.HourlyMicros,
				CurrentMicros:  hCur,
				ReservedMicros: reserve,
				RetryAfterSec:  1,
				Uncertain:      true,
				Cause:          cause,
			}
		}
		if req.Limits.DailyMicros > 0 && (!m.seededKeys[dKey] || m.unpersistedKeys[dKey]) {
			cause := lastSeedErr
			if cause == nil {
				cause = m.keySyncErrs[dKey]
			}
			if cause == nil {
				cause = errors.New("async ledger key pending remote or journal reconciliation")
			}
			m.rejected[req.Scope]++
			m.mu.Unlock()
			return nil, &Rejection{
				Scope:          req.Scope,
				Window:         "daily",
				LimitMicros:    req.Limits.DailyMicros,
				CurrentMicros:  dCur,
				ReservedMicros: reserve,
				RetryAfterSec:  1,
				Uncertain:      true,
				Cause:          cause,
			}
		}
		if sKey != "" && req.Limits.SessionMicros > 0 && (!m.seededKeys[sKey] || m.unpersistedKeys[sKey]) {
			cause := lastSeedErr
			if cause == nil {
				cause = m.keySyncErrs[sKey]
			}
			if cause == nil {
				cause = errors.New("async ledger key pending remote or journal reconciliation")
			}
			m.rejected[req.Scope]++
			m.mu.Unlock()
			return nil, &Rejection{
				Scope:          req.Scope,
				Window:         "session",
				LimitMicros:    req.Limits.SessionMicros,
				CurrentMicros:  sCur,
				ReservedMicros: reserve,
				RetryAfterSec:  1,
				Uncertain:      true,
				Cause:          cause,
			}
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
			if sKey != "" && req.Limits.SessionMicros > 0 {
				keys = append(keys, sKey)
			}
			_, _ = m.refreshRemoteKeys(ctx, keys)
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
		m.markTicketIssuedLocked(hKey, dKey, sKey, now)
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

func (m *MemoryLedger) sumAsyncBatchesLocked(pk string) int64 {
	var total int64
	for _, b := range m.asyncBatches {
		if b.PK == pk {
			// Withhold negative deltas (refunds) once a batch has been attempted over the wire and its outcome is
			// unconfirmed, preventing double-subtraction against a refreshed remoteSynced that already includes it.
			if b.Attempted && b.Delta < 0 {
				continue
			}
			total = satAdd(total, b.Delta)
		}
	}
	return total
}

func (m *MemoryLedger) hasAsyncBatchForKeyLocked(pk string) bool {
	for _, b := range m.asyncBatches {
		if b.PK == pk {
			return true
		}
	}
	return false
}

func (m *MemoryLedger) hasUnpersistedPositiveAsyncBatchLocked(pk string) bool {
	for _, b := range m.asyncBatches {
		if b.PK == pk && !b.Persisted && b.Delta > 0 {
			return true
		}
	}
	return false
}

func (m *MemoryLedger) effectiveAsyncLocked(pk string) int64 {
	return maxZero(satAdd(satAdd(m.remoteSynced[pk], m.sumAsyncBatchesLocked(pk)), m.pendingDelta[pk]))
}

func (m *MemoryLedger) effectiveAsyncAdmissionLocked(pk string) int64 {
	base := m.remoteSynced[pk]
	if floor := m.asyncReadFloor[pk]; floor > base {
		base = floor
	}
	return maxZero(satAdd(satAdd(base, m.sumAsyncBatchesLocked(pk)), m.pendingDelta[pk]))
}

func (m *MemoryLedger) addLocalSessionLocked(sKey string, reserve int64, capped bool, now time.Time) {
	se, ok := m.sessions[sKey]
	if !ok {
		se = &sessionEntry{}
		m.sessions[sKey] = se
	}
	if capped {
		se.capped = true
	}
	se.micros = satAdd(se.micros, reserve)
	se.updatedAt = now
}

func (m *MemoryLedger) settle(t *Ticket, actualMicros, cacheSavedMicros int64) error {
	delta := actualMicros - t.reservedMicros
	now := m.nowFn().UTC()

	if t.strictDynamo && m.ddbClient != nil {
		m.mu.Lock()
		m.markTicketSettledLocked(t, now)
		m.inFlight[t.scope] = maxZero(satSub(m.inFlight[t.scope], t.reservedMicros))
		if actualMicros > 0 {
			m.totalSpent[t.scope] = satAdd(m.totalSpent[t.scope], actualMicros)
		}
		if cacheSavedMicros > 0 {
			m.cacheSaved[t.scope] = satAdd(m.cacheSaved[t.scope], cacheSavedMicros)
		}
		blockErr := m.quarantineBlockReplayLocked()
		var ownAdjs []*strictAdjustment
		if delta != 0 {
			hAdj := newStrictAdjustment("adj|"+t.id+"|h", t.reserveOpIDs[t.hourKey], m.ddbTable, t.hourKey, t.scope, t.rowEpochs[t.hourKey], delta, t.cappedKeys[t.hourKey], now)
			hAdj.WindowKind = "h"
			dAdj := newStrictAdjustment("adj|"+t.id+"|d", t.reserveOpIDs[t.dayKey], m.ddbTable, t.dayKey, t.scope, t.rowEpochs[t.dayKey], delta, t.cappedKeys[t.dayKey], now)
			dAdj.WindowKind = "d"
			m.strictPending[hAdj.ID] = hAdj
			m.strictPending[dAdj.ID] = dAdj
			ownAdjs = append(ownAdjs, hAdj.clone(), dAdj.clone())
			if t.sessionKey != "" {
				sAdj := newStrictAdjustment("adj|"+t.id+"|s", t.reserveOpIDs[t.sessionKey], m.ddbTable, t.sessionKey, t.scope, t.rowEpochs[t.sessionKey], delta, t.cappedKeys[t.sessionKey], now)
				sAdj.WindowKind = "s"
				m.strictPending[sAdj.ID] = sAdj
				ownAdjs = append(ownAdjs, sAdj.clone())
			}
			m.hourly[t.hourKey] = maxZero(satAdd(m.hourly[t.hourKey], delta))
			m.daily[t.dayKey] = maxZero(satAdd(m.daily[t.dayKey], delta))
		}
		hasOtherPending := len(m.strictPending) > len(ownAdjs)
		m.mu.Unlock()

		if len(ownAdjs) == 0 && !hasOtherPending && blockErr == nil {
			return m.Err()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		if len(ownAdjs) > 0 && blockErr == nil {
			ownErr := m.settleStrictBatchDirect(ctx, ownAdjs, now)
			if !hasOtherPending {
				if ownErr != nil {
					return ownErr
				}
				return m.Err()
			}
			if ownErr != nil {
				return ownErr
			}
		}
		return m.flushStrictPending(ctx)
	}

	m.mu.Lock()
	m.markTicketSettledLocked(t, now)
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
				se.updatedAt = now
				if se.micros == 0 && m.activeTickets[t.sessionKey] == 0 {
					m.deleteQuiescentKeyLocked(t.sessionKey)
					m.cappedCapacityFullUntil = time.Time{}
					m.cappedCapacityCheckedAt = time.Time{}
				}
			} else if actualMicros > 0 {
				m.addLocalSessionLocked(t.sessionKey, actualMicros, m.scopeLimits[t.scope].SessionMicros > 0, now)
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

func (m *MemoryLedger) settleStrictBatchDirect(ctx context.Context, ownAdjs []*strictAdjustment, now time.Time) error {
	bucketTTL := now.Add(7 * 24 * time.Hour).Unix()
	opTTL := now.Add(StrictOpRetention).Unix()

	type directResult struct {
		adj       *strictAdjustment
		rawErr    error
		removedID string
	}
	results := make([]directResult, len(ownAdjs))

	runOne := func(i int) {
		cand := ownAdjs[i]
		if !m.lockKey(ctx, cand.PK) {
			err := ctx.Err()
			if err == nil {
				err = context.Canceled
			}
			results[i] = directResult{adj: cand, rawErr: err}
			return
		}
		m.mu.Lock()
		if _, alreadyQuarantined := m.quarantined[cand.ID]; alreadyQuarantined {
			var remID string
			if live, ok := m.strictPending[cand.ID]; ok && live.Persisted {
				remID = cand.ID
			}
			delete(m.strictPending, cand.ID)
			delete(m.unpersistedKeys, cand.PK)
			if !m.hasPendingForKeyLocked(cand.PK) {
				delete(m.keySyncErrs, cand.PK)
			}
			m.mu.Unlock()
			m.unlockKey(cand.PK)
			results[i] = directResult{adj: cand, removedID: remID}
			return
		}
		curAdj, exists := m.strictPending[cand.ID]
		if !exists {
			m.mu.Unlock()
			m.unlockKey(cand.PK)
			results[i] = directResult{adj: cand}
			return
		}
		snapAdj := curAdj.clone()
		m.mu.Unlock()

		err := m.transactStrictAdjustment(ctx, snapAdj, bucketTTL, opTTL)
		if err != nil {
			m.mu.Lock()
			m.keySyncErrs[snapAdj.PK] = err
			m.lastSyncErr = err
			m.mu.Unlock()
			m.unlockKey(cand.PK)
			results[i] = directResult{adj: snapAdj, rawErr: err}
			return
		}
		wasPersisted := m.completeStrictAdj(snapAdj, 0, false)
		m.unlockKey(cand.PK)
		var remID string
		if wasPersisted {
			remID = snapAdj.ID
		}
		results[i] = directResult{adj: snapAdj, removedID: remID}
	}

	if len(ownAdjs) == 1 {
		runOne(0)
	} else {
		var wg sync.WaitGroup
		for i := 1; i < len(ownAdjs); i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				runOne(idx)
			}(i)
		}
		runOne(0)
		wg.Wait()
	}

	var failedAdjs []*strictAdjustment
	var failedErrs []error
	var removedIDs []string
	for _, r := range results {
		if r.removedID != "" {
			removedIDs = append(removedIDs, r.removedID)
		}
		if r.rawErr != nil {
			failedAdjs = append(failedAdjs, r.adj)
			failedErrs = append(failedErrs, r.rawErr)
		}
	}

	var errs []error
	if len(failedAdjs) > 0 {
		errs = append(errs, m.persistFailedStrictAdjBatch(failedAdjs, failedErrs)...)
	}
	if len(removedIDs) > 0 {
		if rErr := removeJournalEntries(m.journalPath, removedIDs); rErr != nil {
			rWrap := sanitizeStorageErr("clean strict ledger journal", rErr)
			m.mu.Lock()
			m.lastSyncErr = rWrap
			m.mu.Unlock()
			errs = append(errs, rWrap)
		}
	}
	return errors.Join(errs...)
}

func (m *MemoryLedger) sumPendingStrictLocked(pk string) int64 {
	var total int64
	for _, adj := range m.strictPending {
		if adj.PK == pk && !adj.VerifyOrigin && adj.Kind != "compensate_reserve" {
			total = satAdd(total, adj.Delta)
		}
	}
	return total
}

func (m *MemoryLedger) pendingPositiveStrictLocked(pk string) int64 {
	var pos int64
	for _, adj := range m.strictPending {
		if adj.PK == pk && !adj.VerifyOrigin && adj.Kind != "compensate_reserve" && adj.Delta > 0 {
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
		if adj.PK == pk && (adj.VerifyOrigin || adj.Kind == "compensate_reserve") {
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

func (m *MemoryLedger) flushStrictPendingLocked(ctx context.Context) error {
	m.mu.Lock()
	blockErr := m.quarantineBlockReplayLocked()
	if len(m.strictPending) == 0 {
		if len(m.keySyncErrs) == 0 && blockErr == nil {
			m.lastSyncErr = nil
		}
		m.mu.Unlock()
		return blockErr
	}
	list := make([]*strictAdjustment, 0, len(m.strictPending))
	var unpersisted []*strictAdjustment
	for _, adj := range m.strictPending {
		list = append(list, adj)
		if blockErr != nil && !adj.Persisted {
			unpersisted = append(unpersisted, adj.clone())
		}
	}
	m.mu.Unlock()

	if blockErr != nil {
		var errs []error
		if len(unpersisted) > 0 {
			if jErr := upsertJournalEntries(m.journalPath, unpersisted); jErr != nil {
				jWrap := fmt.Errorf("persist ledger journal: %w", jErr)
				errs = append(errs, jWrap)
				m.mu.Lock()
				for _, u := range unpersisted {
					if u.Delta > 0 || u.Kind == "compensate_reserve" {
						m.unpersistedKeys[u.PK] = true
					}
					m.keySyncErrs[u.PK] = jWrap
				}
				m.lastSyncErr = jWrap
				m.mu.Unlock()
			} else {
				persistedSet := make(map[string]bool, len(unpersisted))
				for _, u := range unpersisted {
					persistedSet[u.ID] = true
				}
				m.mu.Lock()
				for id, live := range m.strictPending {
					if persistedSet[id] {
						live.Persisted = true
					}
				}
				m.mu.Unlock()
			}
		}
		errs = append(errs, blockErr)
		return errors.Join(errs...)
	}

	sort.Slice(list, func(i, j int) bool {
		if list[i].Capped != list[j].Capped {
			return list[i].Capped
		}
		if list[i].PK != list[j].PK {
			return list[i].PK < list[j].PK
		}
		return list[i].ID < list[j].ID
	})

	now := m.nowFn().UTC()
	bucketTTL := now.Add(7 * 24 * time.Hour).Unix()
	opTTL := now.Add(StrictOpRetention).Unix()
	var errs []error
	var removedIDs []string
	var failedAdjs []*strictAdjustment
	var failedErrs []error

	appendRemainingOnCtxDone := func(startIdx int, ctxErr error) {
		if ctxErr == nil {
			ctxErr = context.Canceled
		}
		for j := startIdx; j < len(list); j++ {
			rem := list[j]
			m.mu.Lock()
			live, exists := m.strictPending[rem.ID]
			_, alreadyQ := m.quarantined[rem.ID]
			var cp *strictAdjustment
			if exists && !alreadyQ {
				cp = live.clone()
			}
			m.mu.Unlock()
			if cp != nil {
				failedAdjs = append(failedAdjs, cp)
				failedErrs = append(failedErrs, ctxErr)
			}
		}
	}

	for idx, candidate := range list {
		if err := ctx.Err(); err != nil {
			appendRemainingOnCtxDone(idx, err)
			break
		}
		if !m.lockKey(ctx, candidate.PK) {
			err := ctx.Err()
			if err == nil {
				err = context.Canceled
			}
			appendRemainingOnCtxDone(idx, err)
			break
		}

		m.mu.Lock()
		if _, alreadyQuarantined := m.quarantined[candidate.ID]; alreadyQuarantined {
			if live, ok := m.strictPending[candidate.ID]; ok && live.Persisted {
				removedIDs = append(removedIDs, candidate.ID)
			}
			delete(m.strictPending, candidate.ID)
			delete(m.unpersistedKeys, candidate.PK)
			if !m.hasPendingForKeyLocked(candidate.PK) {
				delete(m.keySyncErrs, candidate.PK)
			}
			m.mu.Unlock()
			m.unlockKey(candidate.PK)
			continue
		}
		curAdj, exists := m.strictPending[candidate.ID]
		if !exists {
			m.mu.Unlock()
			m.unlockKey(candidate.PK)
			continue
		}
		snapAdj := curAdj.clone()
		m.mu.Unlock()

		// Enforce bounded replay horizon strictly inside DynamoDB op#<id> TTL retention.
		if snapAdj.isExpired(now) {
			qCopy := m.prepareQuarantineCopy(snapAdj, now)
			expErr := formatScopedExpiredErr(qCopy.Scope)
			if qErr := upsertQuarantineEntries(m.journalPath, []*strictAdjustment{qCopy}, now); qErr != nil {
				storageErr := sanitizeStorageErr("persist quarantine journal", qErr)
				joined := errors.Join(expErr, storageErr)
				m.mu.Lock()
				m.quarantineDirUnsynced = true
				m.quarantineStorageErr = storageErr
				m.refreshQuarantineErrLocked()
				m.keySyncErrs[snapAdj.PK] = joined
				m.mu.Unlock()
				errs = append(errs, joined)
				m.unlockKey(candidate.PK)
				continue
			}
			wasPersisted := snapAdj.Persisted
			m.mu.Lock()
			if live, ok := m.strictPending[snapAdj.ID]; ok && live.Persisted {
				wasPersisted = true
			}
			delete(m.strictPending, snapAdj.ID)
			delete(m.unpersistedKeys, snapAdj.PK)
			if !m.hasPendingForKeyLocked(snapAdj.PK) {
				delete(m.keySyncErrs, snapAdj.PK)
			}
			m.quarantineStorageErr = nil
			m.quarantined[qCopy.ID] = qCopy
			m.rebuildQuarantineCountsLocked()
			totalQuarantined := len(m.quarantined)
			m.mu.Unlock()
			slog.Error("quarantined expired strict WAL ledger adjustment past 24h replay horizon; manual DynamoDB reconciliation required",
				"scope", qCopy.Scope,
				"window_kind", qCopy.WindowKind,
				"quarantined_total", totalQuarantined,
			)
			if wasPersisted {
				removedIDs = append(removedIDs, snapAdj.ID)
			}
			errs = append(errs, expErr)
			m.unlockKey(candidate.PK)
			continue
		}

		// Uncertain reservation compensation: check whether op#<OriginOpID> actually landed before reads/writes failed.
		if snapAdj.Kind == "compensate_reserve" {
			err := m.reconcileUncertainReserve(ctx, snapAdj, bucketTTL, opTTL)
			if err != nil {
				m.mu.Lock()
				m.keySyncErrs[snapAdj.PK] = err
				m.lastSyncErr = err
				m.mu.Unlock()
				m.unlockKey(candidate.PK)
				failedAdjs = append(failedAdjs, snapAdj)
				failedErrs = append(failedErrs, err)
				if cErr := ctx.Err(); cErr != nil {
					appendRemainingOnCtxDone(idx+1, cErr)
					break
				}
				continue
			}
			var curVal int64
			updateMirror := false
			if !m.isSessionBucketKey(snapAdj.PK) {
				if cur, found, gErr := m.getDynamoBalance(ctx, snapAdj.PK); gErr == nil && found {
					curVal = cur
					updateMirror = true
				}
			}
			wasPersisted := m.completeStrictAdj(snapAdj, curVal, updateMirror)
			if wasPersisted {
				removedIDs = append(removedIDs, snapAdj.ID)
			}
			m.unlockKey(candidate.PK)
			continue
		}

		// Verify startup crash-journal entries belong to the active DynamoDB table before replaying.
		if snapAdj.VerifyOrigin {
			stale, alreadyApplied, verifyErr := m.verifyJournalLineage(ctx, snapAdj)
			if verifyErr != nil {
				m.mu.Lock()
				m.keySyncErrs[snapAdj.PK] = verifyErr
				m.lastSyncErr = verifyErr
				m.mu.Unlock()
				errs = append(errs, fmt.Errorf("%s: %w", m.redactKeyLabel(snapAdj.PK), verifyErr))
				m.unlockKey(candidate.PK)
				if cErr := ctx.Err(); cErr != nil {
					appendRemainingOnCtxDone(idx+1, cErr)
					break
				}
				continue
			}
			if stale || alreadyApplied {
				var curVal int64
				hasCur := false
				if alreadyApplied && !m.isSessionBucketKey(snapAdj.PK) {
					if cur, found, gErr := m.getDynamoBalance(ctx, snapAdj.PK); gErr == nil && found {
						curVal = cur
						hasCur = true
					}
				}
				wasPersisted := m.completeStrictAdj(snapAdj, curVal, hasCur)
				if wasPersisted || snapAdj.VerifyOrigin {
					removedIDs = append(removedIDs, snapAdj.ID)
				}
				m.unlockKey(candidate.PK)
				continue
			}
			m.mu.Lock()
			if live, ok := m.strictPending[snapAdj.ID]; ok {
				live.VerifyOrigin = false
				snapAdj.VerifyOrigin = false
			}
			m.mu.Unlock()
		}

		err := m.transactStrictAdjustment(ctx, snapAdj, bucketTTL, opTTL)
		if err != nil {
			m.mu.Lock()
			m.keySyncErrs[snapAdj.PK] = err
			m.lastSyncErr = err
			m.mu.Unlock()
			m.unlockKey(candidate.PK)
			failedAdjs = append(failedAdjs, snapAdj)
			failedErrs = append(failedErrs, err)
			if cErr := ctx.Err(); cErr != nil {
				appendRemainingOnCtxDone(idx+1, cErr)
				break
			}
			continue
		}

		var curVal int64
		updateMirror := false
		if !m.isSessionBucketKey(snapAdj.PK) {
			if cur, found, gErr := m.getDynamoBalance(ctx, snapAdj.PK); gErr == nil && found {
				curVal = cur
				updateMirror = true
			}
		}
		wasPersisted := m.completeStrictAdj(snapAdj, curVal, updateMirror)
		if wasPersisted {
			removedIDs = append(removedIDs, snapAdj.ID)
		}
		m.unlockKey(candidate.PK)
	}

	if len(failedAdjs) > 0 {
		errs = append(errs, m.persistFailedStrictAdjBatch(failedAdjs, failedErrs)...)
	}
	if len(removedIDs) > 0 {
		if rErr := removeJournalEntries(m.journalPath, removedIDs); rErr != nil {
			rWrap := sanitizeStorageErr("clean strict ledger journal", rErr)
			m.mu.Lock()
			m.lastSyncErr = rWrap
			m.mu.Unlock()
			errs = append(errs, rWrap)
		}
	}
	return errors.Join(errs...)
}

func (m *MemoryLedger) isSessionBucketKey(pk string) bool {
	m.mu.Lock()
	wm, ok := m.lookupKeyWindowLocked(pk)
	m.mu.Unlock()
	return ok && wm.kind == 's'
}

func (m *MemoryLedger) persistFailedStrictAdjBatch(failedAdjs []*strictAdjustment, rawErrs []error) []error {
	var toPersist []*strictAdjustment
	m.mu.Lock()
	for i, snapAdj := range failedAdjs {
		err := rawErrs[i]
		if live, ok := m.strictPending[snapAdj.ID]; ok && !live.Persisted {
			toPersist = append(toPersist, live.clone())
		}
		m.keySyncErrs[snapAdj.PK] = err
		m.lastSyncErr = err
	}
	m.mu.Unlock()

	var jWrap error
	if len(toPersist) > 0 {
		if jErr := upsertJournalEntries(m.journalPath, toPersist); jErr != nil {
			jWrap = fmt.Errorf("persist ledger journal: %w", jErr)
			m.mu.Lock()
			for _, p := range toPersist {
				if p.Delta > 0 || p.Kind == "compensate_reserve" {
					m.unpersistedKeys[p.PK] = true
				}
			}
			m.lastSyncErr = jWrap
			m.mu.Unlock()
		} else {
			persistedIDs := make(map[string]bool, len(toPersist))
			for _, p := range toPersist {
				persistedIDs[p.ID] = true
			}
			m.mu.Lock()
			for id := range persistedIDs {
				if live, ok := m.strictPending[id]; ok {
					live.Persisted = true
				}
			}
			m.mu.Unlock()
		}
	}

	outErrs := make([]error, 0, len(failedAdjs))
	m.mu.Lock()
	for i, snapAdj := range failedAdjs {
		joined := rawErrs[i]
		if jWrap != nil {
			joined = errors.Join(joined, jWrap)
			m.keySyncErrs[snapAdj.PK] = joined
			m.lastSyncErr = joined
		}
		_, _, lbl := m.redactKeyLabelLocked(snapAdj.PK)
		outErrs = append(outErrs, fmt.Errorf("%s: %w", lbl, joined))
	}
	m.mu.Unlock()
	return outErrs
}

func (m *MemoryLedger) completeStrictAdj(snapAdj *strictAdjustment, curVal int64, updateMirror bool) bool {
	wasPersisted := snapAdj.Persisted
	m.mu.Lock()
	if live, ok := m.strictPending[snapAdj.ID]; ok && live.Persisted {
		wasPersisted = true
	}
	delete(m.strictPending, snapAdj.ID)
	delete(m.unpersistedKeys, snapAdj.PK)
	if !m.hasPendingForKeyLocked(snapAdj.PK) {
		delete(m.keySyncErrs, snapAdj.PK)
	}
	if updateMirror {
		effective := maxZero(satAdd(curVal, m.sumPendingStrictLocked(snapAdj.PK)))
		m.setLocalMirrorLocked(snapAdj.PK, effective)
	}
	if len(m.strictPending) == 0 && len(m.keySyncErrs) == 0 {
		m.lastSyncErr = nil
	}
	m.mu.Unlock()
	return wasPersisted
}

// reconcileUncertainReserve resolves a reservation whose write AND consistent-read responses both failed:
// - If op#<OriginOpID> committed ("reserve"), applies compensating -reserve once via op#<adj.ID>.
// - If op#<OriginOpID> did not commit, writes an atomic "aborted" tombstone on op#<OriginOpID> without touching spent_micros.
func (m *MemoryLedger) reconcileUncertainReserve(ctx context.Context, adj *strictAdjustment, bucketTTL, opTTL int64) error {
	if adj.OriginOpID == "" {
		return nil
	}
	opPK := "op#" + adj.OriginOpID
	opMeta, gErr := m.getDynamoItemMeta(ctx, opPK)
	if gErr != nil {
		return gErr
	}
	if opMeta.Found {
		if opMeta.Kind == "aborted" {
			return nil
		}
		// Origin reservation genuinely landed in DynamoDB before the outage; compensate -reserve once.
		return m.transactStrictAdjustment(ctx, adj, bucketTTL, opTTL)
	}

	// Origin reservation record is absent: atomically tombstone op#<OriginOpID> as "aborted" so no late duplicate can commit.
	_, err := m.ddbClient.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{
			{
				Put: &types.Put{
					TableName:           aws.String(m.ddbTable),
					ConditionExpression: aws.String("attribute_not_exists(pk)"),
					Item: map[string]types.AttributeValue{
						"pk":        &types.AttributeValueMemberS{Value: opPK},
						"kind":      &types.AttributeValueMemberS{Value: "aborted"},
						"target_pk": &types.AttributeValueMemberS{Value: adj.PK},
						"ttl":       &types.AttributeValueMemberN{Value: strconv.FormatInt(opTTL, 10)},
					},
				},
			},
		},
	})
	if err == nil {
		return nil
	}

	// Re-check via consistent GetItem in case the tombstone committed behind an HTTP 500 or lost a race with the origin op.
	recheck, rErr := m.getDynamoItemMeta(ctx, opPK)
	if rErr != nil {
		return errors.Join(err, rErr)
	}
	if recheck.Found {
		if recheck.Kind == "aborted" {
			return nil
		}
		return m.transactStrictAdjustment(ctx, adj, bucketTTL, opTTL)
	}
	return err
}

func (m *MemoryLedger) verifyJournalLineage(ctx context.Context, adj *strictAdjustment) (stale bool, alreadyApplied bool, err error) {
	if opMeta, opErr := m.getDynamoItemMeta(ctx, "op#"+adj.ID); opErr != nil {
		return false, false, opErr
	} else if opMeta.Found && opMeta.Kind != "aborted" {
		return false, true, nil
	}

	meta, gErr := m.getDynamoItemMeta(ctx, adj.PK)
	if gErr != nil {
		return false, false, gErr
	}
	if !meta.Found {
		if adj.RowEpoch != "" || adj.OriginOpID != "" {
			return true, false, nil
		}
		return false, false, nil
	}
	if meta.Epoch != "" && adj.RowEpoch != "" && meta.Epoch != adj.RowEpoch {
		return true, false, nil
	}
	if adj.OriginOpID != "" {
		origMeta, origErr := m.getDynamoItemMeta(ctx, "op#"+adj.OriginOpID)
		if origErr != nil {
			return false, false, origErr
		}
		if (!origMeta.Found || origMeta.Kind == "aborted") && meta.Epoch != "" {
			return true, false, nil
		}
	}
	return false, false, nil
}

func (m *MemoryLedger) setLocalMirrorLocked(pk string, effective int64) {
	if wm, ok := m.lookupKeyWindowLocked(pk); ok {
		switch wm.kind {
		case 'h':
			m.hourly[pk] = effective
		case 'd':
			m.daily[pk] = effective
		}
	}
}

func (m *MemoryLedger) Snapshot() []ScopeStatus {
	now := m.nowFn().UTC()
	hourBucket := now.Format("2006-01-02T15")
	dayBucket := now.Format("2006-01-02")

	m.mu.Lock()
	defer m.mu.Unlock()
	scopes := make([]string, 0, len(m.scopeLimits))
	for scope := range m.scopeLimits {
		scopes = append(scopes, scope)
	}
	sort.Strings(scopes)

	out := make([]ScopeStatus, 0, len(scopes))
	for _, scope := range scopes {
		lim := m.scopeLimits[scope]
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
		if m.ddbStrict {
			pendingMicros = m.sumPendingStrictLocked(hKey)
			if pendingMicros == 0 {
				pendingMicros = m.sumPendingStrictLocked(dKey)
			}
		} else {
			pendingMicros = satAdd(m.sumAsyncBatchesLocked(hKey), m.pendingDelta[hKey])
		}
		syncErrMsg := m.scopeSyncErrorMsgLocked(scope, hKey, dKey)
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

const (
	maxCachedDynamoCappedSessions = 256
	maxMemoryUncappedSessions     = 2048
	maxMemoryCappedSessions       = 16384
)

type keyActivityEntry struct {
	pk         string
	lastActive time.Time
}

func (m *MemoryLedger) isQuiescentPrunableKeyLocked(pk string, busyPKs map[string]bool) bool {
	if busyPKs[pk] ||
		m.activeTickets[pk] > 0 ||
		m.pendingDelta[pk] != 0 ||
		m.asyncWriteInFlight[pk] > 0 ||
		m.staleReadKeys[pk] ||
		m.unpersistedKeys[pk] ||
		m.asyncConflictKeys[pk] ||
		m.keySyncErrs[pk] != nil {
		return false
	}
	return true
}

func (m *MemoryLedger) deleteQuiescentKeyLocked(pk string) {
	delete(m.trackedKeys, pk)
	delete(m.seededKeys, pk)
	delete(m.keyWindows, pk)
	delete(m.activeTickets, pk)
	delete(m.keyLastActive, pk)
	delete(m.hourly, pk)
	delete(m.daily, pk)
	delete(m.sessions, pk)
	delete(m.pendingDelta, pk)
	delete(m.remoteSynced, pk)
	delete(m.asyncLastObservedSpent, pk)
	delete(m.asyncRemoteEpoch, pk)
	delete(m.asyncRemoteRev, pk)
	delete(m.asyncRetiredEpochs, pk)
	delete(m.asyncConflictKeys, pk)
	delete(m.asyncConflictGen, pk)
	delete(m.asyncReadFloor, pk)
	delete(m.staleReadKeys, pk)
	delete(m.asyncKeyGen, pk)
	delete(m.asyncReadSeqNext, pk)
	delete(m.asyncPublishedReadSeq, pk)
	delete(m.asyncWriteInFlight, pk)
}

func (m *MemoryLedger) evictOldestKeyEntriesLocked(entries []keyActivityEntry, capLimit int) {
	if len(entries) <= capLimit {
		return
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].lastActive.Equal(entries[j].lastActive) {
			return entries[i].pk < entries[j].pk
		}
		return entries[i].lastActive.Before(entries[j].lastActive)
	})
	evictCount := len(entries) - capLimit
	for i := 0; i < evictCount; i++ {
		m.deleteQuiescentKeyLocked(entries[i].pk)
	}
}

func (m *MemoryLedger) sessionLastActiveLocked(pk string, se *sessionEntry) time.Time {
	lastActive := m.keyLastActive[pk]
	if lastActive.IsZero() && se != nil {
		lastActive = se.updatedAt
	}
	return lastActive
}

func (m *MemoryLedger) shouldOpportunisticPruneLocked(now time.Time) bool {
	cur := len(m.keyWindows)
	if len(m.sessions) > cur {
		cur = len(m.sessions)
	}
	threshold := m.pruneNextKeyCount
	if threshold < 2048 {
		threshold = 2048
	}
	if cur >= threshold {
		return true
	}
	if cur > 2048 && (m.lastPruneAt.IsZero() || now.Before(m.lastPruneAt) || now.Sub(m.lastPruneAt) >= 30*time.Second) {
		return true
	}
	return false
}

func (m *MemoryLedger) isCappedMemorySessionTableAtCapacityLocked(now time.Time, curHourBucket, curDayBucket string) bool {
	if len(m.sessions) < maxMemoryCappedSessions {
		return false
	}
	if !m.cappedCapacityFullUntil.IsZero() && !now.Before(m.cappedCapacityCheckedAt) && !now.After(m.cappedCapacityFullUntil) {
		return true
	}
	m.pruneQuiescentKeysLocked(now, curHourBucket, curDayBucket)
	return !m.cappedCapacityFullUntil.IsZero() && !now.After(m.cappedCapacityFullUntil)
}

func (m *MemoryLedger) pruneQuiescentKeysLocked(now time.Time, curHourBucket, curDayBucket string) {
	m.pruneSweepCount++
	m.retireExpiredWindowConflictsLocked(now)

	busyPKs := make(map[string]bool, len(m.asyncBatches)+len(m.strictPending)+len(m.quarantined))
	for _, b := range m.asyncBatches {
		busyPKs[b.PK] = true
	}
	for _, adj := range m.strictPending {
		busyPKs[adj.PK] = true
	}
	for _, q := range m.quarantined {
		busyPKs[q.PK] = true
	}

	candidateSet := make(map[string]struct{}, len(m.keyWindows)+len(m.trackedKeys)+len(m.sessions))
	for pk := range m.keyWindows {
		candidateSet[pk] = struct{}{}
	}
	for pk := range m.trackedKeys {
		candidateSet[pk] = struct{}{}
	}
	for pk := range m.sessions {
		candidateSet[pk] = struct{}{}
	}

	memIdleCutoff := now.Add(-24 * time.Hour)
	seedingGraceCutoff := now.Add(-60 * time.Second)
	var ddbCappedEvictable []keyActivityEntry
	ddbCappedTotal := 0
	var memUncapped []keyActivityEntry
	memCappedNonExpiredCount := 0
	var earliestCappedActive time.Time

	recordNonExpiredMemCapped := func(lastActive time.Time) {
		memCappedNonExpiredCount++
		eff := lastActive
		if eff.IsZero() {
			eff = now
		}
		if earliestCappedActive.IsZero() || eff.Before(earliestCappedActive) {
			earliestCappedActive = eff
		}
	}

	for pk := range candidateSet {
		if !m.isQuiescentPrunableKeyLocked(pk, busyPKs) {
			if wm, ok := m.lookupKeyWindowLocked(pk); ok && wm.kind == 's' {
				if m.ddbClient != nil {
					if m.scopeLimits[wm.scope].SessionMicros > 0 || m.trackedKeys[pk] {
						ddbCappedTotal++
					}
				} else {
					se := m.sessions[pk]
					if se != nil && (m.scopeLimits[wm.scope].SessionMicros > 0 || se.capped) {
						recordNonExpiredMemCapped(m.sessionLastActiveLocked(pk, se))
					}
				}
			}
			continue
		}
		wm, ok := m.lookupKeyWindowLocked(pk)
		if !ok {
			continue
		}
		switch wm.kind {
		case 'h', 'd':
			if m.isExpiredTimeWindowKeyLocked(pk, curHourBucket, curDayBucket) {
				m.deleteQuiescentKeyLocked(pk)
			}
		case 's':
			se, hasSE := m.sessions[pk]
			capped := m.scopeLimits[wm.scope].SessionMicros > 0 || (hasSE && se.capped)
			lastActive := m.sessionLastActiveLocked(pk, se)
			if m.ddbClient != nil {
				if !capped && !m.trackedKeys[pk] {
					m.deleteQuiescentKeyLocked(pk)
					continue
				}
				ddbCappedTotal++
				if lastActive.IsZero() || !lastActive.After(seedingGraceCutoff) {
					ddbCappedEvictable = append(ddbCappedEvictable, keyActivityEntry{pk: pk, lastActive: lastActive})
				}
				continue
			}
			if !hasSE || se.micros <= 0 || (!lastActive.IsZero() && lastActive.Before(memIdleCutoff)) {
				m.deleteQuiescentKeyLocked(pk)
				continue
			}
			if capped {
				// Never count-evict nonexpired in-memory capped sessions with positive spend: unlike DynamoDB,
				// pure memory has no external store from which to reload a still-active 24h session's settled spend.
				recordNonExpiredMemCapped(lastActive)
			} else {
				memUncapped = append(memUncapped, keyActivityEntry{pk: pk, lastActive: lastActive})
			}
		}
	}

	if m.ddbClient != nil && ddbCappedTotal > maxCachedDynamoCappedSessions && len(ddbCappedEvictable) > 0 {
		excess := ddbCappedTotal - maxCachedDynamoCappedSessions
		if excess > len(ddbCappedEvictable) {
			excess = len(ddbCappedEvictable)
		}
		m.evictOldestKeyEntriesLocked(ddbCappedEvictable, len(ddbCappedEvictable)-excess)
	}
	if m.ddbClient == nil {
		m.evictOldestKeyEntriesLocked(memUncapped, maxMemoryUncappedSessions)
		if memCappedNonExpiredCount >= maxMemoryCappedSessions && !earliestCappedActive.IsZero() {
			m.cappedCapacityFullUntil = earliestCappedActive.Add(24 * time.Hour)
			m.cappedCapacityCheckedAt = now
		} else {
			m.cappedCapacityFullUntil = time.Time{}
			m.cappedCapacityCheckedAt = time.Time{}
		}
	}

	afterCur := len(m.keyWindows)
	if len(m.sessions) > afterCur {
		afterCur = len(m.sessions)
	}
	step := afterCur / 4
	if step < 512 {
		step = 512
	}
	nextThreshold := afterCur + step
	if nextThreshold < 2048 {
		nextThreshold = 2048
	}
	m.pruneNextKeyCount = nextThreshold
	m.lastPruneAt = now
}

func (m *MemoryLedger) evictOldSessionsLocked(now time.Time) {
	m.pruneQuiescentKeysLocked(now, now.Format("2006-01-02T15"), now.Format("2006-01-02"))
}

func (m *MemoryLedger) backgroundFlushLoop(interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-m.stopCh:
			return
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			done := make(chan struct{})
			go func() {
				select {
				case <-m.stopCh:
					cancel()
				case <-done:
				}
			}()
			m.syncQuarantineFromDisk()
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
			close(done)
			cancel()
		}
	}
}

const maxAsyncDynamoFlushConcurrency = 16

// flushPendingToDynamo seals new non-zero pendingDelta entries into immutable asyncBatches, persists all
// unpersisted sealed batches to the WAL journal BEFORE attempting per-key FIFO delivery, and executes each
// batch via TransactWriteItems (Put op#async|<id> + Update bucket) across a bounded concurrent per-PK worker
// pool so independent partition keys flush in parallel while preserving strict per-key FIFO ordering.
func (m *MemoryLedger) flushPendingToDynamo(ctx context.Context) error {
	m.flushMu.Lock()
	defer m.flushMu.Unlock()

	now := m.nowFn().UTC()
	hourBucket := now.Format("2006-01-02T15")
	dayBucket := now.Format("2006-01-02")

	m.mu.Lock()
	if len(m.pendingDelta) > 0 {
		newKeys := make([]string, 0, len(m.pendingDelta))
		for k, v := range m.pendingDelta {
			if v != 0 {
				newKeys = append(newKeys, k)
			}
		}
		sort.Strings(newKeys)
		for _, k := range newKeys {
			v := m.pendingDelta[k]
			scopeName := ""
			winKind := ""
			winBucket := ""
			if wm, ok := m.lookupKeyWindowLocked(k); ok {
				scopeName = wm.scope
				winKind = string(wm.kind)
				winBucket = wm.bucket
			}
			batch := newStrictAdjustmentWithKind("async", "async|"+newCompactID(), "", m.ddbTable, k, scopeName, "", v, false, now)
			batch.WindowKind = winKind
			batch.WindowBucket = winBucket
			m.asyncBatches = append(m.asyncBatches, batch)
		}
		m.pendingDelta = make(map[string]int64)
	}

	batches := make([]*strictAdjustment, len(m.asyncBatches))
	var unpersisted []*strictAdjustment
	for i, b := range m.asyncBatches {
		cp := b.clone()
		batches[i] = cp
		if !b.Persisted {
			unpersisted = append(unpersisted, cp)
		}
	}

	touchedPKs := make(map[string]bool, len(batches))
	for _, b := range batches {
		touchedPKs[b.PK] = true
	}

	m.pruneQuiescentKeysLocked(now, hourBucket, dayBucket)
	pollSet := make(map[string]bool)
	for k := range m.trackedKeys {
		if m.isExpiredTimeWindowKeyLocked(k, hourBucket, dayBucket) && !m.staleReadKeys[k] {
			delete(m.trackedKeys, k)
			continue
		}
		if !touchedPKs[k] {
			pollSet[k] = true
		}
	}
	for k := range m.staleReadKeys {
		if !touchedPKs[k] {
			pollSet[k] = true
		}
	}
	pollKeys := make([]string, 0, len(pollSet))
	for k := range pollSet {
		pollKeys = append(pollKeys, k)
	}
	sort.Strings(pollKeys)
	m.mu.Unlock()

	var errs []error

	// 1. Persist ALL unpersisted sealed batches to the WAL journal BEFORE attempting FIFO delivery,
	// so batches behind an earlier failing batch on the same key are never lost across restarts.
	if len(unpersisted) > 0 {
		if jErr := upsertJournalEntries(m.journalPath, unpersisted); jErr != nil {
			jWrap := fmt.Errorf("persist async ledger journal: %w", jErr)
			errs = append(errs, jWrap)
			m.mu.Lock()
			for _, ub := range unpersisted {
				m.keySyncErrs[ub.PK] = jWrap
				if ub.Delta > 0 {
					m.unpersistedKeys[ub.PK] = true
				}
			}
			m.lastSyncErr = jWrap
			m.mu.Unlock()
		} else {
			persistedSet := make(map[string]bool, len(unpersisted))
			for _, ub := range unpersisted {
				persistedSet[ub.ID] = true
			}
			m.mu.Lock()
			for _, live := range m.asyncBatches {
				if persistedSet[live.ID] {
					live.Persisted = true
				}
			}
			for _, ub := range unpersisted {
				if !m.hasUnpersistedPositiveAsyncBatchLocked(ub.PK) {
					delete(m.unpersistedKeys, ub.PK)
				}
			}
			m.mu.Unlock()
		}
	}

	if blockErr := m.quarantineBlockReplay(); blockErr != nil {
		errs = append(errs, blockErr)
		return errors.Join(errs...)
	}

	bucketTTL := now.Add(7 * 24 * time.Hour).Unix()
	opTTL := now.Add(StrictOpRetention).Unix()

	type asyncPKGroup struct {
		pk    string
		items []*strictAdjustment
	}
	type asyncGroupResult struct {
		errs       []error
		removedIDs []string
	}

	var pkGroups []*asyncPKGroup
	groupIdxByPK := make(map[string]int, len(touchedPKs))
	for _, b := range batches {
		gIdx, exists := groupIdxByPK[b.PK]
		if !exists {
			gIdx = len(pkGroups)
			groupIdxByPK[b.PK] = gIdx
			pkGroups = append(pkGroups, &asyncPKGroup{pk: b.PK})
		}
		pkGroups[gIdx].items = append(pkGroups[gIdx].items, b)
	}

	// 2. Attempt per-key FIFO delivery to DynamoDB across up to 16 concurrent distinct-PK workers.
	groupResults := make([]asyncGroupResult, len(pkGroups))
	processPKGroup := func(gIdx int) {
		grp := pkGroups[gIdx]
		var res asyncGroupResult
		for _, b := range grp.items {
			if wasPersisted, already := m.evictAlreadyQuarantinedAsyncBatch(b); already {
				if wasPersisted {
					res.removedIDs = append(res.removedIDs, b.ID)
				}
				continue
			}
			if b.isExpired(now) {
				wasPersisted, expErr, qErr := m.quarantineExpiredAsyncBatch(b, now)
				if qErr != nil {
					res.errs = append(res.errs, qErr)
					break
				}
				if wasPersisted {
					res.removedIDs = append(res.removedIDs, b.ID)
				}
				res.errs = append(res.errs, expErr)
				continue
			}
			if cErr := ctx.Err(); cErr != nil {
				m.mu.Lock()
				m.keySyncErrs[b.PK] = cErr
				m.lastSyncErr = cErr
				m.mu.Unlock()
				res.errs = append(res.errs, fmt.Errorf("%s: %w", m.redactKeyLabel(b.PK), cErr))
				break
			}

			m.beginAsyncBatchAttempt(b.ID, b.PK)
			confirmedNotApplied, err := m.transactStrictAdjustmentStatus(ctx, b, bucketTTL, opTTL)
			if err != nil {
				m.finishFailedAsyncBatchAttempt(b.ID, b.PK, confirmedNotApplied, err)
				res.errs = append(res.errs, fmt.Errorf("%s: %w", m.redactKeyLabel(b.PK), err))
				break
			}

			if m.isUntrackedUncappedSessionKey(b.PK) {
				if m.completeUntrackedAsyncBatch(b.ID, b.PK) {
					res.removedIDs = append(res.removedIDs, b.ID)
				}
				continue
			}

			meta, gErr := m.getDynamoItemMeta(ctx, b.PK)
			wasPersisted := m.completeAsyncBatch(b.ID, b.PK, b.Delta, meta, gErr)
			if wasPersisted {
				res.removedIDs = append(res.removedIDs, b.ID)
			}
			if gErr != nil {
				res.errs = append(res.errs, fmt.Errorf("%s balance read: %w", m.redactKeyLabel(b.PK), gErr))
			}
		}
		groupResults[gIdx] = res
	}

	if len(pkGroups) == 1 {
		processPKGroup(0)
	} else if len(pkGroups) > 1 {
		workers := len(pkGroups)
		if workers > maxAsyncDynamoFlushConcurrency {
			workers = maxAsyncDynamoFlushConcurrency
		}
		var nextGroup atomic.Int64
		var wg sync.WaitGroup
		for w := 1; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					gIdx := int(nextGroup.Add(1) - 1)
					if gIdx >= len(pkGroups) {
						return
					}
					processPKGroup(gIdx)
				}
			}()
		}
		for {
			gIdx := int(nextGroup.Add(1) - 1)
			if gIdx >= len(pkGroups) {
				break
			}
			processPKGroup(gIdx)
		}
		wg.Wait()
	}

	var removedIDs []string
	for _, r := range groupResults {
		errs = append(errs, r.errs...)
		removedIDs = append(removedIDs, r.removedIDs...)
	}

	if len(removedIDs) > 0 {
		if rErr := removeJournalEntries(m.journalPath, removedIDs); rErr != nil {
			rWrap := sanitizeStorageErr("clean async ledger journal", rErr)
			m.mu.Lock()
			m.lastSyncErr = rWrap
			m.mu.Unlock()
			errs = append(errs, rWrap)
		}
	}
	if len(pollKeys) > 0 && ctx.Err() == nil {
		if staleErr, _ := m.refreshRemoteKeys(ctx, pollKeys); staleErr != nil {
			errs = append(errs, staleErr)
		}
	}
	m.mu.Lock()
	m.pruneQuiescentKeysLocked(now, hourBucket, dayBucket)
	if len(errs) == 0 && len(m.asyncBatches) == 0 && len(m.keySyncErrs) == 0 && len(m.staleReadKeys) == 0 && len(m.unpersistedKeys) == 0 {
		m.lastSyncErr = nil
	}
	m.mu.Unlock()
	return errors.Join(errs...)
}

func (m *MemoryLedger) isUntrackedUncappedSessionKey(pk string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.trackedKeys[pk] || m.staleReadKeys[pk] || m.asyncConflictKeys[pk] {
		return false
	}
	wm, ok := m.lookupKeyWindowLocked(pk)
	if !ok || wm.kind != 's' {
		return false
	}
	if m.scopeLimits[wm.scope].SessionMicros > 0 {
		return false
	}
	if se := m.sessions[pk]; se != nil && se.capped {
		return false
	}
	return true
}

func (m *MemoryLedger) removeAsyncBatchByIDLocked(id string) (removed bool, wasPersisted bool) {
	old := m.asyncBatches
	next := old[:0]
	for _, live := range old {
		if live.ID == id {
			removed = true
			wasPersisted = live.Persisted
			continue
		}
		next = append(next, live)
	}
	for i := len(next); i < len(old); i++ {
		old[i] = nil
	}
	if cap(next) > 256 && len(next) <= cap(next)/4 {
		shrunk := make([]*strictAdjustment, len(next))
		copy(shrunk, next)
		m.asyncBatches = shrunk
	} else {
		m.asyncBatches = next
	}
	return removed, wasPersisted
}

func (m *MemoryLedger) completeUntrackedAsyncBatch(id, pk string) bool {
	m.mu.Lock()
	if m.asyncWriteInFlight[pk] > 0 {
		m.asyncWriteInFlight[pk]--
	}
	m.asyncKeyGen[pk]++
	_, wasPersisted := m.removeAsyncBatchByIDLocked(id)
	if !m.hasUnpersistedPositiveAsyncBatchLocked(pk) {
		delete(m.unpersistedKeys, pk)
	}
	if !m.hasAsyncBatchForKeyLocked(pk) && !m.unpersistedKeys[pk] && !m.staleReadKeys[pk] {
		delete(m.keySyncErrs, pk)
	}
	if len(m.asyncBatches) == 0 && len(m.keySyncErrs) == 0 && len(m.staleReadKeys) == 0 && len(m.unpersistedKeys) == 0 {
		m.lastSyncErr = nil
	}
	m.mu.Unlock()
	return wasPersisted
}

func (m *MemoryLedger) beginAsyncBatchAttempt(id, pk string) {
	m.mu.Lock()
	for _, live := range m.asyncBatches {
		if live.ID == id {
			live.Attempted = true
			break
		}
	}
	m.asyncKeyGen[pk]++
	m.asyncWriteInFlight[pk]++
	m.syncLocalMirrorLocked(pk)
	m.mu.Unlock()
}

func (m *MemoryLedger) finishFailedAsyncBatchAttempt(id, pk string, confirmedNotApplied bool, err error) {
	m.mu.Lock()
	if m.asyncWriteInFlight[pk] > 0 {
		m.asyncWriteInFlight[pk]--
	}
	m.asyncKeyGen[pk]++
	if confirmedNotApplied && m.asyncWriteInFlight[pk] == 0 {
		for _, live := range m.asyncBatches {
			if live.ID == id {
				live.Attempted = false
				break
			}
		}
	}
	m.keySyncErrs[pk] = err
	m.lastSyncErr = err
	m.syncLocalMirrorLocked(pk)
	m.mu.Unlock()
}

func (m *MemoryLedger) evictAlreadyQuarantinedAsyncBatch(b *strictAdjustment) (wasPersisted bool, already bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.quarantined[b.ID]; !ok {
		return false, false
	}
	_, wasPersisted = m.removeAsyncBatchByIDLocked(b.ID)
	m.asyncKeyGen[b.PK]++
	if !m.hasUnpersistedPositiveAsyncBatchLocked(b.PK) {
		delete(m.unpersistedKeys, b.PK)
	}
	if !m.hasAsyncBatchForKeyLocked(b.PK) && !m.unpersistedKeys[b.PK] && !m.staleReadKeys[b.PK] {
		delete(m.keySyncErrs, b.PK)
	}
	m.syncLocalMirrorLocked(b.PK)
	return wasPersisted, true
}

func (m *MemoryLedger) quarantineExpiredAsyncBatch(b *strictAdjustment, now time.Time) (bool, error, error) {
	qCopy := m.prepareQuarantineCopy(b, now)
	expErr := formatScopedExpiredErr(qCopy.Scope)
	if qErr := upsertQuarantineEntries(m.journalPath, []*strictAdjustment{qCopy}, now); qErr != nil {
		storageErr := sanitizeStorageErr("persist quarantine journal", qErr)
		joined := errors.Join(expErr, storageErr)
		m.mu.Lock()
		m.quarantineDirUnsynced = true
		m.quarantineStorageErr = storageErr
		m.refreshQuarantineErrLocked()
		m.keySyncErrs[b.PK] = joined
		m.mu.Unlock()
		return false, expErr, joined
	}

	m.mu.Lock()
	_, wasPersisted := m.removeAsyncBatchByIDLocked(b.ID)
	m.asyncKeyGen[b.PK]++
	if !m.hasUnpersistedPositiveAsyncBatchLocked(b.PK) {
		delete(m.unpersistedKeys, b.PK)
	}
	if !m.hasAsyncBatchForKeyLocked(b.PK) && !m.unpersistedKeys[b.PK] && !m.staleReadKeys[b.PK] {
		delete(m.keySyncErrs, b.PK)
	}
	m.quarantineStorageErr = nil
	m.quarantined[qCopy.ID] = qCopy
	m.rebuildQuarantineCountsLocked()
	totalQuarantined := len(m.quarantined)
	m.syncLocalMirrorLocked(b.PK)
	m.mu.Unlock()

	slog.Error("quarantined expired async WAL ledger batch past 24h replay horizon; manual DynamoDB reconciliation required",
		"scope", qCopy.Scope,
		"window_kind", qCopy.WindowKind,
		"quarantined_total", totalQuarantined,
	)
	return wasPersisted, expErr, nil
}

func (m *MemoryLedger) retireAsyncEpochLocked(pk, ep string) {
	if ep == "" {
		return
	}
	set, ok := m.asyncRetiredEpochs[pk]
	if !ok {
		set = make(map[string]bool)
		m.asyncRetiredEpochs[pk] = set
	}
	set[ep] = true
}

type mixedVersionConflictAlert struct {
	scope        string
	windowKind   string
	keyLabel     string
	epoch        string
	rev          int64
	prevObserved int64
	observed     int64
	floor        int64
}

func logMixedVersionConflict(a *mixedVersionConflictAlert) {
	if a == nil {
		return
	}
	slog.Warn("detected mixed-version DynamoDB bucket mutation without rev increment; retaining conservative higher spend floor until versioned write reconciles",
		"scope", a.scope,
		"window_kind", a.windowKind,
		"bucket_key", a.keyLabel,
		"epoch", a.epoch,
		"rev", a.rev,
		"prev_observed_spent_micros", a.prevObserved,
		"observed_spent_micros", a.observed,
		"retained_floor_micros", a.floor,
	)
}

// tryPublishAsyncMetaLocked publishes a bucket GetItem snapshot iff its server-side (epoch, rev) supersedes
// (or confirms a staleReadKeys floor at) the replica's current observed revision, falling back to readSeq
// ordering only for minimal test mocks that omit rev. If spent_micros changes relative to asyncLastObservedSpent
// at an unchanged nonzero (epoch, rev) (a legacy writer mutating spend during a rolling upgrade without
// incrementing rev), it counts the distinct observed change once and retains the conservative higher spend floor
// until a versioned mutation advances rev or the bucket rolls over.
func (m *MemoryLedger) tryPublishAsyncMetaLocked(pk string, meta dynamoItemMeta, readSeq uint64, reqObservedEpoch string, reqObservedRev int64, reqObservedConflictGen uint64) (bool, *mixedVersionConflictAlert) {
	curEpoch := m.asyncRemoteEpoch[pk]
	curRev := m.asyncRemoteRev[pk]

	if !meta.Found {
		if curRev == 0 && curEpoch == "" {
			if readSeq > m.asyncPublishedReadSeq[pk] {
				m.asyncPublishedReadSeq[pk] = readSeq
				m.seededKeys[pk] = true
				m.remoteSynced[pk] = 0
				m.asyncLastObservedSpent[pk] = 0
				delete(m.staleReadKeys, pk)
				delete(m.asyncReadFloor, pk)
				delete(m.asyncConflictKeys, pk)
				return true, nil
			}
			return false, nil
		}
		if reqObservedRev == 0 && reqObservedEpoch == "" {
			return false, nil
		}
		if reqObservedEpoch == curEpoch && reqObservedRev == curRev && readSeq > m.asyncPublishedReadSeq[pk] {
			m.retireAsyncEpochLocked(pk, curEpoch)
			m.asyncRemoteEpoch[pk] = ""
			m.asyncRemoteRev[pk] = 0
			m.asyncPublishedReadSeq[pk] = readSeq
			m.seededKeys[pk] = true
			m.remoteSynced[pk] = 0
			m.asyncLastObservedSpent[pk] = 0
			delete(m.staleReadKeys, pk)
			delete(m.asyncReadFloor, pk)
			delete(m.asyncConflictKeys, pk)
			return true, nil
		}
		return false, nil
	}

	if meta.Epoch != "" && m.asyncRetiredEpochs[pk][meta.Epoch] {
		return false, nil
	}

	if meta.Rev > 0 {
		obsSpent := maxZero(meta.Spent)
		if curEpoch == "" || meta.Epoch == "" || meta.Epoch == curEpoch {
			if meta.Rev < curRev {
				return false, nil
			}
			if meta.Rev == curRev {
				lastObs := m.asyncLastObservedSpent[pk]
				prevSynced := m.remoteSynced[pk]
				prevFloor := prevSynced
				if f := m.asyncReadFloor[pk]; f > prevFloor {
					prevFloor = f
				}
				higher := prevFloor
				if obsSpent > higher {
					higher = obsSpent
				}
				if obsSpent != lastObs || obsSpent > prevFloor {
					// Suppress duplicate conflict counts/alerts ONLY for an already-in-flight pre-conflict read
					// whose balance does not exceed the previously retained floor; never discard a larger obsSpent.
					if reqObservedConflictGen < m.asyncConflictGen[pk] && obsSpent <= prevFloor {
						if m.staleReadKeys[pk] {
							delete(m.staleReadKeys, pk)
							m.remoteSynced[pk] = prevFloor
							m.asyncReadFloor[pk] = prevFloor
							return true, nil
						}
						return false, nil
					}
					// Distinct unversioned spend mutation observed at the same nonzero (epoch, rev).
					m.mixedVersionConflicts.Add(1)
					m.asyncConflictGen[pk]++
					m.asyncLastObservedSpent[pk] = obsSpent
					if !m.isExpiredTimeWindowKeyNowLocked(pk) {
						m.asyncConflictKeys[pk] = true
					}
					m.remoteSynced[pk] = higher
					m.asyncReadFloor[pk] = higher
					delete(m.staleReadKeys, pk)
					m.seededKeys[pk] = true
					if meta.Epoch != "" {
						m.asyncRemoteEpoch[pk] = meta.Epoch
					}
					if readSeq > m.asyncPublishedReadSeq[pk] {
						m.asyncPublishedReadSeq[pk] = readSeq
					}
					sc, wk, lbl := m.redactKeyLabelLocked(pk)
					alert := &mixedVersionConflictAlert{
						scope:        sc,
						windowKind:   wk,
						keyLabel:     lbl,
						epoch:        m.asyncRemoteEpoch[pk],
						rev:          curRev,
						prevObserved: lastObs,
						observed:     obsSpent,
						floor:        higher,
					}
					return true, alert
				}
				// obsSpent == lastObs (and <= prevFloor) at unchanged (epoch, rev): no new legacy mutation occurred.
				m.seededKeys[pk] = true
				if readSeq > m.asyncPublishedReadSeq[pk] {
					m.asyncPublishedReadSeq[pk] = readSeq
				}
				if m.staleReadKeys[pk] {
					delete(m.staleReadKeys, pk)
					if m.asyncConflictKeys[pk] {
						m.remoteSynced[pk] = higher
						m.asyncReadFloor[pk] = higher
					} else {
						m.remoteSynced[pk] = obsSpent
						delete(m.asyncReadFloor, pk)
					}
					return true, nil
				}
				return false, nil
			}
			if meta.Epoch != "" {
				m.asyncRemoteEpoch[pk] = meta.Epoch
			}
			m.asyncRemoteRev[pk] = meta.Rev
		} else {
			if reqObservedEpoch != curEpoch {
				return false, nil
			}
			m.retireAsyncEpochLocked(pk, curEpoch)
			m.asyncRemoteEpoch[pk] = meta.Epoch
			m.asyncRemoteRev[pk] = meta.Rev
		}
		if readSeq > m.asyncPublishedReadSeq[pk] {
			m.asyncPublishedReadSeq[pk] = readSeq
		}
		m.seededKeys[pk] = true
		m.remoteSynced[pk] = obsSpent
		m.asyncLastObservedSpent[pk] = obsSpent
		delete(m.staleReadKeys, pk)
		delete(m.asyncReadFloor, pk)
		delete(m.asyncConflictKeys, pk)
		return true, nil
	}

	if curRev == 0 && readSeq > m.asyncPublishedReadSeq[pk] {
		obsSpent := maxZero(meta.Spent)
		m.asyncPublishedReadSeq[pk] = readSeq
		if meta.Epoch != "" {
			m.asyncRemoteEpoch[pk] = meta.Epoch
		}
		m.seededKeys[pk] = true
		m.remoteSynced[pk] = obsSpent
		m.asyncLastObservedSpent[pk] = obsSpent
		delete(m.staleReadKeys, pk)
		delete(m.asyncReadFloor, pk)
		delete(m.asyncConflictKeys, pk)
		return true, nil
	}
	return false, nil
}

// completeAsyncBatch removes a committed async batch so it is never replayed, increments the per-key mutation
// generation and published read sequence so any older in-flight GetItem is discarded, and either updates
// remoteSynced (and epoch-scoped rev) from a confirmed GetItem or preserves a conservative local floor.
func (m *MemoryLedger) completeAsyncBatch(id, pk string, committedDelta int64, meta dynamoItemMeta, readErr error) bool {
	var conflictAlert *mixedVersionConflictAlert
	m.mu.Lock()
	if m.asyncWriteInFlight[pk] > 0 {
		m.asyncWriteInFlight[pk]--
	}
	m.asyncKeyGen[pk]++
	m.asyncReadSeqNext[pk]++
	postWriteSeq := m.asyncReadSeqNext[pk]
	_, wasPersisted := m.removeAsyncBatchByIDLocked(id)
	if !m.hasUnpersistedPositiveAsyncBatchLocked(pk) {
		delete(m.unpersistedKeys, pk)
	}

	if readErr == nil {
		curEp := m.asyncRemoteEpoch[pk]
		curRv := m.asyncRemoteRev[pk]
		curCg := m.asyncConflictGen[pk]
		var published bool
		published, conflictAlert = m.tryPublishAsyncMetaLocked(pk, meta, postWriteSeq, curEp, curRv, curCg)
		if !published {
			m.asyncPublishedReadSeq[pk] = postWriteSeq
			m.seededKeys[pk] = true
			epochChanged := meta.Epoch != "" && m.asyncRemoteEpoch[pk] != "" && meta.Epoch != m.asyncRemoteEpoch[pk] && !m.asyncRetiredEpochs[pk][meta.Epoch]
			if meta.Found && (meta.Rev == 0 || meta.Rev > m.asyncRemoteRev[pk] || epochChanged) {
				obsSpent := maxZero(meta.Spent)
				m.remoteSynced[pk] = obsSpent
				m.asyncLastObservedSpent[pk] = obsSpent
				if epochChanged {
					m.retireAsyncEpochLocked(pk, m.asyncRemoteEpoch[pk])
					m.asyncRemoteEpoch[pk] = meta.Epoch
					m.asyncRemoteRev[pk] = meta.Rev
				} else if meta.Rev > m.asyncRemoteRev[pk] {
					if meta.Epoch != "" {
						m.asyncRemoteEpoch[pk] = meta.Epoch
					}
					m.asyncRemoteRev[pk] = meta.Rev
				}
				delete(m.asyncConflictKeys, pk)
				delete(m.asyncReadFloor, pk)
			} else if !meta.Found && m.asyncRemoteRev[pk] == 0 {
				m.remoteSynced[pk] = 0
				m.asyncLastObservedSpent[pk] = 0
				delete(m.asyncConflictKeys, pk)
				delete(m.asyncReadFloor, pk)
			}
			delete(m.staleReadKeys, pk)
		}
		if !m.hasAsyncBatchForKeyLocked(pk) && !m.unpersistedKeys[pk] {
			delete(m.keySyncErrs, pk)
		}
	} else {
		m.asyncPublishedReadSeq[pk] = postWriteSeq
		prevFloor := m.remoteSynced[pk]
		if f := m.asyncReadFloor[pk]; f > prevFloor {
			prevFloor = f
		}
		nextRemote := maxZero(satAdd(m.remoteSynced[pk], committedDelta))
		m.remoteSynced[pk] = nextRemote
		if nextRemote > prevFloor {
			m.asyncReadFloor[pk] = nextRemote
		} else {
			m.asyncReadFloor[pk] = prevFloor
		}
		m.staleReadKeys[pk] = true
		m.keySyncErrs[pk] = readErr
		m.lastSyncErr = readErr
	}

	m.syncLocalMirrorLocked(pk)
	if len(m.asyncBatches) == 0 && len(m.keySyncErrs) == 0 && len(m.staleReadKeys) == 0 && len(m.unpersistedKeys) == 0 {
		m.lastSyncErr = nil
	}
	m.mu.Unlock()
	logMixedVersionConflict(conflictAlert)
	return wasPersisted
}

// refreshRemoteKeys reconciles any uncertain attempted async batches on keys via ConsistentRead GetItem("op#<id>")
// before querying bucket balances, and orders bucket snapshots by authoritative DynamoDB (epoch, rev) revisions
// (plus local asyncKeyGen write guards) so neither out-of-order responses nor inverted outbound GetItem requests
// can overwrite a newer local or peer balance while genuine later refunds publish cleanly.
func (m *MemoryLedger) refreshRemoteKeys(ctx context.Context, keys []string) (staleErr error, anyErr error) {
	var staleErrs []error
	var allErrs []error
	var removedJournalIDs []string

	for _, pk := range keys {
		m.mu.Lock()
		startGen := m.asyncKeyGen[pk]
		hadWriteInFlight := m.asyncWriteInFlight[pk] > 0
		var attempted []*strictAdjustment
		if !hadWriteInFlight && m.quarantineBlockReplayLocked() == nil {
			for _, b := range m.asyncBatches {
				if b.PK == pk && b.Attempted {
					attempted = append(attempted, b.clone())
				}
			}
		}
		m.mu.Unlock()

		// 1. Reconcile any previously attempted uncertain batches via ConsistentRead GetItem("op#" + b.ID)
		// before reading/publishing bucket balance or granting credit for negative batches.
		for _, b := range attempted {
			opMeta, gErr := m.getDynamoItemMeta(ctx, "op#"+b.ID)
			if gErr != nil {
				break
			}
			if opMeta.Found && opMeta.Kind != "aborted" {
				m.mu.Lock()
				m.asyncReadSeqNext[pk]++
				opReadSeq := m.asyncReadSeqNext[pk]
				opObsEp := m.asyncRemoteEpoch[pk]
				opObsRv := m.asyncRemoteRev[pk]
				opObsCg := m.asyncConflictGen[pk]
				m.mu.Unlock()

				balMeta, bErr := m.getDynamoItemMeta(ctx, pk)
				if bErr != nil {
					break
				}
				aborted := false
				var conflictAlert *mixedVersionConflictAlert
				m.mu.Lock()
				if m.asyncWriteInFlight[pk] == 0 && m.asyncKeyGen[pk] == startGen {
					removed, wasPersisted := m.removeAsyncBatchByIDLocked(b.ID)
					if removed {
						if wasPersisted {
							removedJournalIDs = append(removedJournalIDs, b.ID)
						}
						if !m.hasUnpersistedPositiveAsyncBatchLocked(pk) {
							delete(m.unpersistedKeys, pk)
						}
						_, conflictAlert = m.tryPublishAsyncMetaLocked(pk, balMeta, opReadSeq, opObsEp, opObsRv, opObsCg)
						if !m.hasAsyncBatchForKeyLocked(pk) && !m.unpersistedKeys[pk] && !m.staleReadKeys[pk] {
							delete(m.keySyncErrs, pk)
						}
						m.asyncKeyGen[pk]++
						startGen = m.asyncKeyGen[pk]
						m.syncLocalMirrorLocked(pk)
						if len(m.asyncBatches) == 0 && len(m.keySyncErrs) == 0 && len(m.staleReadKeys) == 0 && len(m.unpersistedKeys) == 0 {
							m.lastSyncErr = nil
						}
					}
				} else {
					aborted = true
				}
				m.mu.Unlock()
				logMixedVersionConflict(conflictAlert)
				if aborted {
					break
				}
			} else {
				aborted := false
				m.mu.Lock()
				if m.asyncWriteInFlight[pk] == 0 && m.asyncKeyGen[pk] == startGen {
					for _, live := range m.asyncBatches {
						if live.ID == b.ID {
							live.Attempted = false
							break
						}
					}
					m.syncLocalMirrorLocked(pk)
				} else {
					aborted = true
				}
				m.mu.Unlock()
				if aborted {
					break
				}
			}
		}

		// 2. Snapshot local write generation and observed (epoch, rev, conflictGen) before issuing GetItem(pk),
		// and publish ONLY if no concurrent local write intervened AND the returned (epoch, rev) is newer!
		m.mu.Lock()
		m.asyncReadSeqNext[pk]++
		readSeq := m.asyncReadSeqNext[pk]
		balStartGen := m.asyncKeyGen[pk]
		balHadWrite := m.asyncWriteInFlight[pk] > 0
		reqObsEpoch := m.asyncRemoteEpoch[pk]
		reqObsRev := m.asyncRemoteRev[pk]
		reqObsCg := m.asyncConflictGen[pk]
		m.mu.Unlock()

		meta, err := m.getDynamoItemMeta(ctx, pk)
		if err != nil {
			wrapped := fmt.Errorf("%s balance read: %w", m.redactKeyLabel(pk), err)
			allErrs = append(allErrs, wrapped)
			m.mu.Lock()
			if m.staleReadKeys[pk] && readSeq > m.asyncPublishedReadSeq[pk] {
				m.keySyncErrs[pk] = err
				m.lastSyncErr = err
				staleErrs = append(staleErrs, wrapped)
			}
			m.mu.Unlock()
			continue
		}
		var conflictAlert *mixedVersionConflictAlert
		m.mu.Lock()
		localWriteRaced := balHadWrite || m.asyncWriteInFlight[pk] > 0 || m.asyncKeyGen[pk] != balStartGen
		if !localWriteRaced {
			var published bool
			published, conflictAlert = m.tryPublishAsyncMetaLocked(pk, meta, readSeq, reqObsEpoch, reqObsRev, reqObsCg)
			if published {
				if !m.hasAsyncBatchForKeyLocked(pk) && !m.unpersistedKeys[pk] && !m.staleReadKeys[pk] {
					delete(m.keySyncErrs, pk)
				}
				m.syncLocalMirrorLocked(pk)
				if len(m.asyncBatches) == 0 && len(m.keySyncErrs) == 0 && len(m.staleReadKeys) == 0 && len(m.unpersistedKeys) == 0 {
					m.lastSyncErr = nil
				}
			}
		}
		m.mu.Unlock()
		logMixedVersionConflict(conflictAlert)
	}

	if len(removedJournalIDs) > 0 {
		_ = removeJournalEntries(m.journalPath, removedJournalIDs)
	}
	return errors.Join(staleErrs...), errors.Join(allErrs...)
}

func (m *MemoryLedger) syncLocalMirrorLocked(pk string) {
	eff := m.effectiveAsyncLocked(pk)
	m.setLocalMirrorLocked(pk, eff)
}

type strictWindowSpec struct {
	window string
	tag    string
	pk     string
	limit  int64
	retry  int
}

type reserveTxStatus int

const (
	reserveCommitted reserveTxStatus = iota
	reserveCapDenied
	reserveFailedPreCommit
	reserveUncertain
)

func (m *MemoryLedger) strictDynamoReserve(
	ctx context.Context,
	ticketID string,
	req ReserveRequest,
	reserve int64,
	hKey, dKey, sKey string,
	now time.Time,
) (map[string]string, map[string]string, map[string]bool, *Rejection) {
	bucketTTL := now.Add(7 * 24 * time.Hour).Unix()
	opTTL := now.Add(StrictOpRetention).Unix()
	freshEpoch := newCompactID()

	var limited []strictWindowSpec
	var unlimited []strictWindowSpec
	cappedKeys := make(map[string]bool, 3)
	reserveOpIDs := make(map[string]string, 3)
	rowEpochs := make(map[string]string, 3)

	if req.Limits.HourlyMicros > 0 {
		limited = append(limited, strictWindowSpec{window: "hourly", tag: "h", pk: hKey, limit: req.Limits.HourlyMicros, retry: hourlyRetryAfter(now)})
		cappedKeys[hKey] = true
	} else {
		unlimited = append(unlimited, strictWindowSpec{window: "hourly", tag: "h", pk: hKey})
	}
	if req.Limits.DailyMicros > 0 {
		limited = append(limited, strictWindowSpec{window: "daily", tag: "d", pk: dKey, limit: req.Limits.DailyMicros, retry: dailyRetryAfter(now)})
		cappedKeys[dKey] = true
	} else {
		unlimited = append(unlimited, strictWindowSpec{window: "daily", tag: "d", pk: dKey})
	}
	if sKey != "" {
		if req.Limits.SessionMicros > 0 {
			limited = append(limited, strictWindowSpec{window: "session", tag: "s", pk: sKey, limit: req.Limits.SessionMicros, retry: 3600})
			cappedKeys[sKey] = true
		} else {
			unlimited = append(unlimited, strictWindowSpec{window: "session", tag: "s", pk: sKey})
		}
	}

	type appliedKey struct {
		tag   string
		pk    string
		opID  string
		epoch string
	}
	applied := make([]appliedKey, 0, len(limited))

	rollbackApplied := func() {
		if len(applied) == 0 || reserve == 0 {
			return
		}
		rbCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		for _, prev := range applied {
			rbAdj := newStrictAdjustment("rb|"+ticketID+"|"+prev.tag, prev.opID, m.ddbTable, prev.pk, req.Scope, prev.epoch, -reserve, true, now)
			if !m.lockKey(rbCtx, prev.pk) {
				m.recordFailedAuxAdjustment(rbAdj, rbCtx.Err())
				continue
			}
			err := m.transactStrictAdjustment(rbCtx, rbAdj, bucketTTL, opTTL)
			if err == nil {
				if cur, found, gErr := m.getDynamoBalance(rbCtx, prev.pk); gErr == nil && found {
					m.updateStrictMirror(prev.pk, maxZero(cur))
				} else {
					m.addStrictMirrorDelta(prev.pk, -reserve)
				}
			} else {
				m.recordFailedAuxAdjustment(rbAdj, err)
			}
			m.unlockKey(prev.pk)
		}
	}

	// Phase 1: Conditionally reserve across limited windows via atomic TransactWriteItems (op#<id> + bucket).
	for _, spec := range limited {
		opID := "res|" + ticketID + "|" + spec.tag
		if !m.lockKey(ctx, spec.pk) {
			rollbackApplied()
			return nil, nil, nil, &Rejection{
				Scope:          req.Scope,
				Window:         spec.window,
				LimitMicros:    spec.limit,
				ReservedMicros: reserve,
				RetryAfterSec:  1,
				Uncertain:      true,
				Cause:          ctx.Err(),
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
			return nil, nil, nil, &Rejection{
				Scope:          req.Scope,
				Window:         spec.window,
				LimitMicros:    spec.limit,
				CurrentMicros:  maxZero(satAdd(cur, pendingPos)),
				ReservedMicros: reserve,
				RetryAfterSec:  1,
				Uncertain:      true,
				Cause:          errors.New("unreconciled ledger operations pending recovery"),
			}
		}

		if exceedsLimit(pendingPos, reserve, spec.limit) {
			cur, _, _ := m.getDynamoBalance(ctx, spec.pk)
			m.unlockKey(spec.pk)
			rollbackApplied()
			return nil, nil, nil, &Rejection{
				Scope:          req.Scope,
				Window:         spec.window,
				LimitMicros:    spec.limit,
				CurrentMicros:  maxZero(satAdd(cur, pendingPos)),
				ReservedMicros: reserve,
				RetryAfterSec:  spec.retry,
			}
		}

		maxPrior := spec.limit - pendingPos - reserve
		status, curVal, rowEpoch, txErr := m.transactStrictReserve(ctx, opID, spec.pk, reserve, maxPrior, bucketTTL, opTTL, freshEpoch)
		m.unlockKey(spec.pk)

		switch status {
		case reserveCommitted:
			reserveOpIDs[spec.pk] = opID
			rowEpochs[spec.pk] = rowEpoch
			applied = append(applied, appliedKey{tag: spec.tag, pk: spec.pk, opID: opID, epoch: rowEpoch})

		case reserveCapDenied:
			rollbackApplied()
			m.updateStrictMirror(spec.pk, maxZero(curVal))
			return nil, nil, nil, &Rejection{
				Scope:          req.Scope,
				Window:         spec.window,
				LimitMicros:    spec.limit,
				CurrentMicros:  maxZero(satAdd(curVal, pendingPos)),
				ReservedMicros: reserve,
				RetryAfterSec:  spec.retry,
			}

		case reserveFailedPreCommit:
			rollbackApplied()
			return nil, nil, nil, &Rejection{
				Scope:          req.Scope,
				Window:         spec.window,
				LimitMicros:    spec.limit,
				ReservedMicros: reserve,
				RetryAfterSec:  1,
				Uncertain:      true,
				Cause:          txErr,
			}

		default: // reserveUncertain: both TransactWriteItems and GetItem(op#<opID>) failed; retain durable compensation!
			if reserve != 0 {
				compAdj := newStrictAdjustmentWithKind("compensate_reserve", "comp|"+ticketID+"|"+spec.tag, opID, m.ddbTable, spec.pk, req.Scope, "", -reserve, true, now)
				m.recordFailedAuxAdjustment(compAdj, txErr)
			}
			rollbackApplied()
			return nil, nil, nil, &Rejection{
				Scope:          req.Scope,
				Window:         spec.window,
				LimitMicros:    spec.limit,
				ReservedMicros: reserve,
				RetryAfterSec:  1,
				Uncertain:      true,
				Cause:          txErr,
			}
		}
	}

	// Phase 2: All limited windows succeeded; record spend in any unlimited tracking windows with operation deduplication.
	for _, spec := range unlimited {
		opID := "res|" + ticketID + "|" + spec.tag
		reserveOpIDs[spec.pk] = opID
		if reserve != 0 {
			if m.lockKey(ctx, spec.pk) {
				status, _, rowEpoch, txErr := m.transactStrictReserve(ctx, opID, spec.pk, reserve, math.MaxInt64, bucketTTL, opTTL, freshEpoch)
				m.unlockKey(spec.pk)
				switch status {
				case reserveCommitted:
					rowEpochs[spec.pk] = rowEpoch
					m.addStrictMirrorDelta(spec.pk, reserve)
				case reserveFailedPreCommit, reserveCapDenied:
					uAdj := newStrictAdjustment("u|"+ticketID+"|"+spec.tag, "", m.ddbTable, spec.pk, req.Scope, "", reserve, false, now)
					m.recordFailedAuxAdjustment(uAdj, txErr)
				default: // reserveUncertain: reuse opID so retry is deduplicated if Wire Attempt 1 secretly landed!
					uAdj := newStrictAdjustment(opID, "", m.ddbTable, spec.pk, req.Scope, "", reserve, false, now)
					m.recordFailedAuxAdjustment(uAdj, txErr)
				}
			} else {
				uAdj := newStrictAdjustment("u|"+ticketID+"|"+spec.tag, "", m.ddbTable, spec.pk, req.Scope, "", reserve, false, now)
				m.recordFailedAuxAdjustment(uAdj, ctx.Err())
			}
		}
	}

	for _, ap := range applied {
		m.addStrictMirrorDelta(ap.pk, reserve)
	}
	return reserveOpIDs, rowEpochs, cappedKeys, nil
}

func (m *MemoryLedger) addStrictMirrorDelta(pk string, delta int64) {
	m.mu.Lock()
	if wm, ok := m.lookupKeyWindowLocked(pk); ok {
		switch wm.kind {
		case 'h':
			m.hourly[pk] = maxZero(satAdd(m.hourly[pk], delta))
		case 'd':
			m.daily[pk] = maxZero(satAdd(m.daily[pk], delta))
		}
	}
	m.mu.Unlock()
}

func (m *MemoryLedger) recordFailedAuxAdjustment(adj *strictAdjustment, err error) {
	if err == nil {
		err = errors.New("auxiliary adjustment failed")
	}
	jErr := upsertJournalEntries(m.journalPath, []*strictAdjustment{adj})
	if jErr != nil {
		err = errors.Join(err, fmt.Errorf("persist ledger journal: %w", jErr))
	} else {
		adj.Persisted = true
	}
	m.mu.Lock()
	m.strictPending[adj.ID] = adj
	if jErr != nil && (adj.Delta > 0 || adj.Kind == "compensate_reserve") {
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

func (m *MemoryLedger) transactStrictReserve(
	ctx context.Context,
	opID, pk string,
	delta, maxPrior, bucketTTL, opTTL int64,
	freshEpoch string,
) (status reserveTxStatus, curVal int64, rowEpoch string, txErr error) {
	if maxPrior < 0 {
		cur, _, _ := m.getDynamoBalance(ctx, pk)
		return reserveCapDenied, cur, "", nil
	}
	_, err := m.ddbClient.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{
			{
				Put: &types.Put{
					TableName:           aws.String(m.ddbTable),
					ConditionExpression: aws.String("attribute_not_exists(pk)"),
					Item: map[string]types.AttributeValue{
						"pk":        &types.AttributeValueMemberS{Value: "op#" + opID},
						"kind":      &types.AttributeValueMemberS{Value: "reserve"},
						"target_pk": &types.AttributeValueMemberS{Value: pk},
						"delta":     &types.AttributeValueMemberN{Value: strconv.FormatInt(delta, 10)},
						"ttl":       &types.AttributeValueMemberN{Value: strconv.FormatInt(opTTL, 10)},
					},
				},
			},
			{
				Update: &types.Update{
					TableName:           aws.String(m.ddbTable),
					UpdateExpression:    aws.String("ADD spent_micros :d, #rev :rev_inc SET #ttl = :ttl, #epoch = if_not_exists(#epoch, :epoch)"),
					ConditionExpression: aws.String("attribute_not_exists(spent_micros) OR spent_micros <= :max_prior"),
					Key: map[string]types.AttributeValue{
						"pk": &types.AttributeValueMemberS{Value: pk},
					},
					ExpressionAttributeNames: map[string]string{
						"#ttl":   "ttl",
						"#epoch": "epoch",
						"#rev":   "rev",
					},
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":d":         &types.AttributeValueMemberN{Value: strconv.FormatInt(delta, 10)},
						":rev_inc":   &types.AttributeValueMemberN{Value: "1"},
						":max_prior": &types.AttributeValueMemberN{Value: strconv.FormatInt(maxPrior, 10)},
						":ttl":       &types.AttributeValueMemberN{Value: strconv.FormatInt(bucketTTL, 10)},
						":epoch":     &types.AttributeValueMemberS{Value: freshEpoch},
					},
					ReturnValuesOnConditionCheckFailure: types.ReturnValuesOnConditionCheckFailureAllOld,
				},
			},
		},
	})
	if err == nil {
		return reserveCommitted, 0, "", nil
	}

	var tce *types.TransactionCanceledException
	if errors.As(err, &tce) && len(tce.CancellationReasons) > 0 {
		if aws.ToString(tce.CancellationReasons[0].Code) == "ConditionalCheckFailed" {
			var v int64
			var ep string
			if len(tce.CancellationReasons) > 1 && len(tce.CancellationReasons[1].Item) > 0 {
				v, _ = parseSpentAttr(tce.CancellationReasons[1].Item)
				ep = parseEpochAttr(tce.CancellationReasons[1].Item)
			} else if meta, gErr := m.getDynamoItemMeta(ctx, pk); gErr == nil && meta.Found {
				v = meta.Spent
				ep = meta.Epoch
			}
			return reserveCommitted, v, ep, nil
		}
		if len(tce.CancellationReasons) > 1 && aws.ToString(tce.CancellationReasons[1].Code) == "ConditionalCheckFailed" {
			var v int64
			var ep string
			if len(tce.CancellationReasons[1].Item) > 0 {
				if parsedV, parsed := parseSpentAttr(tce.CancellationReasons[1].Item); parsed {
					v = parsedV
					ep = parseEpochAttr(tce.CancellationReasons[1].Item)
				}
			} else if cur, found, gErr := m.getDynamoBalance(ctx, pk); gErr == nil && found {
				v = cur
			} else {
				v = satAdd(maxPrior, 1)
			}
			return reserveCapDenied, v, ep, nil
		}
	}

	// Ambiguous non-cancellation error (e.g., all SDK retries returned HTTP 500):
	// Reconcile by querying the exact operation record op#<opID> with ConsistentRead=true!
	opMeta, gErr := m.getDynamoItemMeta(ctx, "op#"+opID)
	if gErr == nil {
		if opMeta.Found && opMeta.Kind != "aborted" {
			return reserveCommitted, 0, "", nil
		}
		return reserveFailedPreCommit, 0, "", err
	}
	return reserveUncertain, 0, "", errors.Join(err, gErr)
}

func (m *MemoryLedger) transactStrictAdjustment(ctx context.Context, adj *strictAdjustment, bucketTTL, opTTL int64) error {
	_, err := m.transactStrictAdjustmentStatus(ctx, adj, bucketTTL, opTTL)
	return err
}

func (m *MemoryLedger) transactStrictAdjustmentStatus(ctx context.Context, adj *strictAdjustment, bucketTTL, opTTL int64) (confirmedNotApplied bool, err error) {
	kind := adj.Kind
	if kind == "" {
		kind = "settle"
	}
	freshEpoch := adj.RowEpoch
	if freshEpoch == "" {
		freshEpoch = newCompactID()
	}
	_, err = m.ddbClient.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{
		TransactItems: []types.TransactWriteItem{
			{
				Put: &types.Put{
					TableName:           aws.String(m.ddbTable),
					ConditionExpression: aws.String("attribute_not_exists(pk)"),
					Item: map[string]types.AttributeValue{
						"pk":        &types.AttributeValueMemberS{Value: "op#" + adj.ID},
						"kind":      &types.AttributeValueMemberS{Value: kind},
						"target_pk": &types.AttributeValueMemberS{Value: adj.PK},
						"delta":     &types.AttributeValueMemberN{Value: strconv.FormatInt(adj.Delta, 10)},
						"ttl":       &types.AttributeValueMemberN{Value: strconv.FormatInt(opTTL, 10)},
					},
				},
			},
			{
				Update: &types.Update{
					TableName:        aws.String(m.ddbTable),
					UpdateExpression: aws.String("ADD spent_micros :d, #rev :rev_inc SET #ttl = :ttl, #epoch = if_not_exists(#epoch, :epoch)"),
					Key: map[string]types.AttributeValue{
						"pk": &types.AttributeValueMemberS{Value: adj.PK},
					},
					ExpressionAttributeNames: map[string]string{
						"#ttl":   "ttl",
						"#epoch": "epoch",
						"#rev":   "rev",
					},
					ExpressionAttributeValues: map[string]types.AttributeValue{
						":d":       &types.AttributeValueMemberN{Value: strconv.FormatInt(adj.Delta, 10)},
						":rev_inc": &types.AttributeValueMemberN{Value: "1"},
						":ttl":     &types.AttributeValueMemberN{Value: strconv.FormatInt(bucketTTL, 10)},
						":epoch":   &types.AttributeValueMemberS{Value: freshEpoch},
					},
				},
			},
		},
	})
	if err == nil {
		return false, nil
	}

	var tce *types.TransactionCanceledException
	if errors.As(err, &tce) && len(tce.CancellationReasons) > 0 {
		if aws.ToString(tce.CancellationReasons[0].Code) == "ConditionalCheckFailed" {
			return false, nil
		}
	}

	// Reconcile ambiguous transport/5xx errors by checking the exact operation record op#<adj.ID> with ConsistentRead=true.
	opMeta, gErr := m.getDynamoItemMeta(ctx, "op#"+adj.ID)
	if gErr == nil {
		if opMeta.Found && opMeta.Kind != "aborted" {
			return false, nil
		}
		return true, err
	}
	return false, err
}

type dynamoItemMeta struct {
	Found bool
	Spent int64
	Rev   int64
	Epoch string
	Kind  string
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
		Found: true,
		Spent: v,
		Rev:   parseRevAttr(out.Item),
		Epoch: parseEpochAttr(out.Item),
		Kind:  parseKindAttr(out.Item),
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

func parseRevAttr(attrs map[string]types.AttributeValue) int64 {
	if attrs == nil {
		return 0
	}
	attr, ok := attrs["rev"].(*types.AttributeValueMemberN)
	if !ok {
		return 0
	}
	v, err := strconv.ParseInt(attr.Value, 10, 64)
	if err != nil || v < 0 {
		return 0
	}
	return v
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

func parseKindAttr(attrs map[string]types.AttributeValue) string {
	if attrs == nil {
		return ""
	}
	if attr, ok := attrs["kind"].(*types.AttributeValueMemberS); ok {
		return attr.Value
	}
	return ""
}

func hourlyRetryAfter(now time.Time) int {
	return int(now.Truncate(time.Hour).Add(time.Hour).Sub(now).Seconds()) + 1
}

func dailyRetryAfter(now time.Time) int {
	nextDay := time.Date(now.Year(), now.Month(), now.Day()+1, 0, 0, 0, 0, time.UTC)
	return int(nextDay.Sub(now).Seconds()) + 1
}


func maxZero(v int64) int64 {
	if v < 0 {
		return 0
	}
	return v
}
