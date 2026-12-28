package ledger

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// StrictOpRetention is how long conditional operation deduplication rows (op#<id>) live in DynamoDB via TTL.
	StrictOpRetention = 48 * time.Hour
	// StrictReplayHorizon is the maximum age of a pending adjustment eligible for replay (strictly inside StrictOpRetention
	// with a 24-hour safety margin so stale journal entries can never replay after their op#<id> guard expires).
	StrictReplayHorizon = 24 * time.Hour
)

var (
	ErrExpiredAdjustmentReplay = errors.New("bedrock-guard: strict ledger adjustment exceeded replay horizon and was quarantined to prevent stale post-TTL replay")

	idSeq         atomic.Uint64
	journalFileMu      sync.Mutex
	journalTestHook    func(stage, targetPath string)
	journalDirSyncHook func(dir string) error
)

// strictAdjustment represents a uniquely identified, idempotently replayable DynamoDB balance operation.
// Kind values:
// - "settle" (default): strict settlement adjustment or known reservation rollback
// - "async": immutable sealed async flush batch delta
// - "compensate_reserve": uncertain strict reservation whose write & read responses both failed; tombstones or compensates on recovery
type strictAdjustment struct {
	ID                string `json:"id"`
	OpKey             string `json:"opKey,omitempty"`
	Seq               uint64 `json:"seq,omitempty"`
	Kind              string `json:"kind,omitempty"`
	OriginOpID        string `json:"originOpId,omitempty"`
	Table             string `json:"table"`
	PK                string `json:"pk"`
	Scope             string `json:"scope,omitempty"`
	WindowKind        string `json:"windowKind,omitempty"`
	WindowBucket      string `json:"windowBucket,omitempty"`
	RowEpoch          string `json:"rowEpoch,omitempty"`
	Delta             int64  `json:"delta"`
	Capped            bool   `json:"capped,omitempty"`
	Attempted         bool   `json:"attempted,omitempty"` // True once an async batch may have been sent over the wire
	CreatedAtUnix     int64  `json:"createdAtUnix,omitempty"`
	ExpiresAtUnix     int64  `json:"expiresAtUnix,omitempty"`
	QuarantinedAtUnix int64  `json:"quarantinedAtUnix,omitempty"`
	VerifyOrigin      bool   `json:"-"` // Set on entries loaded from disk journal until GetItem verifies table/row lineage
	Persisted         bool   `json:"-"` // True once written to disk journal (avoids disk I/O on healthy settlements)
}

func newStrictAdjustment(id, originOpID, table, pk, scope, rowEpoch string, delta int64, capped bool, now time.Time) *strictAdjustment {
	return newStrictAdjustmentWithKind("settle", id, originOpID, table, pk, scope, rowEpoch, delta, capped, now)
}

func newStrictAdjustmentWithKind(kind, id, originOpID, table, pk, scope, rowEpoch string, delta int64, capped bool, now time.Time) *strictAdjustment {
	nowUTC := now.UTC()
	return &strictAdjustment{
		ID:            id,
		OpKey:         "op#" + id,
		Seq:           idSeq.Add(1),
		Kind:          kind,
		OriginOpID:    originOpID,
		Table:         table,
		PK:            pk,
		Scope:         scope,
		RowEpoch:      rowEpoch,
		Delta:         delta,
		Capped:        capped,
		CreatedAtUnix: nowUTC.Unix(),
		ExpiresAtUnix: nowUTC.Add(StrictReplayHorizon).Unix(),
	}
}

func (a *strictAdjustment) isExpired(now time.Time) bool {
	return a.ExpiresAtUnix > 0 && now.UTC().Unix() >= a.ExpiresAtUnix
}

func (a *strictAdjustment) clone() *strictAdjustment {
	cp := *a
	return &cp
}

func newCompactID() string {
	var b [10]byte
	_, _ = rand.Read(b[:])
	seq := idSeq.Add(1)
	return hex.EncodeToString(b[:]) + strconv.FormatUint(seq, 36)
}

func defaultJournalPath(table string) string {
	sum := sha256.Sum256([]byte(table))
	return filepath.Join(os.TempDir(), fmt.Sprintf("bedrock-guard-ledger-%x.journal.json", sum[:8]))
}

// QuarantineJournalPath returns the sibling 0600 non-replayable reconciliation file path
// where expired (>= 24h StrictReplayHorizon) WAL entries are durably preserved before removal
// from the active replay journal.
func QuarantineJournalPath(journalPath string) string {
	if journalPath == "" {
		return ""
	}
	return journalPath + ".quarantine.json"
}

// exceedsLimit reports whether cur + reserve > limit without signed int64 overflow.
// Preconditions: limit > 0, reserve >= 0.
func exceedsLimit(cur, reserve, limit int64) bool {
	if cur < 0 {
		cur = 0
	}
	if reserve > limit || cur > limit {
		return true
	}
	return reserve > limit-cur
}

// satAdd returns a + b clamped to [math.MinInt64, math.MaxInt64].
func satAdd(a, b int64) int64 {
	if b > 0 && a > math.MaxInt64-b {
		return math.MaxInt64
	}
	if b < 0 && a < math.MinInt64-b {
		return math.MinInt64
	}
	return a + b
}

// satSub returns a - b clamped to [math.MinInt64, math.MaxInt64].
func satSub(a, b int64) int64 {
	if b == math.MinInt64 {
		if a >= 0 {
			return math.MaxInt64
		}
		return a + math.MaxInt64 + 1
	}
	return satAdd(a, -b)
}

type journalFilePayload struct {
	Entries []*strictAdjustment `json:"entries"`
}

func ensureNotSymlink(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return sanitizeStorageErr("stat ledger journal", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return errors.New("refusing symlink ledger journal target")
	}
	if !info.Mode().IsRegular() {
		return errors.New("ledger journal target is not a regular file")
	}
	return nil
}

func sanitizeStorageErr(prefix string, err error) error {
	if err == nil {
		return nil
	}
	var pathErr *os.PathError
	if errors.As(err, &pathErr) {
		return fmt.Errorf("%s (%s): %w", prefix, pathErr.Op, pathErr.Err)
	}
	var linkErr *os.LinkError
	if errors.As(err, &linkErr) {
		return fmt.Errorf("%s (%s): %w", prefix, linkErr.Op, linkErr.Err)
	}
	return fmt.Errorf("%s: %w", prefix, err)
}

func syncParentDir(dir string) error {
	if dir == "" {
		return nil
	}
	if fn := journalDirSyncHook; fn != nil {
		if err := fn(dir); err != nil {
			return sanitizeStorageErr("sync ledger journal dir", err)
		}
	}
	d, err := os.Open(dir)
	if err != nil {
		return sanitizeStorageErr("open ledger journal dir", err)
	}
	if err := d.Sync(); err != nil {
		_ = d.Close()
		return sanitizeStorageErr("sync ledger journal dir", err)
	}
	if err := d.Close(); err != nil {
		return sanitizeStorageErr("close ledger journal dir", err)
	}
	return nil
}

func verifyQuarantineDirSynced(journalPath string) error {
	qPath := QuarantineJournalPath(journalPath)
	if qPath == "" {
		return nil
	}
	journalFileMu.Lock()
	defer journalFileMu.Unlock()
	return syncParentDir(filepath.Dir(qPath))
}

func readJournalMapLocked(path string) (map[string]*strictAdjustment, error) {
	if err := ensureNotSymlink(path); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return make(map[string]*strictAdjustment), nil
		}
		return nil, sanitizeStorageErr("read ledger journal", err)
	}
	if len(strings.TrimSpace(string(raw))) == 0 {
		return make(map[string]*strictAdjustment), nil
	}
	var payload journalFilePayload
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, fmt.Errorf("parse ledger journal: %w", err)
	}
	out := make(map[string]*strictAdjustment, len(payload.Entries))
	for _, e := range payload.Entries {
		if e != nil && e.ID != "" && e.PK != "" && e.Delta != 0 {
			out[e.ID] = e.clone()
		}
	}
	return out, nil
}

func writeJournalMapLocked(path string, entries map[string]*strictAdjustment) error {
	if err := ensureNotSymlink(path); err != nil {
		return err
	}
	dir := filepath.Dir(path)
	if len(entries) == 0 {
		if fn := journalTestHook; fn != nil {
			fn("before_remove", path)
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return sanitizeStorageErr("remove ledger journal", err)
		}
		if err := syncParentDir(dir); err != nil {
			return err
		}
		if fn := journalTestHook; fn != nil {
			fn("after_remove", path)
		}
		return nil
	}

	if err := os.MkdirAll(dir, 0o700); err != nil {
		return sanitizeStorageErr("mkdir ledger journal dir", err)
	}

	ids := make([]string, 0, len(entries))
	for id := range entries {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	payload := journalFilePayload{
		Entries: make([]*strictAdjustment, 0, len(ids)),
	}
	for _, id := range ids {
		payload.Entries = append(payload.Entries, entries[id].clone())
	}

	encoded, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	tmpFile, err := os.CreateTemp(dir, ".bg-ledger-journal-*.tmp")
	if err != nil {
		return sanitizeStorageErr("create temp ledger journal", err)
	}
	tmpName := tmpFile.Name()
	cleanupTmp := func() {
		_ = tmpFile.Close()
		_ = os.Remove(tmpName)
	}

	if err := tmpFile.Chmod(0o600); err != nil {
		cleanupTmp()
		return sanitizeStorageErr("chmod temp ledger journal", err)
	}
	if _, err := tmpFile.Write(encoded); err != nil {
		cleanupTmp()
		return sanitizeStorageErr("write temp ledger journal", err)
	}
	if err := tmpFile.Sync(); err != nil {
		cleanupTmp()
		return sanitizeStorageErr("sync temp ledger journal", err)
	}
	if fn := journalTestHook; fn != nil {
		fn("after_tmp_sync", path)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpName)
		return sanitizeStorageErr("close temp ledger journal", err)
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return sanitizeStorageErr("rename ledger journal", err)
	}
	if err := syncParentDir(dir); err != nil {
		return err
	}
	if fn := journalTestHook; fn != nil {
		fn("after_rename", path)
	}
	return nil
}

func upsertJournalEntries(path string, list []*strictAdjustment) error {
	if path == "" || len(list) == 0 {
		return nil
	}
	journalFileMu.Lock()
	defer journalFileMu.Unlock()

	cur, err := readJournalMapLocked(path)
	if err != nil {
		return err
	}
	for _, item := range list {
		if item != nil && item.ID != "" && item.Delta != 0 {
			cur[item.ID] = item.clone()
		}
	}
	return writeJournalMapLocked(path, cur)
}

func removeJournalEntries(path string, ids []string) error {
	if path == "" || len(ids) == 0 {
		return nil
	}
	journalFileMu.Lock()
	defer journalFileMu.Unlock()

	cur, err := readJournalMapLocked(path)
	if err != nil {
		return err
	}
	changed := false
	for _, id := range ids {
		if _, ok := cur[id]; ok {
			delete(cur, id)
			changed = true
		}
	}
	if !changed && len(cur) > 0 {
		return nil
	}
	return writeJournalMapLocked(path, cur)
}

func loadJournalEntries(path, table string) ([]*strictAdjustment, error) {
	if path == "" {
		return nil, nil
	}
	journalFileMu.Lock()
	defer journalFileMu.Unlock()

	cur, err := readJournalMapLocked(path)
	if err != nil {
		return nil, err
	}
	var out []*strictAdjustment
	for _, e := range cur {
		if e.Table == "" || e.Table == table {
			cp := e.clone()
			cp.VerifyOrigin = true
			cp.Persisted = true
			if cp.Kind == "async" {
				cp.Attempted = true
			}
			out = append(out, cp)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Capped != out[j].Capped {
			return out[i].Capped
		}
		if out[i].Seq != out[j].Seq && out[i].Seq > 0 && out[j].Seq > 0 {
			return out[i].Seq < out[j].Seq
		}
		if out[i].CreatedAtUnix != out[j].CreatedAtUnix {
			return out[i].CreatedAtUnix < out[j].CreatedAtUnix
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func upsertQuarantineEntries(journalPath string, list []*strictAdjustment, now time.Time) error {
	qPath := QuarantineJournalPath(journalPath)
	if qPath == "" || len(list) == 0 {
		return nil
	}
	journalFileMu.Lock()
	defer journalFileMu.Unlock()

	cur, err := readJournalMapLocked(qPath)
	if err != nil {
		return err
	}
	nowUnix := now.UTC().Unix()
	for _, item := range list {
		if item == nil || item.ID == "" {
			continue
		}
		cp := item.clone()
		if cp.OpKey == "" {
			cp.OpKey = "op#" + cp.ID
		}
		if existing, ok := cur[cp.ID]; ok && existing.QuarantinedAtUnix > 0 {
			cp.QuarantinedAtUnix = existing.QuarantinedAtUnix
		} else if cp.QuarantinedAtUnix == 0 {
			cp.QuarantinedAtUnix = nowUnix
		}
		cur[cp.ID] = cp
	}
	return writeJournalMapLocked(qPath, cur)
}

func loadQuarantineEntries(journalPath, table string) ([]*strictAdjustment, error) {
	qPath := QuarantineJournalPath(journalPath)
	if qPath == "" {
		return nil, nil
	}
	journalFileMu.Lock()
	defer journalFileMu.Unlock()

	cur, err := readJournalMapLocked(qPath)
	if err != nil {
		return nil, err
	}
	var out []*strictAdjustment
	for _, e := range cur {
		if e.Table == "" || e.Table == table {
			cp := e.clone()
			if cp.OpKey == "" {
				cp.OpKey = "op#" + cp.ID
			}
			out = append(out, cp)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Seq != out[j].Seq && out[i].Seq > 0 && out[j].Seq > 0 {
			return out[i].Seq < out[j].Seq
		}
		if out[i].CreatedAtUnix != out[j].CreatedAtUnix {
			return out[i].CreatedAtUnix < out[j].CreatedAtUnix
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}
