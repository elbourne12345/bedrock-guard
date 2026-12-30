package ledger_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
)

func newCountingDynamoClient() (*dynamodb.Client, *txCountingTransport) {
	base := &reviewTransport{retryWire: newRetryWire("none")}
	counter := &txCountingTransport{reviewTransport: base}
	client := dynamodb.New(dynamodb.Options{
		HTTPClient:  counter,
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
	})
	return client, counter
}

func stripLegacyJournalMetadata(t *testing.T, journalPath string) int {
	t.Helper()
	raw, err := os.ReadFile(journalPath)
	if err != nil {
		t.Fatalf("read journal %s: %v", journalPath, err)
	}
	var payload struct {
		Entries []map[string]any `json:"entries"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal journal: %v", err)
	}
	for _, entry := range payload.Entries {
		delete(entry, "scope")
		delete(entry, "windowKind")
		delete(entry, "windowBucket")
		delete(entry, "opKey")
	}
	rewritten, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal legacy journal: %v", err)
	}
	if err := os.WriteFile(journalPath, rewritten, 0o600); err != nil {
		t.Fatalf("write legacy journal: %v", err)
	}
	return len(payload.Entries)
}

func countJournalEntriesOnDisk(t *testing.T, path string) int {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	var payload struct {
		Entries []map[string]any `json:"entries"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("parse %s: %v", path, err)
	}
	return len(payload.Entries)
}

// TestQuarantineObstructionCurrentAndLegacyRecovery covers directory-obstruction and corrupt-file
// storage errors across both current and legacy (metadata-stripped) journals with delimiter-bearing
// session IDs at exact 86,400s expiry, verifying zero host-path or session-ID leakage, zero WAL loss
// across Close(), and zero DynamoDB replays after clearing the obstruction.
func TestQuarantineObstructionCurrentAndLegacyRecovery(t *testing.T) {
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	delimitedSecretSess := "team|h|2026-01-01T00|d|2026-01-01|s|secret-delim-marker-991"

	for _, format := range []string{"current", "legacy"} {
		t.Run(format, func(t *testing.T) {
			client, counter := newCountingDynamoClient()
			dir := t.TempDir()
			cfg := config.DefaultConfig()
			cfg.Scopes["sibling"] = cfg.Scopes["default"]
			cfg.State.Backend = "dynamodb"
			cfg.State.Table = "review"
			cfg.State.JournalPath = filepath.Join(dir, "review-journal.json")
			cfg.State.FlushIntervalMS = 60000

			m1 := ledger.NewWithDynamo(cfg, client, func() time.Time { return baseTime })
			ctx := context.Background()
			tk, rej := m1.Reserve(ctx, ledger.ReserveRequest{
				Scope:          "default",
				SessionID:      delimitedSecretSess,
				ReservedMicros: 37,
				Limits: ledger.Limits{
					HourlyMicros:  100,
					DailyMicros:   100,
					SessionMicros: 100,
				},
			})
			if rej != nil || tk == nil {
				_ = m1.Close()
				t.Fatalf("reserve failed: %v", rej)
			}
			if err := tk.Commit(37, 0); err != nil {
				_ = m1.Close()
				t.Fatal(err)
			}

			counter.blockTx.Store(true)
			_ = m1.Close()
			counter.blockTx.Store(false)

			if got := countJournalEntriesOnDisk(t, cfg.State.JournalPath); got != 3 {
				t.Fatalf("expected 3 WAL entries (h, d, s) after blocked close, got %d", got)
			}
			if format == "legacy" {
				if got := stripLegacyJournalMetadata(t, cfg.State.JournalPath); got != 3 {
					t.Fatalf("expected 3 legacy WAL entries, got %d", got)
				}
			}

			// Occupy the quarantine path with a directory before restarting at +86,400s.
			qPath := ledger.QuarantineJournalPath(cfg.State.JournalPath)
			if err := os.MkdirAll(qPath, 0o700); err != nil {
				t.Fatal(err)
			}
			counter.txCalls.Store(0)
			expiredTime := baseTime.Add(86400 * time.Second)

			m2 := ledger.NewWithDynamo(cfg, client, func() time.Time { return expiredTime })
			for _, row := range m2.Snapshot() {
				if row.SyncError == "" {
					_ = m2.Close()
					t.Fatalf("format=%s: expected storage error on scope %s", format, row.Scope)
				}
				if strings.Contains(row.SyncError, dir) || strings.Contains(row.SyncError, "secret-delim-marker-991") {
					_ = m2.Close()
					t.Fatalf("format=%s: scope %s SyncError leaked path or session marker: %q", format, row.Scope, row.SyncError)
				}
			}
			if m2Err := m2.Err(); m2Err == nil || strings.Contains(m2Err.Error(), dir) || strings.Contains(m2Err.Error(), "secret-delim-marker-991") {
				_ = m2.Close()
				t.Fatalf("format=%s: unexpected or leaky Err(): %v", format, m2Err)
			}
			_ = m2.Close()

			if tx := counter.txCalls.Load(); tx != 0 {
				t.Fatalf("format=%s: expected 0 DynamoDB transactions while expired and obstructed, got %d", format, tx)
			}
			if got := countJournalEntriesOnDisk(t, cfg.State.JournalPath); got != 3 {
				t.Fatalf("format=%s: expected all 3 WAL entries to survive obstructed close, got %d", format, got)
			}

			// Remove the directory obstruction and reopen: all 3 quarantine cleanly with 0 DynamoDB replays.
			if err := os.Remove(qPath); err != nil {
				t.Fatal(err)
			}
			m3 := ledger.NewWithDynamo(cfg, client, func() time.Time { return expiredTime })
			if tx := counter.txCalls.Load(); tx != 0 {
				_ = m3.Close()
				t.Fatalf("format=%s: expected 0 DynamoDB transactions on clean quarantine recovery, got %d", format, tx)
			}
			if q := m3.QuarantinedAdjustments(); q != 3 {
				_ = m3.Close()
				t.Fatalf("format=%s: expected 3 quarantined adjustments, got %d", format, q)
			}
			if _, statErr := os.Stat(cfg.State.JournalPath); !errors.Is(statErr, os.ErrNotExist) {
				_ = m3.Close()
				t.Fatalf("format=%s: expected active WAL journal to be removed after quarantine, statErr=%v", format, statErr)
			}
			qInfo, err := os.Lstat(qPath)
			if err != nil {
				_ = m3.Close()
				t.Fatalf("format=%s: expected quarantine file to exist: %v", format, err)
			}
			if qInfo.Mode().Perm() != 0o600 {
				_ = m3.Close()
				t.Fatalf("format=%s: expected 0600 quarantine permissions, got %o", format, qInfo.Mode().Perm())
			}
			for _, row := range m3.Snapshot() {
				if row.Scope == "default" && !strings.Contains(row.SyncError, "3 unresolved") {
					_ = m3.Close()
					t.Fatalf("format=%s: expected default scope to report 3 unresolved entries, got %q", format, row.SyncError)
				}
				if row.Scope == "sibling" && row.SyncError != "" {
					_ = m3.Close()
					t.Fatalf("format=%s: expected sibling scope to remain clear, got %q", format, row.SyncError)
				}
				if strings.Contains(row.SyncError, dir) || strings.Contains(row.SyncError, "secret-delim-marker-991") {
					_ = m3.Close()
					t.Fatalf("format=%s: scope %s SyncError leaked path or session marker: %q", format, row.Scope, row.SyncError)
				}
			}
			_ = m3.Close()
		})
	}

	t.Run("corrupt_quarantine_json_does_not_leak_host_path", func(t *testing.T) {
		client, _ := newCountingDynamoClient()
		dir := t.TempDir()
		cfg := config.DefaultConfig()
		cfg.State.Backend = "dynamodb"
		cfg.State.Table = "review"
		cfg.State.JournalPath = filepath.Join(dir, "review-journal.json")
		cfg.State.FlushIntervalMS = 60000

		qPath := ledger.QuarantineJournalPath(cfg.State.JournalPath)
		if err := os.WriteFile(qPath, []byte("{corrupt-json"), 0o600); err != nil {
			t.Fatal(err)
		}
		m := ledger.NewWithDynamo(cfg, client, func() time.Time { return baseTime })
		defer m.Close()

		for _, row := range m.Snapshot() {
			if row.SyncError == "" {
				t.Fatalf("expected parse storage error on scope %s", row.Scope)
			}
			if strings.Contains(row.SyncError, dir) || strings.Contains(row.SyncError, "review-journal.json") {
				t.Fatalf("corrupt quarantine parse error leaked host path: %q", row.SyncError)
			}
		}
		if err := m.Err(); err == nil || strings.Contains(err.Error(), dir) {
			t.Fatalf("unexpected or leaky Err() on corrupt quarantine JSON: %v", err)
		}
	})
}

func killSelfAndPark() {
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	for {
		time.Sleep(time.Hour)
	}
}

// TestQuarantineCrashSubprocessHelper executes exclusively inside a forked child test process
// when BG_CRASH_TEST_SCENARIO is set, triggering an immediate OS-level SIGKILL at the requested
// POSIX file-replacement boundary.
func TestQuarantineCrashSubprocessHelper(t *testing.T) {
	scenario := os.Getenv("BG_CRASH_TEST_SCENARIO")
	if scenario == "" {
		return
	}
	journalPath := os.Getenv("BG_CRASH_JOURNAL_PATH")
	flushMS, err := strconv.Atoi(os.Getenv("BG_CRASH_FLUSH_MS"))
	if err != nil {
		t.Fatalf("invalid BG_CRASH_FLUSH_MS: %v", err)
	}
	nowUnix, err := strconv.ParseInt(os.Getenv("BG_CRASH_NOW_UNIX"), 10, 64)
	if err != nil {
		t.Fatalf("invalid BG_CRASH_NOW_UNIX: %v", err)
	}
	qPath := ledger.QuarantineJournalPath(journalPath)

	var qRenameCount atomic.Int64
	ledger.SetJournalTestHook(func(stage, targetPath string) {
		switch scenario {
		case "quarantine_after_tmp_sync":
			if targetPath == qPath && stage == "after_tmp_sync" {
				killSelfAndPark()
			}
		case "quarantine_after_second_rename":
			if targetPath == qPath && stage == "after_rename" {
				if qRenameCount.Add(1) == 2 {
					killSelfAndPark()
				}
			}
		case "quarantine_after_all_three_renamed":
			if targetPath == qPath && stage == "after_rename" {
				if qRenameCount.Add(1) == 3 {
					killSelfAndPark()
				}
			}
		case "active_wal_before_remove":
			if targetPath == journalPath && stage == "before_remove" {
				killSelfAndPark()
			}
		case "active_wal_rewrite_after_tmp_sync":
			if targetPath == journalPath && stage == "after_tmp_sync" {
				killSelfAndPark()
			}
		}
	})
	defer ledger.SetJournalTestHook(nil)

	client, counter := newCountingDynamoClient()
	counter.blockTx.Store(true)
	counter.blockReads.Store(true)
	cfg := config.DefaultConfig()
	cfg.Scopes["sibling"] = cfg.Scopes["default"]
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "review"
	cfg.State.JournalPath = journalPath
	cfg.State.FlushIntervalMS = flushMS

	now := time.Unix(nowUnix, 0).UTC()
	m := ledger.NewWithDynamo(cfg, client, func() time.Time { return now })
	_ = m.Close()
}

func stageExpiredAndOptionalFreshWAL(t *testing.T, journalPath string, flushMS int, baseTime time.Time, includeFreshSibling bool) (*dynamodb.Client, *txCountingTransport) {
	t.Helper()
	client, counter := newCountingDynamoClient()
	cfg := config.DefaultConfig()
	cfg.Scopes["sibling"] = cfg.Scopes["default"]
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "review"
	cfg.State.JournalPath = journalPath
	cfg.State.FlushIntervalMS = flushMS

	now := baseTime
	m := ledger.NewWithDynamo(cfg, client, func() time.Time { return now })
	ctx := context.Background()
	secretSess := "team|h|2026-01-01T00|s|crash-secret-session"

	if flushMS == 0 {
		// Strict mode: perform reservations first while DynamoDB is reachable, then block settlement writes
		// so 3 default entries (created at baseTime) + optional 2 sibling entries (created at +86,300s) persist to WAL.
		tk, rej := m.Reserve(ctx, ledger.ReserveRequest{
			Scope:          "default",
			SessionID:      secretSess,
			ReservedMicros: 50,
			Limits: ledger.Limits{
				HourlyMicros:  100,
				DailyMicros:   100,
				SessionMicros: 100,
			},
		})
		if rej != nil || tk == nil {
			_ = m.Close()
			t.Fatalf("strict reserve failed: %v", rej)
		}
		var tkSib *ledger.Ticket
		if includeFreshSibling {
			now = baseTime.Add(86300 * time.Second)
			var rejSib *ledger.Rejection
			tkSib, rejSib = m.Reserve(ctx, ledger.ReserveRequest{
				Scope:          "sibling",
				ReservedMicros: 40,
				Limits:         ledger.Limits{HourlyMicros: 100},
			})
			if rejSib != nil || tkSib == nil {
				_ = m.Close()
				t.Fatalf("strict sibling reserve failed: %v", rejSib)
			}
		}

		counter.blockTx.Store(true)
		now = baseTime
		_ = tk.Commit(30, 0) // 3 expired strict entries (default h, d, s)
		if tkSib != nil {
			now = baseTime.Add(86300 * time.Second)
			_ = tkSib.Commit(25, 0) // 2 fresh strict entries (sibling h, d)
		}
		_ = m.Close()
		counter.blockTx.Store(false)
		return client, counter
	}

	// Async mode: commit 3 default entries (h, d, s) at baseTime, plus optional 1 fresh sibling entry at +86,300s.
	tk, rej := m.Reserve(ctx, ledger.ReserveRequest{
		Scope:          "default",
		SessionID:      secretSess,
		ReservedMicros: 33,
		Limits: ledger.Limits{
			HourlyMicros:  100,
			DailyMicros:   100,
			SessionMicros: 100,
		},
	})
	if rej != nil || tk == nil {
		_ = m.Close()
		t.Fatalf("async reserve failed: %v", rej)
	}
	if err := tk.Commit(33, 0); err != nil {
		_ = m.Close()
		t.Fatal(err)
	}
	counter.blockTx.Store(true)
	_ = m.FlushNow(ctx)

	if includeFreshSibling {
		now = baseTime.Add(86300 * time.Second)
		tkSib, rejSib := m.Reserve(ctx, ledger.ReserveRequest{
			Scope:          "sibling",
			ReservedMicros: 19,
			Limits:         ledger.Limits{HourlyMicros: 100},
		})
		if rejSib != nil || tkSib == nil {
			_ = m.Close()
			t.Fatalf("async sibling reserve failed: %v", rejSib)
		}
		if err := tkSib.Commit(19, 0); err != nil {
			_ = m.Close()
			t.Fatal(err)
		}
	}
	_ = m.Close()
	counter.blockTx.Store(false)
	return client, counter
}

func runSIGKILLChild(t *testing.T, scenario, journalPath string, flushMS int, crashTime time.Time) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestQuarantineCrashSubprocessHelper$")
	cmd.Env = append(os.Environ(),
		"BG_CRASH_TEST_SCENARIO="+scenario,
		"BG_CRASH_JOURNAL_PATH="+journalPath,
		"BG_CRASH_FLUSH_MS="+strconv.Itoa(flushMS),
		"BG_CRASH_NOW_UNIX="+strconv.FormatInt(crashTime.Unix(), 10),
	)
	out, err := cmd.CombinedOutput()
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		t.Fatalf("scenario=%s: timed out waiting for SIGKILL child termination; output:\n%s", scenario, string(out))
	}
	if err == nil {
		t.Fatalf("scenario=%s: expected child process to terminate via SIGKILL, but it exited 0; output:\n%s", scenario, string(out))
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("scenario=%s: expected *exec.ExitError, got %T (%v)", scenario, err, err)
	}
	ws, ok := exitErr.Sys().(syscall.WaitStatus)
	if !ok || !ws.Signaled() || ws.Signal() != syscall.SIGKILL {
		t.Fatalf("scenario=%s: expected SIGKILL termination, got status=%v err=%v output:\n%s", scenario, exitErr.ProcessState, err, string(out))
	}
}

// TestAbruptProcessCrashDuringQuarantineFileReplacement spawns real child processes killed via SIGKILL
// at exact POSIX temp-file/rename/remove boundaries across both async and strict DynamoDB modes,
// verifying crash-consistent move-before-delete semantics, zero data loss, zero duplicate quarantine
// inflation, and zero post-quarantine DynamoDB replays (even under backward reboot clock skew).
func TestAbruptProcessCrashDuringQuarantineFileReplacement(t *testing.T) {
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	expiredTime := baseTime.Add(86400 * time.Second)

	modes := []struct {
		name    string
		flushMS int
	}{
		{name: "async", flushMS: 60000},
		{name: "strict", flushMS: 0},
	}

	scenarios := []struct {
		name               string
		includeFresh       bool
		recoveryTime       time.Time
		wantPostCrashQ     int // -1 means .quarantine.json must not exist yet
		wantPostCrashWAL   int
		wantExpectTmpLeft  bool
		wantRecoveryReplays int64
	}{
		{
			name:                "quarantine_after_tmp_sync",
			includeFresh:        false,
			recoveryTime:        expiredTime,
			wantPostCrashQ:      -1,
			wantPostCrashWAL:    3,
			wantExpectTmpLeft:   true,
			wantRecoveryReplays: 0,
		},
		{
			name:                "quarantine_after_second_rename",
			includeFresh:        false,
			recoveryTime:        expiredTime,
			wantPostCrashQ:      2,
			wantPostCrashWAL:    3,
			wantExpectTmpLeft:   false,
			wantRecoveryReplays: 0,
		},
		{
			// Even if the rebooted host's clock steps backward 30s inside the 24h replay window (+86,370s),
			// entries already committed to .quarantine.json before SIGKILL must NEVER replay to DynamoDB!
			name:                "quarantine_after_all_three_renamed",
			includeFresh:        false,
			recoveryTime:        baseTime.Add(86370 * time.Second),
			wantPostCrashQ:      3,
			wantPostCrashWAL:    3,
			wantExpectTmpLeft:   false,
			wantRecoveryReplays: 0,
		},
		{
			name:                "active_wal_before_remove",
			includeFresh:        false,
			recoveryTime:        expiredTime,
			wantPostCrashQ:      3,
			wantPostCrashWAL:    3,
			wantExpectTmpLeft:   false,
			wantRecoveryReplays: 0,
		},
		{
			// Mixed WAL with 3 expired default entries (h, d, s) + 2 fresh (<24h) sibling entries (h, d) forces
			// removeJournalEntries to rewrite the active WAL via temp-file + rename; SIGKILL after temp sync leaves
			// all 5 entries in active WAL alongside 3 in .quarantine.json. Recovery must replay ONLY the 2 fresh entries!
			name:                "active_wal_rewrite_after_tmp_sync",
			includeFresh:        true,
			recoveryTime:        expiredTime,
			wantPostCrashQ:      3,
			wantPostCrashWAL:    5,
			wantExpectTmpLeft:   true,
			wantRecoveryReplays: 2,
		},
	}

	for _, mode := range modes {
		for _, sc := range scenarios {
			t.Run(mode.name+"_"+sc.name, func(t *testing.T) {
				dir := t.TempDir()
				journalPath := filepath.Join(dir, "ledger.journal.json")
				qPath := ledger.QuarantineJournalPath(journalPath)

				client, counter := stageExpiredAndOptionalFreshWAL(t, journalPath, mode.flushMS, baseTime, sc.includeFresh)
				if got := countJournalEntriesOnDisk(t, journalPath); got != sc.wantPostCrashWAL {
					t.Fatalf("expected %d staged WAL entries before crash, got %d", sc.wantPostCrashWAL, got)
				}

				runSIGKILLChild(t, sc.name, journalPath, mode.flushMS, expiredTime)

				// 1. Inspect raw on-disk artifacts immediately after SIGKILL.
				if got := countJournalEntriesOnDisk(t, journalPath); got != sc.wantPostCrashWAL {
					t.Fatalf("expected %d intact active WAL entries immediately after SIGKILL, got %d", sc.wantPostCrashWAL, got)
				}
				if sc.wantPostCrashQ < 0 {
					if _, err := os.Stat(qPath); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("expected quarantine file not to exist before rename, got err=%v", err)
					}
				} else {
					if got := countJournalEntriesOnDisk(t, qPath); got != sc.wantPostCrashQ {
						t.Fatalf("expected %d quarantine entries immediately after SIGKILL, got %d", sc.wantPostCrashQ, got)
					}
				}
				if sc.wantExpectTmpLeft {
					matches, _ := filepath.Glob(filepath.Join(dir, ".bg-ledger-journal-*.tmp"))
					if len(matches) == 0 {
						t.Fatalf("expected unrenamed .tmp file left in %s after SIGKILL at after_tmp_sync", dir)
					}
				}

				// 2. Boot a fresh ledger process against the surviving DynamoDB state and verify idempotent recovery,
				// zero duplicate quarantine entries, zero expired replays, and exact fresh-entry replay.
				counter.txCalls.Store(0)
				cfg := config.DefaultConfig()
				cfg.Scopes["sibling"] = cfg.Scopes["default"]
				cfg.State.Backend = "dynamodb"
				cfg.State.Table = "review"
				cfg.State.JournalPath = journalPath
				cfg.State.FlushIntervalMS = mode.flushMS

				recovered := ledger.NewWithDynamo(cfg, client, func() time.Time { return sc.recoveryTime })
				if gotQ := recovered.QuarantinedAdjustments(); gotQ != 3 {
					_ = recovered.Close()
					t.Fatalf("expected exactly 3 deduplicated quarantined adjustments after recovery, got %d", gotQ)
				}
				if tx := counter.txCalls.Load(); tx != sc.wantRecoveryReplays {
					_ = recovered.Close()
					t.Fatalf("expected %d DynamoDB transaction(s) on recovery, got %d", sc.wantRecoveryReplays, tx)
				}
				for _, row := range recovered.Snapshot() {
					if row.Scope == "default" && !strings.Contains(row.SyncError, "3 unresolved") {
						_ = recovered.Close()
						t.Fatalf("expected default scope to report 3 unresolved entries, got %q", row.SyncError)
					}
					if row.Scope == "sibling" && row.SyncError != "" {
						_ = recovered.Close()
						t.Fatalf("expected sibling scope SyncError to be empty after recovery, got %q", row.SyncError)
					}
					if strings.Contains(row.SyncError, dir) || strings.Contains(row.SyncError, "crash-secret-session") {
						_ = recovered.Close()
						t.Fatalf("scope %s leaked path or session in SyncError: %q", row.Scope, row.SyncError)
					}
				}
				_ = recovered.Close()

				if _, err := os.Stat(journalPath); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("expected active WAL journal %s to be drained and removed after recovery, got err=%v", journalPath, err)
				}
				if got := countJournalEntriesOnDisk(t, qPath); got != 3 {
					t.Fatalf("expected 3 entries in .quarantine.json after recovery, got %d", got)
				}
			})
		}
	}
}

// TestUnreadableQuarantineDefersReplayAndCleanupUntilRepaired verifies that when an overlapping
// active WAL and .quarantine.json exist after an abrupt post-rename crash, and .quarantine.json
// becomes unreadable (either corrupted to "{" or obstructed by a directory) while the host clock
// steps backward 30s inside the <24h replay window (+86,370s):
//  1. Startup, subsequent FlushNow/import cycles, and Close() issue 0 DynamoDB transactions and
//     preserve all 3 active WAL entries on disk while surfacing a path/session-free storage error.
//  2. Restoring the original .quarantine.json (both across restart and live via FlushNow) cleans
//     the active WAL overlap with 0 DynamoDB replays.
func TestUnreadableQuarantineDefersReplayAndCleanupUntilRepaired(t *testing.T) {
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	expiredTime := baseTime.Add(86400 * time.Second)
	skewedRebootTime := baseTime.Add(86370 * time.Second)
	ctx := context.Background()

	modes := []struct {
		name    string
		flushMS int
	}{
		{name: "strict", flushMS: 0},
		{name: "async", flushMS: 60000},
	}
	corruptions := []string{"corrupt_brace", "directory_obstruction"}
	repairs := []string{"restart_repair", "live_flush_repair"}

	for _, mode := range modes {
		for _, corruption := range corruptions {
			for _, repairMode := range repairs {
				t.Run(mode.name+"_"+corruption+"_"+repairMode, func(t *testing.T) {
					dir := t.TempDir()
					journalPath := filepath.Join(dir, "ledger.journal.json")
					qPath := ledger.QuarantineJournalPath(journalPath)

					client, counter := stageExpiredAndOptionalFreshWAL(t, journalPath, mode.flushMS, baseTime, false)
					runSIGKILLChild(t, "quarantine_after_all_three_renamed", journalPath, mode.flushMS, expiredTime)

					if got := countJournalEntriesOnDisk(t, journalPath); got != 3 {
						t.Fatalf("expected 3 active WAL entries post-crash, got %d", got)
					}
					if got := countJournalEntriesOnDisk(t, qPath); got != 3 {
						t.Fatalf("expected 3 quarantine entries post-crash, got %d", got)
					}

					savedQuarantine, err := os.ReadFile(qPath)
					if err != nil {
						t.Fatalf("read quarantine backup: %v", err)
					}

					switch corruption {
					case "corrupt_brace":
						if err := os.WriteFile(qPath, []byte("{"), 0o600); err != nil {
							t.Fatal(err)
						}
					case "directory_obstruction":
						if err := os.Remove(qPath); err != nil {
							t.Fatal(err)
						}
						if err := os.MkdirAll(qPath, 0o700); err != nil {
							t.Fatal(err)
						}
					}

					counter.txCalls.Store(0)
					cfg := config.DefaultConfig()
					cfg.Scopes["sibling"] = cfg.Scopes["default"]
					cfg.State.Backend = "dynamodb"
					cfg.State.Table = "review"
					cfg.State.JournalPath = journalPath
					cfg.State.FlushIntervalMS = mode.flushMS

					mBroken := ledger.NewWithDynamo(cfg, client, func() time.Time { return skewedRebootTime })
					if tx := counter.txCalls.Load(); tx != 0 {
						_ = mBroken.Close()
						t.Fatalf("expected 0 DynamoDB transactions on startup with unreadable quarantine, got %d", tx)
					}
					for _, row := range mBroken.Snapshot() {
						if row.SyncError == "" {
							_ = mBroken.Close()
							t.Fatalf("expected storage error on scope %s while quarantine unreadable", row.Scope)
						}
						if strings.Contains(row.SyncError, dir) || strings.Contains(row.SyncError, "crash-secret-session") {
							_ = mBroken.Close()
							t.Fatalf("scope %s leaked path or session in SyncError: %q", row.Scope, row.SyncError)
						}
					}
					if flushErr := mBroken.FlushNow(ctx); flushErr == nil {
						_ = mBroken.Close()
						t.Fatalf("expected FlushNow to report unresolved quarantine storage error")
					} else if strings.Contains(flushErr.Error(), dir) || strings.Contains(flushErr.Error(), "crash-secret-session") {
						_ = mBroken.Close()
						t.Fatalf("FlushNow error leaked path or session: %v", flushErr)
					}
					if tx := counter.txCalls.Load(); tx != 0 {
						_ = mBroken.Close()
						t.Fatalf("expected 0 DynamoDB transactions after FlushNow with unreadable quarantine, got %d", tx)
					}
					if got := countJournalEntriesOnDisk(t, journalPath); got != 3 {
						_ = mBroken.Close()
						t.Fatalf("expected 3 active WAL entries preserved before close, got %d", got)
					}

					restoreQuarantine := func() {
						if corruption == "directory_obstruction" {
							if err := os.Remove(qPath); err != nil {
								t.Fatal(err)
							}
						}
						if err := os.WriteFile(qPath, savedQuarantine, 0o600); err != nil {
							t.Fatal(err)
						}
					}

					if repairMode == "live_flush_repair" {
						restoreQuarantine()
						if err := mBroken.FlushNow(ctx); err != nil {
							_ = mBroken.Close()
							t.Fatalf("expected clean live FlushNow reconciliation after restoring quarantine file, got %v", err)
						}
						if tx := counter.txCalls.Load(); tx != 0 {
							_ = mBroken.Close()
							t.Fatalf("expected 0 DynamoDB transactions after live quarantine repair, got %d", tx)
						}
						if gotQ := mBroken.QuarantinedAdjustments(); gotQ != 3 {
							_ = mBroken.Close()
							t.Fatalf("expected 3 quarantined adjustments after live repair, got %d", gotQ)
						}
						_ = mBroken.Close()
					} else {
						_ = mBroken.Close()
						if tx := counter.txCalls.Load(); tx != 0 {
							t.Fatalf("expected 0 DynamoDB transactions across Close() with unreadable quarantine, got %d", tx)
						}
						if got := countJournalEntriesOnDisk(t, journalPath); got != 3 {
							t.Fatalf("expected all 3 active WAL entries preserved after Close(), got %d", got)
						}

						restoreQuarantine()
						mRestored := ledger.NewWithDynamo(cfg, client, func() time.Time { return skewedRebootTime })
						if tx := counter.txCalls.Load(); tx != 0 {
							_ = mRestored.Close()
							t.Fatalf("expected 0 DynamoDB transactions when reopening after restoring quarantine, got %d", tx)
						}
						if gotQ := mRestored.QuarantinedAdjustments(); gotQ != 3 {
							_ = mRestored.Close()
							t.Fatalf("expected 3 quarantined adjustments after restart repair, got %d", gotQ)
						}
						for _, row := range mRestored.Snapshot() {
							if row.Scope == "default" && !strings.Contains(row.SyncError, "3 unresolved") {
								_ = mRestored.Close()
								t.Fatalf("expected default scope to report 3 unresolved entries, got %q", row.SyncError)
							}
							if row.Scope == "sibling" && row.SyncError != "" {
								_ = mRestored.Close()
								t.Fatalf("expected sibling scope SyncError to clear after repair, got %q", row.SyncError)
							}
						}
						_ = mRestored.Close()
					}

					if tx := counter.txCalls.Load(); tx != 0 {
						t.Fatalf("expected 0 total DynamoDB transactions across repair lifecycle, got %d", tx)
					}
					if _, err := os.Stat(journalPath); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("expected active WAL overlap to be cleaned after repair, stat err=%v", err)
					}
					if got := countJournalEntriesOnDisk(t, qPath); got != 3 {
						t.Fatalf("expected 3 intact entries in .quarantine.json after repair, got %d", got)
					}
				})
			}
		}
	}
}

// TestFailedDirectorySyncPreventsActiveWALDeletionUntilDirSyncSucceeds verifies via fault injection
// that if parent-directory fsync fails (EIO) during quarantine file replacement, the ledger surfaces
// a path-free storage error, refuses to unlink the active WAL across repeated flushes and Close()
// (even though .quarantine.json is already readable in VFS cache), issues 0 DynamoDB replays, and
// completes active WAL cleanup once directory fsync succeeds.
func TestFailedDirectorySyncPreventsActiveWALDeletionUntilDirSyncSucceeds(t *testing.T) {
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	expiredTime := baseTime.Add(86400 * time.Second)
	ctx := context.Background()

	for _, mode := range []struct {
		name    string
		flushMS int
	}{
		{name: "strict", flushMS: 0},
		{name: "async", flushMS: 60000},
	} {
		t.Run(mode.name, func(t *testing.T) {
			dir := t.TempDir()
			journalPath := filepath.Join(dir, "ledger.journal.json")
			qPath := ledger.QuarantineJournalPath(journalPath)

			client, counter := stageExpiredAndOptionalFreshWAL(t, journalPath, mode.flushMS, baseTime, false)
			if got := countJournalEntriesOnDisk(t, journalPath); got != 3 {
				t.Fatalf("expected 3 staged WAL entries, got %d", got)
			}

			var failDirSync atomic.Bool
			failDirSync.Store(true)
			ledger.SetJournalDirSyncHook(func(targetDir string) error {
				if targetDir == dir && failDirSync.Load() {
					return syscall.EIO
				}
				return nil
			})
			defer ledger.SetJournalDirSyncHook(nil)

			counter.txCalls.Store(0)
			cfg := config.DefaultConfig()
			cfg.Scopes["sibling"] = cfg.Scopes["default"]
			cfg.State.Backend = "dynamodb"
			cfg.State.Table = "review"
			cfg.State.JournalPath = journalPath
			cfg.State.FlushIntervalMS = mode.flushMS

			m := ledger.NewWithDynamo(cfg, client, func() time.Time { return expiredTime })
			for _, row := range m.Snapshot() {
				if row.SyncError == "" {
					_ = m.Close()
					t.Fatalf("expected directory-fsync error on scope %s", row.Scope)
				}
				if strings.Contains(row.SyncError, dir) || strings.Contains(row.SyncError, "crash-secret-session") {
					_ = m.Close()
					t.Fatalf("scope %s leaked host path or session ID in dir-sync error: %q", row.Scope, row.SyncError)
				}
			}

			// Even on a second FlushNow while EIO persists (and .quarantine.json already has 1 renamed entry in VFS),
			// syncQuarantineFromDisk must NOT trust VFS without verifyQuarantineDirSynced succeeding, so active WAL keeps all 3 entries!
			if err := m.FlushNow(ctx); err == nil {
				_ = m.Close()
				t.Fatalf("expected second FlushNow to fail while directory fsync returns EIO")
			}
			if got := countJournalEntriesOnDisk(t, journalPath); got != 3 {
				_ = m.Close()
				t.Fatalf("expected all 3 active WAL entries preserved while directory fsync fails, got %d", got)
			}
			if tx := counter.txCalls.Load(); tx != 0 {
				_ = m.Close()
				t.Fatalf("expected 0 DynamoDB transactions while directory fsync fails, got %d", tx)
			}

			// Clear directory-fsync EIO and flush: quarantine completes for all 3 entries and active WAL cleans up!
			failDirSync.Store(false)
			_ = m.FlushNow(ctx)
			if tx := counter.txCalls.Load(); tx != 0 {
				_ = m.Close()
				t.Fatalf("expected 0 DynamoDB transactions on recovery after dir-sync heals, got %d", tx)
			}
			if gotQ := m.QuarantinedAdjustments(); gotQ != 3 {
				_ = m.Close()
				t.Fatalf("expected 3 quarantined adjustments after dir-sync heals, got %d", gotQ)
			}
			_ = m.Close()

			if _, err := os.Stat(journalPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("expected active WAL removed once dir-sync succeeded, stat err=%v", err)
			}
			if got := countJournalEntriesOnDisk(t, qPath); got != 3 {
				t.Fatalf("expected 3 entries in .quarantine.json after dir-sync healed, got %d", got)
			}
		})
	}
}

func mutateQuarantineEntriesJSON(t *testing.T, raw []byte, fn func(entries []map[string]any)) []byte {
	t.Helper()
	var payload struct {
		Entries []map[string]any `json:"entries"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("unmarshal quarantine fixture: %v", err)
	}
	if len(payload.Entries) != 3 {
		t.Fatalf("expected 3 quarantine records in fixture, got %d", len(payload.Entries))
	}
	fn(payload.Entries)
	out, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal mutated quarantine fixture: %v", err)
	}
	return out
}

// TestIncompleteOrMalformedQuarantinePayloadsAndLegacyAcceptance verifies that any existing invalid
// or incomplete .quarantine.json payload (0 bytes, whitespace, null, {}, null/empty entries, null
// element, missing/empty/duplicate id, zero delta, opKey mismatch, or table mismatch) is rejected
// all-or-nothing without accepting partial membership, without replaying overlapping WAL entries
// under backward clock skew (+86,370s), and without overwriting the broken quarantine file or
// deleting the active WAL—while valid legacy quarantine records continue to load and clean overlap.
func TestIncompleteOrMalformedQuarantinePayloadsAndLegacyAcceptance(t *testing.T) {
	baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	expiredTime := baseTime.Add(86400 * time.Second)
	skewedRebootTime := baseTime.Add(86370 * time.Second)
	ctx := context.Background()

	for _, mode := range []struct {
		name    string
		flushMS int
	}{
		{name: "strict", flushMS: 0},
		{name: "async", flushMS: 60000},
	} {
		t.Run(mode.name, func(t *testing.T) {
			seedDir := t.TempDir()
			seedJournalPath := filepath.Join(seedDir, "ledger.journal.json")
			seedQPath := ledger.QuarantineJournalPath(seedJournalPath)

			seedClient, seedCounter := stageExpiredAndOptionalFreshWAL(t, seedJournalPath, mode.flushMS, baseTime, false)
			runSIGKILLChild(t, "quarantine_after_all_three_renamed", seedJournalPath, mode.flushMS, expiredTime)

			savedWAL, err := os.ReadFile(seedJournalPath)
			if err != nil {
				t.Fatalf("read seed WAL: %v", err)
			}
			savedQuarantine, err := os.ReadFile(seedQPath)
			if err != nil {
				t.Fatalf("read seed quarantine: %v", err)
			}

			invalidCases := []struct {
				name    string
				payload []byte
			}{
				{name: "zero_bytes", payload: []byte{}},
				{name: "whitespace_only", payload: []byte("   \n\t  ")},
				{name: "top_level_null", payload: []byte("null")},
				{name: "empty_object", payload: []byte("{}")},
				{name: "null_entries", payload: []byte(`{"entries":null}`)},
				{name: "empty_entries_array", payload: []byte(`{"entries":[]}`)},
				{name: "null_entry_element", payload: []byte(`{"entries":[null]}`)},
				{
					name: "first_record_id_removed_only",
					payload: mutateQuarantineEntriesJSON(t, savedQuarantine, func(entries []map[string]any) {
						delete(entries[0], "id")
					}),
				},
				{
					name: "first_record_id_and_opkey_removed",
					payload: mutateQuarantineEntriesJSON(t, savedQuarantine, func(entries []map[string]any) {
						delete(entries[0], "id")
						delete(entries[0], "opKey")
					}),
				},
				{
					name: "first_record_duplicate_id",
					payload: mutateQuarantineEntriesJSON(t, savedQuarantine, func(entries []map[string]any) {
						entries[0]["id"] = entries[1]["id"]
						entries[0]["opKey"] = entries[1]["opKey"]
					}),
				},
				{
					name: "first_record_zero_delta",
					payload: mutateQuarantineEntriesJSON(t, savedQuarantine, func(entries []map[string]any) {
						entries[0]["delta"] = 0
					}),
				},
				{
					name: "first_record_table_mismatch",
					payload: mutateQuarantineEntriesJSON(t, savedQuarantine, func(entries []map[string]any) {
						entries[0]["table"] = "other-table"
					}),
				},
				{
					// Mixed-case top-level duplicate: "entries" has all 3, "Entries" has only first 2.
					name: "mixed_case_top_level_Entries_duplicate",
					payload: func() []byte {
						var parsed struct {
							Entries []json.RawMessage `json:"entries"`
						}
						if err := json.Unmarshal(savedQuarantine, &parsed); err != nil || len(parsed.Entries) != 3 {
							t.Fatalf("parse savedQuarantine: err=%v len=%d", err, len(parsed.Entries))
						}
						all3, _ := json.Marshal(parsed.Entries)
						first2, _ := json.Marshal(parsed.Entries[:2])
						return []byte(`{"entries":` + string(all3) + `,"Entries":` + string(first2) + `}`)
					}(),
				},
				{
					name: "unicode_escaped_top_level_Entries_duplicate",
					payload: func() []byte {
						var parsed struct {
							Entries []json.RawMessage `json:"entries"`
						}
						_ = json.Unmarshal(savedQuarantine, &parsed)
						all3, _ := json.Marshal(parsed.Entries)
						first2, _ := json.Marshal(parsed.Entries[:2])
						return []byte(`{"entries":` + string(all3) + `,"\u0045ntries":` + string(first2) + `}`)
					}(),
				},
				{
					name: "unicode_escaped_exact_entries_duplicate",
					payload: func() []byte {
						var parsed struct {
							Entries []json.RawMessage `json:"entries"`
						}
						_ = json.Unmarshal(savedQuarantine, &parsed)
						all3, _ := json.Marshal(parsed.Entries)
						first2, _ := json.Marshal(parsed.Entries[:2])
						return []byte(`{"entries":` + string(all3) + `,"\u0065ntries":` + string(first2) + `}`)
					}(),
				},
				{
					// Mixed-case entry-level duplicate: "id" and "ID" in the same record.
					name: "mixed_case_entry_level_ID_duplicate",
					payload: mutateQuarantineEntriesJSON(t, savedQuarantine, func(entries []map[string]any) {
						entries[0]["ID"] = entries[1]["id"]
					}),
				},
				{
					// Unknown top-level field named with secret marker must neither replay nor echo key name in SyncError/Err/FlushNow!
					name: "top_level_secret_unknown_field_redacted",
					payload: func() []byte {
						var parsed struct {
							Entries []json.RawMessage `json:"entries"`
						}
						_ = json.Unmarshal(savedQuarantine, &parsed)
						all3, _ := json.Marshal(parsed.Entries)
						return []byte(`{"entries":` + string(all3) + `,"crash-secret-session":1}`)
					}(),
				},
				{
					// Unknown entry-level field named with secret marker must neither replay nor echo key name in SyncError/Err/FlushNow!
					name: "entry_level_secret_unknown_field_redacted",
					payload: mutateQuarantineEntriesJSON(t, savedQuarantine, func(entries []map[string]any) {
						entries[0]["crash-secret-session"] = "private-token"
					}),
				},
				{
					// Type-mismatched entry value containing secret marker must not echo token in SyncError/Err/FlushNow!
					name: "entry_level_secret_type_error_redacted",
					payload: mutateQuarantineEntriesJSON(t, savedQuarantine, func(entries []map[string]any) {
						entries[0]["delta"] = "crash-secret-session"
					}),
				},
				{
					// Unicode SimpleFold variant: U+017F Latin small letter long s ("ſcope").
					name: "unicode_long_s_scope_variant",
					payload: mutateQuarantineEntriesJSON(t, savedQuarantine, func(entries []map[string]any) {
						entries[0]["\u017fcope"] = "sibling"
					}),
				},
				{
					// Unicode SimpleFold variant: U+212A Kelvin sign ("opKey").
					name: "unicode_kelvin_sign_opkey_variant",
					payload: mutateQuarantineEntriesJSON(t, savedQuarantine, func(entries []map[string]any) {
						entries[0]["op\u212aey"] = "op#forged"
					}),
				},
				{
					// Sole top-level key replaced with uppercase "ENTRIES".
					name: "sole_top_level_ENTRIES",
					payload: func() []byte {
						var parsed struct {
							Entries []json.RawMessage `json:"entries"`
						}
						_ = json.Unmarshal(savedQuarantine, &parsed)
						all3, _ := json.Marshal(parsed.Entries)
						return []byte(`{"ENTRIES":` + string(all3) + `}`)
					}(),
				},
				{
					// Trailing second JSON object appended after valid payload.
					name:    "trailing_second_json_object",
					payload: append(append([]byte(nil), savedQuarantine...), []byte(`{"entries":[]}`)...),
				},
				{
					// Nested object on legacy "attempts" field containing synthetic secret marker.
					name: "nested_object_on_attempts_with_secret",
					payload: mutateQuarantineEntriesJSON(t, savedQuarantine, func(entries []map[string]any) {
						entries[0]["attempts"] = map[string]any{"crash-secret-session": 1}
					}),
				},
			}

			canonicalEscapedQuarantine := func() []byte {
				var parsed struct {
					Entries []json.RawMessage `json:"entries"`
				}
				if err := json.Unmarshal(savedQuarantine, &parsed); err != nil {
					t.Fatal(err)
				}
				all3, err := json.Marshal(parsed.Entries)
				if err != nil {
					t.Fatal(err)
				}
				return []byte(`{"\u0065ntries":` + string(all3) + `}`)
			}()

			for idx, tc := range invalidCases {
				t.Run("invalid_"+tc.name, func(t *testing.T) {
					dir := t.TempDir()
					journalPath := filepath.Join(dir, "ledger.journal.json")
					qPath := ledger.QuarantineJournalPath(journalPath)

					if err := os.WriteFile(journalPath, savedWAL, 0o600); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(qPath, tc.payload, 0o600); err != nil {
						t.Fatal(err)
					}

					seedCounter.txCalls.Store(0)
					cfg := config.DefaultConfig()
					cfg.Scopes["sibling"] = cfg.Scopes["default"]
					cfg.State.Backend = "dynamodb"
					cfg.State.Table = "review"
					cfg.State.JournalPath = journalPath
					cfg.State.FlushIntervalMS = mode.flushMS

					// 1. Open at +86,370s (30s backward clock step): must reject invalid quarantine payload all-or-nothing,
					// attempt 0 DynamoDB transactions, accept 0 partial quarantine entries, and retain all 3 WAL records.
					now := skewedRebootTime
					mBroken := ledger.NewWithDynamo(cfg, seedClient, func() time.Time { return now })
					if tx := seedCounter.txCalls.Load(); tx != 0 {
						_ = mBroken.Close()
						t.Fatalf("case=%s: expected 0 startup DynamoDB transactions, got %d", tc.name, tx)
					}
					if gotQ := mBroken.QuarantinedAdjustments(); gotQ != 0 {
						_ = mBroken.Close()
						t.Fatalf("case=%s: expected 0 accepted quarantine entries on invalid payload, got %d", tc.name, gotQ)
					}
					for _, row := range mBroken.Snapshot() {
						if row.SyncError == "" {
							_ = mBroken.Close()
							t.Fatalf("case=%s: expected storage error on scope %s", tc.name, row.Scope)
						}
						if strings.Contains(row.SyncError, dir) || strings.Contains(row.SyncError, "crash-secret-session") {
							_ = mBroken.Close()
							t.Fatalf("case=%s: scope %s SyncError leaked path or secret marker: %q", tc.name, row.Scope, row.SyncError)
						}
					}
					if bErr := mBroken.Err(); bErr == nil {
						_ = mBroken.Close()
						t.Fatalf("case=%s: expected Err() to surface quarantine storage error", tc.name)
					} else if strings.Contains(bErr.Error(), dir) || strings.Contains(bErr.Error(), "crash-secret-session") {
						_ = mBroken.Close()
						t.Fatalf("case=%s: Err() leaked path or secret marker: %v", tc.name, bErr)
					}

					// Advance to +86,400s and call FlushNow while still invalid: must NOT overwrite broken .quarantine.json!
					now = expiredTime
					if fErr := mBroken.FlushNow(ctx); fErr == nil {
						_ = mBroken.Close()
						t.Fatalf("case=%s: expected FlushNow to report storage error", tc.name)
					} else if strings.Contains(fErr.Error(), dir) || strings.Contains(fErr.Error(), "crash-secret-session") {
						_ = mBroken.Close()
						t.Fatalf("case=%s: FlushNow() leaked path or secret marker: %v", tc.name, fErr)
					}
					_ = mBroken.Close()

					if tx := seedCounter.txCalls.Load(); tx != 0 {
						t.Fatalf("case=%s: expected 0 DynamoDB transactions across FlushNow and Close(), got %d", tc.name, tx)
					}
					if got := countJournalEntriesOnDisk(t, journalPath); got != 3 {
						t.Fatalf("case=%s: expected all 3 active WAL entries retained after Close(), got %d", tc.name, got)
					}
					afterQ, err := os.ReadFile(qPath)
					if err != nil {
						t.Fatalf("case=%s: read quarantine file after Close(): %v", tc.name, err)
					}
					if !bytes.Equal(afterQ, tc.payload) {
						t.Fatalf("case=%s: invalid quarantine file was unexpectedly rewritten", tc.name)
					}

					// 2. Restore valid quarantine file (alternating raw "entries" and escaped "\u0065ntries") and reopen at +86,370s!
					restoredPayload := savedQuarantine
					if idx%2 == 1 {
						restoredPayload = canonicalEscapedQuarantine
					}
					if err := os.WriteFile(qPath, restoredPayload, 0o600); err != nil {
						t.Fatal(err)
					}
					mRestored := ledger.NewWithDynamo(cfg, seedClient, func() time.Time { return skewedRebootTime })
					if tx := seedCounter.txCalls.Load(); tx != 0 {
						_ = mRestored.Close()
						t.Fatalf("case=%s: expected 0 DynamoDB transactions after restoring quarantine, got %d", tc.name, tx)
					}
					if gotQ := mRestored.QuarantinedAdjustments(); gotQ != 3 {
						_ = mRestored.Close()
						t.Fatalf("case=%s: expected 3 quarantined adjustments after repair, got %d", tc.name, gotQ)
					}
					_ = mRestored.Close()

					if _, err := os.Stat(journalPath); !errors.Is(err, os.ErrNotExist) {
						t.Fatalf("case=%s: expected active WAL overlap cleaned after repair, stat err=%v", tc.name, err)
					}
				})
			}

			t.Run("valid_legacy_quarantine_records_accepted_and_clean_overlap", func(t *testing.T) {
				dir := t.TempDir()
				journalPath := filepath.Join(dir, "ledger.journal.json")
				qPath := ledger.QuarantineJournalPath(journalPath)

				legacyQuarantine := mutateQuarantineEntriesJSON(t, savedQuarantine, func(entries []map[string]any) {
					for _, e := range entries {
						delete(e, "opKey")
						delete(e, "scope")
						delete(e, "windowKind")
						delete(e, "windowBucket")
						delete(e, "table")
						delete(e, "seq")
					}
				})
				if err := os.WriteFile(journalPath, savedWAL, 0o600); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(qPath, legacyQuarantine, 0o600); err != nil {
					t.Fatal(err)
				}

				seedCounter.txCalls.Store(0)
				cfg := config.DefaultConfig()
				cfg.Scopes["sibling"] = cfg.Scopes["default"]
				cfg.State.Backend = "dynamodb"
				cfg.State.Table = "review"
				cfg.State.JournalPath = journalPath
				cfg.State.FlushIntervalMS = mode.flushMS

				mLegacy := ledger.NewWithDynamo(cfg, seedClient, func() time.Time { return skewedRebootTime })
				if tx := seedCounter.txCalls.Load(); tx != 0 {
					_ = mLegacy.Close()
					t.Fatalf("expected 0 DynamoDB transactions with valid legacy quarantine file, got %d", tx)
				}
				if gotQ := mLegacy.QuarantinedAdjustments(); gotQ != 3 {
					_ = mLegacy.Close()
					t.Fatalf("expected 3 legacy quarantined adjustments, got %d", gotQ)
				}
				for _, row := range mLegacy.Snapshot() {
					if row.Scope == "default" && !strings.Contains(row.SyncError, "3 unresolved") {
						_ = mLegacy.Close()
						t.Fatalf("expected default scope to report 3 unresolved entries from legacy quarantine, got %q", row.SyncError)
					}
					if row.Scope == "sibling" && row.SyncError != "" {
						_ = mLegacy.Close()
						t.Fatalf("expected sibling scope SyncError to remain clear on valid legacy quarantine, got %q", row.SyncError)
					}
				}
				_ = mLegacy.Close()

				if _, err := os.Stat(journalPath); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("expected active WAL overlap cleaned against legacy quarantine records, stat err=%v", err)
				}
			})
		})
	}
}

// FuzzJournalPayloadValidatorNeverEchoesOrPanics fuzzes decodeAndValidateJournalBytes across
// arbitrary and canary-injected JSON inputs, ensuring it never panics, never accepts empty payloads,
// and never echoes input canary strings in validation error messages.
func FuzzJournalPayloadValidatorNeverEchoesOrPanics(f *testing.F) {
	const canary = "fuzz-canary-secret-94817"
	f.Add([]byte(``))
	f.Add([]byte(`{}`))
	f.Add([]byte(`{"entries":[]}`))
	f.Add([]byte(`{"entries":[{"id":"op1","pk":"default|h|2026-01-01T00","delta":27}]}`))
	f.Add([]byte(`{"\u0065ntries":[{"id":"op1","opKey":"op#op1","scope":"default","windowKind":"s","pk":"default|s|` + canary + `","delta":27}]}`))
	f.Add([]byte(`{"entries":[{"id":"op1","pk":"default|s|x","delta":1,"` + canary + `":1}]}`))
	f.Add([]byte(`{"entries":[{"id":"op1","pk":"default|s|x","delta":"` + canary + `"}]}`))

	f.Fuzz(func(t *testing.T, raw []byte) {
		n, err := ledger.ValidateJournalPayloadForTest(raw)
		if err != nil {
			if strings.Contains(err.Error(), canary) {
				t.Fatalf("validator error echoed canary token: %v", err)
			}
		} else if n <= 0 {
			t.Fatalf("validator accepted payload with %d entries", n)
		}

		// Also splice the canary token into the fuzzed payload and verify any resulting error never echoes it.
		mid := len(raw) / 2
		spliced := make([]byte, 0, len(raw)+len(canary)+2)
		spliced = append(spliced, raw[:mid]...)
		spliced = append(spliced, '"')
		spliced = append(spliced, canary...)
		spliced = append(spliced, '"')
		spliced = append(spliced, raw[mid:]...)
		if _, sErr := ledger.ValidateJournalPayloadForTest(spliced); sErr != nil {
			if strings.Contains(sErr.Error(), canary) {
				t.Fatalf("validator error echoed spliced canary token: %v", sErr)
			}
		}
	})
}
