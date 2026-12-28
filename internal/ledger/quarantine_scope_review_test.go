package ledger_test

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"
)

func TestQuarantineScopeReview(t *testing.T) {
	cfg := config.DefaultConfig()
	cfg.Scopes["sibling"] = cfg.Scopes["default"]
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "review"
	cfg.State.JournalPath = t.TempDir() + "/review-journal"
	cfg.State.FlushIntervalMS = 60000
	p := ledger.QuarantineJournalPath(cfg.State.JournalPath)
	raw := []byte(`{"entries":[{"id":"synthetic-op","opKey":"op#synthetic-op","table":"review","scope":"default","pk":"default|s|synthetic-session","windowKind":"s","delta":27,"quarantinedAtUnix":1700000000}]}`)
	if err := os.WriteFile(p, raw, 0600); err != nil {
		t.Fatal(err)
	}
	m := ledger.NewWithDynamo(cfg, newWireSDKClient(newRetryWire("none")), func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
	defer m.Close()
	if m.QuarantinedAdjustments() != 1 {
		t.Fatal("missing aggregate alert")
	}
	rows := m.Snapshot()
	if len(rows) != 2 {
		t.Fatal("missing scope")
	}
	for _, row := range rows {
		if row.Scope == "default" && row.SyncError == "" {
			t.Error("affected scope has no warning")
		}
		if row.Scope == "sibling" && row.SyncError != "" {
			t.Error("unaffected sibling incorrectly marked")
		}
		if strings.Contains(row.SyncError, "synthetic-session") || strings.Contains(row.SyncError, "synthetic-op") || strings.Contains(row.SyncError, p) {
			t.Errorf("%s status includes private reconciliation details", row.Scope)
		}
	}
}

func TestQuarantineScopeMultiEntryOrdersStorageErrorsAndLogRedaction(t *testing.T) {
	t.Run("multi_scope_multi_entry_order_invariance_and_legacy_scope_fallback", func(t *testing.T) {
		e1 := `{"id":"op-def-1","table":"review","pk":"default|s|secret-sess-alpha","delta":31,"quarantinedAtUnix":1700000001}`
		e2 := `{"id":"op-def-2","opKey":"op#op-def-2","table":"review","scope":"default","pk":"default|h|2026-01-01T00","windowKind":"h","delta":42,"quarantinedAtUnix":1700000002}`
		e3 := `{"id":"op-sib-1","opKey":"op#op-sib-1","table":"review","scope":"sibling","pk":"sibling|s|secret-sess-beta","windowKind":"s","delta":53,"quarantinedAtUnix":1700000003}`

		orders := [][]string{
			{e1, e2, e3},
			{e3, e2, e1},
			{e2, e3, e1},
		}
		var firstDefaultErr, firstSiblingErr string
		for idx, ord := range orders {
			cfg := config.DefaultConfig()
			cfg.Scopes["sibling"] = cfg.Scopes["default"]
			cfg.Scopes["clean"] = cfg.Scopes["default"]
			cfg.State.Backend = "dynamodb"
			cfg.State.Table = "review"
			cfg.State.JournalPath = t.TempDir() + "/review-journal"
			cfg.State.FlushIntervalMS = 60000

			qPath := ledger.QuarantineJournalPath(cfg.State.JournalPath)
			payload := `{"entries":[` + strings.Join(ord, ",") + `]}`
			if err := os.WriteFile(qPath, []byte(payload), 0o600); err != nil {
				t.Fatal(err)
			}

			m := ledger.NewWithDynamo(cfg, newWireSDKClient(newRetryWire("none")), func() time.Time {
				return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
			})
			if m.QuarantinedAdjustments() != 3 {
				_ = m.Close()
				t.Fatalf("order %d: expected 3 quarantined adjustments, got %d", idx, m.QuarantinedAdjustments())
			}
			byScope := make(map[string]string)
			for _, row := range m.Snapshot() {
				byScope[row.Scope] = row.SyncError
				for _, secret := range []string{"secret-sess-alpha", "secret-sess-beta", "op-def-1", "op-def-2", "op-sib-1", qPath, "31", "42", "53"} {
					if strings.Contains(row.SyncError, secret) {
						_ = m.Close()
						t.Fatalf("order %d scope %s leaked secret %q in SyncError %q", idx, row.Scope, secret, row.SyncError)
					}
				}
			}
			_ = m.Close()

			if !strings.Contains(byScope["default"], "2 unresolved") {
				t.Fatalf("order %d: expected default scope to report 2 unresolved entries, got %q", idx, byScope["default"])
			}
			if !strings.Contains(byScope["sibling"], "1 unresolved") {
				t.Fatalf("order %d: expected sibling scope to report 1 unresolved entry, got %q", idx, byScope["sibling"])
			}
			if byScope["clean"] != "" {
				t.Fatalf("order %d: expected unaffected clean scope to have empty SyncError, got %q", idx, byScope["clean"])
			}
			if idx == 0 {
				firstDefaultErr = byScope["default"]
				firstSiblingErr = byScope["sibling"]
			} else if byScope["default"] != firstDefaultErr || byScope["sibling"] != firstSiblingErr {
				t.Fatalf("order %d produced non-deterministic SyncError: got (%q, %q) vs (%q, %q)",
					idx, byScope["default"], byScope["sibling"], firstDefaultErr, firstSiblingErr)
			}
		}
	})

	t.Run("unscoped_storage_error_and_log_session_redaction", func(t *testing.T) {
		var logBuf bytes.Buffer
		prevLogger := slog.Default()
		slog.SetDefault(slog.New(slog.NewTextHandler(&logBuf, nil)))
		defer slog.SetDefault(prevLogger)

		d := &reviewTransport{retryWire: newRetryWire("none")}
		client := dynamodb.New(dynamodb.Options{
			HTTPClient:  d,
			Region:      "us-east-1",
			Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
			Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
		})
		dir := t.TempDir()
		cfg := config.DefaultConfig()
		cfg.Scopes["sibling"] = cfg.Scopes["default"]
		cfg.State.Backend = "dynamodb"
		cfg.State.Table = "review"
		cfg.State.JournalPath = dir + "/review-journal"
		cfg.State.FlushIntervalMS = 60000

		baseTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		m1 := ledger.NewWithDynamo(cfg, client, func() time.Time { return baseTime })
		ctx := context.Background()
		secretSess := "private-session-token-xyz987"
		tk, rej := m1.Reserve(ctx, ledger.ReserveRequest{
			Scope:          "default",
			SessionID:      secretSess,
			ReservedMicros: 29,
			Limits:         ledger.Limits{SessionMicros: 100},
		})
		if rej != nil || tk == nil {
			t.Fatalf("reserve failed: %v", rej)
		}
		if err := tk.Commit(29, 0); err != nil {
			t.Fatal(err)
		}
		d.blockTx.Store(true)
		_ = m1.Close()
		d.blockTx.Store(false)

		// 1. Block quarantine output with a directory at QuarantineJournalPath: unscoped storage error surfaces on both scopes without path leak!
		qPath := ledger.QuarantineJournalPath(cfg.State.JournalPath)
		if err := os.MkdirAll(qPath, 0o700); err != nil {
			t.Fatal(err)
		}
		expiredTime := baseTime.Add(86400 * time.Second)
		m2 := ledger.NewWithDynamo(cfg, client, func() time.Time { return expiredTime })
		for _, row := range m2.Snapshot() {
			if row.SyncError == "" {
				_ = m2.Close()
				t.Fatalf("expected unscoped quarantine storage error on scope %s", row.Scope)
			}
			if strings.Contains(row.SyncError, dir) || strings.Contains(row.SyncError, secretSess) {
				_ = m2.Close()
				t.Fatalf("scope %s leaked path or session in storage error: %q", row.Scope, row.SyncError)
			}
		}

		// 2. Remove directory obstruction and flush: WAL records move cleanly to 0600 .quarantine.json, sibling SyncError clears, and logs omit session/path!
		if err := os.Remove(qPath); err != nil {
			_ = m2.Close()
			t.Fatal(err)
		}
		_ = m2.FlushNow(ctx)
		if m2.QuarantinedAdjustments() != 3 {
			_ = m2.Close()
			t.Fatalf("expected 3 quarantined entries after removing obstruction, got %d", m2.QuarantinedAdjustments())
		}
		for _, row := range m2.Snapshot() {
			if row.Scope == "default" && !strings.Contains(row.SyncError, "3 unresolved") {
				_ = m2.Close()
				t.Fatalf("expected default scope to report 3 unresolved entries, got %q", row.SyncError)
			}
			if row.Scope == "sibling" && row.SyncError != "" {
				_ = m2.Close()
				t.Fatalf("expected sibling scope SyncError to clear once storage obstruction resolved, got %q", row.SyncError)
			}
		}

		// Also trigger a mixed-version session conflict on secretSess and verify logs still redact secretSess!
		tkLive, rej := m2.Reserve(ctx, ledger.ReserveRequest{
			Scope:          "default",
			SessionID:      secretSess,
			ReservedMicros: 25,
			Limits:         ledger.Limits{SessionMicros: 100},
		})
		if rej != nil || tkLive == nil {
			_ = m2.Close()
			t.Fatalf("live reserve failed: %v", rej)
		}
		_ = tkLive.Commit(25, 0)
		if err := m2.FlushNow(ctx); err != nil {
			_ = m2.Close()
			t.Fatal(err)
		}
		d.mu.Lock()
		d.rows["default|s|"+secretSess] = 5
		d.mu.Unlock()
		if err := m2.FlushNow(ctx); err != nil {
			_ = m2.Close()
			t.Fatal(err)
		}
		_ = m2.Close()

		logs := logBuf.String()
		if strings.Contains(logs, secretSess) || strings.Contains(logs, qPath) {
			t.Fatalf("logs leaked private session ID or host quarantine path:\n%s", logs)
		}
		// Meanwhile, the restricted 0600 quarantine file DOES preserve the full raw session key for authorized local reconciliation.
		qRaw, err := os.ReadFile(qPath)
		if err != nil {
			t.Fatal(err)
		}
		var qCheck struct {
			Entries []map[string]any `json:"entries"`
		}
		if err := json.Unmarshal(qRaw, &qCheck); err != nil || len(qCheck.Entries) != 3 {
			t.Fatalf("expected 3 entries in 0600 quarantine file, err=%v", err)
		}
		if !strings.Contains(string(qRaw), secretSess) {
			t.Fatalf("expected restricted 0600 quarantine file to retain full forensic session key")
		}
	})
}
