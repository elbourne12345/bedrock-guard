package ledger_test

import (
	"context"
	"encoding/json"
	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
	"os"
	"testing"
	"time"
)

func TestSessionReplayFollowup(t *testing.T) {
	for _, mode := range []string{"current", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			d := &reviewTransport{retryWire: newRetryWire("none")}
			client := dynamodb.New(dynamodb.Options{HTTPClient: d, Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""), Retryer: retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond)})
			cfg := config.DefaultConfig()
			cfg.State.Backend = "dynamodb"
			cfg.State.Table = "review"
			cfg.State.JournalPath = t.TempDir() + "/journal"
			cfg.State.FlushIntervalMS = 60000
			start := func(day int) *ledger.MemoryLedger {
				return ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 12, 31, 23+(day-31), 0, 0, 0, time.UTC) })
			}
			m := start(31)
			ctx := context.Background()
			id := "team|h|2026-12-31T23|d|2026-12-31|s|opaque"
			req := ledger.ReserveRequest{Scope: "default", SessionID: id, ReservedMicros: 27, Limits: ledger.Limits{SessionMicros: 100}}
			tk, r := m.Reserve(ctx, req)
			if r != nil {
				t.Fatal(r)
			}
			if err := tk.Commit(27, 0); err != nil {
				t.Fatal(err)
			}
			d.blockTx.Store(true)
			if m.Close() == nil {
				t.Fatal("missing outage")
			}
			if mode == "legacy" {
				raw, e := os.ReadFile(cfg.State.JournalPath)
				if e != nil {
					t.Fatal(e)
				}
				var data struct {
					Entries []map[string]json.RawMessage `json:"entries"`
				}
				if e = json.Unmarshal(raw, &data); e != nil {
					t.Fatal(e)
				}
				if len(data.Entries) != 3 {
					t.Fatal(len(data.Entries))
				}
				for _, entry := range data.Entries {
					delete(entry, "windowKind")
					delete(entry, "windowBucket")
					delete(entry, "scope")
				}
				raw, e = json.Marshal(data)
				if e != nil {
					t.Fatal(e)
				}
				if e = os.WriteFile(cfg.State.JournalPath, raw, 0600); e != nil {
					t.Fatal(e)
				}
			}
			d.blockTx.Store(false)
			next := start(32)
			defer next.Close()
			if e := next.FlushNow(ctx); e != nil {
				t.Fatal(e)
			}
			d.mu.Lock()
			for _, key := range []string{"default|s|" + id, "default|h|2026-12-31T23", "default|d|2026-12-31"} {
				if d.rows[key] != 27 {
					t.Errorf("bad row %s %d", key, d.rows[key])
				}
			}
			d.rows["default|s|"+id] = 7
			d.mu.Unlock()
			if e := next.FlushNow(ctx); e != nil {
				t.Fatal(e)
			}
			if next.ActiveMixedVersionConflictKeys() != 1 {
				t.Error("missing active session")
			}
			req.ReservedMicros = 90
			if _, r := next.Reserve(ctx, req); r == nil {
				t.Error("missed floor")
			}
			s := next.Snapshot()[0]
			if s.HourlySpentUSD != 0 || s.DailySpentUSD != 0 {
				t.Error("contaminated rollover", s)
			}
		})
	}
}

func TestSessionReplayHorizonBoundary(t *testing.T) {
	baseTime := time.Date(2026, 12, 31, 23, 0, 0, 0, time.UTC)
	for _, mode := range []string{"current", "legacy"} {
		for _, ageSec := range []int{86399, 86400, 86401} {
			t.Run(mode, func(t *testing.T) {
				d := &reviewTransport{retryWire: newRetryWire("none")}
				client := dynamodb.New(dynamodb.Options{
					HTTPClient:  d,
					Region:      "us-east-1",
					Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
					Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
				})
				cfg := config.DefaultConfig()
				cfg.State.Backend = "dynamodb"
				cfg.State.Table = "review"
				cfg.State.JournalPath = t.TempDir() + "/journal"
				cfg.State.FlushIntervalMS = 60000

				m := ledger.NewWithDynamo(cfg, client, func() time.Time { return baseTime })
				ctx := context.Background()
				id := "team|h|2026-12-31T23|d|2026-12-31|s|opaque"
				req := ledger.ReserveRequest{
					Scope:          "default",
					SessionID:      id,
					ReservedMicros: 27,
					Limits:         ledger.Limits{SessionMicros: 100},
				}
				tk, r := m.Reserve(ctx, req)
				if r != nil {
					t.Fatal(r)
				}
				if err := tk.Commit(27, 0); err != nil {
					t.Fatal(err)
				}
				d.blockTx.Store(true)
				if m.Close() == nil {
					t.Fatal("missing outage")
				}
				if mode == "legacy" {
					raw, e := os.ReadFile(cfg.State.JournalPath)
					if e != nil {
						t.Fatal(e)
					}
					var data struct {
						Entries []map[string]json.RawMessage `json:"entries"`
					}
					if e = json.Unmarshal(raw, &data); e != nil {
						t.Fatal(e)
					}
					for _, entry := range data.Entries {
						delete(entry, "windowKind")
						delete(entry, "windowBucket")
						delete(entry, "scope")
					}
					raw, e = json.Marshal(data)
					if e != nil {
						t.Fatal(e)
					}
					if e = os.WriteFile(cfg.State.JournalPath, raw, 0600); e != nil {
						t.Fatal(e)
					}
				}

				d.blockTx.Store(false)
				restartTime := baseTime.Add(time.Duration(ageSec) * time.Second)
				next := ledger.NewWithDynamo(cfg, client, func() time.Time { return restartTime })
				defer next.Close()

				wantSpent := int64(27)
				if ageSec >= 86400 {
					wantSpent = 0
				}
				d.mu.Lock()
				for _, key := range []string{"default|s|" + id, "default|h|2026-12-31T23", "default|d|2026-12-31"} {
					if got := d.rows[key]; got != wantSpent {
						t.Errorf("mode=%s age=%ds key=%s: got %d want %d", mode, ageSec, key, got, wantSpent)
					}
				}
				d.mu.Unlock()
			})
		}
	}
}

func TestReplayStatusReview(t *testing.T) {
	baseTime := time.Date(2026, 12, 31, 23, 0, 0, 0, time.UTC)
	for _, mode := range []string{"current", "legacy"} {
		for _, ageSec := range []int{86399, 86400, 86401} {
			t.Run(mode, func(t *testing.T) {
				d := &reviewTransport{retryWire: newRetryWire("none")}
				client := dynamodb.New(dynamodb.Options{
					HTTPClient:  d,
					Region:      "us-east-1",
					Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
					Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
				})
				dir := t.TempDir()
				cfg := config.DefaultConfig()
				cfg.State.Backend = "dynamodb"
				cfg.State.Table = "review"
				cfg.State.JournalPath = dir + "/journal"
				cfg.State.FlushIntervalMS = 60000

				m := ledger.NewWithDynamo(cfg, client, func() time.Time { return baseTime })
				ctx := context.Background()
				id := "team|h|2026-12-31T23|d|2026-12-31|s|opaque"
				req := ledger.ReserveRequest{
					Scope:          "default",
					SessionID:      id,
					ReservedMicros: 27,
					Limits:         ledger.Limits{SessionMicros: 100},
				}
				tk, r := m.Reserve(ctx, req)
				if r != nil {
					t.Fatal(r)
				}
				if err := tk.Commit(27, 0); err != nil {
					t.Fatal(err)
				}
				d.blockTx.Store(true)
				if m.Close() == nil {
					t.Fatal("missing outage")
				}
				if mode == "legacy" {
					raw, e := os.ReadFile(cfg.State.JournalPath)
					if e != nil {
						t.Fatal(e)
					}
					var data struct {
						Entries []map[string]json.RawMessage `json:"entries"`
					}
					if e = json.Unmarshal(raw, &data); e != nil {
						t.Fatal(e)
					}
					for _, entry := range data.Entries {
						delete(entry, "windowKind")
						delete(entry, "windowBucket")
						delete(entry, "scope")
						delete(entry, "opKey")
					}
					raw, e = json.Marshal(data)
					if e != nil {
						t.Fatal(e)
					}
					if e = os.WriteFile(cfg.State.JournalPath, raw, 0o600); e != nil {
						t.Fatal(e)
					}
				}

				d.blockTx.Store(false)
				restartTime := baseTime.Add(time.Duration(ageSec) * time.Second)
				next := ledger.NewWithDynamo(cfg, client, func() time.Time { return restartTime })

				qPath := ledger.QuarantineJournalPath(cfg.State.JournalPath)
				expectedKeys := []string{"default|s|" + id, "default|h|2026-12-31T23", "default|d|2026-12-31"}
				if ageSec < 86400 {
					defer next.Close()
					d.mu.Lock()
					for _, key := range expectedKeys {
						if got := d.rows[key]; got != 27 {
							t.Errorf("mode=%s age=%ds key=%s: got %d want 27", mode, ageSec, key, got)
						}
					}
					d.mu.Unlock()
					if syncErr := next.Snapshot()[0].SyncError; syncErr != "" {
						t.Errorf("unexpected syncError below cutoff: %q", syncErr)
					}
					if next.QuarantinedAdjustments() != 0 {
						t.Errorf("unexpected quarantined count below cutoff: %d", next.QuarantinedAdjustments())
					}
					if _, err := os.Stat(cfg.State.JournalPath); !os.IsNotExist(err) {
						t.Errorf("expected active journal removed after replay, got err=%v", err)
					}
					if _, err := os.Stat(qPath); !os.IsNotExist(err) {
						t.Errorf("expected no quarantine file below cutoff, got err=%v", err)
					}
					return
				}

				// Ages >= 86400: 0 automatic charges, non-empty SyncError, and 0600 .quarantine.json evidence preserved!
				d.mu.Lock()
				for _, key := range expectedKeys {
					if got := d.rows[key]; got != 0 {
						t.Errorf("mode=%s age=%ds key=%s: got %d want 0", mode, ageSec, key, got)
					}
				}
				d.mu.Unlock()

				syncErr1 := next.Snapshot()[0].SyncError
				if syncErr1 == "" {
					t.Fatalf("mode=%s age=%ds: expected non-empty SyncError on first expired startup", mode, ageSec)
				}
				if got := next.QuarantinedAdjustments(); got != 3 {
					t.Fatalf("mode=%s age=%ds: expected 3 quarantined adjustments on first startup, got %d", mode, ageSec, got)
				}
				if _, err := os.Stat(cfg.State.JournalPath); !os.IsNotExist(err) {
					t.Fatalf("expected active replay journal drained into quarantine file, got err=%v", err)
				}
				dirEntries, err := os.ReadDir(dir)
				if err != nil || len(dirEntries) != 1 {
					t.Fatalf("expected durable quarantine file preserved in journal dir, got entries=%d err=%v", len(dirEntries), err)
				}
				qInfo, err := os.Stat(qPath)
				if err != nil {
					t.Fatalf("expected quarantine file at %s, got err=%v", qPath, err)
				}
				if qInfo.Mode().Perm() != 0o600 {
					t.Fatalf("expected 0600 quarantine file mode, got %o", qInfo.Mode().Perm())
				}
				qRaw, err := os.ReadFile(qPath)
				if err != nil {
					t.Fatal(err)
				}
				var qPayload struct {
					Entries []struct {
						ID                string `json:"id"`
						OpKey             string `json:"opKey"`
						PK                string `json:"pk"`
						Delta             int64  `json:"delta"`
						QuarantinedAtUnix int64  `json:"quarantinedAtUnix"`
					} `json:"entries"`
				}
				if err := json.Unmarshal(qRaw, &qPayload); err != nil {
					t.Fatal(err)
				}
				if len(qPayload.Entries) != 3 {
					t.Fatalf("expected 3 forensic entries in quarantine file, got %d", len(qPayload.Entries))
				}
				seenPKs := make(map[string]bool, 3)
				for _, qe := range qPayload.Entries {
					if qe.ID == "" || qe.OpKey != "op#"+qe.ID || qe.Delta != 27 || qe.QuarantinedAtUnix <= 0 {
						t.Fatalf("incomplete quarantine forensic record: %+v", qe)
					}
					seenPKs[qe.PK] = true
				}
				for _, key := range expectedKeys {
					if !seenPKs[key] {
						t.Fatalf("missing key %s in quarantine file", key)
					}
				}

				// Close next and reopen 1 minute later against the SAME table and directory:
				// SyncError, Err(), and QuarantinedAdjustments() MUST remain visible across restarts!
				_ = next.Close()
				reopened := ledger.NewWithDynamo(cfg, client, func() time.Time { return restartTime.Add(time.Minute) })
				defer reopened.Close()

				syncErr2 := reopened.Snapshot()[0].SyncError
				if syncErr2 == "" {
					t.Fatalf("mode=%s age=%ds: SyncError disappeared after second restart!", mode, ageSec)
				}
				if got := reopened.QuarantinedAdjustments(); got != 3 {
					t.Fatalf("mode=%s age=%ds: expected 3 unresolved quarantined adjustments after restart, got %d", mode, ageSec, got)
				}
				if reopened.Err() == nil {
					t.Fatalf("mode=%s age=%ds: expected reopened.Err() to surface unresolved quarantine error", mode, ageSec)
				}

				// Once an operator reconciles DynamoDB and archives/removes the quarantine file, FlushNow clears the alert live.
				if err := os.Remove(qPath); err != nil {
					t.Fatal(err)
				}
				if err := reopened.FlushNow(ctx); err != nil {
					t.Fatal(err)
				}
				if reopened.QuarantinedAdjustments() != 0 || reopened.Snapshot()[0].SyncError != "" {
					t.Fatalf("expected quarantine count and SyncError to clear after removing reconciled quarantine file, got count=%d err=%q",
						reopened.QuarantinedAdjustments(), reopened.Snapshot()[0].SyncError)
				}
			})
		}
	}
}
