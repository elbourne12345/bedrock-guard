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
