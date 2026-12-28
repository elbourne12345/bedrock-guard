package ledger_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
)

// retryWire exercises the real AWS Go SDK v2 DynamoDB client and standard retry loop over an in-memory
// HTTP transport without contacting AWS, injecting post-commit HTTP 500 ambiguous write outcomes.
type retryWire struct {
	mu      sync.Mutex
	phase   string
	fired   bool
	rows    map[string]int64
	revs    map[string]int64
	epochs  map[string]string
	ops     map[string]bool
	opKinds map[string]string
}

type wireAttr struct {
	N  string   `json:"N,omitempty"`
	S  string   `json:"S,omitempty"`
	SS []string `json:"SS,omitempty"`
}

func newRetryWire(phase string) *retryWire {
	return &retryWire{
		phase:   phase,
		rows:    make(map[string]int64),
		revs:    make(map[string]int64),
		epochs:  make(map[string]string),
		ops:     make(map[string]bool),
		opKinds: make(map[string]string),
	}
}

func (d *retryWire) bucketJSONLocked(k string) string {
	ep := d.epochs[k]
	rev := d.revs[k]
	if ep != "" && rev > 0 {
		return fmt.Sprintf(`{"pk":{"S":%q},"spent_micros":{"N":"%d"},"rev":{"N":"%d"},"epoch":{"S":%q}}`, k, d.rows[k], rev, ep)
	}
	if ep != "" {
		return fmt.Sprintf(`{"pk":{"S":%q},"spent_micros":{"N":"%d"},"epoch":{"S":%q}}`, k, d.rows[k], ep)
	}
	if rev > 0 {
		return fmt.Sprintf(`{"pk":{"S":%q},"spent_micros":{"N":"%d"},"rev":{"N":"%d"}}`, k, d.rows[k], rev)
	}
	return fmt.Sprintf(`{"pk":{"S":%q},"spent_micros":{"N":"%d"}}`, k, d.rows[k])
}

func (d *retryWire) Do(r *http.Request) (*http.Response, error) {
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()

	respond := func(code int, body string) (*http.Response, error) {
		return &http.Response{
			StatusCode: code,
			Header:     http.Header{"Content-Type": {"application/x-amz-json-1.0"}},
			Body:       io.NopCloser(strings.NewReader(body)),
			Request:    r,
		}, nil
	}

	target := r.Header.Get("X-Amz-Target")
	switch {
	case strings.HasSuffix(target, ".GetItem"):
		var q struct {
			Key map[string]wireAttr
		}
		if err := json.Unmarshal(bodyBytes, &q); err != nil {
			return nil, err
		}
		k := q.Key["pk"].S
		if strings.HasPrefix(k, "op#") {
			if d.ops[k] {
				if kind := d.opKinds[k]; kind != "" {
					return respond(200, fmt.Sprintf(`{"Item":{"pk":{"S":%q},"kind":{"S":%q}}}`, k, kind))
				}
				return respond(200, fmt.Sprintf(`{"Item":{"pk":{"S":%q}}}`, k))
			}
			return respond(200, `{}`)
		}
		if _, ok := d.rows[k]; !ok {
			return respond(200, `{}`)
		}
		return respond(200, `{"Item":`+d.bucketJSONLocked(k)+`}`)

	case strings.HasSuffix(target, ".TransactWriteItems"):
		var q struct {
			TransactItems []struct {
				Put *struct {
					Item                map[string]wireAttr
					ConditionExpression string
				}
				Update *struct {
					Key                       map[string]wireAttr
					ExpressionAttributeValues map[string]wireAttr
					ConditionExpression       string
				}
			}
		}
		if err := json.Unmarshal(bodyBytes, &q); err != nil {
			return nil, err
		}

		type reasonJSON struct {
			Code string          `json:"Code"`
			Item json.RawMessage `json:"Item,omitempty"`
		}
		reasons := make([]reasonJSON, len(q.TransactItems))
		anyFailed := false
		txPhase := "settle"

		for i, ti := range q.TransactItems {
			reasons[i] = reasonJSON{Code: "None"}
			if ti.Put != nil {
				opPK := ti.Put.Item["pk"].S
				if kind := ti.Put.Item["kind"].S; kind != "" {
					txPhase = kind
				}
				if strings.HasPrefix(opPK, "op#rb|") {
					txPhase = "rollback"
				}
				if ti.Put.ConditionExpression != "" && d.ops[opPK] {
					anyFailed = true
					reasons[i] = reasonJSON{Code: "ConditionalCheckFailed"}
				}
			} else if ti.Update != nil {
				k := ti.Update.Key["pk"].S
				v := ti.Update.ExpressionAttributeValues
				if maxAttr, hasMax := v[":max_prior"]; hasMax {
					maxPrior, e := strconv.ParseInt(maxAttr.N, 10, 64)
					if e != nil {
						return nil, e
					}
					if maxPrior > 1_000_000_000_000 {
						txPhase = "uncapped"
					}
					if cur, exists := d.rows[k]; exists && cur > maxPrior {
						anyFailed = true
						reasons[i] = reasonJSON{
							Code: "ConditionalCheckFailed",
							Item: json.RawMessage(d.bucketJSONLocked(k)),
						}
					}
				}
			}
		}

		if anyFailed {
			rawReasons, _ := json.Marshal(reasons)
			return respond(400, fmt.Sprintf(`{"__type":"com.amazonaws.dynamodb.v20120810#TransactionCanceledException","Message":"Transaction cancelled","CancellationReasons":%s}`, rawReasons))
		}

		// Commit transaction atomically.
		for _, ti := range q.TransactItems {
			if ti.Put != nil {
				opPK := ti.Put.Item["pk"].S
				d.ops[opPK] = true
				d.opKinds[opPK] = ti.Put.Item["kind"].S
			} else if ti.Update != nil {
				k := ti.Update.Key["pk"].S
				v := ti.Update.ExpressionAttributeValues
				delta, e := strconv.ParseInt(v[":d"].N, 10, 64)
				if e != nil {
					return nil, e
				}
				d.rows[k] += delta
				if revAttr, hasRev := v[":rev_inc"]; hasRev && revAttr.N != "" {
					if rInc, rErr := strconv.ParseInt(revAttr.N, 10, 64); rErr == nil {
						d.revs[k] += rInc
					}
				}
				if ep := v[":epoch"].S; ep != "" && d.epochs[k] == "" {
					d.epochs[k] = ep
				}
			}
		}

		if !d.fired && txPhase == d.phase {
			d.fired = true
			return respond(500, `{"__type":"InternalServerError","message":"after write"}`)
		}
		return respond(200, `{}`)
	}

	return respond(400, `{"__type":"UnknownOperationException"}`)
}

func newWireSDKClient(d *retryWire) *dynamodb.Client {
	return dynamodb.New(dynamodb.Options{
		HTTPClient:  d,
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
		Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
	})
}

func TestWireRetry(t *testing.T) {
	clock := func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }

	// 1. Core reserve (20) -> refund settle (7) phases under real AWS SDK retryer HTTP 500 post-commit fault
	for _, phase := range []string{"control", "reserve", "settle"} {
		t.Run(phase, func(t *testing.T) {
			d := newRetryWire(phase)
			client := newWireSDKClient(d)
			cfg := config.DefaultConfig()
			cfg.State.Table = "review"
			cfg.State.FlushIntervalMS = 0
			cfg.State.JournalPath = t.TempDir() + "/journal"
			m := ledger.NewWithDynamo(cfg, client, clock)
			defer m.Close()

			ticket := reviewStart(t, m)
			if err := ticket.Commit(7, 0); err != nil {
				t.Fatal(err)
			}
			if err := m.FlushNow(context.Background()); err != nil {
				t.Fatal(err)
			}
			d.mu.Lock()
			defer d.mu.Unlock()
			if phase != "control" && !d.fired {
				t.Fatal("missing fault")
			}
			if len(d.rows) != 2 {
				t.Fatal(d.rows)
			}
			for _, n := range d.rows {
				if n != 7 {
					t.Fatalf("expected both 7, got %v", d.rows)
				}
			}
		})
	}

	// 2. Reservation retry right AT the cap (80 already spent + 20 reserve == 100 cap):
	// Wire Attempt 1 commits 80 -> 100 then returns HTTP 500; SDK retry sees spent=100 > maxPrior(80),
	// which MUST be recognized as duplicate of the original succeeded reservation rather than a cap denial!
	t.Run("reserve_at_cap_not_falsely_denied", func(t *testing.T) {
		d := newRetryWire("none")
		client := newWireSDKClient(d)
		cfg := config.DefaultConfig()
		cfg.State.Table = "review"
		cfg.State.FlushIntervalMS = 0
		cfg.State.JournalPath = t.TempDir() + "/journal"
		m := ledger.NewWithDynamo(cfg, client, clock)
		defer m.Close()

		tk80, rej := m.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "default",
			ReservedMicros: 80,
			Limits:         ledger.Limits{HourlyMicros: 100, DailyMicros: 100},
		})
		if rej != nil {
			t.Fatalf("initial Reserve(80) failed: %v", rej)
		}
		if err := tk80.Commit(80, 0); err != nil {
			t.Fatal(err)
		}

		// Arm post-commit HTTP 500 fault on the cap-hitting Reserve(20)
		d.mu.Lock()
		d.phase = "reserve"
		d.fired = false
		d.mu.Unlock()

		tk20, rej20 := reviewReserve(m, 20)
		if rej20 != nil || tk20 == nil {
			t.Fatalf("expected duplicate wire retry at cap (80+20=100) to succeed as original outcome, got rejection: %v", rej20)
		}
		if err := tk20.Commit(20, 0); err != nil {
			t.Fatal(err)
		}
		d.mu.Lock()
		defer d.mu.Unlock()
		if !d.fired {
			t.Fatal("missing reserve_at_cap fault")
		}
		for _, n := range d.rows {
			if n != 100 {
				t.Fatalf("expected exact 100 at cap, got %v", d.rows)
			}
		}
	})

	// 3. Surcharge (20 -> 35), partial-window reservation rollback (-20), and uncapped tracking write under HTTP 500 wire retry
	t.Run("surcharge_rollback_and_uncapped_wire_retries", func(t *testing.T) {
		// 3a. Surcharge (20 -> 35)
		dSur := newRetryWire("settle")
		mSur := ledger.NewWithDynamo(config.Config{
			State: config.StateConfig{Backend: "dynamodb", Table: "review", FlushIntervalMS: 0, JournalPath: t.TempDir() + "/j1"},
		}, newWireSDKClient(dSur), clock)
		defer mSur.Close()

		tkSur := reviewStart(t, mSur)
		if err := tkSur.Commit(35, 0); err != nil {
			t.Fatal(err)
		}
		dSur.mu.Lock()
		if !dSur.fired || dSur.rows["default|h|2026-01-01T00"] != 35 || dSur.rows["default|d|2026-01-01"] != 35 {
			t.Fatalf("surcharge wire retry failed: fired=%v rows=%v", dSur.fired, dSur.rows)
		}
		dSur.mu.Unlock()

		// 3b. Partial-window rollback (hourly cap 100 admits +20, daily cap 15 rejects +20 -> compensating -20 rollback loses HTTP 500 response)
		dRB := newRetryWire("rollback")
		mRB := ledger.NewWithDynamo(config.Config{
			State: config.StateConfig{Backend: "dynamodb", Table: "review", FlushIntervalMS: 0, JournalPath: t.TempDir() + "/j2"},
		}, newWireSDKClient(dRB), clock)
		defer mRB.Close()

		_, rejRB := mRB.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "default",
			ReservedMicros: 20,
			Limits:         ledger.Limits{HourlyMicros: 100, DailyMicros: 15},
		})
		if rejRB == nil || rejRB.Window != "daily" {
			t.Fatalf("expected daily rejection, got %v", rejRB)
		}
		dRB.mu.Lock()
		if !dRB.fired || dRB.rows["default|h|2026-01-01T00"] != 0 {
			t.Fatalf("expected hourly balance rolled back exact once to 0 (not -20), fired=%v rows=%v", dRB.fired, dRB.rows)
		}
		dRB.mu.Unlock()

		// 3c. Uncapped tracking window write under HTTP 500 wire retry (HourlyMicros=100, DailyMicros=0 uncapped)
		dUnc := newRetryWire("uncapped")
		mUnc := ledger.NewWithDynamo(config.Config{
			State: config.StateConfig{Backend: "dynamodb", Table: "review", FlushIntervalMS: 0, JournalPath: t.TempDir() + "/j3"},
		}, newWireSDKClient(dUnc), clock)
		defer mUnc.Close()

		tkUnc, rejUnc := mUnc.Reserve(context.Background(), ledger.ReserveRequest{
			Scope:          "default",
			ReservedMicros: 20,
			Limits:         ledger.Limits{HourlyMicros: 100, DailyMicros: 0},
		})
		if rejUnc != nil {
			t.Fatalf("uncapped reserve failed: %v", rejUnc)
		}
		if err := tkUnc.Commit(7, 0); err != nil {
			t.Fatal(err)
		}
		dUnc.mu.Lock()
		if !dUnc.fired || dUnc.rows["default|h|2026-01-01T00"] != 7 || dUnc.rows["default|d|2026-01-01"] != 7 {
			t.Fatalf("uncapped wire retry failed: fired=%v rows=%v", dUnc.fired, dUnc.rows)
		}
		dUnc.mu.Unlock()
	})

	// 4. Bounded replay horizon: adjustments older than StrictReplayHorizon (24h) refuse stale replay before op#<id> 48h TTL expiry
	t.Run("bounded_replay_horizon_blocks_stale_post_expiry_replay", func(t *testing.T) {
		var nowUnix atomic.Int64
		nowUnix.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix())
		advClock := func() time.Time { return time.Unix(nowUnix.Load(), 0).UTC() }

		db := newMockDynamoTable()
		cfg := config.DefaultConfig()
		cfg.State.Backend = "dynamodb"
		cfg.State.Table = "review-horizon"
		cfg.State.FlushIntervalMS = 0
		cfg.State.JournalPath = t.TempDir() + "/journal"

		m1 := ledger.NewWithDynamo(cfg, db, advClock)
		tk := reviewStart(t, m1)
		db.setFailAdjustment(func(string) error { return errors.New("outage") })
		if err := tk.Commit(7, 0); err == nil {
			t.Fatal("expected outage error")
		}
		_ = m1.Close()

		// Advance clock past StrictReplayHorizon (25 hours > 24h replay horizon, well before 48h op# TTL)
		nowUnix.Add(int64((25 * time.Hour).Seconds()))
		db.setFailAdjustment(nil)

		m2 := ledger.NewWithDynamo(cfg, db, advClock)
		defer m2.Close()
		if !errors.Is(m2.Err(), ledger.ErrExpiredAdjustmentReplay) {
			t.Fatalf("expected ErrExpiredAdjustmentReplay on stale replay past horizon, got: %v", m2.Err())
		}
		// Balance stayed conservatively at 20 (never blindly applied -13 refund after op# dedup guard could expire)
		if db.balance("default|h|2026-01-01T00") != 20 {
			t.Fatalf("expected stale refund suppressed at 20, got %d", db.balance("default|h|2026-01-01T00"))
		}
	})
}

func BenchmarkStrictTransactReserveAndSettle(b *testing.B) {
	db := newMockDynamoTable()
	cfg := config.DefaultConfig()
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "bench-strict-tx"
	cfg.State.FlushIntervalMS = 0
	cfg.State.JournalPath = b.TempDir() + "/journal"
	clock := func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }

	m := ledger.NewWithDynamo(cfg, db, clock)
	defer m.Close()

	lims := ledger.Limits{HourlyMicros: 1_000_000_000_000, DailyMicros: 1_000_000_000_000}
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			i++
			scope := fmt.Sprintf("team-%d", i%8)
			tk, rej := m.Reserve(context.Background(), ledger.ReserveRequest{
				Scope:          scope,
				ReservedMicros: 20,
				Limits:         lims,
			})
			if rej != nil {
				b.Fatalf("unexpected benchmark rejection: %v", rej)
			}
			if err := tk.Commit(7, 0); err != nil {
				b.Fatalf("unexpected benchmark commit error: %v", err)
			}
		}
	})
}
