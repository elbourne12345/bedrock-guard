package ledger_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws/retry"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
)

type reviewTransport struct {
	*retryWire
	mode         string
	blockTx      atomic.Bool // Fails TransactWriteItems BEFORE reaching retryWire
	blockReads   atomic.Bool // Fails GetItem with HTTP 500
	dropAllTxRsp atomic.Bool // Commits in retryWire, then replaces EVERY TransactWriteItems response with HTTP 500
}

func (d *reviewTransport) Do(r *http.Request) (*http.Response, error) {
	target := r.Header.Get("X-Amz-Target")
	respond := func(code int, b string) (*http.Response, error) {
		return &http.Response{
			StatusCode: code,
			Request:    r,
			Header:     http.Header{"Content-Type": {"application/x-amz-json-1.0"}},
			Body:       io.NopCloser(strings.NewReader(b)),
		}, nil
	}

	if strings.HasSuffix(target, ".GetItem") && d.blockReads.Load() {
		_, _ = io.Copy(io.Discard, r.Body)
		return respond(500, `{"__type":"InternalServerError","message":"reads unavailable"}`)
	}
	if strings.HasSuffix(target, ".TransactWriteItems") && d.blockTx.Load() {
		_, _ = io.Copy(io.Discard, r.Body)
		return respond(500, `{"__type":"InternalServerError","message":"writes unavailable"}`)
	}

	if strings.HasSuffix(target, ".UpdateItem") {
		var q struct{ Key, ExpressionAttributeValues map[string]wireAttr }
		if e := json.NewDecoder(r.Body).Decode(&q); e != nil {
			return nil, e
		}
		n, e := strconv.ParseInt(q.ExpressionAttributeValues[":d"].N, 10, 64)
		if e != nil {
			return nil, e
		}
		d.mu.Lock()
		defer d.mu.Unlock()
		k := q.Key["pk"].S
		d.rows[k] += n
		if !d.fired && d.mode == "async" {
			d.fired = true
			return respond(500, `{"__type":"InternalServerError"}`)
		}
		return respond(200, fmt.Sprintf(`{"Attributes":%s}`, d.bucketJSONLocked(k)))
	}

	// Peek body so async TransactWriteItems also triggers the post-commit HTTP 500 fault when d.mode == "async".
	isAsyncTx := false
	if d.mode == "async" && strings.HasSuffix(target, ".TransactWriteItems") {
		raw, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		isAsyncTx = bytes.Contains(raw, []byte(`"async"`))
		r.Body = io.NopCloser(bytes.NewReader(raw))
	}

	res, err := d.retryWire.Do(r)
	if err == nil && strings.HasSuffix(target, ".TransactWriteItems") {
		if d.mode == "strict" || d.dropAllTxRsp.Load() {
			res.Body.Close()
			return respond(500, `{"__type":"InternalServerError"}`)
		}
		if isAsyncTx {
			d.mu.Lock()
			shouldFire := !d.fired
			if shouldFire {
				d.fired = true
			}
			d.mu.Unlock()
			if shouldFire {
				res.Body.Close()
				return respond(500, `{"__type":"InternalServerError"}`)
			}
		}
	}
	return res, err
}

func TestReviewTransportFailure(t *testing.T) {
	for _, mode := range []string{"control", "async", "strict"} {
		t.Run(mode, func(t *testing.T) {
			d := &reviewTransport{retryWire: newRetryWire("none"), mode: mode}
			client := dynamodb.New(dynamodb.Options{
				HTTPClient:  d,
				Region:      "us-east-1",
				Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
				Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
			})
			cfg := config.DefaultConfig()
			cfg.State.Table = "review"
			cfg.State.JournalPath = t.TempDir() + "/journal"
			cfg.State.FlushIntervalMS = 60000
			if mode == "strict" {
				cfg.State.FlushIntervalMS = 0
			}
			m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
			tk, rej := reviewReserve(m, 20)
			want := int64(0)
			if rej == nil {
				want = 7
				if e := tk.Commit(7, 0); e != nil {
					t.Error(e)
				}
			} else if mode != "strict" {
				t.Fatal(rej)
			}
			if e := m.FlushNow(context.Background()); e != nil {
				t.Error(e)
			}
			if e := m.Close(); e != nil {
				t.Error(e)
			}
			d.mu.Lock()
			defer d.mu.Unlock()
			if mode == "async" && !d.fired {
				t.Fatal("expected async post-commit HTTP 500 fault to fire")
			}
			h, v := d.rows["default|h|2026-01-01T00"], d.rows["default|d|2026-01-01"]
			if h != want || v != want {
				t.Errorf("rejected=%v got %d/%d want %d/%d", rej != nil, h, v, want, want)
			}
		})
	}
}

func TestAsyncNegativeDeltasAndSeparatePendingBatches(t *testing.T) {
	clock := func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }

	// 1. Negative async batch delta (-13 refund after +20 already flushed) under post-commit HTTP 500 SDK retry AND app retry!
	t.Run("negative_delta_deduplicated_across_sdk_and_app_retries", func(t *testing.T) {
		d := &reviewTransport{retryWire: newRetryWire("none"), mode: "control"}
		client := newWireSDKClient(d.retryWire)
		// Wrap client with reviewTransport
		client = dynamodb.New(dynamodb.Options{
			HTTPClient:  d,
			Region:      "us-east-1",
			Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
			Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
		})
		cfg := config.DefaultConfig()
		cfg.State.Backend = "dynamodb"
		cfg.State.Table = "review-async-neg"
		cfg.State.FlushIntervalMS = 60000
		cfg.State.JournalPath = t.TempDir() + "/journal"

		m := ledger.NewWithDynamo(cfg, client, clock)
		defer m.Close()

		tk, rej := reviewReserve(m, 20)
		if rej != nil {
			t.Fatal(rej)
		}
		// Flush the +20 reservation first so the subsequent Commit(7, 0) produces a pure NEGATIVE (-13) async batch!
		if err := m.FlushNow(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := tk.Commit(7, 0); err != nil {
			t.Fatal(err)
		}

		// Lose ALL TransactWriteItems responses while GetItem is ALSO down so FlushNow fails AFTER committing -13,
		// then restore network and verify the second FlushNow reconciles op#async|<id> without double-subtracting -13!
		d.dropAllTxRsp.Store(true)
		d.blockReads.Store(true)
		if err := m.FlushNow(context.Background()); err == nil {
			t.Fatal("expected FlushNow error when both tx responses and reads are down")
		}

		d.dropAllTxRsp.Store(false)
		d.blockReads.Store(false)
		if err := m.FlushNow(context.Background()); err != nil {
			t.Fatalf("recovery FlushNow failed: %v", err)
		}

		d.mu.Lock()
		h, v := d.rows["default|h|2026-01-01T00"], d.rows["default|d|2026-01-01"]
		d.mu.Unlock()
		if h != 7 || v != 7 {
			t.Fatalf("expected negative async batch (-13) applied exact once to 7/7, got %d/%d", h, v)
		}
	})

	// 2. Keep new pending work separate while an older sealed async batch remains unresolved
	t.Run("separate_new_pending_work_from_unresolved_batch", func(t *testing.T) {
		d := &reviewTransport{retryWire: newRetryWire("none"), mode: "async"}
		client := dynamodb.New(dynamodb.Options{
			HTTPClient:  d,
			Region:      "us-east-1",
			Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
			Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
		})
		cfg := config.DefaultConfig()
		cfg.State.Backend = "dynamodb"
		cfg.State.Table = "review-async-sep"
		cfg.State.FlushIntervalMS = 60000
		cfg.State.JournalPath = t.TempDir() + "/journal"

		m := ledger.NewWithDynamo(cfg, client, clock)
		defer m.Close()

		// Ticket 1 (+7) sealed during complete write outage -> Batch 1 stays unresolved
		tk1, rej := reviewReserve(m, 20)
		if rej != nil {
			t.Fatal(rej)
		}
		_ = tk1.Commit(7, 0)
		d.blockTx.Store(true)
		if err := m.FlushNow(context.Background()); err == nil {
			t.Fatal("expected outage error sealing Batch 1")
		}

		// Ticket 2 (+10) arrives while Batch 1 (+7) is unresolved!
		tk2, rej2 := reviewReserve(m, 15)
		if rej2 != nil {
			t.Fatal(rej2)
		}
		_ = tk2.Commit(10, 0)

		// Restore writes (with post-commit HTTP 500 fault armed on Batch 1 via mode="async"!)
		d.blockTx.Store(false)
		if err := m.FlushNow(context.Background()); err != nil {
			t.Fatalf("FlushNow failed: %v", err)
		}

		d.mu.Lock()
		h, v := d.rows["default|h|2026-01-01T00"], d.rows["default|d|2026-01-01"]
		d.mu.Unlock()
		if h != 17 || v != 17 {
			t.Fatalf("expected Batch 1 (+7) + Batch 2 (+10) = 17/17, got %d/%d", h, v)
		}
	})
}

func TestStrictUncertainReserveWhenReadsAreAlsoDown(t *testing.T) {
	clock := func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) }

	// 1. First hourly transaction secretly commits (+20), all tx responses return 500, AND GetItem reads are ALSO down (500)!
	// Even across shutdown + restart into a new ledger instance once network recovers, compensation must roll 20/0 back to 0/0!
	t.Run("secretly_committed_reserve_compensated_after_read_write_outage_and_restart", func(t *testing.T) {
		d := &reviewTransport{retryWire: newRetryWire("none"), mode: "control"}
		client := dynamodb.New(dynamodb.Options{
			HTTPClient:  d,
			Region:      "us-east-1",
			Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
			Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
		})
		cfg := config.DefaultConfig()
		cfg.State.Backend = "dynamodb"
		cfg.State.Table = "review-read-down-1"
		cfg.State.FlushIntervalMS = 0
		cfg.State.JournalPath = t.TempDir() + "/journal"

		m1 := ledger.NewWithDynamo(cfg, client, clock)
		d.dropAllTxRsp.Store(true)
		d.blockReads.Store(true)

		tk, rej := reviewReserve(m1, 20)
		if tk != nil || rej == nil {
			t.Fatalf("expected reservation failure during read+write outage, got tk=%v rej=%v", tk, rej)
		}
		if !rej.Uncertain {
			t.Fatalf("expected rej.Uncertain=true (distinguished from genuine cap rejection), got %+v", rej)
		}

		// Hourly secretly committed 20 while daily never ran (20 / 0)
		d.mu.Lock()
		if d.rows["default|h|2026-01-01T00"] != 20 || d.rows["default|d|2026-01-01"] != 0 {
			t.Fatalf("expected stranded 20/0 during active blackout, got %v", d.rows)
		}
		d.mu.Unlock()

		// Shut down m1 while blackout is STILL active -> Close() surfaces error, journal preserves compensation!
		if err := m1.Close(); err == nil {
			t.Fatal("expected Close() to surface unresolved uncertain reservation compensation")
		}

		// Restore reads & writes, start fresh m2 -> startup journal reconciliation compensates 20/0 -> 0/0!
		d.dropAllTxRsp.Store(false)
		d.blockReads.Store(false)

		m2 := ledger.NewWithDynamo(cfg, client, clock)
		defer m2.Close()
		if err := m2.FlushNow(context.Background()); err != nil {
			t.Fatalf("m2.FlushNow failed: %v", err)
		}

		d.mu.Lock()
		h, v := d.rows["default|h|2026-01-01T00"], d.rows["default|d|2026-01-01"]
		d.mu.Unlock()
		if h != 0 || v != 0 {
			t.Fatalf("expected uncertain reservation compensated to 0/0, got %d/%d", h, v)
		}
	})

	// 2. First hourly transaction failed PRE-COMMIT (0/0) AND GetItem reads are ALSO down (500)!
	// Once network recovers, tombstone must mark op#res as "aborted" WITHOUT subtracting -20 (leaving 0/0, never -20/0)!
	t.Run("pre_commit_failed_reserve_tombstoned_without_negative_drift", func(t *testing.T) {
		d := &reviewTransport{retryWire: newRetryWire("none"), mode: "control"}
		client := dynamodb.New(dynamodb.Options{
			HTTPClient:  d,
			Region:      "us-east-1",
			Credentials: credentials.NewStaticCredentialsProvider("test", "test", ""),
			Retryer:     retry.AddWithMaxBackoffDelay(retry.NewStandard(), time.Millisecond),
		})
		cfg := config.DefaultConfig()
		cfg.State.Backend = "dynamodb"
		cfg.State.Table = "review-read-down-2"
		cfg.State.FlushIntervalMS = 0
		cfg.State.JournalPath = t.TempDir() + "/journal"

		m := ledger.NewWithDynamo(cfg, client, clock)
		defer m.Close()

		d.blockTx.Store(true)
		d.blockReads.Store(true)

		tk, rej := reviewReserve(m, 20)
		if tk != nil || rej == nil || !rej.Uncertain {
			t.Fatalf("expected uncertain rejection during total outage, got tk=%v rej=%+v", tk, rej)
		}

		d.blockTx.Store(false)
		d.blockReads.Store(false)
		if err := m.FlushNow(context.Background()); err != nil {
			t.Fatalf("FlushNow recovery failed: %v", err)
		}

		d.mu.Lock()
		h, v := d.rows["default|h|2026-01-01T00"], d.rows["default|d|2026-01-01"]
		d.mu.Unlock()
		if h != 0 || v != 0 {
			t.Fatalf("expected tombstoned pre-commit failure to leave 0/0, got %d/%d", h, v)
		}
	})
}
