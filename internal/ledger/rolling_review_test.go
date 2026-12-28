package ledger_test

import (
	"context"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/elbourne12345/bedrock-guard/internal/config"
	"github.com/elbourne12345/bedrock-guard/internal/ledger"
)

// Compare a peer adjustment with and without the revision increment on an already versioned row.
func TestRollingWriterReview(t *testing.T) {
	for _, mode := range []string{"versioned", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			d := newRetryWire("none")
			client := newWireSDKClient(d)
			cfg := config.DefaultConfig()
			cfg.State.Backend = "dynamodb"
			cfg.State.Table = "review"
			cfg.State.JournalPath = t.TempDir() + "/journal"
			cfg.State.FlushIntervalMS = 60000
			m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
			defer m.Close()
			ctx := context.Background()
			flush := func() {
				if e := m.FlushNow(ctx); e != nil {
					t.Fatal(e)
				}
			}
			tk, rej := reviewReserve(m, 20)
			if rej != nil {
				t.Fatal(rej)
			}
			if e := tk.Commit(7, 0); e != nil {
				t.Fatal(e)
			}
			flush()
			for _, key := range []string{"default|h|2026-01-01T00", "default|d|2026-01-01"} {
				s := func(x string) types.AttributeValue { return &types.AttributeValueMemberS{Value: x} }
				n := func(x string) types.AttributeValue { return &types.AttributeValueMemberN{Value: x} }
				expr := "ADD spent_micros :d SET #ttl = :ttl"
				names := map[string]string{"#ttl": "ttl"}
				values := map[string]types.AttributeValue{":d": n("20"), ":ttl": n("1798761600")}
				if mode == "versioned" {
					expr = "ADD spent_micros :d, #rev :rev_inc SET #ttl = :ttl"
					names["#rev"] = "rev"
					values[":rev_inc"] = n("1")
				}
				_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
					{Put: &types.Put{TableName: aws.String("review"), Item: map[string]types.AttributeValue{"pk": s("op#peer|" + key), "ttl": n("1798761600")}, ConditionExpression: aws.String("attribute_not_exists(pk)")}},
					{Update: &types.Update{TableName: aws.String("review"), Key: map[string]types.AttributeValue{"pk": s(key)}, UpdateExpression: aws.String(expr), ExpressionAttributeNames: names, ExpressionAttributeValues: values}},
				}})
				if err != nil {
					t.Fatal(err)
				}
			}
			flush()
			flush()
			snap := m.Snapshot()[0]
			if snap.HourlySpentUSD != 0.000027 {
				t.Errorf("after two refreshes local hourly=%v, expected 0.000027", snap.HourlySpentUSD)
			}
			if next, r := reviewReserve(m, 90); r == nil {
				if err := next.Commit(90, 0); err != nil {
					t.Fatal(err)
				}
				flush()
				d.mu.Lock()
				defer d.mu.Unlock()
				t.Errorf("admitted 90 after peer write: %v", d.rows)
			}
		})
	}
}

func TestRollingWriterConflictReportingHigherFloorAndReconciliation(t *testing.T) {
	d := newRetryWire("none")
	client := newWireSDKClient(d)
	cfg := config.DefaultConfig()
	cfg.State.Backend = "dynamodb"
	cfg.State.Table = "review-conflict-reconcile"
	cfg.State.JournalPath = t.TempDir() + "/journal"
	cfg.State.FlushIntervalMS = 60000
	m := ledger.NewWithDynamo(cfg, client, func() time.Time { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) })
	defer func() { _ = m.Close() }()
	ctx := context.Background()

	// 1. Versioned write establishes (spent=27, rev=1) across hourly & daily buckets.
	tk1, rej := reviewReserve(m, 27)
	if rej != nil {
		t.Fatal(rej)
	}
	if err := tk1.Commit(27, 0); err != nil {
		t.Fatal(err)
	}
	if err := m.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}
	if m.MixedVersionConflicts() != 0 {
		t.Fatalf("expected 0 conflicts before legacy write, got %d", m.MixedVersionConflicts())
	}

	// 2. Legacy peer issues an unversioned -20 refund (spent drops 27 -> 7 while rev stays 1!).
	// Because (spent=7, rev=1) conflicts with (spent=27, rev=1) and is indistinguishable from a delayed pre-charge snapshot,
	// the upgraded replica MUST report the conflict and retain the conservative higher floor (27) until rev advances!
	s := func(x string) types.AttributeValue { return &types.AttributeValueMemberS{Value: x} }
	n := func(x string) types.AttributeValue { return &types.AttributeValueMemberN{Value: x} }
	for _, key := range []string{"default|h|2026-01-01T00", "default|d|2026-01-01"} {
		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
			{Put: &types.Put{TableName: aws.String(cfg.State.Table), Item: map[string]types.AttributeValue{"pk": s("op#legacy-refund|" + key), "ttl": n("1798761600")}, ConditionExpression: aws.String("attribute_not_exists(pk)")}},
			{Update: &types.Update{
				TableName:                 aws.String(cfg.State.Table),
				Key:                       map[string]types.AttributeValue{"pk": s(key)},
				UpdateExpression:          aws.String("ADD spent_micros :d SET #ttl = :ttl"),
				ExpressionAttributeNames:  map[string]string{"#ttl": "ttl"},
				ExpressionAttributeValues: map[string]types.AttributeValue{":d": n("-20"), ":ttl": n("1798761600")},
			}},
		}})
		if err != nil {
			t.Fatal(err)
		}
	}

	if err := m.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}
	if m.MixedVersionConflicts() == 0 || m.ActiveMixedVersionConflictKeys() != 2 {
		t.Fatalf("expected conflict counter > 0 and 2 active conflict keys, got conflicts=%d active=%d",
			m.MixedVersionConflicts(), m.ActiveMixedVersionConflictKeys())
	}
	// Higher floor (27) must deny 90 (27 + 90 > 100) while conflict is unreconciled!
	if next, r := reviewReserve(m, 90); r == nil || next != nil {
		t.Fatal("expected conservative floor 27 to reject 90 while mixed-version conflict is unreconciled")
	}

	// 3. Now a current-version peer writes +1 WITH :rev_inc = 1 (advancing DynamoDB to spent=8, rev=2)!
	for _, key := range []string{"default|h|2026-01-01T00", "default|d|2026-01-01"} {
		_, err := client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: []types.TransactWriteItem{
			{Put: &types.Put{TableName: aws.String(cfg.State.Table), Item: map[string]types.AttributeValue{"pk": s("op#v2-reconcile|" + key), "ttl": n("1798761600")}, ConditionExpression: aws.String("attribute_not_exists(pk)")}},
			{Update: &types.Update{
				TableName:                 aws.String(cfg.State.Table),
				Key:                       map[string]types.AttributeValue{"pk": s(key)},
				UpdateExpression:          aws.String("ADD spent_micros :d, #rev :rev_inc SET #ttl = :ttl"),
				ExpressionAttributeNames:  map[string]string{"#ttl": "ttl", "#rev": "rev"},
				ExpressionAttributeValues: map[string]types.AttributeValue{":d": n("1"), ":rev_inc": n("1"), ":ttl": n("1798761600")},
			}},
		}})
		if err != nil {
			t.Fatal(err)
		}
	}

	// Reserve(90) triggers pre-rejection refresh, observes rev=2 > rev=1 (spent=8), clears conflict floor, and ADMITS 90 (8 + 90 = 98 <= 100)!
	tk90, r := reviewReserve(m, 90)
	if r != nil || tk90 == nil {
		t.Fatalf("expected Reserve(90) to succeed once rev=2 reconciled spend to 8, got %v", r)
	}
	if m.ActiveMixedVersionConflictKeys() != 0 {
		t.Fatalf("expected 0 active conflict keys after rev=2 reconciliation, got %d", m.ActiveMixedVersionConflictKeys())
	}
	_ = tk90.Commit(90, 0)
	if err := m.FlushNow(ctx); err != nil {
		t.Fatal(err)
	}
	d.mu.Lock()
	h, v := d.rows["default|h|2026-01-01T00"], d.rows["default|d|2026-01-01"]
	d.mu.Unlock()
	if h != 98 || v != 98 {
		t.Fatalf("expected reconciled spend 8 + 90 = 98/98, got %d/%d", h, v)
	}
}
