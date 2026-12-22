package lake

import (
	"context"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"sluice/internal/event"
)

func TestExpireRequiresFullyMergedHead(t *testing.T) {
	ctx := t.Context()
	l := localLake(t)
	initial, err := l.Load(ctx, "public.orders", []string{"id", "value"})
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Expire(ctx, "public.orders", time.Now().Add(-time.Hour), 2); err == nil {
		t.Fatal("expiry succeeded without current table")
	}
	log, err := l.Append(ctx, initial, []event.Event{exampleRow()}, iceberg.Properties{"sluice.offsets": "public.orders:0:1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Merge(ctx, "public.orders"); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Append(ctx, log, []event.Event{{Op: "u", Table: "public.orders", SchemaVersion: 1, LSN: "1/3", Seq: 0, Key: map[string]any{"id": "42"}, After: map[string]any{"id": "42", "value": "next"}}}, iceberg.Properties{"sluice.offsets": "public.orders:0:2"}, nil); err != nil {
		t.Fatal(err)
	}
	if err := l.Expire(ctx, "public.orders", time.Now().Add(-time.Hour), 2); err == nil {
		t.Fatal("expiry succeeded while current watermark trails changelog")
	}
}

func TestExpireKeepsFullyMergedHeads(t *testing.T) {
	ctx := t.Context()
	l := localLake(t)
	initial, err := l.Load(ctx, "public.orders", []string{"id", "value"})
	if err != nil {
		t.Fatal(err)
	}
	log, err := l.Append(ctx, initial, []event.Event{exampleRow()}, iceberg.Properties{"sluice.offsets": "public.orders:0:1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cur, err := l.Merge(ctx, "public.orders")
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Expire(ctx, "public.orders", time.Now().Add(-24*time.Hour), 1); err != nil {
		t.Fatal(err)
	}
	log, err = l.Load(ctx, "public.orders", nil)
	if err != nil {
		t.Fatal(err)
	}
	cur, err = l.Current(ctx, "public.orders")
	if err != nil {
		t.Fatal(err)
	}
	if log.CurrentSnapshot() == nil || cur.CurrentSnapshot() == nil {
		t.Fatal("expiration removed current head")
	}
}

func mustLoad(t *testing.T, l *Lake, ctx context.Context, topic string) *table.Table {
	t.Helper()
	tbl, err := l.Load(ctx, topic, nil)
	if err != nil {
		t.Fatal(err)
	}
	return tbl
}
