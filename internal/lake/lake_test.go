package lake

import (
	"errors"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/hadoop"
	"github.com/apache/iceberg-go/table"
	"sluice/internal/event"
	"testing"
	"time"
)

func localLake(t *testing.T) *Lake {
	t.Helper()
	cat, err := hadoop.NewCatalog(t.Context(), "test", t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	l := &Lake{cat: cat}
	t.Cleanup(l.Close)
	return l
}

func exampleRow() event.Event {
	return event.Event{Op: "c", Table: "public.orders", LSN: "1/2", Seq: 2, TxID: 1 << 31, TS: time.Date(2026, 1, 4, 2, 3, 4, 567890000, time.FixedZone("source", 3600)), SchemaVersion: 1, Key: map[string]any{"id": "42"}, After: map[string]any{"id": "42", "value": "hello"}}
}

// SL-F5, SL-F6: an empty table still needs an ownership snapshot. A stale
// writer must fail even if it has no data files and only updates offsets.
func TestEmptyAppendAndFencing(t *testing.T) {
	ctx := t.Context()
	l := localLake(t)
	initial, err := l.Load(ctx, "public.orders", []string{"id", "value"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := l.Append(ctx, initial, nil, iceberg.Properties{"sluice.offsets": "orders:0:0"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if first.CurrentSnapshot() == nil || first.CurrentSnapshot().Summary.Properties["sluice.offsets"] != "orders:0:0" {
		t.Fatal("missing fence", first.CurrentSnapshot())
	}
	second, err := l.Append(ctx, first, nil, iceberg.Properties{"sluice.offsets": "orders:0:1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if first.CurrentSnapshot().SnapshotID == second.CurrentSnapshot().SnapshotID {
		t.Fatal("offset-only append reused head")
	}
	for _, stale := range []*table.Table{initial, first} {
		for _, events := range [][]event.Event{nil, {exampleRow()}} {
			_, err = l.Append(ctx, stale, events, iceberg.Properties{"sluice.offsets": "orders:0:99"}, nil)
			if !errors.Is(err, table.ErrCommitFailed) {
				t.Fatalf("expected fence, got %v", err)
			}
		}
	}
	head, err := l.Load(ctx, "public.orders", nil)
	if err != nil {
		t.Fatal(err)
	}
	if head.CurrentSnapshot().Summary.Properties["sluice.offsets"] != "orders:0:1" {
		t.Fatal(head.CurrentSnapshot())
	}
}

// SL-F5: Parquet staging is invisible until the snapshot and offsets commit.
func TestAppendParquetAndCrash(t *testing.T) {
	ctx := t.Context()
	l := localLake(t)
	initial, err := l.Load(ctx, "public.orders", []string{"id", "value"})
	if err != nil {
		t.Fatal(err)
	}
	crash := errors.New("crash before commit")
	row := exampleRow()
	props := iceberg.Properties{"sluice.offsets": "orders:0:1"}
	_, err = l.Append(ctx, initial, []event.Event{row}, props, func() error { return crash })
	if !errors.Is(err, crash) {
		t.Fatal(err)
	}
	head, err := l.Load(ctx, row.Table, nil)
	if err != nil {
		t.Fatal(err)
	}
	if head.CurrentSnapshot() != nil {
		t.Fatal("exposed uncommitted files")
	}
	committed, err := l.Append(ctx, head, []event.Event{row}, props, nil)
	if err != nil {
		t.Fatal(err)
	}
	advanced, err := l.Append(ctx, committed, nil, iceberg.Properties{"sluice.offsets": "orders:0:2"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	data, err := advanced.Scan().ToArrowTable(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer data.Release()
	if data.NumRows() != 1 || advanced.CurrentSnapshot().Summary.Properties["sluice.offsets"] != "orders:0:2" {
		t.Fatal(data.NumRows(), advanced.CurrentSnapshot())
	}
	val := func(i int) string { return data.Column(i).Data().Chunk(0).ValueStr(0) }
	if val(0) != "c" || val(1) != "1/2" || val(2) != "2" || val(3) != "2147483648" || val(5) != "1" || val(6) != `{"id":"42"}` || val(10) != "42" || val(11) != "hello" {
		t.Fatal(data)
	}
	if got := data.Column(4).Data().Chunk(0).(*array.Timestamp).Value(0); int64(got) != row.TS.UnixMicro() {
		t.Fatal(got)
	}
}

// SL-F5, SL-F8: a field not present in the Iceberg schema must not reach staging.
func TestRejectUnknownFieldsAndTopicCollision(t *testing.T) {
	ctx := t.Context()
	l := localLake(t)
	row := exampleRow()
	row.Table = "shop_east.orders"
	target, err := l.Load(ctx, row.Table, []string{"id"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Load(ctx, "shop.east_orders", []string{"id"}); err == nil {
		t.Fatal("topic collision accepted")
	}
	if _, err := l.Load(ctx, row.Table, []string{"id", "value"}); err == nil {
		t.Fatal("schema drift accepted")
	}
	if _, err := l.Load(ctx, "public.products", []string{"op"}); err == nil {
		t.Fatal("metadata collision accepted")
	}
	if _, err := l.Append(ctx, target, []event.Event{row}, nil, func() error { t.Fatal("staged unknown column"); return nil }); err == nil {
		t.Fatal("accepted unknown column")
	}
}

// SL-F2, SL-F5: project only the key for deletes and keep unchanged columns
// distinguishable from SQL NULL in the envelope.
func TestChangelogImages(t *testing.T) {
	ctx := t.Context()
	l := localLake(t)
	row := exampleRow()
	target, err := l.Load(ctx, row.Table, []string{"id", "value"})
	if err != nil {
		t.Fatal(err)
	}
	del, up, tr := row, row, row
	del.Op, del.Before, del.After = "d", row.After, nil
	up.Op, up.After, up.Unchanged = "u", row.Key, []string{"value"}
	tr.Op, tr.Key, tr.After = "t", nil, nil
	rdr, err := buildReader(target, []event.Event{del, up, tr})
	if err != nil {
		t.Fatal(err)
	}
	defer rdr.Release()
	if !rdr.Next() {
		t.Fatal("missing batch", rdr.Err())
	}
	b := rdr.RecordBatch()
	if b.Column(10).ValueStr(0) != "42" || !b.Column(11).IsNull(0) || b.Column(7).ValueStr(0) != `{"id":"42","value":"hello"}` {
		t.Fatal("delete", b)
	}
	if b.Column(9).ValueStr(1) != `["value"]` || !b.Column(11).IsNull(1) {
		t.Fatal("toast", b)
	}
	if !b.Column(10).IsNull(2) || !b.Column(11).IsNull(2) {
		t.Fatal("truncate", b)
	}
}
