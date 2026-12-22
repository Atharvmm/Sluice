package lake

import (
	"context"
	"fmt"
	"github.com/apache/iceberg-go/catalog"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"sluice/internal/event"
	"sluice/internal/evolution"
)

func mergeRow(op, id, value string, lsn int) event.Event {
	e := exampleRow()
	e.LSN = fmt.Sprintf("0/%X", lsn)
	e.Op = op
	e.Key = map[string]any{"id": id}
	e.After = map[string]any{"id": id, "value": value}
	if op == "d" || op == "t" {
		e.After = nil
	}
	if op == "t" {
		e.Key = nil
	}
	return e
}

func readCurrent(t *testing.T, tbl *table.Table) map[string]string {
	t.Helper()
	out := map[string]string{}
	_, rows, err := tbl.Scan().ToArrowRecords(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for r, err := range rows {
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < int(r.NumRows()); i++ {
			id := r.Column(1).ValueStr(i)
			if _, exists := out[id]; exists || r.Column(0).ValueStr(i) != fmt.Sprintf(`{"id":"%s"}`, id) {
				t.Fatal("duplicate or malformed key", id)
			}
			out[id] = r.Column(2).ValueStr(i)
		}
		r.Release()
	}
	return out
}

func mergeFixture(t *testing.T) (*Lake, func(...event.Event) *table.Table) {
	t.Helper()
	l := localLake(t)
	log, err := l.Load(t.Context(), "public.orders", []string{"id", "value"})
	if err != nil {
		t.Fatal(err)
	}
	return l, func(events ...event.Event) *table.Table {
		t.Helper()
		log, err = l.Append(t.Context(), log, events, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		current, err := l.Merge(t.Context(), "public.orders")
		if err != nil {
			t.Fatal(err)
		}
		if got := current.CurrentSnapshot().Summary.Properties["sluice.watermark"]; got != strconv.FormatInt(log.CurrentSnapshot().SnapshotID, 10) {
			t.Fatal("stale watermark", got)
		}
		return current
	}
}

// SL-F7: S-I2 depends on WAL order, not Parquet scan order or wall clocks.
func TestMergeWatermarkAndTruncate(t *testing.T) {
	l, merge := mergeFixture(t)
	e := mergeRow("u", "1", "new", 16)
	e.TS = e.TS.Add(-48 * time.Hour)
	first := merge(mergeRow("r", "1", "old", 15), e, mergeRow("c", "2", "b", 17))
	if got := readCurrent(t, first); !reflect.DeepEqual(got, map[string]string{"1": "new", "2": "b"}) {
		t.Fatal(got)
	}
	same, err := l.Merge(t.Context(), "public.orders")
	if err != nil || same.CurrentSnapshot().SnapshotID != first.CurrentSnapshot().SnapshotID {
		t.Fatal("repeated merge created snapshot", err)
	}
	toast := mergeRow("u", "1", "", 18)
	delete(toast.After, "value")
	toast.Unchanged = []string{"value"}
	current := merge(toast, mergeRow("d", "2", "", 19))
	if got := readCurrent(t, current); !reflect.DeepEqual(got, map[string]string{"1": "new"}) {
		t.Fatal(got)
	}
	current = merge(mergeRow("t", "", "", 20), mergeRow("c", "3", "c", 21))
	if got := readCurrent(t, current); !reflect.DeepEqual(got, map[string]string{"3": "c"}) {
		t.Fatal(got)
	}
	current = merge(mergeRow("t", "", "", 22))
	if got := readCurrent(t, current); len(got) != 0 {
		t.Fatal(got)
	}
	merge()
}

// SL-F7: a primary key move can straddle two Iceberg commits.
func TestMergePrimaryKeyUpdate(t *testing.T) {
	_, merge := mergeFixture(t)
	del := mergeRow("d", "1", "", 21)
	add := mergeRow("c", "9", "", 21)
	add.Seq = del.Seq + 1
	add.Before = del.Key
	delete(add.After, "value")
	add.Unchanged = []string{"value"}
	merge(mergeRow("c", "1", "long", 20), del)
	if got := readCurrent(t, merge(add)); !reflect.DeepEqual(got, map[string]string{"9": "long"}) {
		t.Fatal(got)
	}
}

// SL-F7: a point update must not replace files in untouched buckets.
func TestMergeUntouchedBucket(t *testing.T) {
	_, merge := mergeFixture(t)
	bucket := iceberg.BucketTransform{NumBuckets: 16}.Transformer(iceberg.PrimitiveTypes.String)
	other := "2"
	for i := 3; bucket(`{"id":"1"}`).Val == bucket(`{"id":"`+other+`"}`).Val; i++ {
		other = strconv.Itoa(i)
	}
	first := merge(mergeRow("c", "1", "a", 1), mergeRow("c", other, "b", 2))
	before, err := first.Scan().PlanFiles(t.Context())
	if err != nil || len(before) != 2 {
		t.Fatal(err, len(before))
	}
	second := merge(mergeRow("u", "1", "c", 3))
	after, err := second.Scan().PlanFiles(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range after {
		for _, b := range before {
			if a.File.FilePath() == b.File.FilePath() {
				return
			}
		}
	}
	t.Fatal("no unchanged file")
}

// SL-F8: schema-only snapshots must preserve old current rows by Iceberg ID.
func TestMergeSchemaSync(t *testing.T) {
	l, merge := mergeFixture(t)
	before := merge(mergeRow("c", "1", "old", 1))
	ctx := t.Context()
	e := exampleRow()
	log, err := l.Load(ctx, e.Table, nil)
	if err != nil {
		t.Fatal(err)
	}
	e.Columns = []event.Column{{Name: "id", OID: 20, Key: true}, {Name: "value", OID: 25}}
	e.SchemaVersion = event.Version(e.Columns)
	log, err = l.Evolve(ctx, log, e, evolution.Default())
	if err != nil {
		t.Fatal(err)
	}
	e.Columns[1].Name = "label"
	e.Columns = append(e.Columns, event.Column{Name: "note", OID: 25, NullableAddition: true})
	e.SchemaVersion = event.Version(e.Columns)
	policy := evolution.Default()
	policy.Rename = map[string]string{"value": "label"}
	if _, err = l.Evolve(ctx, log, e, policy); err != nil {
		t.Fatal(err)
	}
	after, err := l.Merge(ctx, e.Table)
	if err != nil {
		t.Fatal(err)
	}
	fields := after.Schema().Fields()
	if len(fields) != 4 || fields[2].Name != "label" || fields[2].ID != before.Schema().Field(2).ID || fields[3].Name != "note" || readCurrent(t, after)["1"] != "old" {
		t.Fatal(fields)
	}
}

// SL-F7, SL-N5: backlog windows never split a source snapshot.
func TestMergeWindows(t *testing.T) {
	snapshots := []*table.Snapshot{
		{SnapshotID: 4, Summary: &table.Summary{Properties: iceberg.Properties{"added-records": "10000", "added-files-size": "200"}}},
		{SnapshotID: 9, Summary: &table.Summary{Properties: iceberg.Properties{"added-records": "10000", "added-files-size": "200"}}},
		{SnapshotID: 8, Summary: &table.Summary{Properties: iceberg.Properties{"added-records": "5", "added-files-size": "200"}}},
	}
	if ends := windowEnds(snapshots); !reflect.DeepEqual(ends, []int64{9, 8}) {
		t.Fatal(ends)
	}
}

type staleCatalog struct {
	catalog.Catalog
	old *table.Table
}

func (c staleCatalog) LoadTable(ctx context.Context, id table.Identifier) (*table.Table, error) {
	if reflect.DeepEqual(id, c.old.Identifier()) {
		return c.old, nil
	}
	return c.Catalog.LoadTable(ctx, id)
}

// SL-F7, SL-F8: a stale changelog view must not revert a newer field rename.
func TestMergeStaleRename(t *testing.T) {
	l, merge := mergeFixture(t)
	merge(mergeRow("c", "1", "old", 1))
	ctx := t.Context()
	e := exampleRow()
	old, err := l.Load(ctx, e.Table, nil)
	if err != nil {
		t.Fatal(err)
	}
	e.Columns = []event.Column{{Name: "id", OID: 20, Key: true}, {Name: "value", OID: 25}}
	e.SchemaVersion = event.Version(e.Columns)
	log, err := l.Evolve(ctx, old, e, evolution.Default())
	if err != nil {
		t.Fatal(err)
	}
	e.Columns[1].Name = "label"
	e.SchemaVersion = event.Version(e.Columns)
	p := evolution.Default()
	p.Rename = map[string]string{"value": "label"}
	if _, err = l.Evolve(ctx, log, e, p); err != nil {
		t.Fatal(err)
	}
	if _, err = l.Merge(ctx, e.Table); err != nil {
		t.Fatal(err)
	}
	stale := Lake{cat: staleCatalog{l.cat, old}}
	if _, err = stale.Merge(ctx, e.Table); err == nil {
		t.Fatal("accepted stale head")
	}
	cur, err := l.Current(ctx, e.Table)
	if err != nil {
		t.Fatal(err)
	}
	if got := cur.Schema().Field(2).Name; got != "label" {
		t.Fatal("rename reverted:", got)
	}
}

// SL-F7, SL-N5: a split move must not rebuild unrelated keys or buckets.
func TestMergeSplitMovePreservesUntouchedBucket(t *testing.T) {
	_, merge := mergeFixture(t)
	bucket := iceberg.BucketTransform{NumBuckets: 16}.Transformer(iceberg.PrimitiveTypes.String)
	other := "2"
	for i := 3; bucket(`{"id":"9"}`).Val == bucket(`{"id":"`+other+`"}`).Val; i++ {
		other = strconv.Itoa(i)
	}
	del := mergeRow("d", "1", "", 4)
	prior := merge(mergeRow("c", "1", "retained", 1), mergeRow("c", other, "preserve", 2), del)
	before, err := prior.Scan().PlanFiles(t.Context())
	if err != nil || len(before) != 1 {
		t.Fatal(err, len(before))
	}
	add := mergeRow("c", "9", "", 4)
	add.Seq = del.Seq + 1
	add.Unchanged = []string{"value"}
	add.Before = del.Key
	delete(add.After, "value")
	after := merge(add)
	if got := readCurrent(t, after); got["9"] != "retained" || got[other] != "preserve" {
		t.Fatal(got)
	}
	files, err := after.Scan().PlanFiles(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if f.File.FilePath() == before[0].File.FilePath() {
			return
		}
	}
	t.Fatal("split move rewrote an unrelated bucket")
}

// SL-F7: carry TOAST across earlier moves and empty ownership snapshots while
// walking backwards. A later SQL NULL must still replace the original value.
func TestMergeChainedMoves(t *testing.T) {
	_, merge := mergeFixture(t)
	merge(mergeRow("c", "1", "large", 1))
	for i := 1; i <= 2; i++ {
		old, newID := strconv.Itoa(i), strconv.Itoa(i+1)
		del := mergeRow("d", old, "", i+1)
		merge(del)
		merge()
		ins := mergeRow("c", newID, "", i+1)
		ins.Seq = del.Seq + 1
		ins.Before = del.Key
		ins.Unchanged = []string{"value"}
		delete(ins.After, "value")
		if got := readCurrent(t, merge(ins)); !reflect.DeepEqual(got, map[string]string{newID: "large"}) {
			t.Fatal(got)
		}
	}
	update := mergeRow("u", "3", "", 4)
	update.After["value"] = nil
	cur := merge(update)
	data, err := cur.Scan().ToArrowTable(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer data.Release()
	if data.NumRows() != 1 || !data.Column(2).Data().Chunk(0).IsNull(0) {
		t.Fatal("explicit SQL null lost")
	}
}
