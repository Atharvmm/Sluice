package lake

import (
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"sluice/internal/event"
)

func compactFixture(t *testing.T) (*Lake, *table.Table) {
	t.Helper()
	l := localLake(t)
	ctx := t.Context()
	log, err := l.Load(ctx, "public.orders", []string{"id", "value"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 6; i++ {
		e := mergeRow("c", strconv.Itoa(i), "v"+strconv.Itoa(i), i)
		if i%2 == 0 {
			e.TS = e.TS.Add(24 * time.Hour)
		}
		props := iceberg.Properties{
			"sluice.offsets":   fmt.Sprintf("public.orders:0:%d", i),
			"sluice.positions": fmt.Sprintf(`{"0":{"lsn":%d,"phase":1,"seq":2}}`, i),
			"sluice.owners":    `{"0":"sink"}`, "sluice.generations": `{"0":3}`,
			"sluice.custom": "preserve", "other": "do not inherit",
		}
		log, err = l.Append(ctx, log, []event.Event{e}, props, nil)
		if err != nil {
			t.Fatal(err)
		}
		if i == 2 {
			if _, err = l.Merge(ctx, e.Table); err != nil {
				t.Fatal(err)
			}
		}
	}
	return l, log
}

// Query live data files directly, independent of the incremental append scan.
func compactContents(t *testing.T, tbl *table.Table) ([]string, int, int64) {
	t.Helper()
	ctx := t.Context()
	tasks, err := tbl.Scan().PlanFiles(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) == 0 {
		t.Fatal("unexpected empty changelog")
	}
	var bytes int64
	for _, task := range tasks {
		bytes += task.File.FileSizeBytes()
	}
	_, records, err := tbl.Scan().ToArrowRecords(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var rows []string
	for r, err := range records {
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < int(r.NumRows()); i++ {
			var row string
			for _, col := range r.Columns() {
				row += fmt.Sprintf("%t:%q ", col.IsNull(i), col.ValueStr(i))
			}
			rows = append(rows, row)
		}
		r.Release()
	}
	slices.Sort(rows)
	return rows, len(tasks), bytes / int64(len(tasks))
}

// SL-F10, SL-F7, SL-F5: six files across two commit days become two;
// existing progress and unmerged data survive the physical rewrite.
func TestCompactByDay(t *testing.T) {
	l, log := compactFixture(t)
	ctx := t.Context()
	before, files, avg := compactContents(t, log)
	compacted, err := l.Compact(ctx, "public.orders", 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	after, newFiles, newAvg := compactContents(t, compacted)
	t.Logf("file count %d -> %d, mean bytes %d -> %d", files, newFiles, avg, newAvg)
	if files != 6 || newFiles != 2 || newAvg <= avg || !reflect.DeepEqual(before, after) {
		t.Fatalf("files %d->%d, avg %d->%d, rows equal %v", files, newFiles, avg, newAvg, reflect.DeepEqual(before, after))
	}
	snap := compacted.CurrentSnapshot()
	if snap.Summary.Operation != table.OpReplace || snap.Summary.Properties["other"] != "" {
		t.Fatal(snap.Summary)
	}
	for _, name := range []string{"sluice.offsets", "sluice.positions", "sluice.owners", "sluice.generations", "sluice.custom"} {
		if snap.Summary.Properties[name] != log.CurrentSnapshot().Summary.Properties[name] {
			t.Fatal(name, snap.Summary)
		}
	}
	same, err := l.Compact(ctx, "public.orders", 1<<20)
	if err != nil || same.CurrentSnapshot().SnapshotID != snap.SnapshotID {
		t.Fatal("unexpected repeated rewrite", err)
	}
	cur, err := l.Merge(ctx, "public.orders")
	if err != nil {
		t.Fatal(err)
	}
	if got := readCurrent(t, cur); len(got) != 6 || got["1"] != "v1" || got["6"] != "v6" || cur.CurrentSnapshot().Summary.Properties[watermark] != strconv.FormatInt(snap.SnapshotID, 10) {
		t.Fatal(got)
	}
	if _, err = l.Append(ctx, log, []event.Event{mergeRow("c", "7", "v7", 7)}, nil, nil); !errors.Is(err, table.ErrCommitFailed) {
		t.Fatal("stale writer bypassed compaction fence", err)
	}
	// A writer that refreshes and retries must remain incrementally mergeable.
	if _, err = l.Append(ctx, compacted, []event.Event{mergeRow("u", "2", "changed", 7)}, iceberg.Properties{"sluice.offsets": "public.orders:0:7"}, nil); err != nil {
		t.Fatal(err)
	}
	cur, err = l.Merge(ctx, "public.orders")
	if err != nil {
		t.Fatal(err)
	}
	if got := readCurrent(t, cur); len(got) != 6 || got["2"] != "changed" {
		t.Fatal(got)
	}
}

// SL-F10, SL-F6: a stale rewrite cannot rebase its old offsets over a newer append.
func TestCompactStaleHead(t *testing.T) {
	l, log := compactFixture(t)
	ctx := t.Context()
	latest, err := l.Append(ctx, log, []event.Event{mergeRow("c", "7", "v7", 7)}, iceberg.Properties{"sluice.offsets": "public.orders:0:7"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	stale := Lake{cat: staleCatalog{l.cat, log}}
	if _, err = stale.Compact(ctx, "public.orders", 1<<20); !errors.Is(err, table.ErrCommitFailed) {
		t.Fatalf("expected compaction fence, got %v", err)
	}
	head, err := l.Load(ctx, "public.orders", nil)
	if err != nil || head.CurrentSnapshot().SnapshotID != latest.CurrentSnapshot().SnapshotID {
		t.Fatal("lost append", err)
	}
}

func TestCompactEmpty(t *testing.T) {
	l := localLake(t)
	ctx := t.Context()
	if _, err := l.Load(ctx, "public.orders", []string{"id", "value"}); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Compact(ctx, "public.orders", 0); err == nil {
		t.Fatal("zero target")
	}
	if got, err := l.Compact(ctx, "public.orders", 1<<20); err != nil || got.CurrentSnapshot() != nil {
		t.Fatal("unexpected empty commit", err)
	}
}
