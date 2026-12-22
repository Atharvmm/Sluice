package lake

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/table"
)

// Merge advances one current table to a pinned changelog snapshot. The
// caller retries conflicts from fresh metadata, never from stale row images.
func (l *Lake) Merge(ctx context.Context, topic string) (*table.Table, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	// Pin the write target before loading the changelog. A newer writer
	// finishing after this point must conflict with our snapshot assertion.
	cur, err := l.Current(ctx, topic)
	if err != nil && !errors.Is(err, catalog.ErrNoSuchTable) {
		return nil, err
	}
	log, err := l.Load(ctx, topic, nil)
	if err != nil {
		return nil, err
	}
	head := log.CurrentSnapshot()
	if head == nil {
		if cur != nil && cur.CurrentSnapshot() != nil {
			return nil, errors.New("changelog lost its snapshots")
		}
		return l.ensureCurrent(ctx, topic, log, cur)
	}
	var from int64
	if cur != nil && cur.CurrentSnapshot() != nil {
		previous := cur.CurrentSnapshot()
		if previous.Summary == nil {
			return nil, errors.New("missing current summary")
		}
		from, err = strconv.ParseInt(previous.Summary.Properties[watermark], 10, 64)
		if err != nil || from < 0 || from == 0 && previous.Summary.Properties["sluice.initializing"] != "true" {
			return nil, errors.New("invalid current watermark")
		}
		if from == head.SnapshotID {
			return cur, nil
		}
	}
	var chain []*table.Snapshot
	for snap := head; snap.SnapshotID != from; {
		chain = append(chain, snap)
		if snap.ParentSnapshotID == nil && from == 0 {
			break
		}
		if snap.ParentSnapshotID == nil {
			return nil, errors.New("current watermark is not an ancestor of changelog head")
		}
		snap = log.SnapshotByID(*snap.ParentSnapshotID)
		if snap == nil {
			return nil, errors.New("expired changelog ancestry, rebuild current from a retained baseline")
		}
	}
	// Validate ancestry before any schema mutation. A stale catalog view
	// must never rename fields backwards even if this attempt later fails.
	cur, err = l.ensureCurrent(ctx, topic, log, cur)
	if err != nil {
		return nil, err
	}
	slices.Reverse(chain)
	for _, end := range windowEnds(chain) {
		cur, err = mergeWindow(ctx, topic, log, cur, from, end)
		if err != nil {
			return nil, err
		}
		from = end
	}
	return cur, nil
}

// Bound catch-up by complete snapshots. File sizes are compressed estimates;
// an unusually large individual snapshot remains an indivisible unit.
func windowEnds(chain []*table.Snapshot) []int64 {
	var ends []int64
	var rows, size int64
	for i, snap := range chain {
		var props iceberg.Properties
		if snap.Summary != nil {
			props = snap.Summary.Properties
		}
		n, _ := strconv.ParseInt(props["added-records"], 10, 64)
		b, _ := strconv.ParseInt(props["added-files-size"], 10, 64)
		rows += n
		size += b
		if rows >= 20000 || size >= 8<<20 || i+1 == len(chain) {
			ends = append(ends, snap.SnapshotID)
			rows, size = 0, 0
		}
	}
	return ends
}

func mergeWindow(ctx context.Context, topic string, log, cur *table.Table, from, to int64) (*table.Table, error) {
	changes, err := readChanges(ctx, log, from, to)
	if err != nil {
		return nil, fmt.Errorf("read %s after snapshot %d: %w", topic, from, err)
	}
	if len(changes) > 0 && changes[0].op == "c" && len(changes[0].unchanged) > 0 {
		if err := resolveSplitMove(ctx, log, from, &changes[0]); err != nil {
			return nil, fmt.Errorf("resolve split move for %s: %w", topic, err)
		}
	}
	rows, filter, err := foldChanges(ctx, cur, changes)
	if err != nil {
		return nil, fmt.Errorf("merge %s: %w", topic, err)
	}
	props := iceberg.Properties{watermark: strconv.FormatInt(to, 10)}
	txn := cur.NewTransaction()
	if err := txn.AssertRefSnapshotID(table.MainBranch); err != nil {
		return nil, err
	}
	reader, err := currentReader(cur, rows)
	if err != nil {
		return nil, err
	}
	defer reader.Release()
	if len(changes) == 0 {
		err = txn.Append(ctx, reader, props)
	} else {
		err = txn.Overwrite(ctx, reader, props, table.WithOverwriteFilter(filter), table.WithOverwriteConcurrency(2))
	}
	if err != nil {
		return nil, fmt.Errorf("stage current %s: %w", topic, err)
	}
	result, err := txn.Commit(ctx)
	if err != nil {
		return nil, fmt.Errorf("commit current %s: %w", topic, err)
	}
	return result, nil
}

// Text-mode source data and SQL NULLs are retained separately.
type image map[string]any
type currentRows map[string]image

var errSplitMove = errors.New("missing old row for primary key move")

func foldChanges(ctx context.Context, cur *table.Table, changes []change) (currentRows, iceberg.BooleanExpression, error) {
	rows := currentRows{}
	rebuild := false
	var filter iceberg.BooleanExpression = iceberg.AlwaysTrue{}
	keys := map[string]struct{}{}
	for i := len(changes) - 1; i >= 0; i-- {
		if changes[i].op == "t" {
			changes = changes[i+1:]
			rebuild = true
			break
		}
		keys[changes[i].key] = struct{}{}
	}
	if !rebuild && len(keys) > 0 {
		// Iceberg projects the key filter onto the bucket partition spec. Its
		// copy-on-write overwrite preserves other rows in partially matched files.
		filter = iceberg.IsIn(iceberg.Reference(keyColumn), slices.Sorted(maps.Keys(keys))...)
		if cur.CurrentSnapshot() != nil {
			if err := readCurrentRows(ctx, cur, filter, rows); err != nil {
				return nil, nil, err
			}
		}
	}
	var deleted change
	for _, c := range changes {
		prior := rows[c.key]
		if c.op == "d" {
			deleted = c
			deleted.values = prior
			delete(rows, c.key)
			continue
		}
		if len(c.unchanged) > 0 {
			if c.op == "c" {
				if deleted.lsn != c.lsn || deleted.seq+1 != c.seq || deleted.values == nil {
					return nil, nil, errSplitMove
				}
				prior = deleted.values
			}
			if prior == nil {
				return nil, nil, fmt.Errorf("unresolved TOAST at %X/%d", c.lsn, c.seq)
			}
			for _, name := range c.unchanged {
				c.values[name] = prior[name]
			}
		}
		rows[c.key] = c.values
	}
	return rows, filter, nil
}

func currentReader(cur *table.Table, rows currentRows) (array.RecordReader, error) {
	schema, err := table.SchemaToArrowSchema(cur.Schema(), nil, true, false)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return array.NewRecordReader(schema, nil)
	}
	b := array.NewRecordBuilder(memory.NewGoAllocator(), schema)
	defer b.Release()
	columns := schema.Fields()[1:]
	for _, key := range slices.Sorted(maps.Keys(rows)) {
		b.Field(0).(*array.StringBuilder).Append(key)
		for i, col := range columns {
			dest := b.Field(i + 1).(*array.StringBuilder)
			if v := rows[key][col.Name]; v == nil {
				dest.AppendNull()
			} else {
				dest.Append(v.(string))
			}
		}
	}
	batch := b.NewRecordBatch()
	defer batch.Release()
	return array.NewRecordReader(schema, []arrow.RecordBatch{batch})
}
