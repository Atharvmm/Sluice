package lake

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/jackc/pglogrepl"
)

type change struct {
	op, key   string
	lsn       pglogrepl.LSN
	seq       int64
	unchanged []string
	values    image
}

func readChanges(ctx context.Context, log *table.Table, from, to int64) ([]change, error) {
	plan := log.NewIncrementalAppendScan().ToSnapshot(to)
	if from != 0 {
		plan = plan.FromSnapshotExclusive(from)
	}
	tasks, err := plan.PlanFiles(ctx)
	if err != nil || len(tasks) == 0 {
		return nil, err
	}
	scan := log.Scan(table.WithMaxConcurrency(2))
	schema, records, err := scan.ReadTasks(ctx, tasks)
	if err != nil {
		return nil, err
	}
	names := make(map[string]string)
	current := log.Schema()
	for _, version := range log.Schemas() {
		for _, f := range version.Fields()[envelopeFields:] {
			if now, ok := current.FindFieldByID(f.ID); ok {
				names[f.Name] = now.Name
			}
		}
	}
	fields := schema.Fields()
	var changes []change
	for record, err := range records {
		if err != nil {
			return nil, err
		}
		for i := 0; i < int(record.NumRows()); i++ {
			change, err := decodeChange(record, i, fields, names)
			if err != nil {
				record.Release()
				return nil, err
			}
			changes = append(changes, change)
		}
		record.Release()
	}
	// Neither manifest order nor day partition order is WAL order.
	slices.SortFunc(changes, func(a, b change) int {
		if n := cmp.Compare(a.lsn, b.lsn); n != 0 {
			return n
		}
		if a.op == "r" && b.op != "r" {
			return -1
		}
		if a.op != "r" && b.op == "r" {
			return 1
		}
		return cmp.Compare(a.seq, b.seq)
	})
	return changes, nil
}

func decodeChange(r arrow.RecordBatch, i int, fields []arrow.Field, names map[string]string) (change, error) {
	get := func(col int) string { return strings.Clone(r.Column(col).ValueStr(i)) }
	c := change{op: get(0), key: get(6)}
	var err error
	c.lsn, err = pglogrepl.ParseLSN(get(1))
	if err != nil {
		return c, err
	}
	c.seq = r.Column(2).(interface{ Value(int) int64 }).Value(i)
	switch c.op {
	case "t":
		return c, nil
	case "d", "c", "u", "r":
	default:
		return c, fmt.Errorf("unknown operation %s", c.op)
	}
	if c.key == "null" || c.key == "" {
		return c, fmt.Errorf("missing key at %s", c.lsn)
	}
	if err := json.Unmarshal([]byte(get(9)), &c.unchanged); err != nil {
		return c, fmt.Errorf("read TOAST marker: %w", err)
	}
	for j, name := range c.unchanged {
		if names[name] == "" {
			return c, fmt.Errorf("unknown unchanged column %q", name)
		}
		c.unchanged[j] = names[name]
	}
	c.values = readImage(r, i, fields, envelopeFields)
	return c, nil
}

func readImage(r arrow.RecordBatch, row int, fields []arrow.Field, start int) image {
	out := make(image, len(fields)-start)
	for col := start; col < len(fields); col++ {
		if !r.Column(col).IsNull(row) {
			out[fields[col].Name] = strings.Clone(r.Column(col).ValueStr(row))
		}
	}
	return out
}

func readCurrentRows(ctx context.Context, cur *table.Table, filter iceberg.BooleanExpression, out currentRows) error {
	schema, records, err := cur.Scan(table.WithRowFilter(filter), table.WithMaxConcurrency(2)).ToArrowRecords(ctx)
	if err != nil {
		return err
	}
	fields := schema.Fields()
	for r, err := range records {
		if err != nil {
			return err
		}
		for i := 0; i < int(r.NumRows()); i++ {
			key := strings.Clone(r.Column(0).ValueStr(i))
			if _, exists := out[key]; exists {
				r.Release()
				return fmt.Errorf("duplicate current key")
			}
			out[key] = readImage(r, i, fields, 1)
		}
		r.Release()
	}
	return nil
}

// A key move emits adjacent delete/insert records. If the delete was already
// merged, recover only the missing columns by following that key backwards.
// Keep one changelog snapshot in memory and never rewrite unrelated buckets.
func resolveSplitMove(ctx context.Context, log *table.Table, from int64, insert *change) error {
	missing := make(map[string]bool, len(insert.unchanged))
	for _, name := range insert.unchanged {
		missing[name] = true
	}
	var key string
	lsn, seq := insert.lsn, insert.seq
	for from != 0 {
		snapshot := log.SnapshotByID(from)
		if snapshot == nil {
			return fmt.Errorf("missing snapshot %d: %w", from, errSplitMove)
		}
		var parent int64
		if snapshot.ParentSnapshotID != nil {
			parent = *snapshot.ParentSnapshotID
		}
		rows, err := readChanges(ctx, log, parent, from)
		if err != nil {
			return err
		}
		for i := len(rows) - 1; i >= 0; i-- {
			r := rows[i]
			if key == "" {
				if r.op != "d" || r.lsn != lsn || r.seq+1 != seq {
					return errSplitMove
				}
				key = r.key
				continue
			}
			if r.op == "t" {
				return errSplitMove
			}
			if r.key != key {
				continue
			}
			if r.op == "d" {
				return errSplitMove
			}
			for name := range missing {
				if !slices.Contains(r.unchanged, name) {
					insert.values[name] = r.values[name]
					delete(missing, name)
				}
			}
			if len(missing) == 0 {
				insert.unchanged = nil
				return nil
			}
			if r.op == "c" {
				// The old key may itself have arrived through another move.
				key, lsn, seq = "", r.lsn, r.seq
			}
		}
		from = parent
	}
	return errSplitMove
}
