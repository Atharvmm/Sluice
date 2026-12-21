package lake

import (
	"encoding/json"
	"fmt"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go/table"
	"sluice/internal/event"
)

func buildReader(t *table.Table, events []event.Event) (array.RecordReader, error) {
	schema, err := table.SchemaToArrowSchema(t.Schema(), nil, true, false)
	if err != nil {
		return nil, err
	}
	if len(events) == 0 {
		return array.NewRecordReader(schema, nil)
	}
	topic := t.Properties()["sluice.topic"]
	cols := schema.Fields()[envelopeFields:]
	known := make(map[string]bool, len(cols))
	for _, f := range cols {
		known[f.Name] = true
	}
	b := array.NewRecordBuilder(memory.NewGoAllocator(), schema)
	defer b.Release()
	for _, e := range events {
		if e.Table != topic || e.SchemaVersion != 1 || e.Seq > math.MaxInt64 {
			return nil, fmt.Errorf("invalid table, schema version or sequence at %s", e.LSN)
		}
		for _, image := range []map[string]any{e.Key, e.Before, e.After} {
			for name := range image {
				if !known[name] {
					return nil, fmt.Errorf("unknown column %q", name)
				}
			}
		}
		for _, name := range e.Unchanged {
			if !known[name] {
				return nil, fmt.Errorf("unknown unchanged column %q", name)
			}
		}
		b.Field(0).(*array.StringBuilder).Append(e.Op)
		b.Field(1).(*array.StringBuilder).Append(e.LSN)
		b.Field(2).(*array.Int64Builder).Append(int64(e.Seq))
		b.Field(3).(*array.Int64Builder).Append(int64(e.TxID))
		b.Field(4).(*array.TimestampBuilder).Append(arrow.Timestamp(e.TS.UnixMicro()))
		b.Field(5).(*array.Int32Builder).Append(int32(e.SchemaVersion))
		for i, v := range []any{e.Key, e.Before, e.After, e.Unchanged} {
			data, err := json.Marshal(v)
			if err != nil {
				return nil, fmt.Errorf("encode field %d: %w", i, err)
			}
			b.Field(6 + i).(*array.StringBuilder).Append(string(data))
		}
		values := e.After
		if e.Op == "d" {
			values = e.Key
		}
		for i, f := range cols {
			dest := b.Field(envelopeFields + i).(*array.StringBuilder)
			switch value := values[f.Name].(type) {
			case nil:
				dest.AppendNull()
			case string:
				dest.Append(value)
			default:
				return nil, fmt.Errorf("expected text for %s", f.Name)
			}
		}
	}
	batch := b.NewRecordBatch()
	defer batch.Release()
	return array.NewRecordReader(schema, []arrow.RecordBatch{batch})
}
