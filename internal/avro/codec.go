package avro

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/linkedin/goavro/v2"
	"sluice/internal/event"
)

func nativeImage(values map[string]any) any {
	if values == nil {
		return nil
	}
	out := make(map[string]any, len(values))
	for name, value := range values {
		if value != nil {
			value = goavro.Union("string", value)
		}
		out[name] = value
	}
	return goavro.Union("map", out)
}

func (c *codec) Encode(e event.Event) ([]byte, []byte, error) {
	if err := validate(e); err != nil {
		return nil, nil, err
	}
	key, err := json.Marshal(e.Key)
	if err != nil {
		return nil, nil, fmt.Errorf("marshal key: %w", err)
	}
	record := map[string]any{
		"op": e.Op, "table": e.Table, "lsn": e.LSN, "seq": int64(e.Seq), "tx_id": int64(e.TxID),
		"ts": e.TS, "schema_version": int32(e.SchemaVersion),
		"key": nativeImage(e.Key), "before": nativeImage(e.Before), "after": nativeImage(e.After),
	}
	if e.Unchanged != nil {
		record["unchanged"] = goavro.Union("array", e.Unchanged)
	}
	if e.Columns != nil {
		columns := make([]any, len(e.Columns))
		for i, f := range e.Columns {
			columns[i] = map[string]any{"name": f.Name, "oid": int64(f.OID), "modifier": f.Modifier, "key": f.Key, "nullable_addition": f.NullableAddition}
		}
		record["columns"] = goavro.Union("array", columns)
	}
	frame := binary.BigEndian.AppendUint32([]byte{0}, c.id)
	data, err := c.wire.BinaryFromNative(frame, record)
	if err != nil {
		return nil, nil, fmt.Errorf("encode Avro envelope: %w", err)
	}
	return key, data, nil
}

func (c *codec) Decode(data []byte) (event.Event, error) {
	var e event.Event
	if bytes.HasPrefix(bytes.TrimSpace(data), []byte("{")) {
		legacy, err := (event.JSON{}).Decode(data)
		if err != nil {
			return e, err
		}
		e = legacy
	} else {
		if len(data) < 5 || data[0] != 0 {
			return e, errors.New("invalid Avro framing or unknown schema ID")
		}
		if !boundedFrame(data[5:]) {
			return e, errors.New("invalid or oversized Avro payload")
		}
		if err := c.checkID(binary.BigEndian.Uint32(data[1:5])); err != nil {
			return e, err
		}
		native, rest, err := c.wire.NativeFromBinary(data[5:])
		if err != nil {
			return e, fmt.Errorf("decode Avro envelope: %w", err)
		}
		if len(rest) != 0 {
			return e, errors.New("trailing Avro data")
		}
		e, err = fromRecord(native.(map[string]any))
		if err != nil {
			return event.Event{}, err
		}
	}
	if err := validate(e); err != nil {
		return event.Event{}, err
	}
	return e, nil
}

// Non-null goavro unions are single-entry maps keyed by the chosen type.
func imageOf(v any) map[string]any {
	if v == nil {
		return nil
	}
	values := v.(map[string]any)["map"].(map[string]any)
	for key, val := range values {
		if val != nil {
			values[key] = val.(map[string]any)["string"]
		}
	}
	return values
}

func fromRecord(r map[string]any) (event.Event, error) {
	seq, tx := r["seq"].(int64), r["tx_id"].(int64)
	if seq < 0 || tx < 0 || tx > math.MaxUint32 {
		return event.Event{}, errors.New("invalid event sequence or transaction ID")
	}
	e := event.Event{Op: r["op"].(string), Table: r["table"].(string), LSN: r["lsn"].(string),
		Seq: uint64(seq), TxID: uint32(tx), TS: r["ts"].(time.Time), SchemaVersion: int(r["schema_version"].(int32)),
		Key: imageOf(r["key"]), Before: imageOf(r["before"]), After: imageOf(r["after"])}
	if v := r["unchanged"]; v != nil {
		names := v.(map[string]any)["array"].([]any)
		e.Unchanged = make([]string, len(names))
		for i, name := range names {
			e.Unchanged[i] = name.(string)
		}
	}
	if v := r["columns"]; v != nil {
		cols := v.(map[string]any)["array"].([]any)
		e.Columns = make([]event.Column, len(cols))
		for i, f := range cols {
			col := f.(map[string]any)
			oid := col["oid"].(int64)
			if oid <= 0 || oid > math.MaxUint32 {
				return event.Event{}, errors.New("invalid column OID")
			}
			e.Columns[i] = event.Column{Name: col["name"].(string), OID: uint32(oid), Modifier: col["modifier"].(int32), Key: col["key"].(bool), NullableAddition: col["nullable_addition"].(bool)}
		}
	}
	return e, nil
}
