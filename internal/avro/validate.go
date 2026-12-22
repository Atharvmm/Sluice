package avro

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"unicode/utf8"

	"sluice/internal/event"
)

func validate(e event.Event) error {
	if len(e.Columns) > maxColumns || len(e.Key) > maxColumns || len(e.After) > maxColumns || len(e.Before) > maxColumns || len(e.Unchanged) > maxColumns {
		return errors.New("too many event fields")
	}
	ns, name, ok := strings.Cut(e.Table, ".")
	if !ok || ns == "" || name == "" || strings.Contains(name, ".") || !utf8.ValidString(e.Table) {
		return errors.New("invalid schema-qualified table")
	}
	high, low, ok := strings.Cut(e.LSN, "/")
	h, eh := strconv.ParseUint(high, 16, 32)
	l, el := strconv.ParseUint(low, 16, 32)
	if !ok || len(high) > 8 || len(low) > 8 || eh != nil || el != nil || h|l == 0 {
		return errors.New("invalid source LSN")
	}
	if e.Seq > math.MaxInt64 || e.TS.IsZero() || e.SchemaVersion != event.Version(e.Columns) {
		return errors.New("invalid sequence, timestamp or schema version")
	}
	switch e.Op {
	case "t":
		if e.Key != nil || e.Before != nil || e.After != nil || len(e.Unchanged) > 0 {
			return errors.New("truncate with row data")
		}
	case "d":
		if e.After != nil || len(e.Unchanged) > 0 {
			return errors.New("delete with new row data")
		}
	case "r", "c", "u":
		if len(e.After) == 0 {
			return errors.New("missing new row image")
		}
	default:
		return errors.New("invalid event operation")
	}
	if e.Op != "t" && len(e.Key) == 0 {
		return errors.New("missing event key")
	}
	cols := make(map[string]bool, len(e.Columns))
	for _, f := range e.Columns {
		if _, exists := cols[f.Name]; exists || f.Name == "" || !utf8.ValidString(f.Name) || f.OID == 0 {
			return errors.New("invalid relation column")
		}
		cols[f.Name] = f.Key
		if e.Op != "t" && f.Key && e.Key[f.Name] == nil {
			return errors.New("missing primary key column")
		}
	}
	for k, v := range e.Key {
		if v == nil || len(cols) > 0 && !cols[k] {
			return errors.New("invalid primary key value")
		}
	}
	for _, image := range []map[string]any{e.Key, e.Before, e.After} {
		for k, v := range image {
			if _, ok := cols[k]; k == "" || !utf8.ValidString(k) || len(cols) > 0 && !ok {
				return fmt.Errorf("invalid image column %q", k)
			}
			if text, ok := v.(string); v != nil && (!ok || !utf8.ValidString(text)) {
				return fmt.Errorf("invalid text for %s", k)
			}
		}
	}
	for _, name := range e.Unchanged {
		if _, known := cols[name]; name == "" || !utf8.ValidString(name) || len(cols) > 0 && !known {
			return errors.New("invalid unchanged column")
		}
		if _, present := e.After[name]; present {
			return errors.New("unchanged column also present in row image")
		}
	}
	return nil
}
