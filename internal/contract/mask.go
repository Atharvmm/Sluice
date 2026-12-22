package contract

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"sluice/internal/event"
	"strings"
)

func (c Contract) Visible(names []string) []string {
	return slices.DeleteFunc(slices.Clone(names), func(name string) bool {
		for _, m := range c.PII {
			if m.Column == name && m.Action == "drop" {
				return true
			}
		}
		return false
	})
}

// MaskID identifies the transform, independent of YAML ordering and table aliases.
func (c Contract) MaskID() string {
	if len(c.PII) == 0 {
		return ""
	}
	parts := make([]string, len(c.PII))
	for i, m := range c.PII {
		parts[i] = m.Column + "=" + m.Action
	}
	slices.Sort(parts)
	return fmt.Sprintf("%x", sha256.Sum256([]byte("v1:"+strings.Join(parts, ","))))
}

// MaskEvent runs before serialization for both WAL and snapshot records.
// A relation may be shared across events, so never edit it in place.
func (c Contract) MaskEvent(e event.Event) (event.Event, error) {
	if c.Table != e.Table {
		return event.Event{}, fmt.Errorf("no matching contract for %s", e.Table)
	}
	if len(c.PII) == 0 {
		return e, nil
	}
	e.Before = maps.Clone(e.Before)
	e.After = maps.Clone(e.After)
	e.Columns = slices.Clone(e.Columns)
	e.Unchanged = c.Visible(e.Unchanged)
	for _, m := range c.PII {
		i := slices.IndexFunc(e.Columns, func(col event.Column) bool { return col.Name == m.Column })
		if i < 0 && e.Op != "t" {
			return event.Event{}, fmt.Errorf("missing masked column %s", m.Column)
		}
		if i >= 0 {
			if e.Columns[i].Key {
				return event.Event{}, fmt.Errorf("masked key %s", m.Column)
			}
			if m.Action == "drop" {
				e.Columns = slices.Delete(e.Columns, i, i+1)
			} else {
				e.Columns[i].OID = 25
				e.Columns[i].Modifier = -1
			}
		}
		for _, row := range []map[string]any{e.Before, e.After} {
			if m.Action == "drop" {
				delete(row, m.Column)
				continue
			}
			if v := row[m.Column]; v != nil {
				s, ok := v.(string)
				if !ok || m.Action != "hash" {
					return event.Event{}, fmt.Errorf("invalid mask input %s", m.Column)
				}
				sum := sha256.Sum256([]byte(s))
				row[m.Column] = hex.EncodeToString(sum[:])
			}
		}
	}
	e.MaskPolicy = c.MaskID()
	e.SchemaVersion = event.Version(e.Columns)
	if err := c.CheckMasked(e); err != nil {
		return event.Event{}, err
	}
	return e, nil
}

// CheckMasked rejects incompatible historical records without logging payloads.
func (c Contract) CheckMasked(e event.Event) error {
	if e.MaskPolicy != c.MaskID() {
		return fmt.Errorf("mask policy mismatch for %s", c.Table)
	}
	if e.Table != c.Table {
		return fmt.Errorf("contract table mismatch")
	}
	for _, m := range c.PII {
		bad := fmt.Errorf("mask violation for %s", m.Column)
		if _, ok := e.Key[m.Column]; ok {
			return bad
		}
		found := false
		for _, col := range e.Columns {
			if col.Name == m.Column {
				found = true
				if col.Key || m.Action != "hash" || col.OID != 25 {
					return bad
				}
			}
		}
		if m.Action == "drop" && slices.Contains(e.Unchanged, m.Column) || m.Action == "hash" && !found && e.Op != "t" {
			return bad
		}
		for _, row := range []map[string]any{e.Before, e.After} {
			v, ok := row[m.Column]
			if !ok {
				continue
			}
			if m.Action != "hash" {
				return bad
			}
			if v == nil {
				continue
			}
			s, ok := v.(string)
			if !ok || len(s) != 64 {
				return bad
			}
			if _, err := hex.DecodeString(s); err != nil {
				return bad
			}
		}
	}
	return nil
}
