package contract

import (
	"encoding/json"
	"sluice/internal/event"
	"strings"
	"testing"
)

func TestMask(t *testing.T) {
	c := Contract{Table: "public.t", PII: []Mask{{"name", "hash"}, {"secret", "drop"}}}
	e := event.Event{Table: c.Table, Columns: []event.Column{{Name: "name", OID: 1043}, {Name: "secret"}}, Before: map[string]any{"name": "private", "secret": "private"}, After: map[string]any{"name": nil}, Unchanged: []string{"secret"}}
	m, err := c.MaskEvent(e)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(m)
	if strings.Contains(string(data), "private") || strings.Contains(string(data), "secret") || m.After["name"] != nil || m.Columns[0].OID != 25 || m.SchemaVersion != event.Version(m.Columns) || c.CheckMasked(m) != nil || c.CheckMasked(e) == nil {
		t.Fatal(string(data))
	}
	if e.Columns[0].OID != 1043 || e.Before["name"] != "private" || e.Unchanged[0] != "secret" {
		t.Fatal("mutated input")
	}
	e.Columns[0].Name = "renamed"
	if _, err = c.MaskEvent(e); err == nil {
		t.Fatal("unmapped rename")
	}
}

// SL-F15. A hex-shaped legacy value is not evidence of masking.
func TestUnmarkedDigest(t *testing.T) {
	c := Contract{Table: "public.t", PII: []Mask{{"token", "hash"}}}
	e := event.Event{Table: c.Table, Columns: []event.Column{{Name: "token", OID: 25}}, After: map[string]any{"token": strings.Repeat("a", 64)}}
	if c.CheckMasked(e) == nil {
		t.Fatal("accepted legacy token")
	}
}
