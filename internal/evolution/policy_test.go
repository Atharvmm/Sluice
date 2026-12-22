package evolution

import (
	"sluice/internal/event"
	"testing"
)

// SL-F8: allow a nullable addition, safe widening, or an explicit rename.
// A numeric narrowing, implicit drop and new PK must each stop the table.
func TestPolicy(t *testing.T) {
	old := []event.Column{{Name: "id", OID: 20, Key: true}, {Name: "n", OID: 23}}
	for _, tc := range []struct {
		change event.Column
		rename bool
		valid  bool
	}{
		{event.Column{Name: "n", OID: 20}, false, true},
		{event.Column{Name: "n", OID: 21}, false, false},
		{event.Column{Name: "x", OID: 23}, false, false},
		{event.Column{Name: "x", OID: 23}, true, true},
		{event.Column{Name: "n", OID: 25}, false, false},
		{event.Column{Name: "n", OID: 23, Key: true}, false, false},
	} {
		p := Default()
		if tc.rename {
			p.Rename = map[string]string{"n": "x"}
		}
		_, err := p.Diff(old, []event.Column{old[0], tc.change})
		if (err == nil) != tc.valid {
			t.Fatal(tc, err)
		}
	}
	delta, err := Default().Diff(old, append(old, event.Column{Name: "note", OID: 25, NullableAddition: true}))
	if err != nil || len(delta.Add) != 1 {
		t.Fatal(delta, err)
	}
	if _, err := Default().Diff(old, old[:1]); err == nil {
		t.Fatal("implicit drop")
	}
}

// SL-F8: PostgreSQL can backfill defaults invisibly to pgoutput.
func TestNoImplicitBackfill(t *testing.T) {
	old := []event.Column{{Name: "id", OID: 20, Key: true}}
	if _, err := Default().Diff(old, append(old, event.Column{Name: "defaulted", OID: 25})); err == nil {
		t.Fatal("unproven nullable addition")
	}
}
