package lake

import (
	"sluice/internal/event"
	"sluice/internal/evolution"
	"testing"
)

// SL-F8, S-I5: versioned records must fail before their schema is registered.
func TestFieldIdentity(t *testing.T) {
	l := localLake(t)
	ctx := t.Context()
	e := exampleRow()
	tbl, err := l.Load(ctx, e.Table, []string{"id", "value"})
	if err != nil {
		t.Fatal(err)
	}
	e.Columns = []event.Column{{Name: "id", OID: 20, Key: true}, {Name: "value", OID: 23}}
	e.SchemaVersion = event.Version(e.Columns)
	if _, err := l.Append(ctx, tbl, []event.Event{e}, nil, nil); err == nil {
		t.Fatal("unregistered schema")
	}
	tbl, err = l.Evolve(ctx, tbl, e, evolution.Default())
	if err != nil {
		t.Fatal(err)
	}
	e.After["value"] = "23"
	tbl, err = l.Append(ctx, tbl, []event.Event{e}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	e.Columns[1] = event.Column{Name: "total", OID: 20}
	e.Columns = append(e.Columns, event.Column{Name: "note", OID: 25, NullableAddition: true})
	e.SchemaVersion = event.Version(e.Columns)
	if _, err := l.Evolve(ctx, tbl, e, evolution.Default()); err == nil {
		t.Fatal("implicit rename")
	}
	policy := evolution.Default()
	policy.Rename = map[string]string{"value": "total"}
	tbl, err = l.Evolve(ctx, tbl, e, policy)
	if err != nil {
		t.Fatal(err)
	}
	f := tbl.Schema().Fields()
	if f[11].Name != "total" || f[11].ID != 12 || f[12].Name != "note" || f[12].ID != 13 {
		t.Fatal(f)
	}
	if _, err := l.Load(ctx, e.Table, []string{"id", "value"}); err != nil {
		t.Fatal(err)
	}
}
