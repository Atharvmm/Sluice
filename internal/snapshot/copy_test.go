package snapshot

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"sluice/internal/event"
)

type fakeTx struct {
	pgx.Tx
	pages   []*fakePage
	queries []string
	args    [][]any
}

func (tx *fakeTx) Query(ctx context.Context, q string, args ...any) (pgx.Rows, error) {
	if _, bounded := ctx.Deadline(); !bounded {
		return nil, errors.New("missing query deadline")
	}
	if len(tx.pages) == 0 {
		return nil, errors.New("unexpected query")
	}
	page := tx.pages[0]
	tx.pages = tx.pages[1:]
	tx.queries = append(tx.queries, q)
	tx.args = append(tx.args, args)
	return page, nil
}

type fakePage struct {
	pgx.Rows
	names  []string
	rows   [][][]byte
	tables []copyTable
	index  int
	closed bool
}

func (p *fakePage) Next() bool { p.index++; return p.index <= len(p.rows)+len(p.tables) }
func (p *fakePage) Scan(dst ...any) error {
	table := p.tables[p.index-1]
	*dst[0].(*string) = table.schema
	*dst[1].(*string) = table.table
	*dst[2].(*[]string) = table.keys
	*dst[3].(*bool) = table.defaultPK
	*dst[4].(*bool) = table.partitioned
	return nil
}
func (p *fakePage) Close()              { p.closed = true }
func (p *fakePage) Err() error          { return nil }
func (p *fakePage) RawValues() [][]byte { return p.rows[p.index-1] }
func (p *fakePage) FieldDescriptions() []pgconn.FieldDescription {
	fields := make([]pgconn.FieldDescription, len(p.names))
	for i, name := range p.names {
		fields[i].Name = name
	}
	return fields
}

// SL-F1: preserve text keys and continue across equal prefixes and table boundaries.
func TestCopyCompositeKeyset(t *testing.T) {
	a := copyTable{schema: "public", table: "Order", keys: []string{"select", `line"id`}, defaultPK: true}
	b := copyTable{schema: "public", table: "products", keys: []string{"id"}, defaultPK: true}
	cols := []string{"select", `line"id`, "note"}
	pages := []*fakePage{
		{tables: []copyTable{a, b}},
		{names: cols, rows: [][][]byte{{[]byte("9"), []byte("1"), nil}, {[]byte("9"), []byte("2"), {}}}},
		{names: cols, rows: [][][]byte{{[]byte("9"), []byte("10"), []byte("new")}}},
		{names: []string{"id"}, rows: [][][]byte{{[]byte("44")}}},
	}
	tx := &fakeTx{pages: pages}
	ts := time.Unix(33, 0).UTC()
	var got []event.Event
	err := copyRows(t.Context(), tx, "0/42", ts, 2, func(rows []event.Event) error {
		if len(rows) > 2 || len(rows) == 0 {
			t.Fatal(len(rows))
		}
		got = append(got, rows...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 4 || got[0].After["note"] != nil || got[1].After["note"] != "" || got[2].Key[`line"id`] != "10" || got[3].Table != "public.products" {
		t.Fatal(got)
	}
	for i, e := range got {
		if e.Seq != uint64(i) || e.Op != "r" || e.TS != ts || e.LSN != "0/42" || e.SchemaVersion != 1 {
			t.Fatal(e)
		}
	}
	if !strings.Contains(tx.queries[2], `"public"."Order"`) || !strings.Contains(tx.queries[2], `"line""id"`) || !strings.Contains(tx.queries[2], " > ") || strings.Contains(tx.queries[2], "OFFSET") || !reflect.DeepEqual(tx.args[2], []any{pgx.QueryResultFormats{0}, "9", "2", 2}) {
		t.Fatal(tx.queries, tx.args)
	}
	for _, p := range pages {
		if !p.closed {
			t.Fatal("page leaked")
		}
	}
}

// SL-F1, SL-N5: byte limit triggers an early flush and staging errors stop the read.
func TestCopyByteLimitAndFailure(t *testing.T) {
	table := copyTable{schema: "public", table: "orders", keys: []string{"id"}, defaultPK: true}
	payload := make([]byte, 2<<20)
	for i := range payload {
		payload[i] = 'x'
	}
	page := &fakePage{names: []string{"id", "note"}, rows: [][][]byte{{[]byte("1"), payload}, {[]byte("2"), payload}, {[]byte("3"), payload}, {[]byte("4"), payload}}}
	tx := &fakeTx{pages: []*fakePage{{tables: []copyTable{table}}, page}}
	stop := errors.New("staging failed")
	err := copyRows(t.Context(), tx, "0/42", time.Time{}, 100, func(rows []event.Event) error {
		if len(rows) == 0 || len(rows) >= 4 {
			t.Fatal("unbounded chunk", len(rows))
		}
		return stop
	})
	if !errors.Is(err, stop) || !page.closed {
		t.Fatal(err, page.closed)
	}
}

// SL-F1: fail before emitting rows for unsupported identities or ambiguous topic names.
func TestCopyRejectInvalidTable(t *testing.T) {
	for _, tab := range []copyTable{
		{schema: "public", table: "orders", defaultPK: true},
		{schema: "public", table: "orders", keys: []string{"id"}},
		{schema: "public", table: "orders.line", keys: []string{"id"}, defaultPK: true},
	} {
		tx := &fakeTx{pages: []*fakePage{{tables: []copyTable{tab}}}}
		err := copyRows(t.Context(), tx, "0/42", time.Time{}, 10, nil)
		if err == nil || len(tx.queries) != 1 {
			t.Fatal(tab, err)
		}
	}
}
