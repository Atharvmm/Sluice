package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"sluice/internal/event"
)

type copyTable struct {
	schema, table          string
	keys                   []string
	defaultPK, partitioned bool
}

const chunkBytes = 8 << 20

// copyRows reads only the imported snapshot. Emit must stage on a different
// connection because a page can still be open when a byte-limited chunk fills.
func copyRows(ctx context.Context, tx pgx.Tx, lsn string, ts time.Time, limit int, emit func([]event.Event) error) error {
	if limit <= 0 {
		return errors.New("snapshot page size must be positive")
	}
	tables, err := publicationTables(ctx, tx)
	if err != nil {
		return fmt.Errorf("list snapshot tables: %w", err)
	}
	base := event.Event{Op: "r", LSN: lsn, TS: ts.UTC(), SchemaVersion: 1}
	for _, table := range tables {
		base.Table = table.schema + "." + table.table
		var after []any
		for {
			next, count, err := table.page(ctx, tx, base, after, limit, emit)
			if err != nil {
				return fmt.Errorf("copy %s starting at sequence %d: %w", base.Table, base.Seq, err)
			}
			base.Seq += uint64(count)
			if count < limit {
				break
			}
			after = next
		}
	}
	return nil
}

func publicationTables(ctx context.Context, tx pgx.Tx) ([]copyTable, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	// indnkeyatts excludes INCLUDE columns, which are not part of row identity.
	rows, err := tx.Query(ctx, `SELECT p.schemaname,p.tablename,
 ARRAY(SELECT a.attname::text FROM pg_catalog.pg_index i
 CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(num,pos)
 JOIN pg_catalog.pg_attribute a ON a.attrelid=i.indrelid AND a.attnum=k.num
 WHERE i.indrelid=c.oid AND i.indisprimary AND k.pos<=i.indnkeyatts ORDER BY k.pos),
 c.relreplident='d',c.relkind='p'
 FROM pg_catalog.pg_publication_tables p
 JOIN pg_catalog.pg_namespace n ON n.nspname=p.schemaname
 JOIN pg_catalog.pg_class c ON c.relnamespace=n.oid AND c.relname=p.tablename
 WHERE p.pubname='sluice' ORDER BY p.schemaname,p.tablename`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tables []copyTable
	for rows.Next() {
		var t copyTable
		if err := rows.Scan(&t.schema, &t.table, &t.keys, &t.defaultPK, &t.partitioned); err != nil {
			return nil, err
		}
		if !topicPart(t.schema) || !topicPart(t.table) {
			return nil, fmt.Errorf("invalid snapshot topic components %q and %q", t.schema, t.table)
		}
		if !t.defaultPK || len(t.keys) == 0 {
			return nil, fmt.Errorf("%s.%s requires a primary key and default replica identity", t.schema, t.table)
		}
		tables = append(tables, t)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(tables) == 0 {
		return nil, errors.New("empty or missing publication sluice")
	}
	return tables, nil
}

// Reserve the dot as an unambiguous schema/table separator in Kafka topics.
func topicPart(s string) bool {
	for _, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
	}
	return s != ""
}

func (t copyTable) query(after []any, limit int) (string, []any) {
	cols := make([]string, len(t.keys))
	params := make([]string, len(t.keys))
	for i, k := range t.keys {
		cols[i] = pgx.Identifier{k}.Sanitize()
		params[i] = fmt.Sprintf("$%d", i+1)
	}
	keys := strings.Join(cols, ", ")
	from := "ONLY "
	if t.partitioned {
		from = ""
	}
	sql := "SELECT * FROM " + from + pgx.Identifier{t.schema, t.table}.Sanitize()
	args := []any{pgx.QueryResultFormats{pgx.TextFormatCode}}
	if len(after) > 0 {
		sql += " WHERE (" + keys + ") > (" + strings.Join(params, ", ") + ")"
		args = append(args, after...)
	}
	sql += fmt.Sprintf(" ORDER BY %s LIMIT $%d", keys, len(args))
	return sql, append(args, limit)
}

func (t copyTable) page(ctx context.Context, tx pgx.Tx, base event.Event, after []any, limit int, emit func([]event.Event) error) ([]any, int, error) {
	ctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	sql, args := t.query(after, limit)
	rows, err := tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	fields := rows.FieldDescriptions()
	for _, field := range fields {
		if field.DataTypeOID != 0 {
			base.Columns = append(base.Columns, event.Column{Name: field.Name, OID: field.DataTypeOID, Modifier: field.TypeModifier, Key: slices.Contains(t.keys, field.Name)})
		}
	}
	base.SchemaVersion = event.Version(base.Columns)
	var batch []event.Event
	next := make([]any, len(t.keys))
	count, size := 0, 2 // array brackets
	for rows.Next() {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		e := base
		e.Seq += uint64(count)
		e.After = make(map[string]any, len(fields))
		e.Key = make(map[string]any, len(t.keys))
		// RawValues aliases pgx's receive buffer. Convert to owned strings before Next.
		rawSize := 0
		for i, v := range rows.RawValues() {
			rawSize += len(v)
			if rawSize > chunkBytes || !utf8.Valid(v) || fields[i].Format != pgx.TextFormatCode {
				return nil, 0, fmt.Errorf("oversized or invalid text row at sequence %d", e.Seq)
			}
			if v == nil {
				e.After[fields[i].Name] = nil
			} else {
				e.After[fields[i].Name] = string(v)
			}
		}
		for i, k := range t.keys {
			if e.After[k] == nil {
				return nil, 0, fmt.Errorf("missing snapshot key %q", k)
			}
			e.Key[k] = e.After[k]
			next[i] = e.After[k]
		}
		encoded, err := json.Marshal(e)
		if err != nil {
			return nil, 0, fmt.Errorf("size snapshot event: %w", err)
		}
		if len(encoded)+2 > chunkBytes {
			return nil, 0, fmt.Errorf("snapshot event %d exceeds %d bytes", e.Seq, chunkBytes)
		}
		if size+len(encoded)+1 > chunkBytes && len(batch) > 0 {
			if err := emit(batch); err != nil {
				return nil, 0, err
			}
			batch, size = nil, 2
		}
		if len(batch) > 0 {
			size++
		}
		size += len(encoded)
		batch = append(batch, e)
		count++
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	if len(batch) > 0 {
		if err := emit(batch); err != nil {
			return nil, 0, err
		}
	}
	return next, count, nil
}
