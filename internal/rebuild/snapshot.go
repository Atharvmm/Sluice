package rebuild

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/event"
	"sluice/internal/source"
)

// snapshot is a point-in-time rebuild, with no WAL handoff. It never creates,
// advances or drops a replication slot. All input rows share one MVCC snapshot.
func (o Options) snapshot(ctx context.Context, k *kgo.Client) (int64, []string, error) {
	if o.DSN == "" {
		return 0, nil, errors.New("snapshot mode requires DATABASE_URL")
	}
	db, err := pgx.Connect(ctx, o.DSN)
	if err != nil {
		return 0, nil, fmt.Errorf("connect snapshot source: %w", err)
	}
	defer db.Close(ctx)
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return 0, nil, err
	}
	defer tx.Rollback(ctx)
	name := pgx.Identifier(strings.Split(o.Contract.Table, ".")).Sanitize()
	if _, err = tx.Exec(ctx, "SET LOCAL row_security = off; LOCK TABLE "+name+" IN ACCESS SHARE MODE"); err != nil {
		return 0, nil, err
	}
	columns, err := o.Contract.Validate(ctx, db)
	if err != nil {
		return 0, nil, err
	}
	columns = o.Contract.Visible(columns)
	var point string
	var ts time.Time
	if err = tx.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text, transaction_timestamp()").Scan(&point, &ts); err != nil {
		return 0, nil, err
	}
	order := make([]string, len(o.Contract.PrimaryKey))
	for i, col := range o.Contract.PrimaryKey {
		order[i] = pgx.Identifier{col}.Sanitize()
	}
	rows, err := tx.Query(ctx, "SELECT * FROM "+name+" ORDER BY "+strings.Join(order, ", "), pgx.QueryResultFormats{pgx.TextFormatCode})
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	fields := rows.FieldDescriptions()
	desc := make([]event.Column, len(fields))
	for i, f := range fields {
		desc[i] = event.Column{Name: f.Name, OID: f.DataTypeOID, Modifier: f.TypeModifier, Key: slices.Contains(o.Contract.PrimaryKey, f.Name)}
	}
	publish := source.Publisher(k, o.Codec)
	var batch []event.Event
	var count int64
	size := 0
	for rows.Next() {
		e := event.Event{Table: o.Contract.Table, Op: "r", LSN: point, Seq: uint64(count), TS: ts.UTC(), Columns: slices.Clone(desc), SchemaVersion: event.Version(desc), After: map[string]any{}, Key: map[string]any{}}
		for i, raw := range rows.RawValues() {
			size += len(raw) + len(fields[i].Name) + 64
			if fields[i].Format != pgx.TextFormatCode || !utf8.Valid(raw) {
				return 0, nil, fmt.Errorf("invalid text for column %s", fields[i].Name)
			}
			var value any
			if raw != nil {
				value = string(raw)
			}
			e.After[fields[i].Name] = value
			if desc[i].Key {
				e.Key[fields[i].Name] = value
			}
		}
		e, err = o.Contract.MaskEvent(e)
		if err != nil {
			return 0, nil, err
		}
		e.Table = o.Target
		count++
		batch = append(batch, e)
		if len(batch) == 512 || size >= 4<<20 {
			if err = publish(ctx, batch); err != nil {
				return 0, nil, err
			}
			batch = nil
			size = 0
		}
	}
	if err = rows.Err(); err != nil {
		return 0, nil, err
	}
	if err = tx.Commit(ctx); err != nil {
		return 0, nil, err
	}
	if len(batch) > 0 {
		err = publish(ctx, batch)
	}
	return count, columns, err
}
