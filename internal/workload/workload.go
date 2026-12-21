// Package workload implements the deterministic S1.1 source fixture and oracle.
package workload

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Change describes one deterministic planned source mutation.
type Change struct {
	Table   string
	PK      int64
	Op      string
	Payload string
}

// Plan creates n deterministic operations in repeating groups of four inserts,
// four updates and four deletes, so every update/delete references an inserted key.
func Plan(n, batch int) ([]Change, error) {
	if n < 0 || batch <= 0 {
		return nil, errors.New("n must be non-negative and batch must be positive")
	}
	out := make([]Change, n)
	for i := range out {
		out[i] = changeAt(i)
	}
	return out, nil
}

// Setup creates source tables and an independent committed-transaction oracle.
func Setup(ctx context.Context, conn *pgx.Conn) error {
	for _, stmt := range []string{
		`CREATE TABLE IF NOT EXISTS public.orders (id bigint PRIMARY KEY, value text NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS public.order_items (id bigint PRIMARY KEY, value text NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS public.products (id bigint PRIMARY KEY, value text NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS public.price_history (id bigint PRIMARY KEY, value text NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS public.sluice_oracle (txid bigint NOT NULL, seq integer NOT NULL, table_name text NOT NULL, pk bigint NOT NULL, op text NOT NULL, payload text NOT NULL, PRIMARY KEY(txid,seq))`,
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("setup workload schema: %w", err)
		}
	}
	return nil
}

// Generate applies n changes in transactions of at most batch changes. Source
// mutations and oracle rows commit atomically. Memory use is O(batch).
func Generate(ctx context.Context, conn *pgx.Conn, n, batch int) error {
	if n < 0 || batch <= 0 {
		return errors.New("n must be non-negative and batch must be positive")
	}
	for start := 0; start < n; {
		end := start + batch
		if end > n {
			end = n
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return fmt.Errorf("begin workload transaction: %w", err)
		}
		var txid int64
		if err = tx.QueryRow(ctx, `SELECT pg_current_xact_id()::text::bigint`).Scan(&txid); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("read transaction id: %w", err)
		}
		b := &pgx.Batch{}
		for i := start; i < end; i++ {
			c := changeAt(i)
			switch c.Op {
			case "c":
				b.Queue(`INSERT INTO `+c.Table+`(id,value) VALUES($1,$2)`, c.PK, c.Payload)
			case "u":
				b.Queue(`UPDATE `+c.Table+` SET value=$2 WHERE id=$1`, c.PK, c.Payload)
			case "d":
				b.Queue(`DELETE FROM `+c.Table+` WHERE id=$1`, c.PK)
			}
			b.Queue(`INSERT INTO public.sluice_oracle(txid,seq,table_name,pk,op,payload) VALUES($1,$2,$3,$4,$5,$6)`, txid, i-start, c.Table, c.PK, c.Op, c.Payload)
		}
		results := tx.SendBatch(ctx, b)
		for i := start; i < end; i++ {
			for j := 0; j < 2; j++ {
				tag, e := results.Exec()
				if e != nil {
					err = e
					break
				}
				if tag.RowsAffected() != 1 {
					err = fmt.Errorf("statement affected %d rows, want 1", tag.RowsAffected())
					break
				}
			}
			if err != nil {
				break
			}
		}
		closeErr := results.Close()
		if err == nil {
			err = closeErr
		}
		if err == nil {
			err = tx.Commit(ctx)
		} else {
			_ = tx.Rollback(ctx)
		}
		if err != nil {
			return fmt.Errorf("generate rows %d..%d: %w", start, end, err)
		}
		start = end
	}
	return nil
}

func changeAt(i int) Change {
	tables := [...]string{"public.orders", "public.order_items", "public.products", "public.price_history"}

	phase := (i / 4) % 3
	return Change{Table: tables[i%len(tables)], PK: int64(i/12*4 + i%4 + 1), Op: [...]string{"c", "u", "d"}[phase], Payload: fmt.Sprintf("sluice-%c-%06d", [...]byte{'c', 'u', 'd'}[phase], i+1)}
}
