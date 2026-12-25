//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"reflect"
	"sluice/internal/source"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	tc "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"sluice/internal/event"
	"sluice/internal/snapshot"
)

func snapshotDB(t *testing.T, opts ...tc.ContainerCustomizer) (context.Context, *pgx.Conn, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	t.Cleanup(cancel)
	defaults := []tc.ContainerCustomizer{
		postgres.WithPassword(rand.Text()),
		tc.WithCmd("postgres", "-c", "wal_level=logical", "-c", "max_replication_slots=8", "-c", "max_wal_senders=8"),
		postgres.BasicWaitStrategies(),
	}
	pg, err := postgres.Run(ctx, "postgres:17.6-alpine", append(defaults, opts...)...)
	tc.CleanupContainer(t, pg)
	if err != nil {
		t.Fatal(err)
	}
	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	if _, err := db.Exec(ctx, `CREATE TABLE public.orders(id bigint PRIMARY KEY,value text NOT NULL); CREATE PUBLICATION sluice FOR TABLE public.orders`); err != nil {
		t.Fatal(err)
	}
	return ctx, db, dsn
}

// SL-F1: concurrent writes after each staged chunk must appear in the stream
// beginning at the exported snapshot point, with snapshot keys unique.
func TestSnapshotConcurrentWrites(t *testing.T) {
	ctx, db, dsn := snapshotDB(t)
	if _, err := db.Exec(ctx, `INSERT INTO public.orders SELECT id,'base' FROM generate_series(1,20) id`); err != nil {
		t.Fatal(err)
	}

	events := make([]event.Event, 0, 32)
	wrote := false
	opts := snapshot.Options{Batch: 5, AfterChunk: func(chunk int) error {
		if chunk == 1 && !wrote {
			wrote = true
			_, err := db.Exec(ctx, `INSERT INTO public.orders VALUES(21,'during'),(22,'during'); UPDATE public.orders SET value='changed' WHERE id=2; DELETE FROM public.orders WHERE id=3`)
			return err
		}
		return nil
	}, Publish: func(_ context.Context, batch []event.Event) error {

		events = append(events, batch...)
		return nil
	}}
	if err := snapshot.Bootstrap(ctx, dsn, opts); err != nil {
		t.Fatal(err)
	}
	if len(events) != 20 {
		t.Fatalf("snapshot emitted %d events, want 20", len(events))
	}
	for i, e := range events {
		if e.Op != "r" || e.Key["id"] != fmt.Sprint(i+1) || e.Seq != uint64(i) || e.After["value"] != "base" || e.LSN != events[0].LSN {
			t.Fatal(e)
		}
	}
	changes := readTx(t, ctx, dsn)
	if len(changes) != 4 {
		t.Fatal(changes)
	}
	for i, want := range []string{"c21", "c22", "u2", "d3"} {
		e := changes[i]
		if e.Op+fmt.Sprint(e.Key["id"]) != want || e.Seq != uint64(i) || e.LSN == events[0].LSN {
			t.Fatal(e)
		}
	}
	if changes[2].After["value"] != "changed" {
		t.Fatal(changes)
	}
}

func readTx(t *testing.T, ctx context.Context, dsn string) []event.Event {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c, start, err := source.Open(ctx, dsn, false)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	stop := errors.New("observed transaction")
	var result []event.Event
	stream := source.Stream{Batch: 100, Confirmed: start, Publish: func(_ context.Context, rows []event.Event) error {
		result = append(result, rows...)
		return stop
	}}
	if err := stream.Run(ctx, c); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	return result
}

// SL-F1: failed staging must publish nothing; retry takes a fresh snapshot.
func TestSnapshotGenerationRestart(t *testing.T) {
	ctx, db, dsn := snapshotDB(t)
	if _, err := db.Exec(ctx, `INSERT INTO public.orders SELECT id,'base' FROM generate_series(1,12) id`); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("stop after first staged chunk")
	var published []event.Event
	err := snapshot.Bootstrap(ctx, dsn, snapshot.Options{Batch: 4, AfterChunk: func(chunk int) error {
		if chunk == 1 {
			return boom
		}
		return nil
	}, Publish: func(_ context.Context, b []event.Event) error { published = append(published, b...); return nil }})
	if !errors.Is(err, boom) {
		t.Fatalf("got %v, want injected error", err)
	}
	if len(published) != 0 {
		t.Fatalf("failed export published %d rows", len(published))
	}
	if _, err := db.Exec(ctx, `INSERT INTO public.orders VALUES(13,'retry')`); err != nil {
		t.Fatal(err)
	}
	opts := snapshot.Options{Batch: 4, Publish: func(_ context.Context, b []event.Event) error {
		published = append(published, b...)
		if len(published) == 8 {
			return boom
		}
		return nil
	}}
	if err := snapshot.Bootstrap(ctx, dsn, opts); !errors.Is(err, boom) {
		t.Fatalf("second chunk error: %v", err)
	}
	if _, err := db.Exec(ctx, "INSERT INTO public.orders VALUES (14,'after')"); err != nil {
		t.Fatal(err)
	}
	if err := snapshot.Bootstrap(ctx, dsn, opts); err != nil {
		t.Fatal(err)
	}
	if err := snapshot.Bootstrap(ctx, dsn, opts); err != nil {
		t.Fatal(err)
	}
	if len(published) != 17 || !reflect.DeepEqual(published[4:8], published[8:12]) {
		t.Fatalf("unexpected replay: %+v", published)
	}
	for i, e := range append(published[:4:4], published[8:]...) {
		if e.Key["id"] != fmt.Sprint(i+1) || e.Seq != uint64(i) {
			t.Fatal(e)
		}
	}
	changes := readTx(t, ctx, dsn)
	if len(changes) != 1 || changes[0].Key["id"] != "14" {
		t.Fatalf("stale WAL after recapture: %v", changes)
	}
}

// SL-F1: a composite key can span pages at the same leading value. Compare
// all 10k updates committed during copy with the source after quiescence.
func TestSnapshotCompositeLoad(t *testing.T) {
	ctx, db, dsn := snapshotDB(t)
	_, err := db.Exec(ctx, `CREATE TABLE items(shop int, "key" bigint, v text, PRIMARY KEY(shop,"key"));
 ALTER PUBLICATION sluice ADD TABLE items;
 INSERT INTO items SELECT i/1000,i%1000,'base' FROM generate_series(0,9999) i`)
	if err != nil {
		t.Fatal(err)
	}
	state := make(map[string]string)
	key := func(e event.Event) string { return fmt.Sprint(e.Key["shop"], "/", e.Key["key"]) }
	err = snapshot.Bootstrap(ctx, dsn, snapshot.Options{Batch: 250, AfterChunk: func(n int) error {
		if n != 1 {
			return nil
		}
		_, err := db.Exec(ctx, `UPDATE items SET v=shop::text||'-'||"key"::text`)
		return err
	}, Publish: func(_ context.Context, rows []event.Event) error {
		for _, e := range rows {
			if e.After["v"] != "base" || state[key(e)] != "" {
				return fmt.Errorf("inconsistent snapshot %v", e)
			}
			state[key(e)] = "base"
		}
		return nil
	}})
	if err != nil || len(state) != 10000 {
		t.Fatal(err, len(state))
	}
	c, start, err := source.Open(ctx, dsn, false)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	count := 0
	stop := errors.New("finished workload")
	s := source.Stream{Batch: 500, Confirmed: start, Publish: func(_ context.Context, rows []event.Event) error {
		for _, e := range rows {
			if e.Op != "u" || state[key(e)] != "base" || e.Seq != uint64(count) {
				return fmt.Errorf("unexpected event %v", e)
			}
			state[key(e)] = fmt.Sprint(e.After["v"])
			count++
		}
		if count == 10000 {
			return stop
		}
		return nil
	}}
	run, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := s.Run(run, c); !errors.Is(err, stop) {
		t.Fatal(err)
	}
	rows, err := db.Query(ctx, `SELECT shop::text||'/'||"key"::text,v FROM items`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id, v string
		if err := rows.Scan(&id, &v); err != nil {
			t.Fatal(err)
		}
		if state[id] != v {
			t.Fatal(id, state[id], v)
		}
		delete(state, id)
	}
	if rows.Err() != nil || len(state) != 0 {
		t.Fatal(rows.Err(), len(state))
	}
}

// SL-F1/F4: stream-only initialization must not bypass incomplete or lost generations.
func TestSnapshotGuards(t *testing.T) {
	ctx, db, dsn := snapshotDB(t)
	if _, err := db.Exec(ctx, "INSERT INTO orders VALUES (1,'v')"); err != nil {
		t.Fatal(err)
	}
	opts := snapshot.Options{Batch: 1, Publish: func(context.Context, []event.Event) error { return nil }, AfterChunk: func(_ int) error {
		c, _, err := source.Open(ctx, dsn, false)
		if c != nil {
			c.Close(ctx)
		}
		if err == nil {
			return errors.New("streaming during export")
		}
		return nil
	}}
	if err := snapshot.Bootstrap(ctx, dsn, opts); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "SELECT pg_drop_replication_slot('sluice'); INSERT INTO orders VALUES (2,'lost')"); err != nil {
		t.Fatal(err)
	}
	c, _, err := source.Open(ctx, dsn, true)
	if c != nil {
		c.Close(ctx)
	}
	if err == nil {
		t.Fatal("recreated lost bootstrap slot")
	}
}

// SL-F2/F8: reject unsupported source data before a slot can retain WAL.
func TestSnapshotUnsupportedTypes(t *testing.T) {
	ctx, db, dsn := snapshotDB(t)
	if _, err := db.Exec(ctx, "ALTER TABLE orders ADD COLUMN photo bytea, ADD COLUMN location point"); err != nil {
		t.Fatal(err)
	}
	c, _, err := source.Open(ctx, dsn, true)
	if c != nil {
		c.Close(ctx)
	}
	if err == nil || !strings.Contains(err.Error(), "orders.photo") || !strings.Contains(err.Error(), "orders.location") {
		t.Fatalf("missing columns: %v", err)
	}
}
