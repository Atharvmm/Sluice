//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	tc "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/event"
	"sluice/internal/source"
	"sluice/internal/workload"
)

// SL-F2–F4, SL-F6: compare Kafka to transactionally audited writes, using a
// second slot to recover commit addresses independently of the source decoder.
func TestKafkaPerKeyOrder(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	pg, err := postgres.Run(ctx, "postgres:17.6-alpine", postgres.WithPassword(rand.Text()), tc.WithCmd("postgres", "-c", "wal_level=logical"), postgres.BasicWaitStrategies())
	tc.CleanupContainer(t, pg)
	check(err)
	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	check(err)
	db, err := pgx.Connect(ctx, dsn)
	check(err)
	defer db.Close(ctx)
	check(workload.Setup(ctx, db))
	exec := func(sql string) { _, err := db.Exec(ctx, sql); check(err) }
	exec("CREATE PUBLICATION sluice FOR TABLE orders,order_items,products,price_history")
	// Force the second mutation to fail. Even the first audit row must roll back.
	exec("INSERT INTO order_items VALUES(2,'collision')")
	if workload.Generate(ctx, db, 4, 4) == nil {
		t.Fatal("expected constraint violation")
	}
	var count int
	check(db.QueryRow(ctx, "SELECT (SELECT count(*) FROM orders)+(SELECT count(*) FROM sluice_oracle)").Scan(&count))
	if count != 0 {
		t.Fatal("partial batch persisted")
	}
	exec("DELETE FROM order_items")
	broker, err := redpanda.Run(ctx, "redpandadata/redpanda:v25.2.2")
	tc.CleanupContainer(t, broker)
	check(err)
	addr, err := broker.KafkaSeedBroker(ctx)
	check(err)
	k, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.AllowAutoTopicCreation(), kgo.RecordDeliveryTimeout(20*time.Second))
	check(err)
	defer k.Close()
	check(source.CreateTopics(ctx, k, "public.orders", "public.order_items", "public.products", "public.price_history"))
	exec("SELECT pg_create_logical_replication_slot('oracle','pgoutput')")
	c, start, err := source.Open(ctx, dsn, true)
	check(err)
	defer c.Close(ctx)
	stream := source.Stream{Batch: 2048, Confirmed: start, Publish: source.Publisher(k, event.JSON{})}
	done := make(chan error, 1)
	run, stop := context.WithCancel(ctx)
	defer stop()
	go func() { done <- stream.Run(run, c) }()
	n := 1200
	if os.Getenv("SLUICE_MILLION") == "1" {
		n = 1_000_000
	}
	check(workload.Generate(ctx, db, n, 1000))
	t.Log("committed", n)
	slots, err := db.Query(ctx, `SELECT xid::text::bigint,data FROM pg_logical_slot_get_binary_changes('oracle',NULL,NULL,'proto_version','1','publication_names','sluice') WHERE get_byte(data,0)=67`)
	check(err)
	commits := map[uint32]string{}
	var end uint64
	for slots.Next() {
		var xid uint32
		var data []byte
		check(slots.Scan(&xid, &data))
		if len(data) != 26 {
			t.Fatal("malformed commit")
		}
		commits[xid] = pglogrepl.LSN(binary.BigEndian.Uint64(data[2:])).String()
		end = binary.BigEndian.Uint64(data[10:])
	}
	check(slots.Err())
	if end == 0 {
		t.Fatal("no oracle commits")
	}
	for {
		select {
		case err := <-done:
			t.Fatalf("source failed: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(200 * time.Millisecond):
			var reached bool
			check(db.QueryRow(ctx, "SELECT confirmed_flush_lsn >= $1::pg_lsn FROM pg_replication_slots WHERE slot_name='sluice'", pglogrepl.LSN(end).String()).Scan(&reached))
			if !reached {
				continue
			}
		}
		break
	}
	stop()
	<-done
	t.Log("source confirmed", stream.Confirmed)
	total := 0
	for _, table := range []string{"public.orders", "public.order_items", "public.products", "public.price_history"} {
		rows, err := db.Query(ctx, "SELECT txid,seq,pk,op,payload FROM sluice_oracle WHERE table_name=$1 ORDER BY txid,seq", table)
		check(err)
		consumer, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{table: {0: kgo.NewOffset().AtStart()}}))
		check(err)
		defer consumer.Close()
		var offset int64
		for {
			f := consumer.PollFetches(ctx)
			check(f.Err())
			var high int64
			f.EachPartition(func(p kgo.FetchTopicPartition) { high = p.HighWatermark })
			it := f.RecordIter()
			for !it.Done() {
				r := it.Next()
				if !rows.Next() {
					t.Fatalf("extra event %s %d: %v", table, offset, rows.Err())
				}
				var xid uint32
				var seq uint64
				var pk int64
				var op, value string
				check(rows.Scan(&xid, &seq, &pk, &op, &value))
				e, err := (event.JSON{}).Decode(r.Value)
				check(err)
				if r.Offset != offset || string(r.Key) != fmt.Sprintf(`{"id":"%d"}`, pk) || e.Table != table || e.TxID != xid || e.LSN != commits[xid] || e.Seq != seq || e.Op != op || e.Key["id"] != strconv.FormatInt(pk, 10) || op != "d" && e.After["value"] != value {
					t.Fatalf("%s %d mismatch %+v", table, offset, e)
				}
				offset++
				total++
			}
			if offset == high {
				break
			}
		}
		if rows.Next() {
			t.Fatal("missing event", table)
		}
		check(rows.Err())
	}
	if total != n {
		t.Fatal(total, n)
	}
}

// SL-F2/F4: partial publications and missing slots must never enter streaming.
func TestLostReplicationSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	pg, err := postgres.Run(ctx, "postgres:17.6-alpine", postgres.WithPassword(rand.Text()), tc.WithCmd("postgres", "-c", "wal_level=logical"), postgres.BasicWaitStrategies())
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
	defer db.Close(ctx)
	for _, tc := range []struct{ query, reason string }{
		{"CREATE TABLE orders(id bigint, name text); CREATE PUBLICATION sluice FOR TABLE orders", "primary key"},
		{"ALTER TABLE orders ADD PRIMARY KEY(id); ALTER PUBLICATION sluice SET (publish='insert')", "publication"},
		{"ALTER PUBLICATION sluice SET (publish='insert, update, delete, truncate'); ALTER PUBLICATION sluice SET TABLE orders(id)", "columns"},
		{"ALTER PUBLICATION sluice SET TABLE orders WHERE (id>0)", "publication"},
		{"ALTER PUBLICATION sluice SET TABLE orders", "re-snapshot"},
	} {
		if _, err := db.Exec(ctx, tc.query); err != nil {
			t.Fatal(err)
		}
		c, _, err := source.Open(ctx, dsn, false)
		if c != nil {
			c.Close(ctx)
		}
		if err == nil || !strings.Contains(err.Error(), tc.reason) {
			t.Fatalf("expected %q for %s, got %v", tc.reason, tc.query, err)
		}
	}
}
