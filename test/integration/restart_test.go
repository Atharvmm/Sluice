//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	tc "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/modules/redpanda"
	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/event"
	"sluice/internal/source"
)

// SL-F4: kill a dedicated subprocess immediately after Kafka accepts its first
// batch. The replay must include all three events and retain the same identities.
func TestSourceRestartAfterKafkaAck(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	if os.Getenv("SLUICE_TEST_CRASH") == "after-ack" {
		c, start, err := source.Open(ctx, os.Getenv("TEST_DSN"), false)
		check(err)
		k, err := kgo.NewClient(kgo.SeedBrokers(os.Getenv("TEST_BROKER")))
		check(err)
		send := source.Publisher(k, event.JSON{})
		stream := source.Stream{Batch: 2, Confirmed: start, Publish: func(ctx context.Context, rows []event.Event) error {
			if err := send(ctx, rows); err != nil {
				return err
			}
			p, err := os.FindProcess(os.Getpid())
			if err != nil {
				return err
			}
			return p.Kill()
		}}
		t.Fatal(stream.Run(ctx, c))
	}
	pg, err := postgres.Run(ctx, "postgres:17.6-alpine", postgres.WithPassword(rand.Text()), tc.WithCmd("postgres", "-c", "wal_level=logical"), postgres.BasicWaitStrategies())
	tc.CleanupContainer(t, pg)
	check(err)
	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	check(err)
	db, err := pgx.Connect(ctx, dsn)
	check(err)
	defer db.Close(ctx)
	sql := func(q string) { _, err := db.Exec(ctx, q); check(err) }
	sql("create table orders(id bigint primary key);create publication sluice for table orders")
	sql("select pg_create_logical_replication_slot('sluice','pgoutput')")
	sql("insert into orders values(1),(2),(3)")
	broker, err := redpanda.Run(ctx, "redpandadata/redpanda:v25.2.2")
	tc.CleanupContainer(t, broker)
	check(err)
	addr, err := broker.KafkaSeedBroker(ctx)
	check(err)
	k, err := kgo.NewClient(kgo.SeedBrokers(addr), kgo.ConsumeTopics("public.orders"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	check(err)
	defer k.Close()
	check(source.CreateTopics(ctx, k, "public.orders"))
	child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSourceRestartAfterKafkaAck$")
	child.Env = append(os.Environ(), "SLUICE_TEST_CRASH=after-ack", "TEST_DSN="+dsn, "TEST_BROKER="+addr)
	out, err := child.CombinedOutput()
	if err == nil || child.ProcessState.ExitCode() != -1 || ctx.Err() != nil {
		t.Fatalf("unexpected crash result %v %s", err, out)
	}
	c, start, err := source.Open(ctx, dsn, false)
	check(err)
	stream := source.Stream{Batch: 2, Confirmed: start, Publish: source.Publisher(k, event.JSON{})}
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- stream.Run(run, c) }()
	defer func() { stop(); <-done; c.Close(ctx) }()
	var seen []string
	for len(seen) < 5 {
		f := k.PollFetches(ctx)
		check(f.Err())
		it := f.RecordIter()
		for !it.Done() {
			seen = append(seen, string(it.Next().Value))
		}
	}
	if len(seen) != 5 || seen[0] != seen[2] || seen[1] != seen[3] {
		t.Fatalf("unexpected replay: %v", seen)
	}
	for i, data := range seen[2:] {
		e, err := (event.JSON{}).Decode([]byte(data))
		check(err)
		if e.Seq != uint64(i) || e.LSN == "" {
			t.Fatal(e)
		}
	}
}
