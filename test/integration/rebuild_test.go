//go:build integration

package integration

import (
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/avro"
	"sluice/internal/contract"
	"sluice/internal/event"
	"sluice/internal/rebuild"
	"sluice/internal/source"
	"sluice/internal/verify"
)

type interruptedRead struct{ event.Codec }

func (interruptedRead) Decode([]byte) (event.Event, error) {
	return event.Event{}, errors.New("injected interruption after seal")
}

// SL-F12: immutable Kafka and snapshot targets can be rerun after the source
// changes. The isolated PostgreSQL slot must not be consumed or replaced.
func TestRebuild(t *testing.T) {
	ctx, db, dsn := snapshotDB(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	name := "rebuild" + strings.ToLower(rand.Text())
	topic := "public." + name
	_, err := db.Exec(ctx, "ALTER TABLE orders RENAME TO "+name+"; INSERT INTO "+topic+" VALUES (1,'old'),(2,'keep');")
	check(err)
	var before, after string
	check(db.QueryRow(ctx, "SELECT lsn::text FROM pg_create_logical_replication_slot('sluice','pgoutput')").Scan(&before))
	brokers := []string{"127.0.0.1:9092"}
	k, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RecordDeliveryTimeout(10*time.Second))
	check(err)
	defer k.Close()
	check(source.CreateTopics(ctx, k, topic))
	codec, err := avro.New(ctx, "http://127.0.0.1:8081")
	check(err)
	e := fixtureEvents(topic, 2)
	e[0].After["value"] = "old"
	e[1].After["value"] = "keep"
	check(source.Publisher(k, event.JSON{})(ctx, e[:1]))
	check(source.Publisher(k, codec)(ctx, e[1:]))
	l := sinkTestWriter(t, ctx, topic).Lake
	for _, mode := range []string{"kafka", "snapshot"} {
		t.Run(mode, func(t *testing.T) {
			opts := rebuild.Options{Mode: mode, Contract: contract.Contract{Table: topic, PrimaryKey: []string{"id"}}, Target: "restore." + name + mode, Brokers: brokers, Codec: codec, Lake: l, DSN: dsn, Columns: []string{"id", "value"}}
			result, err := opts.Run(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if result.Count != 2 {
				t.Fatal(result)
			}
			report, err := verify.Compare(ctx, db, topic, result.Metadata, "http://127.0.0.1:9000")
			if err != nil || report.SourceCount != 2 || report.LakeCount != 2 || len(report.Differences) != 0 {
				t.Fatal(report, err)
			}
			again, err := opts.Run(ctx)
			if err != nil || again != result {
				t.Fatal("non-idempotent rebuild", again, err)
			}
			opts.Contract.Table = "public.other"
			if _, err = opts.Run(ctx); err == nil {
				t.Fatal("reused another rebuild")
			}
		})
	}
	t.Run("masked_resume", func(t *testing.T) {
		if _, err := db.Exec(ctx, "ALTER TABLE "+topic+" ADD COLUMN secret text DEFAULT 'private'"); err != nil {
			t.Fatal(err)
		}
		c := contract.Contract{Table: topic, PrimaryKey: []string{"id"}, PII: []contract.Mask{{Column: "value", Action: "hash"}, {Column: "secret", Action: "drop"}}}
		opts := rebuild.Options{Mode: "snapshot", Contract: c, Target: "restore." + name + "masked", Brokers: brokers, Codec: interruptedRead{codec}, Lake: l, DSN: dsn}
		if _, err := opts.Run(ctx); err == nil || !strings.Contains(err.Error(), "injected interruption") {
			t.Fatalf("missing interruption: %v", err)
		}
		// A resume must materialize the sealed rows without opening PostgreSQL.
		opts.Codec = codec
		opts.DSN = ""
		result, err := opts.Run(ctx)
		if err != nil || result.Count != 2 {
			t.Fatal(result, err)
		}
		cur, err := l.Current(ctx, opts.Target)
		if err != nil {
			t.Fatal(err)
		}
		if _, exists := cur.Schema().FindFieldByName("secret"); exists {
			t.Fatal("dropped column in current")
		}
		data, err := cur.Scan().ToArrowTable(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer data.Release()
		if data.NumRows() != 2 {
			t.Fatal(data.NumRows())
		}
		for _, chunk := range data.Column(2).Data().Chunks() {
			for i := 0; i < chunk.Len(); i++ {
				if len(chunk.ValueStr(i)) != 64 {
					t.Fatal("expected hashed value")
				}
			}
		}
	})
	check(db.QueryRow(ctx, "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name='sluice'").Scan(&after))
	if before != after {
		t.Fatalf("slot advanced %s -> %s", before, after)
	}
	var count int
	check(db.QueryRow(ctx, fmt.Sprintf("SELECT count(*) FROM %s", topic)).Scan(&count))
	if count != 2 {
		t.Fatal("source changed", count)
	}
}
