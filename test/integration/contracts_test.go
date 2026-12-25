//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/avro"
	"sluice/internal/contract"
	"sluice/internal/event"
	"sluice/internal/sink"
	"sluice/internal/source"
)

// SL-F8/F9: a wrong primary key is rejected before reading WAL.
func TestContractsPostgres(t *testing.T) {
	ctx, db, _ := snapshotDB(t)
	entries, err := contract.Load("../../contracts")
	if err != nil {
		t.Fatal(err)
	}
	c := entries["public.orders"]
	cols, err := c.Validate(ctx, db)
	if err != nil || strings.Join(cols, ",") != "id,value" {
		t.Fatal(cols, err)
	}
	_, err = db.Exec(ctx, "ALTER TABLE orders DROP CONSTRAINT orders_pkey; ALTER TABLE orders ADD COLUMN note text; ALTER TABLE orders ADD PRIMARY KEY(value,id) INCLUDE(note)")
	if err != nil {
		t.Fatal(err)
	}
	c.PrimaryKey = []string{"value", "id"}
	if _, err := c.Validate(ctx, db); err != nil {
		t.Fatal("reversed PK with INCLUDE", err)
	}
	c.PrimaryKey = []string{"value"}
	if _, err := c.Validate(ctx, db); err == nil {
		t.Fatal("accepted mismatched key")
	}
}

// SL-F16: legacy JSON, poison, Avro and an incompatible DDL. Only the
// first four offsets can advance. The invalid schema stays replayable.
func TestContractsDLQ(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	codec, err := avro.New(ctx, "http://127.0.0.1:8081")
	check(err)
	topic := "public.policy" + strings.ToLower(rand.Text())
	w := sinkTestWriter(t, ctx, topic)
	k, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:9092"), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	check(err)
	defer k.Close()
	check(source.CreateTopics(ctx, k, topic))
	entries := fixtureEvents(topic, 4)
	cols := []event.Column{{Name: "id", Key: true, OID: 20}, {Name: "value", OID: 25}}
	for i := range entries {
		entries[i].Columns = cols
		entries[i].SchemaVersion = event.Version(cols)
	}
	check(source.Publisher(k, event.JSON{})(ctx, entries[:1]))
	check(k.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("private poison")}).FirstErr())
	// A syntactically valid frame for a confirmed absent ID is poison too.
	key, unknown, err := codec.Encode(entries[1])
	check(err)
	binary.BigEndian.PutUint32(unknown[1:5], 2147483646)
	check(k.ProduceSync(ctx, &kgo.Record{Topic: topic, Key: key, Value: unknown}).FirstErr())
	entries[3].Columns = []event.Column{cols[0], {Name: "value", OID: 23}}
	entries[3].SchemaVersion = event.Version(entries[3].Columns)
	check(source.Publisher(k, codec)(ctx, entries[2:]))
	c := sink.Consumer{Writer: w, Brokers: []string{"127.0.0.1:9092"}, Codec: codec, MaxRows: 50, MaxWait: 100 * time.Millisecond}
	if err := c.Run(ctx); !errors.Is(err, sink.ErrPaused) {
		t.Fatalf("expected isolated pause, got %v", err)
	}
	tbl, err := w.Lake.Load(ctx, topic, nil)
	check(err)
	summary := tbl.CurrentSnapshot().Summary.Properties
	if summary["total-records"] != "2" || summary["sluice.offsets"] != topic+":0:4" {
		t.Fatal(summary)
	}
	dlq, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:9092"), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic + ".dlq": {0: kgo.NewOffset().AtStart()}}))
	check(err)
	defer dlq.Close()
	for _, want := range []int64{1, 2, 4} {
		f := dlq.PollRecords(ctx, 1)
		check(f.Err())
		raw := f.Records()[0].Value
		var diag struct {
			Offset int64
			Reason string
		}
		check(json.Unmarshal(raw, &diag))
		if diag.Offset != want || diag.Reason == "" || strings.Contains(string(raw), "private") {
			t.Fatal(diag)
		}
	}
}
