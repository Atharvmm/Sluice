//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os/exec"
	"sluice/internal/progress"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/avro"
	"sluice/internal/sink"
	"sluice/internal/snapshot"
	"sluice/internal/source"
	"sluice/internal/verify"
)

// SL-F1–F8/F14: exercise both ends of the pipeline and verify independently.
func TestMVP(t *testing.T) {
	ctx, db, dsn := snapshotDB(t)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	name := "mvp" + strings.ToLower(rand.Text())
	topic := "public." + name
	exec := func(q string) { _, err := db.Exec(ctx, strings.ReplaceAll(q, "@table", topic)); check(err) }
	exec("ALTER TABLE orders RENAME TO " + name)
	exec("INSERT INTO @table VALUES(1,'old'),(2,'keep'),(3,'delete')")
	producer, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:9092"), kgo.RecordDeliveryTimeout(15*time.Second), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	check(err)
	defer producer.Close()
	check(source.CreateTopics(ctx, producer, topic))
	codec, err := avro.New(ctx, "http://127.0.0.1:8081")
	check(err)
	publish := source.Publisher(producer, codec)
	check(snapshot.Bootstrap(ctx, dsn, snapshot.Options{Batch: 2, Publish: publish}))
	t.Logf("snapshot complete: topic=%s rows=3", topic)
	// First crash leaves only staged data. Second crash commits the first
	// snapshot record. Group startup must resume at offset one.
	w := sinkTestWriter(t, ctx, topic)
	for want, when := range []string{"before", "after"} {
		killSink(t, ctx, topic, when)
		log, err := w.Lake.Load(ctx, topic, nil)
		check(err)
		head := log.CurrentSnapshot()
		if head == nil || head.Summary == nil {
			t.Fatal("missing claim snapshot")
		}
		state, err := progress.Parse(topic, head.Summary.Properties)
		check(err)
		if state.Next(0) != int64(want) {
			t.Fatalf("SL-F6: %s kill offset %d, expected %d", when, state.Next(0), want)
		}
		t.Logf("SIGKILL %s Iceberg commit, next offset = %d", when, state.Next(0))
	}
	consumer := sink.Consumer{Writer: w, Brokers: []string{"127.0.0.1:9092"}, Codec: codec, MaxRows: 500, MaxWait: 200 * time.Millisecond}
	c, start, err := source.Open(ctx, dsn, false)
	check(err)
	defer c.Close(ctx)
	s := source.Stream{Batch: 128, Confirmed: start, Publish: publish}
	run, stop := context.WithTimeout(ctx, 90*time.Second)
	var workers sync.WaitGroup
	var readErr, sinkErr error
	workers.Go(func() { defer stop(); readErr = s.Run(run, c) })
	workers.Go(func() { defer stop(); sinkErr = consumer.Run(run) })
	defer func() { stop(); workers.Wait() }()
	await := func(offset int) {
		for {
			select {
			case <-run.Done():
				workers.Wait()
				t.Fatalf("pipeline stopped before %d: %v, %v", offset, readErr, sinkErr)
			case <-time.After(100 * time.Millisecond):
				log, err := w.Lake.Load(ctx, topic, nil)
				if err == nil && log.CurrentSnapshot() != nil && log.CurrentSnapshot().Summary.Properties["sluice.offsets"] == fmt.Sprintf("%s:0:%d", topic, offset) {
					return
				}
			}
		}
	}
	compare := func(n, diffs int) {
		cur, err := w.Lake.Merge(ctx, topic)
		check(err)
		report, err := verify.Compare(ctx, db, topic, cur.MetadataLocation(), "http://127.0.0.1:9000")
		check(err)
		log, err := w.Lake.Load(ctx, topic, nil)
		check(err)
		if cur.CurrentSnapshot().Summary.Properties["sluice.watermark"] != fmt.Sprint(log.CurrentSnapshot().SnapshotID) {
			t.Fatal("stale merge watermark")
		}
		if report.SourceCount != n || report.LakeCount != n || len(report.Differences) != diffs {
			t.Fatalf("reconciliation %+v", report)
		}
	}
	await(3)
	compare(3, 0)
	t.Logf("initial reconciliation: source=3 lake=3 differences=0")
	exec("UPDATE @table SET value='changed' WHERE id=1; DELETE FROM @table WHERE id=3; INSERT INTO @table VALUES(4,'new')")
	await(6)
	compare(3, 0)
	t.Logf("mixed update/delete/insert reconciliation: source=3 lake=3 differences=0")
	exec("ALTER TABLE @table ADD COLUMN note text")
	exec("INSERT INTO @table SELECT i,'row-'||i,'note-'||i FROM generate_series(5,1004) i")
	await(1006)
	compare(1003, 0)
	t.Logf("schema evolution reconciliation: source=1003 lake=1003 differences=0")
	exec("UPDATE @table SET id=2000 WHERE id=1")
	await(1008)
	compare(1003, 0)
	t.Logf("primary-key move reconciliation: source=1003 lake=1003 differences=0")
	exec("TRUNCATE @table; INSERT INTO @table VALUES(11,'fresh',NULL),(12,'check','')")
	await(1011)
	checkHistory(t, ctx, w, 1011)
	compare(2, 0)
	t.Logf("truncate reconciliation: source=2 lake=2 differences=0")
	stop()
	workers.Wait()
	for _, err := range []error{readErr, sinkErr} {
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
	exec("DELETE FROM @table WHERE id=11; UPDATE @table SET note=NULL WHERE id=12; INSERT INTO @table VALUES (13,'extra',NULL)")
	compare(2, 3)
	t.Logf("injected divergence detected: source=2 lake=2 differing rows=3")
}

// SL-F6: verify changelog identities and monotone next offsets separately
// from current-state reconciliation, which could hide duplicate changes.
func checkHistory(t *testing.T, ctx context.Context, w sink.Writer, n int) {
	t.Helper()
	log, err := w.Lake.Load(ctx, w.Topic, nil)
	if err != nil {
		t.Fatal(err)
	}
	prev := int64(n)
	for snap := log.CurrentSnapshot(); snap != nil; {
		state, err := progress.Parse(w.Topic, snap.Summary.Properties)
		if err != nil || state.Next(0) > prev {
			t.Fatalf("corrupt or regressing progress at %d: %v", snap.SnapshotID, err)
		}
		prev = state.Next(0)
		if snap.ParentSnapshotID == nil {
			break
		}
		snap = log.SnapshotByID(*snap.ParentSnapshotID)
		if snap == nil {
			t.Fatal("broken snapshot ancestry")
		}
	}
	cmd := exec.CommandContext(ctx, "duckdb", "-csv", "-noheader", ":memory:")
	cmd.Stdin = strings.NewReader(fmt.Sprintf(`
 LOAD httpfs; LOAD iceberg;
 CREATE SECRET (TYPE s3,KEY_ID getenv('AWS_ACCESS_KEY_ID'),SECRET getenv('AWS_SECRET_ACCESS_KEY'),REGION 'us-east-1',ENDPOINT '127.0.0.1:9000',URL_STYLE 'path',USE_SSL false);
 SELECT count(*),count(distinct (key_json,lsn,seq)),count(*) FILTER (WHERE schema_version<=0) FROM iceberg_scan('%s');`, strings.ReplaceAll(log.MetadataLocation(), "'", "''")))
	out, err := cmd.CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != fmt.Sprintf("true\n%d,%d,0", n, n) {
		t.Fatalf("history: %v %s", err, out)
	}
}
