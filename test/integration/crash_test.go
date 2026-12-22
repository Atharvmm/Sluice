//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/avro"
	"sluice/internal/event"
	"sluice/internal/lake"
	"sluice/internal/progress"
	"sluice/internal/sink"
	"sluice/internal/source"
)

func sinkTestWriter(t *testing.T, ctx context.Context, topic string) sink.Writer {
	t.Helper()
	l, err := lake.New(ctx, "http://127.0.0.1:8181", "http://127.0.0.1:9000", "s3://warehouse/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Close)
	return sink.Writer{Lake: l, Topic: topic, Columns: []string{"id", "value"}}
}

// Each incarnation reloads the table and seeks the real Kafka partition.
// The test worker processes exactly one record so the kill window is explicit.
func sinkOnce(t *testing.T, ctx context.Context, w sink.Writer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	a := sink.Assignment{ID: rand.Text(), Partitions: []int32{0}}
	state, err := w.Claim(ctx, a)
	if err != nil {
		t.Fatal(err)
	}
	k, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:9092"), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{w.Topic: {0: kgo.NoResetOffset().At(state.Next(0))}}))
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	fetch := k.PollRecords(ctx, 1)
	if err := fetch.Err(); err != nil {
		t.Fatal(err)
	}
	r := fetch.Records()[0]
	codec, err := avro.New(ctx, "http://127.0.0.1:8081")
	if err != nil {
		t.Fatal(err)
	}
	e, err := codec.Decode(r.Value)
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Commit(ctx, a, []progress.Record{{Partition: r.Partition, Offset: r.Offset, Event: e}}); err != nil {
		t.Fatal(err)
	}
}

func fixtureEvents(topic string, n int) []event.Event {
	events := make([]event.Event, n)
	for i := range events {
		id := strconv.Itoa(i + 1)
		events[i] = event.Event{Table: topic, Op: "c", LSN: fmt.Sprintf("0/%X", i+1), TS: time.Unix(1700000000+int64(i), 0).UTC(), TxID: uint32(i + 1), SchemaVersion: 1, Key: map[string]any{"id": id}, After: map[string]any{"id": id, "value": "v" + id}}
	}
	return events
}

func publishFixture(ctx context.Context, topic string, n int) error {
	k, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:9092"), kgo.RecordDeliveryTimeout(15*time.Second))
	if err != nil {
		return err
	}
	defer k.Close()
	if err := source.CreateTopics(ctx, k, topic); err != nil {
		return err
	}
	return source.Publisher(k, event.JSON{})(ctx, fixtureEvents(topic, n))
}

// SL-F5/F6: independent DuckDB oracle after each kill and recovery. The
// expected data is derived from the deterministic workload, not the sink.
func checkChangelog(t *testing.T, ctx context.Context, w sink.Writer, n int) {
	t.Helper()
	checkChangelogAt(t, ctx, w, n, n)
}
func checkChangelogAt(t *testing.T, ctx context.Context, w sink.Writer, n, offset int) {
	t.Helper()
	tbl, err := w.Lake.Load(ctx, w.Topic, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("%s:0:%d", w.Topic, offset)
	if got := tbl.CurrentSnapshot().Summary.Properties["sluice.offsets"]; got != want {
		t.Fatalf("offsets %q want %q", got, want)
	}
	cmd := exec.CommandContext(ctx, "duckdb", "-csv", "-noheader", ":memory:")
	cmd.Stdin = strings.NewReader(fmt.Sprintf(`
 LOAD httpfs; LOAD iceberg;
 CREATE SECRET (TYPE s3, KEY_ID getenv('AWS_ACCESS_KEY_ID'),SECRET getenv('AWS_SECRET_ACCESS_KEY'),REGION 'us-east-1',ENDPOINT '127.0.0.1:9000',URL_STYLE 'path',USE_SSL false);
 WITH actual AS (SELECT id,value,op,lsn,seq,tx_id FROM iceberg_scan('%s')),
 expected AS (SELECT i::varchar id,'v'||i AS value,'c' AS op,printf('0/%%X',i) AS lsn,0 AS seq,i AS tx_id FROM range(1,%d) r(i))
 SELECT count(*) FROM ((FROM actual EXCEPT ALL FROM expected) UNION ALL (FROM expected EXCEPT ALL FROM actual));`, strings.ReplaceAll(tbl.MetadataLocation(), "'", "''"), n+1))
	out, err := cmd.CombinedOutput()
	if err != nil || strings.TrimSpace(string(out)) != "true\n0" {
		t.Fatalf("oracle after %d: %v %s", n, err, out)
	}
}

func TestSinkCrash(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Minute)
	defer cancel()
	if topic := os.Getenv("SLUICE_KILL_TOPIC"); topic != "" {
		w := sinkTestWriter(t, ctx, topic)
		crash := func() error {
			fmt.Println("reached commit boundary")
			p, err := os.FindProcess(os.Getpid())
			if err != nil {
				return err
			}
			return p.Kill()
		}
		if os.Getenv("SLUICE_KILL_WHEN") == "before" {
			w.BeforeCommit = crash
		} else {
			w.AfterCommit = crash
		}
		sinkOnce(t, ctx, w)
		t.Fatal("missed crash")
	}
	n := 2
	if os.Getenv("SLUICE_CHAOS_100") == "1" {
		n = 100
	}
	topic := "public.crash" + strings.ToLower(rand.Text())
	w := sinkTestWriter(t, ctx, topic)
	if err := publishFixture(ctx, topic, n); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		when := []string{"before", "after"}[i%2]
		killSink(t, ctx, topic, when)
		if when == "before" {
			tab, err := w.Lake.Load(ctx, topic, nil)
			if err != nil {
				t.Fatal(err)
			}
			state, err := progress.Parse(topic, tab.CurrentSnapshot().Summary.Properties)
			if err != nil || state.Next(0) != int64(i) {
				t.Fatalf("before recovery iteration %d: %v %v", i, state, err)
			}
			sinkOnce(t, ctx, w)
		}
		checkChangelog(t, ctx, w, i+1)
		if (i+1)%10 == 0 {
			t.Log("verified kills", i+1)
		}
	}
}

func killSink(t *testing.T, ctx context.Context, topic, when string) {
	t.Helper()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSinkCrash$", "-test.v")
	cmd.Env = append(os.Environ(), "SLUICE_KILL_TOPIC="+topic, "SLUICE_KILL_WHEN="+when)
	out, err := cmd.CombinedOutput()
	if err == nil || cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != -1 || !strings.Contains(string(out), "reached commit boundary") {
		t.Fatalf("kill %s: %v %s", when, err, out)
	}
}
