//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"sluice/internal/event"
	"sluice/internal/lake"
	"sluice/internal/progress"
	"sluice/internal/sink"
	"strconv"
	"strings"
	"testing"
	"time"
)

// SL-F5/F6: persist ownership without data, reject stale appends, and
// advance offsets without a second data file when WAL repeats.
func TestSinkRestartUsesSnapshotOffsets(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	l, err := lake.New(ctx, "http://127.0.0.1:8181", "http://127.0.0.1:9000", "s3://warehouse/")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	topic := "public.test" + strings.ToLower(rand.Text())
	w := sink.Writer{Lake: l, Topic: topic, Columns: []string{"id", "value"}}
	old := sink.Assignment{Generation: 1, ID: "old", Partitions: []int32{0}}
	current := sink.Assignment{Generation: 2, ID: "new", Partitions: []int32{0}}
	if _, err := w.Claim(ctx, old); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Claim(ctx, current); err != nil {
		t.Fatal(err)
	}
	e := event.Event{Op: "c", Table: topic, Key: map[string]any{"id": "1"}, After: map[string]any{"id": "1", "value": "yes"}, LSN: "0/F", TS: time.Unix(1234, 0).UTC(), SchemaVersion: 1}
	records := []progress.Record{{Event: e}}
	if err := w.Commit(ctx, old, records); !errors.Is(err, sink.ErrFenced) {
		t.Fatal(err)
	}
	if err := w.Commit(ctx, current, records); err != nil {
		t.Fatal(err)
	}
	records[0].Offset++
	if err := w.Commit(ctx, current, records); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Claim(ctx, old); !errors.Is(err, sink.ErrFenced) {
		t.Fatal("delayed stale acquisition", err)
	}
	current.Generation = 3
	current.ID = "third"
	state, err := w.Claim(ctx, current)
	if err != nil || state.Next(0) != 2 {
		t.Fatal(state, err)
	}
	tbl, err := l.Load(ctx, topic, w.Columns)
	if err != nil {
		t.Fatal(err)
	}
	if got := tbl.CurrentSnapshot().Summary.Properties["total-records"]; got != "1" {
		t.Fatalf("row count %q", got)
	}
}

// SL-F5, SL-N3: exercise the real consumer group and report a first local
// broker-to-Iceberg baseline, separate from the full end-to-end B1 workload.
func TestSinkConsumer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	topic := "public.consume" + strings.ToLower(rand.Text())
	w := sinkTestWriter(t, ctx, topic)
	n := 3
	if os.Getenv("SLUICE_BASELINE") == "1" {
		n = 20000
	}
	if err := publishFixture(ctx, topic, n); err != nil {
		t.Fatal(err)
	}
	for pass := range 2 {
		if pass == 1 {
			// Replay at completely new Kafka offsets after closing the first consumer.
			if err := publishFixture(ctx, topic, n); err != nil {
				t.Fatal(err)
			}
		}
		run, stop := context.WithCancel(ctx)
		consumer := sink.Consumer{Writer: w, Brokers: []string{"127.0.0.1:9092"}, Codec: event.JSON{}, MaxRows: 5000, MaxWait: 500 * time.Millisecond}
		done := make(chan error, 1)
		start := time.Now()
		go func() { done <- consumer.Run(run) }()
		for {
			select {
			case err := <-done:
				stop()
				t.Fatalf("consumer stopped: %v", err)
			case <-ctx.Done():
				stop()
				t.Fatal(ctx.Err())
			case <-time.After(100 * time.Millisecond):
				tab, err := w.Lake.Load(ctx, topic, nil)
				if err != nil || tab.CurrentSnapshot() == nil {
					continue
				}
				props := tab.CurrentSnapshot().Summary.Properties
				if props["sluice.offsets"] != fmt.Sprintf("%s:0:%d", topic, (pass+1)*n) {
					continue
				}
				if props["total-records"] != strconv.Itoa(n) {
					stop()
					t.Fatal(props)
				}
			}
			break
		}
		elapsed := time.Since(start)
		stop()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		t.Logf("pass=%d records=%d elapsed=%s rate=%.0f/s", pass, n, elapsed, float64(n)/elapsed.Seconds())
		if pass == 0 {
			checkChangelog(t, ctx, w, n)
		}
	}
}
