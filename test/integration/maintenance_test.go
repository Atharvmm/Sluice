//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"errors"
	"sluice/internal/event"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/source"
)

// SL-F10/F11: preserve data and committed offsets through real rewrite and
// expiry. No objects outside the unique, disposable test table are touched.
func TestMaintenance(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	topic := "public.maint" + strings.ToLower(rand.Text())
	w := sinkTestWriter(t, ctx, topic)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(publishFixture(ctx, topic, 6))
	k, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:9092"))
	check(err)
	defer k.Close()
	admin := kadm.NewClient(k)
	backlog := func(want int64) {
		got, err := source.Backlog(ctx, admin, w.Lake, []string{topic})
		check(err)
		if got != want {
			t.Fatalf("backlog %d want %d", got, want)
		}
	}
	backlog(6)
	for range 6 {
		sinkOnce(t, ctx, w)
	}
	backlog(0)
	_, err = w.Lake.Merge(ctx, topic)
	check(err)
	log, err := w.Lake.Compact(ctx, topic, 8<<20)
	check(err)
	files, err := log.Scan().PlanFiles(ctx)
	check(err)
	if len(files) >= 6 || len(files) == 0 {
		t.Fatal("compaction files", len(files))
	}
	checkChangelog(t, ctx, w, 6)
	_, err = w.Lake.Merge(ctx, topic)
	check(err)
	if n, err := w.Lake.CleanOrphans(ctx, topic, "http://127.0.0.1:9000", 24*time.Hour, false); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	before := len(log.Metadata().Snapshots())
	check(w.Lake.Expire(ctx, topic, time.Now(), 2))
	after, err := w.Lake.Load(ctx, topic, nil)
	check(err)
	if n := len(after.Metadata().Snapshots()); n >= before || n < 2 {
		t.Fatalf("snapshots %d -> %d", before, n)
	}
	checkChangelog(t, ctx, w, 6)
	backlog(0)
}

// SL-F11/N5: hold the reader longer than wal_sender_timeout, then release
// pressure. The connection must stay alive without advancing feedback.
func TestMaintenanceBackpressure(t *testing.T) {
	ctx, db, dsn := snapshotDB(t)
	if _, err := db.Exec(ctx, "ALTER SYSTEM SET wal_sender_timeout='5s'"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(ctx, "SELECT pg_reload_conf()"); err != nil {
		t.Fatal(err)
	}
	c, start, err := source.Open(ctx, dsn, true)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	if _, err := db.Exec(ctx, "INSERT INTO orders SELECT i,repeat('x',1000) FROM generate_series(1,10000) i"); err != nil {
		t.Fatal(err)
	}
	begin := time.Now()
	gate := &source.Gate{High: 10, Read: func(context.Context) (int64, error) {
		if time.Since(begin) < 7*time.Second {
			return 100, nil
		}
		return 0, nil
	}}
	n := 0
	done := errors.New("drained")
	s := source.Stream{Confirmed: start, Batch: 100, Gate: gate, Publish: func(_ context.Context, rows []event.Event) error {
		if time.Since(begin) < 7*time.Second || len(rows) > 100 {
			return errors.New("unbounded read ahead")
		}
		n += len(rows)
		if n == 10000 {
			return done
		}
		return nil
	}}
	run, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()
	if err := s.Run(run, c); !errors.Is(err, done) {
		t.Fatal(err)
	}
	if s.Confirmed != start {
		t.Fatal("partial progress")
	}
}
