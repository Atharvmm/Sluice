//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/jackc/pgx/v5"
	"github.com/moby/moby/api/types/container"
	tc "github.com/testcontainers/testcontainers-go"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"sluice/internal/avro"
	"sluice/internal/bench"
	"sluice/internal/event"
	"sluice/internal/sink"
	"sluice/internal/snapshot"
	"sluice/internal/source"
	"sluice/internal/verify"
)

// SL-N2/N3/N5: one independent repetition per invocation. Warm-up rows
// drain before the timed window and remain part of the final oracle.
func TestBench(t *testing.T) {
	mode := os.Getenv("SLUICE_BENCH")
	if mode == "" {
		t.Skip("set SLUICE_BENCH=smoke or full")
	}
	if mode != "smoke" && mode != "full" {
		t.Fatal("invalid SLUICE_BENCH")
	}
	for _, c := range []struct {
		name string
		rate int
	}{
		{"B1-1000", 1000}, {"B1-2000", 2000}, {"B1-5000", 5000}, {"B2", 0}, {"B3", 50000}, {"B4", 2000},
	} {
		t.Run(c.name, func(t *testing.T) { runBench(t, c.name, c.rate, mode == "smoke") })
	}
}

func logBench(t *testing.T, name string, m map[string]any) {
	t.Helper()
	m["case"] = name
	body, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("BENCH %s", body)
}

type benchCounters struct {
	sync.Mutex
	published, committed, peakLag int
	brokerAt, sinkAt              time.Time
	commits                       []float64
	maxWAL                        int64
}

func (b *benchCounters) wait(ctx context.Context, want int) error {
	for {
		b.Lock()
		sent, done := b.published, b.committed
		b.Unlock()
		if sent == want && done == want {
			return nil
		}
		if sent > want || done > want {
			return fmt.Errorf("unexpected counts %d/%d, want %d", sent, done, want)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("drain %d/%d of %d: %w", sent, done, want, context.Cause(ctx))
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func runBench(t *testing.T, name string, rate int, smoke bool) {
	_, db, dsn := snapshotDB(t, tc.WithHostConfigModifier(func(h *container.HostConfig) {
		h.Memory = 1 << 30
		h.NanoCPUs = 2_000_000_000
	}))
	base, cancel := context.WithTimeout(t.Context(), 90*time.Minute)
	defer cancel()
	ctx, stop := context.WithCancelCause(base)
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v (worker: %v)", name, err, context.Cause(ctx))
		}
	}
	warm, seconds, snapshotRows := 60, 60, 10000000
	if name == "B3" {
		seconds = 30
	}
	if smoke {
		warm, seconds, snapshotRows = 1, 2, 10000
		if name == "B3" {
			rate, seconds = 10000, 1
		}
	}
	topic := "public.b" + strings.ToLower(rand.Text())
	hb := topic + "hb"
	topics := []string{topic}
	sql := func(q string) { _, err := db.Exec(ctx, q); check(err) }
	sql("ALTER TABLE orders RENAME TO " + strings.TrimPrefix(topic, "public."))
	if name == "B2" {
		sql(fmt.Sprintf("INSERT INTO %s SELECT i,'snapshot-'||i FROM generate_series(1,%d) i", topic, snapshotRows))
	} else {
		topics = append(topics, hb)
		sql("CREATE TABLE " + hb + "(id bigint PRIMARY KEY,value text NOT NULL); ALTER PUBLICATION sluice ADD TABLE " + hb)
	}
	brokers := []string{"127.0.0.1:9092"}
	k, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(15*time.Second))
	check(err)
	defer k.Close()
	check(source.CreateTopics(ctx, k, topics...))
	admin := kadm.NewClient(k)
	codec, err := avro.New(ctx, "http://127.0.0.1:8081")
	check(err)
	w := sinkTestWriter(t, ctx, topic)
	var stats benchCounters
	w.Observed = func(_ event.Event, n int, d time.Duration) {
		stats.Lock()
		defer stats.Unlock()
		stats.committed += n
		stats.sinkAt = time.Now()
		stats.commits = append(stats.commits, d.Seconds()*1000)
	}
	publish := source.Publisher(k, codec)
	send := func(ctx context.Context, events []event.Event) error {
		if err := publish(ctx, events); err != nil {
			return err
		}
		n := 0
		for _, e := range events {
			if e.Table == topic {
				n++
			}
		}
		if n > 0 {
			stats.Lock()
			stats.published += n
			stats.brokerAt = time.Now()
			stats.peakLag = max(stats.peakLag, stats.published-stats.committed)
			stats.Unlock()
		}
		return nil
	}
	monitor, err := pgx.Connect(ctx, dsn)
	check(err)
	defer monitor.Close(base)
	gate := &source.Gate{High: 100000, Read: func(ctx context.Context) (int64, error) {
		var lag int64
		if err := monitor.QueryRow(ctx, "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)::bigint FROM pg_replication_slots WHERE slot_name='sluice'").Scan(&lag); err != nil {
			return 0, err
		}
		stats.Lock()
		stats.maxWAL = max(stats.maxWAL, lag)
		stats.Unlock()
		return source.Backlog(ctx, admin, w.Lake, topics)
	}}
	var workers sync.WaitGroup
	worker := func(fn func() error) {
		workers.Go(func() {
			if err := fn(); err != nil {
				stop(err)
			}
		})
	}
	var repl *source.Connection
	defer func() {
		stop(nil)
		workers.Wait()
		if repl != nil {
			repl.Close(base)
		}
	}()
	for _, tableName := range topics {
		writer := w
		writer.Topic = tableName
		if tableName == hb {
			writer.Observed = nil
		}
		consumer := sink.Consumer{Writer: writer, Codec: codec, Brokers: brokers, PrimaryKey: []string{"id"}, MaxRows: 5000, MaxWait: 300 * time.Millisecond}
		worker(func() error { return consumer.Run(ctx) })
	}
	result := map[string]any{}
	var started, finished time.Time
	var fresh []float64
	var count, initial, warmCommits int
	var cpuStart float64
	if name == "B2" {
		count = snapshotRows
		_, cpuStart, err = bench.Usage()
		check(err)
		started = time.Now()
		check(snapshot.Bootstrap(ctx, dsn, snapshot.Options{Batch: 2048, Publish: func(ctx context.Context, events []event.Event) error {
			if err := gate.Wait(ctx, nil); err != nil {
				return err
			}
			return send(ctx, events)
		}}))
		finished = time.Now()
		result["snapshot_rows_s"] = float64(count) / finished.Sub(started).Seconds()
	} else {
		var pos uint64
		repl, pos, err = source.Open(ctx, dsn, true)
		check(err)
		stream := source.Stream{Batch: 2048, Confirmed: pos, Publish: send, Gate: gate}
		worker(func() error { return stream.Run(ctx, repl) })
		warmRate := rate
		if name == "B3" {
			warmRate = 2000
		}
		pre := bench.Load{Table: topic, Rate: warmRate, Seconds: warm}
		_, err = pre.Generate(ctx, db)
		check(err)
		initial = pre.Count()
		check(stats.wait(ctx, initial))
		stats.Lock()
		warmCommits = len(stats.commits)
		stats.commits = nil
		stats.peakLag = 0
		stats.maxWAL = 0
		stats.Unlock()
		p := bench.Load{Table: topic, Heartbeat: hb, Base: initial / 2, Rate: rate, Seconds: seconds, AddColumn: name == "B4"}
		count = p.Count()
		result["offered_eps"] = rate
		result["warmup_s"] = warm
		result["scheduled_s"] = seconds
		_, cpuStart, err = bench.Usage()
		check(err)
		polled := make(chan []float64, 1)
		worker(func() error {
			poll, done := context.WithTimeout(ctx, 15*time.Minute)
			defer done()
			ms, err := bench.Poll(poll, hb, p.Beats())
			if err == nil {
				polled <- ms
			}
			return err
		})
		run, err := p.Generate(ctx, db)
		check(err)
		started, finished = run.Started, run.Finished
		result["schedule_late_max_ms"] = run.MaxLateMS
		if name == "B4" {
			result["ddl_ms"] = run.DDLMS
		}
		select {
		case fresh = <-polled:
		case <-ctx.Done():
			check(ctx.Err())
		}
		result["heartbeats"] = len(fresh)
		if name == "B4" {
			result["first_post_ddl_freshness_ms"] = fresh[len(fresh)/2]
		}
		for _, pct := range []int{50, 95, 99} {
			result[fmt.Sprintf("freshness_p%d_ms", pct)] = bench.Percentile(fresh, pct)
		}
	}
	check(stats.wait(ctx, initial+count))
	rss, cpu, err := bench.Usage()
	check(err)
	check(ctx.Err())
	stop(nil)
	workers.Wait()
	result["events"] = count
	result["process_peak_rss_mib"] = rss
	result["process_cpu_s"] = cpu - cpuStart
	result["source_eps"] = float64(count) / finished.Sub(started).Seconds()
	result["broker_eps"] = float64(count) / stats.brokerAt.Sub(started).Seconds()
	result["sink_eps"] = float64(count) / stats.sinkAt.Sub(started).Seconds()
	result["drain_ms"] = max(0, stats.sinkAt.Sub(finished).Seconds()*1000)
	result["peak_consumer_lag"] = stats.peakLag
	result["peak_slot_lag_bytes"] = stats.maxWAL
	result["commits"] = len(stats.commits)
	result["commit_p95_ms"] = bench.Percentile(stats.commits, 95)
	log, err := w.Lake.Load(base, topic, nil)
	check(err)
	files, avg, records, err := fileProfile(base, log)
	check(err)
	if records != int64(initial+count) {
		t.Fatalf("changelog rows %d expected %d", records, initial+count)
	}
	result["files"] = files
	result["files_per_snapshot"] = float64(files) / float64(warmCommits+len(stats.commits))
	result["avg_file_bytes"] = avg
	if name == "B2" {
		data, err := bench.Duck(base, log.MetadataLocation(), "count(*),min(id::bigint),max(id::bigint),sum(id::bigint)")
		check(err)
		if data != fmt.Sprintf("%d,1,%d,%d", count, count, int64(count)*int64(count+1)/2) {
			t.Fatalf("snapshot integrity: %s", data)
		}
	} else {
		mergeStart := time.Now()
		cur, err := w.Lake.Merge(base, topic)
		check(err)
		result["merge_ms"] = time.Since(mergeStart).Seconds() * 1000
		written := int64(0)
		for snap := cur.CurrentSnapshot(); snap != nil; {
			n, _ := strconv.ParseInt(snap.Summary.Properties["added-records"], 10, 64)
			written += n
			if snap.ParentSnapshotID == nil {
				break
			}
			snap = cur.SnapshotByID(*snap.ParentSnapshotID)
		}
		report, err := verify.Compare(base, db, topic, cur.MetadataLocation(), "http://127.0.0.1:9000")
		check(err)
		if len(report.Differences) != 0 || report.SourceCount != (initial+count)/4 {
			t.Fatalf("source rows %d, lake rows %d, differences %d", report.SourceCount, report.LakeCount, len(report.Differences))
		}
		result["write_amplification"] = float64(written) / float64(report.SourceCount)
	}
	logBench(t, name, result)
	if name == "B1-1000" {
		query := func(tbl *table.Table) (string, float64) {
			start := time.Now()
			data, err := bench.Duck(base, tbl.MetadataLocation(), "count(*),sum(length(after_json)),sum(id::bigint)")
			check(err)
			return data, time.Since(start).Seconds() * 1000
		}
		before, beforeMS := query(log)
		compactStart := time.Now()
		compact, err := w.Lake.Compact(base, topic, 8<<20)
		check(err)
		elapsed := time.Since(compactStart).Seconds()
		after, afterMS := query(compact)
		n, mean, _, err := fileProfile(base, compact)
		check(err)
		if before != after || n >= files || mean <= avg {
			t.Fatalf("invalid compaction %d -> %d files, results %s -> %s", files, n, before, after)
		}
		logBench(t, "B6", map[string]any{"files_before": files, "files_after": n, "avg_file_bytes_before": avg, "avg_file_bytes_after": mean, "query_ms_before": beforeMS, "query_ms_after": afterMS, "compact_ms": elapsed * 1000})
	}
}

func fileProfile(ctx context.Context, t *table.Table) (int, float64, int64, error) {
	tasks, err := t.Scan().PlanFiles(ctx)
	if err != nil {
		return 0, 0, 0, err
	}
	var total, rows int64
	for _, task := range tasks {
		total += task.File.FileSizeBytes()
		rows += task.File.Count()
	}
	if len(tasks) == 0 {
		return 0, 0, 0, fmt.Errorf("empty benchmark table")
	}
	return len(tasks), float64(total) / float64(len(tasks)), rows, nil
}

// SL-N3. Offering exactly 5k/s puts a ceiling on measured throughput as
// start-to-drain time includes a final partial batch. Test with 20% headroom.
func TestBenchCapacity(t *testing.T) {
	if os.Getenv("SLUICE_BENCH") != "full" {
		t.Skip("set SLUICE_BENCH=full")
	}
	runBench(t, "capacity-6000", 6000, false)
}
