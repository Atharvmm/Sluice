//go:build integration

package integration

import (
	"context"
	"crypto/rand"
	"fmt"
	"github.com/jackc/pglogrepl"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/shirou/gopsutil/v4/process"
	tc "github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"sluice/internal/event"
	"sluice/internal/source"
	"sluice/internal/workload"
)

// SL-F4/SL-N5: one 2M-row committed transaction must stream in bounded batches.
// Run with SLUICE_LARGE=1 and GOMEMLIMIT=320MiB.
func TestLargeTransactionMemoryBound(t *testing.T) {
	if os.Getenv("SLUICE_LARGE") != "1" {
		t.Skip("set SLUICE_LARGE=1 for the 2M-row workload")
	}
	if os.Getenv("GOMEMLIMIT") == "" {
		t.Fatal("run with GOMEMLIMIT=320MiB")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Minute)
	defer cancel()
	pg, err := postgres.Run(ctx, "postgres:17.6-alpine", postgres.WithPassword(rand.Text()), tc.WithCmd("postgres", "-c", "wal_level=logical", "-c", "max_wal_senders=8"), postgres.BasicWaitStrategies())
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
	if err = workload.Setup(ctx, db); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{"CREATE PUBLICATION sluice FOR TABLE orders,order_items,products,price_history", "SELECT pg_create_logical_replication_slot('sluice','pgoutput')"} {
		if _, err = db.Exec(ctx, sql); err != nil {
			t.Fatal(err)
		}
	}
	c, start, err := source.Open(ctx, dsn, false)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(ctx)
	const want = 2_000_000
	var count uint64
	var txid uint32
	var stream source.Stream
	stream = source.Stream{Batch: 2048, Confirmed: start, Publish: func(_ context.Context, batch []event.Event) error {
		if stream.Confirmed != start || len(batch) > 2048 {
			return fmt.Errorf("partial ack or oversize batch at %d", count)
		}
		for _, e := range batch {
			if count == 0 {
				txid = e.TxID
			}
			if e.Seq != count || e.TxID != txid {
				return fmt.Errorf("unexpected tx %d seq %d at row %d", e.TxID, e.Seq, count)
			}
			count++
		}
		return nil
	}}
	stats, err := process.NewProcess(int32(os.Getpid()))
	if err != nil {
		t.Fatal(err)
	}
	run, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	var runErr error
	go func() { defer close(done); runErr = stream.Run(run, c) }()
	defer func() { stop(); <-done }()
	if _, err := db.Exec(ctx, `INSERT INTO public.orders(id,value) SELECT g, 'large-'||g::text FROM generate_series(1,$1) g`, want); err != nil {
		t.Fatal(err)
	}
	var peak uint64
	for {
		select {
		case <-done:
			t.Fatalf("early stop: %v", runErr)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(100 * time.Millisecond):
			mem, err := stats.MemoryInfo()
			if err != nil {
				t.Fatal(err)
			}
			peak = max(peak, mem.RSS)
			if peak >= 512<<20 {
				t.Fatalf("sampled RSS %d exceeds memory limit", peak)
			}
			var advanced bool
			if err := db.QueryRow(ctx, "SELECT confirmed_flush_lsn > $1::pg_lsn FROM pg_replication_slots WHERE slot_name='sluice'", pglogrepl.LSN(start).String()).Scan(&advanced); err != nil {
				t.Fatal(err)
			}
			if !advanced {
				continue
			}
		}
		break
	}
	stop()
	<-done
	if count != want || stream.Confirmed <= start {
		t.Fatal(count, stream.Confirmed)
	}
	var heap runtime.MemStats
	runtime.ReadMemStats(&heap)
	t.Logf("streamed %d rows, highest sampled RSS %d bytes, final heap %d", count, peak, heap.Alloc)
}
