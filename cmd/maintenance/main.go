// Command maintenance runs one bounded merge pass, suitable for scheduled use.
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"sluice/internal/lake"
)

func main() {
	topics := flag.String("topics", "public.orders,public.order_items,public.products,public.price_history", "Kafka topic names")
	catalog := flag.String("catalog", "http://127.0.0.1:8181", "REST catalog")
	endpoint := flag.String("endpoint", "http://127.0.0.1:9000", "S3 endpoint")
	warehouse := flag.String("warehouse", "s3://warehouse/", "warehouse")
	compact := flag.Int64("compact-bytes", 0, "target file size for changelog compaction (0 disables)")
	expire := flag.Duration("expire", 0, "expire fully merged snapshots older than this age (0 disables)")
	orphan := flag.Duration("orphan-age", 0, "scan for orphan Parquet files older than this age (minimum 24h)")
	remove := flag.Bool("remove-orphans", false, "remove eligible orphans instead of reporting")
	flag.Parse()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	l, err := lake.New(ctx, *catalog, *endpoint, *warehouse)
	if err != nil {
		log.Error("catalog connection failed", "table", "*", "lsn", "unknown", "error", err)
		os.Exit(1)
	}
	failed := false
	for _, topic := range strings.Split(*topics, ",") {
		for attempt := 0; attempt < 3; attempt++ {
			var err error
			if *compact > 0 {
				_, err = l.Compact(ctx, topic, *compact)
			}
			if err != nil {
				log.Error("compaction failed", "table", topic, "lsn", "snapshot", "error", err)
				failed = true
				break
			}
			current, err := l.Merge(ctx, topic)
			if err == nil && *expire > 0 {
				err = l.Expire(ctx, topic, time.Now().Add(-*expire), 2)
			}
			if err == nil && *orphan > 0 {
				var n int
				n, err = l.CleanOrphans(ctx, topic, *endpoint, *orphan, *remove)
				if err == nil {
					log.Info("eligible orphan files", "table", topic, "lsn", "snapshot", "count", n, "remove", *remove)
				}
			}
			if err == nil {
				log.Info("merged", "table", topic, "lsn", "snapshot", "metadata", current.MetadataLocation())
				break
			}
			if attempt == 2 || ctx.Err() != nil {
				failed = true
				log.Error("merge failed", "table", topic, "lsn", "unknown", "error", err)
				break
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Second << attempt):
			}
		}
	}
	l.Close()
	if failed {
		os.Exit(1)
	}
}
