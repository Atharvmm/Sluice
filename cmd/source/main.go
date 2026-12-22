package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"github.com/jackc/pgx/v5"
	"log/slog"
	"maps"
	"os"
	"os/signal"
	"slices"
	"sluice/internal/avro"
	"sluice/internal/contract"
	"sluice/internal/observe"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/event"
	"sluice/internal/lake"
	"sluice/internal/snapshot"
	"sluice/internal/source"
)

func main() {
	initSlot := flag.Bool("init-slot", false, "start streaming new writes only, without a snapshot")
	bootstrap := flag.Bool("snapshot", false, "capture or resume a consistent initial snapshot, then stream")
	dir := flag.String("contracts", "contracts", "per-table YAML directory")
	registry := flag.String("registry", "http://127.0.0.1:8081", "schema registry URL (empty selects JSON)")
	high := flag.Int64("max-backlog", 100000, "pause at this many pending Kafka records per table, 0 disables")
	catalog := flag.String("catalog", "http://127.0.0.1:8181", "Iceberg REST catalog for lag checks")
	endpoint := flag.String("endpoint", "http://127.0.0.1:9000", "S3 endpoint")
	addr := flag.String("metrics", "127.0.0.1:9101", "Prometheus listen address")
	flag.Parse()
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stderr, nil)))
	logger := slog.Default().With("table", "*", "lsn", "startup")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *initSlot, *bootstrap, *dir, *registry, *catalog, *high, *addr, *endpoint); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("source stopped", "error", err)
		os.Exit(1)
	}
}
func run(ctx context.Context, initSlot, bootstrap bool, dir, registry, catalog string, high int64, addr, endpoint string) error {
	metrics, err := observe.Serve(ctx, addr)
	if err != nil {
		return err
	}
	tables, err := contract.Load(dir)
	if err != nil {
		return err
	}
	names := slices.Sorted(maps.Keys(tables))
	if err := validate(ctx, names, tables); err != nil {
		return err
	}
	var codec event.Codec = event.JSON{}
	if registry != "" {
		codec, err = avro.New(ctx, registry)
		if err != nil {
			return err
		}
	}
	brokers := os.Getenv("KAFKA_BROKERS")
	if brokers == "" {
		brokers = "127.0.0.1:9092"
	}
	k, err := kgo.NewClient(kgo.SeedBrokers(strings.Split(brokers, ",")...), kgo.RecordPartitioner(kgo.ManualPartitioner()), kgo.RequiredAcks(kgo.AllISRAcks()), kgo.RecordDeliveryTimeout(15*time.Second), kgo.AllowAutoTopicCreation())
	if err != nil {
		return err
	}
	defer k.Close()
	if initSlot && bootstrap {
		return errors.New("choose -snapshot or -init-slot")
	}
	if initSlot || bootstrap {
		if err := source.CreateTopics(ctx, k, names...); err != nil {
			return err
		}
	}
	var gate *source.Gate
	if high > 0 {
		l, err := lake.New(ctx, catalog, endpoint, "s3://warehouse/")
		if err != nil {
			return err
		}
		defer l.Close()
		admin := kadm.NewClient(k)
		db, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
		if err != nil {
			return err
		}
		defer db.Close(context.Background())
		gate = &source.Gate{High: high, Read: func(ctx context.Context) (int64, error) {
			var wal int64
			if err := db.QueryRow(ctx, "SELECT COALESCE(max(pg_wal_lsn_diff(pg_current_wal_lsn(),restart_lsn)),0)::bigint FROM pg_replication_slots WHERE slot_name=$1", source.Slot).Scan(&wal); err != nil {
				return 0, err
			}
			return source.Backlog(ctx, admin, l, names, func(topic string, n int64) { metrics.Lag(ctx, topic, n, wal) })
		}}
	}
	send := source.Publisher(k, codec)
	publish := func(ctx context.Context, rows []event.Event) error {
		out := make([]event.Event, len(rows))
		counts := map[string]int{}
		positions := map[string]string{}
		for i, e := range rows {
			masked, err := tables[e.Table].MaskEvent(e)
			if err != nil {
				return err
			}
			out[i] = masked
			counts[e.Table]++
			positions[e.Table] = e.LSN
		}
		if err := send(ctx, out); err != nil {
			return err
		}
		for table, n := range counts {
			metrics.Published(ctx, table, n)
			slog.Info("broker acknowledged", "table", table, "lsn", positions[table], "rows", n)
		}
		return nil
	}
	if bootstrap {
		if err := snapshot.Bootstrap(ctx, os.Getenv("DATABASE_URL"), snapshot.Options{Batch: 2048, Publish: func(ctx context.Context, rows []event.Event) error {
			if err := gate.Wait(ctx, nil); err != nil {
				return err
			}
			return publish(ctx, rows)
		}}); err != nil {
			return err
		}
	}
	c, start, err := source.Open(ctx, os.Getenv("DATABASE_URL"), initSlot)
	if err != nil {
		return err
	}
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c.Close(closeCtx)
	}()
	s := source.Stream{Gate: gate, Batch: 2048, Confirmed: start, Publish: publish}
	return s.Run(ctx, c)
}

func validate(ctx context.Context, names []string, contracts map[string]contract.Contract) error {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	db, err := pgx.Connect(ctx, os.Getenv("DATABASE_URL"))
	if err != nil {
		return err
	}
	defer db.Close(ctx)
	var published []string
	if err := db.QueryRow(ctx, `SELECT array_agg(schemaname||'.'||tablename) FROM pg_publication_tables WHERE pubname='sluice'`).Scan(&published); err != nil {
		return err
	}
	slices.Sort(published)
	if !slices.Equal(published, names) {
		return fmt.Errorf("publication %v does not match contracts %v", published, names)
	}
	for _, name := range names {
		if _, err := contracts[name].Validate(ctx, db); err != nil {
			return err
		}

	}
	return nil
}
