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
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"sluice/internal/event"
	"sluice/internal/snapshot"
	"sluice/internal/source"
)

func main() {
	initSlot := flag.Bool("init-slot", false, "start streaming new writes only, without a snapshot")
	bootstrap := flag.Bool("snapshot", false, "capture or resume a consistent initial snapshot, then stream")
	dir := flag.String("contracts", "contracts", "per-table YAML directory")
	registry := flag.String("registry", "http://127.0.0.1:8081", "schema registry URL (empty selects JSON)")
	flag.Parse()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("table", "*", "lsn", "startup")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *initSlot, *bootstrap, *dir, *registry); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("source stopped", "error", err)
		os.Exit(1)
	}
}
func run(ctx context.Context, initSlot, bootstrap bool, dir, registry string) error {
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
	if bootstrap {
		if err := snapshot.Bootstrap(ctx, os.Getenv("DATABASE_URL"), snapshot.Options{Batch: 2048, Publish: source.Publisher(k, codec)}); err != nil {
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
	s := source.Stream{Batch: 2048, Confirmed: start, Publish: source.Publisher(k, codec)}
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
		if len(contracts[name].PII) != 0 {
			return fmt.Errorf("%s requires masking before publication", name)
		}
	}
	return nil
}
