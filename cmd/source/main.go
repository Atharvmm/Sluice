package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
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
	flag.Parse()
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("table", "*", "lsn", "startup")
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *initSlot, *bootstrap); err != nil && !errors.Is(err, context.Canceled) {
		logger.Error("source stopped", "error", err)
		os.Exit(1)
	}
}
func run(ctx context.Context, initSlot, bootstrap bool) error {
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
		if err := source.CreateTopics(ctx, k, "public.orders", "public.order_items", "public.products", "public.price_history"); err != nil {
			return err
		}
	}
	if bootstrap {
		if err := snapshot.Bootstrap(ctx, os.Getenv("DATABASE_URL"), snapshot.Options{Batch: 2048, Publish: source.Publisher(k, event.JSON{})}); err != nil {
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
	s := source.Stream{Batch: 2048, Confirmed: start, Publish: source.Publisher(k, event.JSON{})}
	return s.Run(ctx, c)
}
