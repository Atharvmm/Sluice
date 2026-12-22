package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"sluice/internal/avro"
	"sluice/internal/contract"
	"strings"
	"syscall"
	"time"

	"sluice/internal/event"
	"sluice/internal/lake"
	"sluice/internal/sink"
)

func main() {
	topics := flag.String("topics", "public.orders,public.order_items,public.products,public.price_history", "comma separated demo topics")
	brokers := flag.String("brokers", "127.0.0.1:9092", "Kafka seed brokers")
	catalog := flag.String("catalog", "http://127.0.0.1:8181", "Iceberg REST catalog")
	endpoint := flag.String("endpoint", "http://127.0.0.1:9000", "S3 endpoint")
	warehouse := flag.String("warehouse", "s3://warehouse/", "Iceberg warehouse")
	columns := flag.String("columns", "id,value", "source columns")
	batch := flag.Int("batch", 5000, "maximum rows per snapshot")
	wait := flag.Duration("flush", 2*time.Second, "maximum broker fetch wait")
	dir := flag.String("contracts", "contracts", "YAML contracts directory")
	registry := flag.String("registry", "http://127.0.0.1:8081", "schema registry URL (empty selects JSON)")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	tables := strings.Split(*topics, ",")
	contracts, err := contract.Load(*dir)
	if err != nil {
		log.Error("invalid contracts", "error", err)
		os.Exit(1)
	}
	for _, topic := range tables {
		if _, ok := contracts[topic]; !ok {
			log.Error("missing contract", "table", topic)
			os.Exit(1)
		}
	}
	var codec event.Codec = event.JSON{}
	if *registry != "" {
		codec, err = avro.New(ctx, *registry)
		if err != nil {
			log.Error("registry", "error", err)
			os.Exit(1)
		}
	}
	results := make(chan error, len(tables))
	for _, topic := range tables {
		go func() {
			setup, cancel := context.WithTimeout(ctx, 30*time.Second)
			l, err := lake.New(setup, *catalog, *endpoint, *warehouse)
			cancel()
			if err == nil {
				policy := contracts[topic].Policy()
				w := sink.Writer{Policy: &policy, Lake: l, Topic: topic, Columns: strings.Split(*columns, ",")}
				consumer := sink.Consumer{Writer: w, PrimaryKey: contracts[topic].PrimaryKey, Brokers: strings.Split(*brokers, ","), Codec: codec, MaxRows: *batch, MaxWait: *wait}
				err = consumer.Run(ctx)
				l.Close()
			}
			if err != nil && !errors.Is(err, context.Canceled) {
				log.Error("sink stopped", "table", topic, "lsn", "unknown", "error", err)
			}
			results <- err
		}()
	}
	failed := false
	for range tables {
		if err := <-results; err != nil && !errors.Is(err, context.Canceled) {
			failed = true
			if !errors.Is(err, sink.ErrPaused) {
				stop()
			}
		}
	}
	if failed {
		os.Exit(1)
	}
}
