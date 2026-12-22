// Command rebuild materializes a single isolated Sluice generation (SL-F12).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"sluice/internal/avro"
	"sluice/internal/contract"
	"sluice/internal/event"
	"sluice/internal/lake"
	"sluice/internal/rebuild"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := run(ctx); err != nil {
		slog.New(slog.NewJSONHandler(os.Stderr, nil)).Error("rebuild stopped", "table", flag.Lookup("target").Value.String(), "lsn", "rebuild", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	src := flag.String("source", "", "contracted input table, e.g. public.orders")
	dst := flag.String("target", "", "exclusive schema.table destination, e.g. rebuild.orders_v1")
	mode := flag.String("mode", "kafka", "kafka (offset zero) or snapshot (read-only PostgreSQL)")
	brokers := flag.String("brokers", "127.0.0.1:9092", "Kafka seed brokers")
	registry := flag.String("registry", "http://127.0.0.1:8081", "registry URL, empty for JSON only")
	catalog := flag.String("catalog", "http://127.0.0.1:8181", "Iceberg REST catalog")
	endpoint := flag.String("endpoint", "http://127.0.0.1:9000", "S3 endpoint")
	warehouse := flag.String("warehouse", "s3://warehouse/", "Iceberg warehouse")
	dir := flag.String("contracts", "contracts", "contract directory")
	cols := flag.String("columns", "id,value", "initial column names for legacy JSON or empty Kafka")
	flag.Parse()
	if *src == "" || *dst == "" || flag.NArg() != 0 {
		return errors.New("provide -source and a distinct -target")
	}
	contracts, err := contract.Load(*dir)
	if err != nil {
		return err
	}
	c, ok := contracts[*src]
	if !ok {
		return fmt.Errorf("no contract for %s", *src)
	}
	for table := range contracts {
		if strings.EqualFold(strings.ReplaceAll(table, ".", "_"), strings.ReplaceAll(*dst, ".", "_")) {
			return errors.New("target aliases a configured source table")
		}
	}
	var codec event.Codec = event.JSON{}
	if *registry != "" {
		codec, err = avro.New(ctx, *registry)
		if err != nil {
			return err
		}
	}
	l, err := lake.New(ctx, *catalog, *endpoint, *warehouse)
	if err != nil {
		return err
	}
	defer l.Close()
	opts := rebuild.Options{Contract: c, Target: *dst, Mode: *mode, Brokers: strings.Split(*brokers, ","), DSN: os.Getenv("DATABASE_URL"), Codec: codec, Lake: l, Columns: strings.Split(*cols, ",")}
	result, err := opts.Run(ctx)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
