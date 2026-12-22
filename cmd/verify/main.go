package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"sluice/internal/lake"
	"sluice/internal/verify"
)

func main() {
	catalogURL := flag.String("catalog", "http://127.0.0.1:8181", "Iceberg REST catalog URL")
	endpoint := flag.String("endpoint", "http://127.0.0.1:9000", "S3-compatible endpoint")
	warehouse := flag.String("warehouse", "s3://warehouse/", "warehouse URI")
	topic := flag.String("topic", "public.orders", "source schema.table")
	flag.Parse()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		log.Fatal("DATABASE_URL is required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
	defer cancel()
	db, err := pgx.Connect(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer db.Close(context.Background())
	l, err := lake.New(ctx, *catalogURL, *endpoint, *warehouse)
	if err != nil {
		log.Fatal(err)
	}
	defer l.Close()
	tbl, err := l.Current(ctx, *topic)
	if err != nil {
		log.Fatal(err)
	}
	report, err := verify.Compare(ctx, db, *topic, tbl.MetadataLocation(), *endpoint)
	if err != nil {
		log.Fatal(err)
	}
	if err = json.NewEncoder(os.Stdout).Encode(report); err != nil {
		log.Fatal(err)
	}
	if len(report.Differences) > 0 {
		os.Exit(1)
	}
}
