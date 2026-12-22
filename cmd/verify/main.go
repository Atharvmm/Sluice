package main

import (
	"context"
	"encoding/json"
	"flag"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"sluice/internal/contract"
	"sluice/internal/event"
	"sluice/internal/lake"
	"sluice/internal/verify"
)

func main() {
	catalogURL := flag.String("catalog", "http://127.0.0.1:8181", "Iceberg REST catalog URL")
	endpoint := flag.String("endpoint", "http://127.0.0.1:9000", "S3-compatible endpoint")
	warehouse := flag.String("warehouse", "s3://warehouse/", "warehouse URI")
	topic := flag.String("topic", "public.orders", "source schema.table")
	dir := flag.String("contracts", "contracts", "table contracts")
	flag.Parse()
	tables, err := contract.Load(*dir)
	if err != nil {
		log.Fatal(err)
	}
	c, ok := tables[*topic]
	if !ok {
		log.Fatal("missing table contract")
	}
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
	if _, err := c.Validate(ctx, db); err != nil {
		log.Fatal(err)
	}
	history, err := l.Load(ctx, *topic, nil)
	if err != nil {
		log.Fatal(err)
	}
	if head := history.CurrentSnapshot(); head == nil || head.Summary == nil || head.Summary.Properties[event.MaskHeader] != c.MaskID() {
		log.Fatal("missing or mismatched mask policy")
	}
	for _, mask := range c.PII {
		if mask.Action != "drop" {
			continue
		}
		_, a := history.Schema().FindFieldByName(mask.Column)
		_, b := tbl.Schema().FindFieldByName(mask.Column)
		if a || b {
			log.Fatal("dropped column present in lake schema")
		}
	}
	report, err := verify.Compare(ctx, db, *topic, tbl.MetadataLocation(), *endpoint, c.PII...)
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
