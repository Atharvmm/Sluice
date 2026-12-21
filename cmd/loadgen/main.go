// Command loadgen seeds the S1.1 e-commerce fixture and committed-row oracle.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5"
	"sluice/internal/workload"
)

func main() {
	n := flag.Int("n", 1000, "number of deterministic changes")
	batch := flag.Int("batch", 100, "maximum changes per atomic transaction")
	flag.Parse()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		dsn = "postgres://sluice:" + os.Getenv("POSTGRES_PASSWORD") + "@localhost:5432/sluice"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close(context.Background())
	if err := workload.Setup(ctx, conn); err != nil {
		log.Fatal(err)
	}
	if err := workload.Generate(ctx, conn, *n, *batch); err != nil {
		log.Fatal(err)
	}
	log.Printf("generated %d changes in batches of %d", *n, *batch)
}
