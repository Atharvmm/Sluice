//go:build integration

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"sluice/internal/pgoutput"
)

// SL-F2: set SLUICE_RECORD_PGOUTPUT=1 to regenerate the offline recording.
// Capture binary logical slot output directly, without a Kafka or source adapter.
func TestRecordedPgoutput(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	pg, err := postgres.Run(ctx, "postgres:17.6-alpine", postgres.WithPassword(rand.Text()),
		testcontainers.WithCmd("postgres", "-c", "wal_level=logical"), postgres.BasicWaitStrategies())
	testcontainers.CleanupContainer(t, pg)
	if err != nil {
		t.Fatal(err)
	}
	dsn, err := pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	for _, stmt := range []string{
		"CREATE TABLE orders (id bigint PRIMARY KEY, status text)",
		"CREATE PUBLICATION fixture FOR TABLE orders",
		"SELECT pg_create_logical_replication_slot('fixture','pgoutput')",
		`BEGIN;
   INSERT INTO orders VALUES (42,'new');
   UPDATE orders SET status='paid' WHERE id=42;
   DELETE FROM orders WHERE id=42;
   TRUNCATE orders;
   COMMIT;`,
	} {
		if _, err := conn.Exec(ctx, stmt); err != nil {
			t.Fatalf("execute %q: %v", stmt, err)
		}
	}
	rows, err := conn.Query(ctx, `SELECT data FROM pg_logical_slot_get_binary_changes(
 'fixture',NULL,NULL,'proto_version','1','publication_names','fixture')`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var capture, changes bytes.Buffer
	d := pgoutput.New()
	for rows.Next() {
		var data []byte
		if err := rows.Scan(&data); err != nil {
			t.Fatal(err)
		}
		capture.WriteString(hex.EncodeToString(data))
		capture.WriteByte('\n')
		msg, err := d.Decode(data)
		if err != nil {
			t.Fatalf("decode %x: %v", data, err)
		}
		for _, e := range msg.Changes {
			if e.Table != "public.orders" || (e.Op != "t" && e.Key["id"] != "42") {
				t.Fatal(e)
			}
			changes.WriteString(e.Op)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if changes.String() != "cudt" {
		t.Fatalf("expected cudt, got %s", changes.String())
	}
	if os.Getenv("SLUICE_RECORD_PGOUTPUT") == "1" {
		if err := os.WriteFile("../../internal/pgoutput/testdata/pg17.hex", capture.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}
	}
}
