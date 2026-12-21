# Sluice

Sluice is a Go project for replicating PostgreSQL changes through Kafka into Iceberg. The S0 spike writes a Parquet row and a Kafka position in one Iceberg snapshot. The CDC source, recovery protocol and verifier are tracked in the [checkpoint ledger](docs/IMPLEMENTATION_PLAN.md).

## Run the local spike

Use Go with automatic toolchain selection, Docker with Compose, OpenSSL, curl and DuckDB CLI with its httpfs and iceberg extensions. Tested on macOS ARM64 with Go 1.27.5 and DuckDB 2.0.1. On this machine select the isolated VM with `export DOCKER_HOST="unix://$HOME/.colima/sluice/docker.sock"` after `colima start --profile sluice --memory 5 --cpu 3 --disk 24 --activate=false`. Other Docker hosts can use their default context.

```sh
duckdb :memory: 'INSTALL httpfs; INSTALL iceberg;'
make test lint
make spike
```

The first run generates local credentials in deploy/.env. Keep this file private and retain it alongside the volumes. The stack exposes loopback ports 5432, 9092, 9644, 8081, 9000 and 8181. Run `make down` to stop the services and retain their data. Each spike leaves a new small test table under sluice_spike.

## Evidence and limits

[Design](docs/ARCHITECTURE.md) · [Test plan](docs/TEST_MATRIX.md) · [Specification](docs/SPEC.md)

This checks a single successful commit. It does not establish crash safety, throughput, freshness or production readiness. The first benchmark baseline is scheduled for S3.

## Source acceptance tests

Use Docker with the testcontainers socket mapped into the reaper. On Colima set `export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock` in addition to DOCKER_HOST above.

- `make test-source` creates disposable PostgreSQL and Redpanda containers. It exercises the recorded WAL fixture, source crash replay, one million audited mutations, and a separate two-million-row transaction with a counting publisher.
- `make test-chaos` currently covers the source crash after Kafka acknowledgement and before WAL confirmation. The full seeded suite comes later.
- The stream-only source reads `DATABASE_URL`, `KAFKA_BROKERS` (default 127.0.0.1:9092), publication `sluice` and slot `sluice`. Use `go run ./cmd/loadgen -n 0` with DATABASE_URL set on an empty demo database, then create the publication with `CREATE PUBLICATION sluice FOR TABLE orders, order_items, products, price_history`. Start `go run ./cmd/source -init-slot` once, wait for the slot and then run `go run ./cmd/loadgen -n 1200` in a second shell. Restart without the flag.
- This mode captures future changes only. If the slot or required WAL disappears, stop consumers, preserve the old generation for comparison, and rebuild from a consistent snapshot in a new generation. Creating a new stream-only slot cannot repair missing history. Monitor retained WAL, including during idle periods, and configure max_slot_wal_keep_size according to available source disk.

The source currently expects unfiltered publications with primary keys, default replica identity, and valid Kafka topic names of the form schema.table. Values are PostgreSQL text or NULL, with unchanged TOAST fields explicitly marked. Broker record limits still apply. The demo workload assumes a fresh database and uses synthetic id/value columns.

## Snapshot and stream

For an existing demo database with the publication configured and no Sluice slot, run `go run ./cmd/source -snapshot` instead of `-init-slot`. Use the same flag after interruption. Test with `make test-snapshot`.

The database role needs replication access, read access to published tables and permission to create the private sluice_internal schema. Exclude that schema from the publication. Provision disk for a complete copy encoded as JSON, its WAL, and changes made during the copy. Keep source DDL fixed through handoff.

A copy is staged transactionally in PostgreSQL. A lost exporter before sealing requires fresh capture, since its snapshot cannot survive the exporting session. After sealing, the source resumes chunk publication from the durable cursor. It removes each staged chunk only after broker acknowledgement. A lost response may cause redelivery with unchanged identifiers.

Do not replace, manually advance or reuse the Sluice slot. An external replacement cannot always be distinguished from a legitimately progressed slot. Do not publish the internal staging schema.
