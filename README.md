# Sluice

Sluice is a Go project for replicating PostgreSQL changes through Kafka into Iceberg. The source snapshots tables and streams WAL to a sink that commits Parquet files and Kafka offsets in one Iceberg snapshot. Milestones and remaining work are tracked in the [checkpoint ledger](docs/IMPLEMENTATION_PLAN.md).

[![CI](https://github.com/Atharvmm/Sluice/actions/workflows/ci.yml/badge.svg?branch=codex%2Fs8-delivery)](https://github.com/Atharvmm/Sluice/actions/workflows/ci.yml)

```mermaid
flowchart LR
  PG[(PostgreSQL)] -->|snapshot and WAL| Source
  Source -->|Avro| Broker[(Redpanda)]
  Broker --> Sink
  Sink -->|Parquet and offsets| Log[(Iceberg changelog)]
  Log --> Maintenance --> Current[(Iceberg current)]
  Current --> DuckDB
  PG --> DuckDB
```

## Three-command quickstart

Use Go with automatic toolchain selection, Docker with Compose v2.20 or newer, Make, OpenSSL, curl and DuckDB CLI with its httpfs and iceberg extensions. Tested on macOS ARM64 with Go 1.27.5 and DuckDB 2.0.1. On this machine select the isolated VM with `export DOCKER_HOST="unix://$HOME/.colima/sluice/docker.sock"` after `colima start --profile sluice --memory 5 --cpu 3 --disk 24 --activate=false`. Also export `TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock` when using Colima. Other Docker hosts can use their default context.

```sh
duckdb :memory: 'INSTALL httpfs; INSTALL iceberg;'
make test lint
make demo
```

The first run generates local credentials in deploy/.env. Keep this file private and retain it alongside the volumes. The stack exposes loopback ports 5432, 9092, 9644, 8081, 9000 and 8181. Run `make down` to stop the services and retain their data. The [two-minute demo](docs/demo.gif) presents captured output from the live test at reading speed. The test kills the sink twice, reconciles rows with DuckDB, and deliberately introduces three differences to test the checker. `make spike` runs just the catalog round trip.

## Run all three workers

On a fresh checkout, run `make pipeline`. After the quickstart, use `make down` first to free the shared local ports. The pipeline uses a separate Compose project and persists its own volumes. The first build downloads and compiles the Go modules. On an empty database it creates four demo tables and their publication. The source takes a snapshot and follows WAL, the sink consumes changes, and the maintenance worker merges every 15 seconds. The target verifies all four tables. Use `make pipeline-down` to stop this project and preserve its data.

For direct Compose use, run `make deploy/.env` once and then `docker compose up --build` from the root. The separate `make up` target supplies only dependencies for host processes and tests. Keep deploy/.env with the volumes it initialized.

## Evidence and limits

[Design](docs/ARCHITECTURE.md) · [Test plan](docs/TEST_MATRIX.md) · [Specification](docs/SPEC.md)

Read the [commit protocol](docs/articles/commit-protocol.md), [broker crash investigation](docs/articles/broker-recovery.md), [benchmark methodology](docs/bench/METHOD.md) and [release checklist](docs/RELEASE.md). The [roadmap and resumable checkpoints](docs/IMPLEMENTATION_PLAN.md) distinguish local evidence from CI and release actions.

Run `make bench` for reduced cases or `SLUICE_BENCH=full make bench` for three full repetitions. The benchmark also needs Bash, Python 3 and a dedicated Docker environment with space for ten million source rows and temporary storage. `make bench-capacity` separately offers 6,000 events/s in three runs to measure sustained throughput with headroom.

## Source acceptance tests

Use Docker with the testcontainers socket mapped into the reaper. On Colima set `export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock` in addition to DOCKER_HOST above.

- `make test-source` creates disposable PostgreSQL and Redpanda containers. It exercises the recorded WAL fixture, source crash replay, one million audited mutations, and a separate two-million-row transaction with a counting publisher.
- `make test-chaos` covers sink crashes and the source crash after Kafka acknowledgement and before WAL confirmation. Set SLUICE_CHAOS_100=1 for all 100 seeded live cases.
- The stream-only source reads `DATABASE_URL`, `KAFKA_BROKERS` (default 127.0.0.1:9092), publication `sluice` and slot `sluice`. Use `go run ./cmd/loadgen -n 0` with DATABASE_URL set on an empty demo database, then create the publication with `CREATE PUBLICATION sluice FOR TABLE orders, order_items, products, price_history`. Start `go run ./cmd/source -init-slot` once, wait for the slot and then run `go run ./cmd/loadgen -n 1200` in a second shell. Restart without the flag.
- This mode captures future changes only. If the slot or required WAL disappears, stop consumers, preserve the old generation for comparison, and rebuild from a consistent snapshot in a new generation. Creating a new stream-only slot cannot repair missing history. Monitor retained WAL, including during idle periods, and configure max_slot_wal_keep_size according to available source disk.

The source currently expects unfiltered publications with primary keys, default replica identity, and valid Kafka topic names of the form schema.table. Values are PostgreSQL text or NULL, with unchanged TOAST fields explicitly marked. Broker record limits still apply. The demo workload assumes a fresh database and uses synthetic id/value columns.

## Snapshot and stream

For an existing demo database with the publication configured and no Sluice slot, run `go run ./cmd/source -snapshot` instead of `-init-slot`. Use the same flag after interruption. Test with `make test-snapshot`.

The database role needs replication access, read access to published tables and permission to create the private sluice_internal schema. Exclude that schema from the publication. Provision disk for a complete copy encoded as JSON, its WAL, and changes made during the copy. Keep source DDL fixed through handoff.

A copy is staged transactionally in PostgreSQL. A lost exporter before sealing requires fresh capture, since its snapshot cannot survive the exporting session. After sealing, the source resumes chunk publication from the durable cursor. It removes each staged chunk only after broker acknowledgement. A lost response may cause redelivery with unchanged identifiers.

Do not replace, manually advance or reuse the Sluice slot. An external replacement cannot always be distinguished from a legitimately progressed slot. Do not publish the internal staging schema.

## Changelog sink

Run `make up` first. For local credentials generated by Make, use the following from the project root.

```sh
. deploy/.env
export AWS_ACCESS_KEY_ID=sluice AWS_SECRET_ACCESS_KEY="$MINIO_PASSWORD" AWS_REGION=us-east-1
go run ./cmd/sink
```

The demo uses one non-compacted, single-partition Kafka topic per table and initial columns id and value. Run `go run ./cmd/sink -h` for endpoint, column, batch and timing options. Preserve topic identity, partition count and group generations. Replacing a topic or resetting a group requires a coordinated rebuild. Use a single producer per slot. Individual records must fit the 900,000-byte source budget.

Run `make test-sink` for a short crash/restart check, `SLUICE_CHAOS_100=1 make test-sink` for 100 alternating kills, or `SLUICE_BASELINE=1 make test-sink` for the [first baseline](docs/bench/RESULTS.md). These create unique local tables and topics. Uncommitted files from injected crashes remain in MinIO until cleanup.

### Benchmark highlights

Three full repetitions on a laptop with a 3 vCPU, 5 GiB local Docker guest. [All B1–B6 results and limitations](docs/bench/RESULTS.md) include the earlier 20k-event exploratory baseline.

| Measurement | Median | Range |
| --- | ---: | ---: |
| Heartbeat p95 at 2,000 offered events/s | 1.43 s | 1.22–2.02 s |
| Committed rate at 5,000 offered events/s | 4,989/s | 4,978–4,989/s |
| Committed rate at 6,000 offered events/s | 5,982/s | 5,981–5,984/s |
| 10 million row snapshot publication | 25,102/s | 18,669–26,411/s |
| Drain after 30 s at 50k/s | 5.21 s | 1.08–17.18 s |
| Broker restart through verified current rows | 32 s | 24–33 s |
| Changelog files before compaction | 397 | 370–398 |
| Changelog files after compaction | 1 | 1–1 |

All 18 loaded component restarts passed the current-row and history checks. Two of three broker runs missed the 30-second recovery target. Heartbeat visibility measures a separate changelog stream. The later current-state merge took a median 38.62 seconds at 2k/s for the accumulated warm-up and measured data. The memory samples do not establish an upper bound across every process and phase.

## Current state and reconciliation

Run `make test-mvp` for the isolated end-to-end check. It creates a disposable PostgreSQL database, injects process kills during initial delivery, streams changes into a unique topic, evolves the schema and verifies Iceberg against PostgreSQL. The final check deliberately creates one missing row, one extra row and one changed value.

With the source and sink running on the demo database and the same DATABASE_URL and AWS environment, run the following after writes settle.

```sh
go run ./cmd/maintenance -topics public.orders
go run ./cmd/verify -topic public.orders
```

The maintenance command performs one merge pass. The verifier exits nonzero for any discrepancy or read failure. Run again after the sink catches up if writes are still in flight. DuckDB reads the current table independently. It compares all source columns including NULL and empty strings using a primary-key ordered scan. Keys in reports are hex-encoded PostgreSQL text, prefixed with v and separated by slashes.

S4 permits nullable additions without defaults and safe numeric widening in a lossless text projection. Renames require explicit mappings. A dropped field, a new key or an addition requiring a historical backfill stops the affected write. Querying the live PostgreSQL catalog for nullability assumes DDL is retained until the corresponding Relation has been processed. Apply a fresh snapshot if schema history is unavailable.

## Table contracts and failure handling

The source and sink use the four YAML files under [contracts](contracts) and register the Avro envelope with Redpanda at http://127.0.0.1:8081. Use `-contracts DIR` to select another directory and `-registry ''` for JSON-only development. The Avro consumer also reads historical JSON. Keep the same registry when replaying Avro history. Source startup requires the publication and contract sets to match. Only add nullable columns without defaults and widen compatible non-key numeric types automatically. Set `evolution.rename_map` to map old non-key names to new ones.

The sink writes diagnostics to `<topic>.dlq` keyed by topic, partition and offset. Use the recorded coordinates to inspect the original message during its retention period. A corrupt record is skipped only after the broker acknowledges its diagnostic. An incompatible relation stops the affected consumer without confirming that offset. Correct the policy or rebuild, then restart the consumer. Run `make test-contracts` for PostgreSQL validation and live registry, DLQ and pause tests.

## Maintenance and flow control

The source checks Kafka end offsets against committed Iceberg progress and pauses WAL reads at `-max-backlog` (default 100,000 per table). It resumes below half that threshold. A paused table can eventually slow the whole source. The default requires a reachable REST catalog. Set `-max-backlog 0` to rely on Kafka buffering alone. Every 15 seconds the source can emit a transactional logical heartbeat to release otherwise idle WAL. Grant the replication role permission to use pg_logical_emit_message.

Maintenance is opt-in beyond the default merge. Run `go run ./cmd/maintenance -compact-bytes 67108864 -expire 168h -orphan-age 72h` to compact small changelog files, merge, expire old snapshots, and report eligible orphan data files. Add `-remove-orphans` only after checking retention requirements. Cleanup only considers Parquet objects under each table's own data directory. It excludes all retained snapshots and requires at least a day of grace. The Java catalog accepts one expired snapshot ID per update, so large backlogs can take multiple runs. Keep enough history for readers, recovery and any split primary-key moves.

Historical changes remain in the append-only changelog even after current rows are deleted. Expiring snapshots does not remove data still referenced by changelog files. Use a separate retention and deletion policy for sensitive data.

## Monitoring and recovery

Source and sink expose OpenTelemetry metrics at `/metrics` on loopback ports 9101 and 9102 respectively. To scrape host processes from a trusted Docker network, bind each `-metrics` listener to an address reachable from that network. Use the correct host gateway for your Docker VM. Keep the unauthenticated endpoints private. Export a unique GRAFANA_PASSWORD and run `make observe` for the [dashboard and alerts](deploy/observability). Prometheus uses port 9090 and Grafana uses 3000. WAL retention is slot-wide, repeated for each topic. Backlog sampling follows the source gate and stops when that gate is disabled. Histograms sample the last event of each acknowledged batch. The 30 s freshness alert uses the demo contracts' common SLO and needs traffic to fire.

Set `pii: [{column: email, action: hash}, {column: address, action: drop}]` on a table with those columns. Keys cannot be masked. The source removes dropped fields and computes SHA-256 over UTF-8 PostgreSQL text before Kafka. Nulls stay null. This deterministic digest allows matching and may be guessed for low-entropy values. Protect the source staging schema. The consumer checks digest shape, field absence and a mask policy ID carried in Kafka headers and pinned in the changelog summary. It cannot establish provenance. Restrict Kafka writers and use a fresh generation when introducing masking to previously unmasked data. Plan for pre-existing snapshots, broker history and backups separately.

With the same AWS credentials as the sink and DATABASE_URL for snapshot mode, choose a new target for each recovery point.

```sh
go run ./cmd/rebuild -source public.orders -target restore.orders_v1 -mode kafka
go run ./cmd/rebuild -source public.orders -target restore.orders_v2 -mode snapshot
```

Kafka mode requires a retained, contiguous partition starting at zero. Snapshot mode reads one repeatable-read transaction and leaves the active slot unchanged. Each reserves a separate topic, stages records, seals the topic ID, count and contract, then materializes its own tables. Retry a sealed target with identical arguments. Use a new name after failure before sealing. Verify the returned metadata before cutover. Neither command changes the live stream.

Run `make test-operations` for masking, rebuild and live sink recovery. Replay a single failure with `SLUICE_SEED=42 make test-operations`. Keep failed seeds in test/chaos. The independent in-memory schedules exercise the planner and row replay. Live seeded cases compare changelog and current rows to generated fixtures after a SIGKILL, including duplicate delivery. Additional isolated service faults use `sh test/chaos/services.sh` with alternate ports and disposable volumes.
