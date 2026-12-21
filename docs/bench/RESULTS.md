# S3 exploratory baseline • SL-N2–N5

On macOS 26.2 ARM64 with Go 1.27.5 and the Docker stack in deploy/compose.yaml (Colima, 3 vCPUs, 5 GiB), run `SLUICE_BASELINE=1 make test-sink`. The race detector is enabled. The benchmark preloads a fresh single-partition topic on Redpanda v25.2.2, starts the group consumer, and polls the REST catalog every 100 ms. Each batch is limited to 5,000 records with a 500 ms fetch wait. Iceberg Go v0.8.0 writes to MinIO. All 20,000 events have unique keys and synthetic text payloads.

| Measurement | Duration | Observed rate |
| --- | ---: | ---: |
| Fresh consumer through visible Iceberg offset 20,000 | 2.817 s | 7,100 events/s |
| Consumer restart and replay at offsets 20,000–39,999 | 1.999 s | 10,006 events/s |

DuckDB confirmed the first pass and a summary count of 20,000 remained after replay. This is one short backlog drain including group startup. The replay pass writes only progress. Neither proves sustained throughput, end-to-end freshness or recovery latency. Keep SL-N2–N5 provisional pending B1–B6.

A separate SL-N5 run sampled a maximum process RSS of 136,380,416 bytes on a 2M-row PostgreSQL transaction with a counting publisher. It excludes Kafka client memory and uses GOMEMLIMIT=320MiB. Reproduce with `make test-source`.
