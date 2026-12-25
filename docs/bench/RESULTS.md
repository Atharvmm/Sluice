# S8 local measurements · SL-N1–N6

Three full repetitions on an Apple M4 with a 3 vCPU, 5 GiB Colima guest. See the [method and limitations](METHOD.md), [individual observations](observations.json) and [all medians, minima and maxima](summary.json). This series describes one laptop and a single-node broker. The last repetition resumed at B3 following an interruption. Each case starts with fresh test tables. The S8 registry alias resolver was hardened between runs. The measured pipeline uses one registered codec for both ends, so the alternate-ID path is outside these timing windows.

## B1 steady mixed traffic

Values are medians of three individual runs. The final column shows the range of per-run p95 freshness. Rate measurements include draining the last batch. Freshness uses a separate heartbeat topic written by the same transactions, observed through DuckDB.

| Offered/s | Generated/s | Broker ack/s | Committed/s | Commit p95, ms | Freshness p50 / p95 / p99, s | p95 range, s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 999.95 | 999.91 | 996.66 | 59.34 | 0.723 / 1.118 / 1.288 | 0.959–3.618 |
| 2,000 | 1,999.86 | 1,999.68 | 1,994.65 | 96.86 | 0.669 / 1.425 / 1.668 | 1.215–2.019 |
| 5,000 | 4,999.57 | 4,999.06 | 4,988.52 | 77.75 | 0.673 / 1.046 / 1.410 | 0.963–1.535 |

All 2k/s runs met the 10 s freshness hypothesis. In the first run an arrival was 4.12 s late. The generator subsequently caught up. At exactly 5k/s offered, the sink achieved 4,977.77–4,989.42/s. The generator itself delivered just under 5,000/s, and draining the final batch took 122–262 ms.

### Separate capacity test

To check SL-N3, `make bench-capacity` offered 6,000/s for another three 60-second windows after 60 seconds of warm-up each. Throughput through the last visible commit was 5,981.73, 5,980.64 and 5,983.95 events/s. The median of 5,981.73/s cleared 5,000/s with a median p95 heartbeat delay of 1.094 s. This is a local lower bound on observed capacity for this workload. It does not identify the saturation point.

## B2 snapshot, B3 burst and B4 evolution

- Each 10 million row snapshot passed DuckDB count, min, max and key sum checks. Median publication rate was 25,102 rows/s (18,669–26,411). Median committed rate was 24,995 rows/s. The combined harness reached 296.19 MiB sampled RSS in the largest observation.
- The 30-second burst offered 50k/s. Median sink throughput through drain was 42,592/s (31,778–48,239). Median drain was 5.21 s (1.08–17.18). The slowest run recorded p95 heartbeat freshness of 14.39 s. The subsequent materialization pass took a median 227.33 s. Consumers of current rows should budget for this additional work.
- At 2k/s, adding a nullable column midway took 1.76 ms median. The first post-change heartbeat was visible after 0.804 s median. All three final row comparisons included the added field and passed. The harness cannot isolate a causal DDL penalty from normal variability.

## B5 recovery with ongoing input

All 18 hard kills reached a matching current table and matching operation and distinct-identity counts. The final ledger covered 768,407–768,807 mutations per repetition. The first two Redpanda recoveries exceeded the 30-second hypothesis. A later marker and full reconciliation are deliberately required. These durations also include service readiness, merge and independent scan time. They do not isolate broker startup time or prove the instant sustained throughput returned.

| Component | Median seconds | Range |
| --- | ---: | ---: |
| Source | 13 | 9–14 |
| Sink | 18 | 14–20 |
| MinIO | 20 | 18–24 |
| REST catalog | 27 | 24–28 |
| Redpanda | 32 | 24–33 |
| PostgreSQL | 19 | 15–23 |

Peak sampled pre-fault RSS was 68.30 MiB in the source and 105.36 MiB in the sink. Peak sampled CPU percentages were 19.6 and 74.0 respectively. These samples exclude recovery and the separate maintenance process, so the 512 MiB hypothesis remains unproven for all phases. The [earlier failed rehearsal](../articles/broker-recovery.md) motivated disabling development write caching.

## B6 small files

At 1k/s a median 397 files (370–398) became one after compaction. Median mean file size increased from 6,680 to 701,736 bytes. The DuckDB aggregate was unchanged. Median wall time fell from 1,013 ms (638–5,213) to 210 ms (160–542), including process startup. Query order was fixed and cache effects may contribute.

## S3 exploratory baseline • SL-N2–N5

On macOS 26.2 ARM64 with Go 1.27.5 and the Docker stack in deploy/compose.yaml (Colima, 3 vCPUs, 5 GiB), run `SLUICE_BASELINE=1 make test-sink`. The race detector is enabled. The benchmark preloads a fresh single-partition topic on Redpanda v25.2.2, starts the group consumer, and polls the REST catalog every 100 ms. Each batch is limited to 5,000 records with a 500 ms fetch wait. Iceberg Go v0.8.0 writes to MinIO. All 20,000 events have unique keys and synthetic text payloads.

| Measurement | Duration | Observed rate |
| --- | ---: | ---: |
| Fresh consumer through visible Iceberg offset 20,000 | 2.817 s | 7,100 events/s |
| Consumer restart and replay at offsets 20,000–39,999 | 1.999 s | 10,006 events/s |

DuckDB confirmed the first pass and a summary count of 20,000 remained after replay. This is one short backlog drain including group startup. The replay pass writes only progress. Neither proves sustained throughput, end-to-end freshness or recovery latency.

A separate SL-N5 run sampled a maximum process RSS of 136,380,416 bytes on a 2M-row PostgreSQL transaction with a counting publisher. It excludes Kafka client memory and uses GOMEMLIMIT=320MiB. Reproduce with `make test-source`.
