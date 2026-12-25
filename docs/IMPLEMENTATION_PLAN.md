# Sluice checkpoint ledger

**Resume here.** Design and gated S0–S8 implementation approved. Local commits and reviewed pushes authorized.
S0–S8 implementation and local checks are complete on codex/s8-delivery. See [measurements](bench/RESULTS.md) for the broker recovery shortfall and memory sampling limits. The next review is the [release checklist](RELEASE.md). The default branch still points to the spike. No merge, release or external submission has been made.
Read AGENTS.md, this file, the applicable sections of SPEC.md and TEST_MATRIX.md, then inspect
`git status --short --branch` and the working diff. Preserve unfinished work.
Run the last recorded check before starting the first unchecked task whose dependencies passed.

## Working agreement

- Follow SPEC.md in order. Use one codex/sN-… branch per milestone when authorized.
  Keep each change near 300 lines or less with one focused acceptance check. Reference the listed SL IDs in tests and commits.
- Define the interface, write a failing invariant test, build a deterministic fake where useful,
  implement the adapter, then run the live and failure cases. Inject time, randomness and IDs.
- For each slice record branch, changed files, commands and outcomes, seeds, remaining risks and next test below.
  Check a box only after the acceptance test and review. Interrupted work stays unchecked.
  Run race tests, lint and available chaos checks. Record unavailable checks explicitly.
- The lead owns protocols, integration, diff review and final validation. Assign independent bounded work
  to at most two agents, using lighter models for routine fixtures/docs and stronger models for protocol review.
  Review stale ownership, duplicate delivery, lost acknowledgements and cancellation with regression tests.
  Add three lines explaining each milestone, log corrections in ai-log.md and draft numbered ADRs for owner review.
- The proposed MVP gate includes SL-F8 despite its later scheduling in the milestone table.
  All stretch requirements stay in scope. Revisit performance targets only after the S3 baseline.
  License selection, visibility changes and upstream submissions remain separate.

## S0 • local viability

- [x] S0.1 SL-N6 — pin toolchain and module versions, check ARM64 images and licenses, define bounded Compose services, validate configuration and health from clean volumes.
- [x] S0.2 SL-F5/F14 — integration test creates a REST table, appends Arrow Parquet with field IDs to MinIO, reloads custom offsets and reads exact rows via DuckDB.
- [x] S0.3 SL-N1/N6 — reproduce with Compose, race/lint CI and documented commands. Record go/no-go and chosen fallback if blocked. Prove the commit path before relying on it.

## S1 • source

- [x] S1.1 SL-F2/F6 — four-table fixture and committed-only workload oracle, including a rolled-back transaction and independent WAL identity mapping.
- [x] S1.2 SL-F2/F3 — recorded pgoutput fixtures, typed envelope and JSON codec. Exercise key changes, unchanged TOAST and truncate.
- [x] S1.3 SL-F3/F4/N5 — ordered franz-go publication, contiguous transaction acknowledgement, bounded spill and heartbeat. Crash after broker acknowledgement.
- [x] S1.4 SL-F2–F4 — verify 1M mixed changes per key and 2M-row transaction memory limit.

## S2 • bootstrap

- [x] S2.1 SL-F1 — export slot snapshot and persist ordered PK ranges. Resume interrupted chunks while the snapshot survives.
- [x] S2.2 SL-F1/F4 — crash before and after sealing, replay concurrent writes and compare identities at the boundary.

## S3 • durable changelog

- [x] S3.1 SL-F5/N5 — size/time batching and day-partitioned Parquet with matching field IDs. Test idle flush.
- [x] S3.2 SL-F5/F6 — conditional commit with partition progress, ownership and source replay checks. Test unknown results, duplicate-only batches and rebalances.
- [x] S3.3 SL-F6/N1 — 100 actual sink kills around commit, compare against oracle after each recovery.
- [x] S3.4 SL-N2–N5 — record first measured baseline, hardware, versions and shortfalls.

## S4 • MVP gate

- [x] S4.1 SL-F7 — merge only affected buckets with atomic watermark. Test late events, deletes, truncate and recovery.
- [x] S4.2 SL-F14 — independent DuckDB counts and per-key hashes. Detect injected missing, extra and changed rows.
- [x] S4.3 SL-F8 — evolve nullable additions and widening by ID, enforce rename/drop policy and reject unsupported changes.
- [x] S4.4 SL-F1–F8/F14/N1 — basic end-to-end chaos run with S-I1 through S-I5 checked after recovery.

## S5 • contracts

- [x] S5.1 SL-F8/F9 — strict YAML validation, schema policy, stable IDs and add-column under load.
- [x] S5.2 SL-F3/F8 — registry-backed Avro and replay of historical JSON.
- [x] S5.3 SL-F16 — durable DLQ with reason and position. Continue past poison, isolate schema pauses to one table.

## S6 • maintenance and flow control

- [x] S6.1 SL-F10 — compact concurrently with commits and preserve progress. Measure file sizes.
- [x] S6.2 SL-F10 — expire snapshots and safely collect unreferenced files. Verify retention boundaries.
- [x] S6.3 SL-F11/N5 — bound backlog and memory with slow sink, preserve slot heartbeat and alert on lag.

## S7 • operational gate

- [x] S7.1 SL-F13 — Prometheus, OpenTelemetry, Grafana, correlated logs and freshness/lag alerts.
- [x] S7.2 SL-F12 — rebuild twice from offset zero and from fresh bootstrap. Compare current state and applicable history.
- [x] S7.3 SL-F15 — verify masking and dropping across files, keys, logs and failure paths.
- [x] S7.4 SL-N1/N4 — nightly 100 seeded schedules, retain failed seeds, measure recovery and verify all invariants. Exercise Kafka KRaft.

## S8 • reproducibility and delivery

- [x] S8.1 SL-N2–N6 — make bench B1–B6, independent heartbeat poller, 60 s warm-up, three or more runs, median and spread in docs/bench and README.
- [x] S8.2 SL-F6/F14/N6 — clean-clone quickstart and make demo, two-minute crash GIF, architecture and commit diagrams, limitations and recovery runbook.
- [x] S8.3 SL-N1–N6 — verify CI evidence, ADRs 1–11, correction log, design and bug articles, measured resume bullet and release checklist. Track external actions separately.

## Handoff log

- Discovery (SL-N6) — empty Git history on main. macOS ARM64, Go 1.25.1, Homebrew and Make available. Docker, Compose and DuckDB missing from PATH. Original spec copied verbatim and checked with cmp. No test harness yet.
- S0 (SL-F5/F14/N6) • codex/s0-spike. make test lint and make spike passed locally on ARM64. CI authored, remote status unknown. Docker Hub and Quay MinIO pulls failed, so the stack uses the Alpine MinIO distribution. The shared stack uses Compose directly. Isolated testcontainers fixtures start in S1. No chaos suite exists yet.
  1. Create an isolated table in a persistent REST catalog.
  2. Append one Arrow row with its next Kafka offset and reload the snapshot summary.
  3. Read that exact metadata URI using independent DuckDB Iceberg support.
- S1 (SL-F2–F4/F6/N5) • codex/s1-source. Source crash subprocess replayed the two acknowledged events with identical IDs and completed the third. Captured a PostgreSQL 17.6 WAL fixture. The 1M test matched Kafka to committed audit intent and WAL positions from a second slot. Repeated successfully after publication validation and buffer changes. Colima runs use DOCKER_HOST=unix://$HOME/.colima/sluice/docker.sock and TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock.
  1. Decode pgoutput v1 using cached relation metadata and a zero-based sequence per commit.
  2. Publish bounded batches and send feedback for the last fully acknowledged transaction while waiting.
  3. Resume from the retained logical slot. Repeated source identities must be deduplicated in S3.
- S1.4 (SL-N5) • TestLargeTransactionMemoryBound under -race and GOMEMLIMIT=320MiB streamed 2,000,000 rows from one PostgreSQL transaction with a counting publisher. Highest sampled RSS 136,380,416 bytes. This excludes Kafka production. Verified slot advance after the final batch, startup rejection checks, make test lint, integration vet and command builds.
- S2 (SL-F1/F4) • codex/s2-snapshot. Tested concurrent writes, 10,000 composite-key updates, pre-seal failure, replay after a lost acknowledgement, and a guard against skipping WAL after slot loss.
  1. Hold an exported snapshot and scan the publication using primary-key ranges.
  2. Seal an immutable generation transactionally and checkpoint each acknowledged chunk.
  3. Start WAL at the later of the sealed point and confirmed position. A failed unsealed export requires a new consistent point and a fresh copy.
  make test lint test-snapshot test-chaos and integration-tagged vet passed locally. Before sealing, lost exporters restart the scan. Resumption from an acknowledged chunk applies after sealing.
- S3 (SL-F5/F6/N3) • codex/s3-sink. Live REST/MinIO integration covered ownership fencing, broker replay at new offsets, callback-based process kills and DuckDB multiset comparison. A 20k-event consumer test recorded an exploratory baseline in docs/bench/RESULTS.md. Unit tests, command builds and vet including integration tags passed.
  1. Seek each Kafka partition to the next unread position in Iceberg, then batch by row count or broker fetch deadline.
  2. Reject gaps and suppress repeated source tuples under the ordered single-partition demo contract.
  3. Stage Parquet, then conditionally commit data, owner generation, offsets and source positions against the pinned head. Reload on conflicts.
- SL-F6 • SLUICE_CHAOS_100=1 sink integration passed twice, most recently with pre-recovery offset assertions, generation fencing and the catalog SQLite WAL configuration. This is the S3 deterministic kill suite. S7 mixed-fault schedules remain pending.
- S4 (SL-F7/F8/F14) • codex/s4-current. Implemented the copy-on-write merge, schema registration and independent verifier. Resume checks with make test lint test-snapshot test-mvp test-chaos, then go vet -tags=integration ./... and go build ./cmd/....
  1. Pin the current table before loading changelog ancestry. Read incremental append tasks in snapshot windows and order events by numeric WAL position and sequence.
  2. Evolve Iceberg fields by ID. Commit the changed rows with their watermark. A split primary-key move retrieves unchanged fields from the old key's history.
  3. Compare quiescent source and lake rows by primary key and hash, separately checking the changelog identities and progress history.
- S4 gate passed locally. Race tests, lint, snapshot suite, make test-mvp (two actual sink kills plus injected reconciliation differences), make test-chaos, recorded WAL, mixed Kafka workload, lost slot checks, integration vet and CLI builds passed. Remote CI status has not been verified.
- S5 (SL-F8/F9/F16) • codex/s5-contracts. PostgreSQL contract validation includes actual primary-key order and included columns. Live DLQ test passed with historical JSON and registered Avro. End-to-end snapshot and WAL test now uses Avro, including the worker killed at commit boundaries.
  1. Validate a contract per published table before opening the replication slot.
  2. Register the generic Avro envelope and retain deterministic JSON key bytes. Resolve table evolution using the full relation metadata.
  3. Acknowledge poison diagnostics before advancing offsets. Incompatible schema changes pause only the affected table with its offset unchanged.
- S5 verification passed locally with make test lint test-contracts test-mvp test-chaos, integration vet and CLI builds. PII contracts fail closed at source startup until S7 masking.
- S6 (SL-F10/F11) • codex/s6-maintenance. Added compaction, expiry, orphan discovery and opt-in removal, idle heartbeats and backlog throttling. The live maintenance test uses isolated tables and a dry-run orphan scan.
  1. Compare Kafka end offsets to Iceberg progress and keep sending the last safe feedback under backpressure.
  2. Rewrite small files in their partition with the original Sluice properties. Merge before expiring history.
  3. Pin each expiry to a fully merged table head. Scan retained file references before considering old orphan objects.
- S6 checks passed locally with make test lint test-maintenance test-mvp test-chaos, vet and CLI builds. Tested 10k rows under a seven-second stall with a five-second WAL sender timeout. Live cleanup only used dry run. Alerts belong to S7.1.
- S7 (SL-F12/F13/F15/N1/N4) • codex/s7-operations. Source and sink CLIs, contract masking, verification, rebuild, monitoring and fault suites.
  1. Mask both row images before Kafka and validate replay against the mask policy. PostgreSQL independently computes the expected hashes.
  2. Seal a new topic generation before materializing a rebuild. Rerunning the same sealed target resumes its original data.
  3. Expose bounded table labels and measure backlog, retention and acknowledged batches. Compare independent fixture rows after each sink kill.
- Local checks passed with make test lint test-chaos test-mvp, integration vet, CLI builds and SLUICE_CHAOS_100=1 make test-operations (134.083 s including masking and rebuild). The seeded live cases use fixture inserts, replay and commit-boundary kills. Separate model tests cover mixed events. Additional faults run independently of the seeded cases. Isolated service restart to verified one-row readback took 7 s for MinIO, 5 s for REST, 12 s for Redpanda and 8 s for PostgreSQL in one run. These are smoke tests outside B5 load.
- KRaft 3.9.1 pause and hard restart with exact offsets passed, as did Toxiproxy delay, partition and REST restart, and make test-alerts. Nightly workflow is staged on the milestone branch. GitHub's current default branch is codex/s0-spike. The schedule needs the workflow on the default branch. Historical S0–S6 workflow parsing failed, so only local results apply to those checkpoints.
- S8 (SL-N1–N6) • codex/s8-delivery. Benchmark and demo agents delivered the Go workload, independent heartbeat poller and terminal GIF. Lead added service crash load, aggregation, CI, full Compose workers and the registry alias fix. The first S8 CI repair passed [GitHub Actions](https://github.com/Atharvmm/Sluice/actions/runs/51079865027).
  1. Schedule arrivals independently of the consumer. Observe a second heartbeat topic in DuckDB and verify all surviving data keys at quiescence.
  2. Kill each of six components during pgbench input. Check the committed SQL ledger and independent history counts after each recovery.
  3. Persist per-case logs, then report median and range. Render the demonstration only from a passing process-kill test.
- S8 local run. The reduced suite passed. Full measurements use Colima profile sluice-bench (3 CPUs, 5 GiB RAM, 32 GiB disk). Check bin/bench-full-K43EOI/*.ok and the running process before resuming. With DOCKER_HOST=unix://$HOME/.colima/sluice-bench/docker.sock and TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock exported, use SLUICE_BENCH=full SLUICE_BENCH_DIR=bin/bench-full-K43EOI make bench. Two complete repetitions and 3-B1 through 3-B2 survived a usage interruption. The next invocation skipped every passing case and resumed at 3-B3. Keep the original profile's services stopped during this run because both use the same loopback ports.
- S8.2 verification. `make demo` ran the live MVP test. The SIGKILL checkpoints read actual next offsets 0 and 1 and the verifier found all three injected discrepancies. TestPackagedPlayback decoded nine GIF frames over 120 seconds. A separate local clone of 0d55723 uncovered the macOS bind mount failure. After packaging init.sql in the PostgreSQL image, make pipeline in that clone verified all four source tables and a second pass verified a live update. The rehearsals remapped host ports to avoid an active benchmark. No external release has been performed.
- S8.1 completed. The resumed invocation finished all 21 case invocations across three repetitions including B6 alongside B1-1000. It passed all ledger and row comparisons after 18 kills. [Results](bench/RESULTS.md) include the two 30 s broker recovery misses. No full B1–B6 rerun is needed to resume this checkpoint.
- S8.2 complete on 04de603. A [clean-checkout workflow](https://github.com/Atharvmm/Sluice/actions/runs/51726807873) passed on 0d55723 and [the packaging fix](https://github.com/Atharvmm/Sluice/actions/runs/51727476778) also passed. These include the race suite, lint, alert fixture, smoke, snapshot, sink, demo, contract, maintenance, operations, Kafka and source recovery checks. Hosted nightly execution remains dependent on the default branch.

- S8.3 evidence. Three independent 6k/s capacity trials passed, with 5,981.73/s median through the last commit. Individual observations and aggregates for all cases are in docs/bench. The eleven ADRs, design and incident drafts, CI references, measured résumé bullet and candidate upstream report are available for owner review.
- The principal follow-up is broker recovery under load. Two B5 runs exceeded 30 seconds through verification. Separate service readiness, offset catch-up and merge timings before optimizing. Verify peak memory during merge and recovery before claiming a whole-process bound.
