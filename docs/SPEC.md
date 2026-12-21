# Sluice: PRD + TRD for a Postgres-to-Iceberg CDC pipeline

Dec 21, 2026 · @Atharv Mundhe

## Overview

Build a change-data-capture pipeline into an Iceberg lakehouse in Go at your own pace, at zero cost, to prove you can build the internals of the systems you already use in production. **Sluice** is a working name.

|  | Sluice |
| --- | --- |
| One line | Postgres to Kafka to Iceberg CDC pipeline with exactly-once effect and schema evolution |
| Maps to JD keywords | Kafka, CDC, Iceberg, schema evolution, data contracts, observability |
| Your edge | Your Kafka and event-pipeline experience |

**The project counts as done when its repo has all of these:**

- One-command reproducible benchmarks (`make bench`) with results published in the README.
- A crash and fault-injection suite that passes in CI, with a checker that verifies invariants after every run.
- A design doc with numbered decision records (ADRs) and an honest limitations section.
- An architecture diagram, a 2-minute demo GIF, and a blog post.
- A short `docs/ai-log.md` listing where you overruled or corrected AI output.

**How this doc is organized.** The AI-assisted build workflow section sets the process. The project sections then follow one order: product brief, requirements (with IDs), architecture and stack, data model and algorithms, implementation plan, edge cases, design decisions, evaluation. Requirement IDs use the prefix `SL-` so you can reference them in prompts, tests and commits.

## AI-assisted build workflow

AI writes the code; you own the spec, the invariants and the decisions. Employers now look for judgment about AI output, so the process below is part of what you are showing, not overhead.

**Rules**

1. **Spec first.** Copy this doc into the repo as `docs/SPEC.md`. Every task, test and commit references a requirement ID (for example `SL-F5`).
2. **Invariant tests before implementation.** Write the property, crash and oracle tests for a milestone first, then have the AI implement until they pass. Plausible-looking code is cheap; invariants are what keep it honest.
3. **Small vertical slices.** One milestone is one branch; one task is under about 300 lines with one acceptance test.
4. **You decide, AI drafts.** Write each ADR yourself (AI may draft). Log every case where you rejected or corrected AI output in `docs/ai-log.md`.
5. **Explain-it rule.** Do not merge any non-trivial function you could not explain in an interview. Keep a three-line “how it works” note per milestone.
6. **Determinism by construction.** Inject clocks, random sources and IDs through interfaces so tests control time. Run everything with `go test -race`.

**Repo conventions (put these in `AGENTS.md` or `CLAUDE.md` at the repo root)**

- Latest stable Go; modules; `internal/` for all non-public code; one package per component.
- Layout: `cmd/`, `internal/`, `docs/` (`SPEC.md`, `adr/`, `ai-log.md`, `bench/`), `deploy/` (compose files), `test/` (chaos and integration).
- Make targets: `make up`, `make test`, `make test-chaos`, `make bench`, `make demo`, `make lint`.
- Errors wrapped with context; no global state; every external call takes a `context.Context` and has a timeout.
- Structured logs with a correlation ID (table plus LSN) on every line.
- Integration tests use testcontainers; unit tests need no Docker.

**Prompt patterns**

| Task | Prompt pattern |
| --- | --- |
| Implement a slice | “Implement SL-F5 per docs/SPEC.md. Do not change interfaces in `internal/store`. Write failing tests first, then the implementation. List every assumption you made.” |
| Adversarial review | “Act as a distributed-systems reviewer. For this diff, find races, lost updates, non-idempotent paths and missing context cancellation. For each finding, give a failing test.” |
| Chaos test | “Extend `test/chaos` with a scenario that kills the sink between writing Parquet files and committing the Iceberg snapshot. The oracle comparison must pass afterwards.” |
| Benchmark review | “Review `docs/bench` for methodology flaws: warmup, coordinated omission, noisy neighbours, unfair baselines. Propose fixes.” |
| Explain | “Explain this function line by line as if for an interview, then list three questions an interviewer could ask and the correct answers.” |

**Verification loop for every task:** write the test, implement, `go test -race`, run the chaos suite, run the adversarial review prompt, read the diff yourself, then write an ADR if a decision was made.

## Sluice: product brief

Sluice is a change-data-capture pipeline written in Go that streams row changes from Postgres through Kafka into Apache Iceberg tables, with an exactly-once effect on the lakehouse, managed schema evolution, compaction and a verifiable correctness story. You build both the CDC source and the Iceberg sink rather than configuring existing tools.

**Problem.** Analytics teams need a trustworthy, fresh copy of operational data. The hard parts are not moving rows: they are the initial snapshot without gaps or duplicates, surviving crashes without losing or double-applying changes, schema changes upstream, small-file explosion and proving the copy is correct. Job descriptions ask for Kafka, CDC, Iceberg and schema evolution, and one posting explicitly screens out people who only configure these tools.

**Demo domain.** An e-commerce schema (`orders`, `order_items`, `products`, `price_history`) with a generator producing inserts, updates and deletes, so the story ties to your real domain without using any real data.

**Goals**

- Consistent initial snapshot, then seamless streaming, with no gaps or duplicates at the handoff.
- Exactly-once effect on Iceberg tables across crashes of any single component.
- Safe schema evolution driven by data contracts; bad data goes to a dead-letter queue, not into the lake.
- Maintenance jobs (merge to current state, compaction, snapshot expiry, orphan file cleanup).
- An independent verification tool that proves source and lakehouse match.
- Operability: lag and freshness metrics, a dashboard, a replay and rebuild command.

**Non-goals**

- A general Debezium replacement or support for every Postgres type and every source database.
- A query engine or BI layer; DuckDB is used only to verify and demo.
- Multi-tenant or multi-region operation.
- Real-time sub-second latency; the target is seconds, not milliseconds.

**Personas**

| Persona | Needs |
| --- | --- |
| Data platform engineer | Declare a table in a contract, get a correct, fresh lakehouse table, and know when it is not |
| Analyst | Query a current-state table and a full change history without worrying about duplicates |

**What a reviewer should see in five minutes:** a diagram of the exactly-once commit protocol, a GIF of the sink being killed mid-commit with the reconciliation report still showing zero differences, a freshness and throughput table, and a short write-up of the hardest bug you hit.

## Sluice: requirements

The must-have set (MVP) is SL-F1 to SL-F8 and SL-F14, plus the correctness NFRs. SL-F9 to SL-F13, SL-F15 and SL-F16 are the stretch set that raises it from a good project to a standout one.

**Functional**

| ID | Requirement | Acceptance check |
| --- | --- | --- |
| SL-F1 | Initial snapshot of configured tables, consistent with the replication slot’s starting point, chunked by primary-key range and resumable | Concurrent writes during snapshot cause zero gaps or duplicates |
| SL-F2 | Streaming CDC from Postgres logical replication (`pgoutput`): inserts, updates, deletes and truncates, with before and after images where available | Decoder test against recorded WAL fixtures |
| SL-F3 | Publish to Kafka, one topic per table, key = primary key, value = envelope with `op`, `lsn`, `seq`, `tx_id`, `ts`, `before`, `after`, `schema_version` | Per-key order preserved |
| SL-F4 | Confirm the LSN to Postgres only after Kafka has acknowledged the corresponding events | Kill source mid-batch: no loss, duplicates tolerated and de-duplicated downstream |
| SL-F5 | Sink consumes topics, batches by size or time, writes Parquet, and commits an Iceberg snapshot carrying the Kafka offsets in the snapshot summary | After restart, sink resumes from the offsets recorded in the table |
| SL-F6 | Exactly-once effect: after any single-component crash the lakehouse equals the source-derived truth, with no duplicates or gaps | Oracle comparison after chaos runs |
| SL-F7 | Two tables per source table: an append-only changelog and a current-state table maintained by a merge job | Current table equals source at quiescence |
| SL-F8 | Schema evolution: add column, widen type, and policy-driven handling of drop and rename; Iceberg evolves by column ID | Add-column under load produces no errors |
| SL-F9 | Data contracts in YAML per table (owner, primary key, allowed evolution, PII columns, freshness SLO) validated at startup | Invalid contract refuses to start |
| SL-F10 | Compaction of small files and snapshot expiry | Average file size rises; old snapshots removed |
| SL-F11 | Backpressure: bounded buffers; pause WAL reads when Kafka or the sink is slow; alert on slot lag | Memory stays bounded under a slow sink |
| SL-F12 | Replay and rebuild: rebuild a table from Kafka offset zero or from a fresh snapshot, idempotently | Rebuilt table equals the original |
| SL-F13 | Prometheus metrics, a Grafana dashboard definition, structured logs and a freshness alert rule | Dashboard JSON in repo |
| SL-F14 | Verification tool: reconcile source and lakehouse (row counts and per-key hash) using DuckDB | Reports zero differences or lists them |
| SL-F15 | Column-level PII masking (hash or drop) applied from the contract | Masked column never appears in Parquet |
| SL-F16 | Dead-letter queue topic for undecodable or contract-violating events, with reason and source offset | Poison event does not block the pipeline |

**Non-functional (targets are hypotheses; set final numbers after the first baseline in S3)**

| ID | Requirement | Initial target |
| --- | --- | --- |
| SL-N1 | Correctness invariants hold under all injected faults | Zero violations across 100 seeded fault schedules |
| SL-N2 | End-to-end freshness (source commit to visible in Iceberg) | p95 under 10 s at 2,000 events per second |
| SL-N3 | Sustained sink throughput on one laptop-class machine | At least 5,000 events per second |
| SL-N4 | Recovery after `kill -9` of any component | Back to steady state within 30 s |
| SL-N5 | Memory per Sluice process | Under 512 MB with bounded buffers |
| SL-N6 | `docker compose up` runs everything; cost to build and run | Zero cloud spend |

## Sluice: architecture and tech stack

Sluice has three Go processes around a Kafka-compatible broker: a source that reads the Postgres WAL, a sink that commits to Iceberg, and a maintenance worker. Kafka decouples the two halves, gives you replay, and matches the stack that job descriptions name.

*Diagram: One Iceberg commit carries both the data and the Kafka offsets (Sluice architecture · 5 components, 3 data stores)*

Changes flow left to right from Postgres to the lakehouse. The sink’s commit records the Kafka offsets in the same Iceberg snapshot as the data, so after a crash it resumes from the table itself. The verifier reads both ends independently of the pipeline code.

**Data path**

1. The source creates a logical replication slot, exports a consistent snapshot, copies the configured tables, then streams WAL changes from the slot’s starting LSN.
2. Each change is published to the table’s Kafka topic, keyed by primary key. The source confirms the LSN to Postgres only after Kafka acknowledges.
3. The sink consumes, batches, writes Parquet files to object storage and commits an Iceberg snapshot whose summary records the Kafka offsets, so the data and the position move atomically.
4. The maintenance worker merges the changelog into the current-state table, compacts small files, expires snapshots and removes orphan files.
5. A verification tool compares the source database to the lakehouse with DuckDB.

**Tech stack**

| Concern | Choice | Notes |
| --- | --- | --- |
| Language | Go (latest stable) | Matches your production stack |
| Source database | PostgreSQL with `wal_level=logical`, `pgx` replication API, `pgoutput` plugin | Decode the protocol yourself; test against recorded fixtures |
| Broker | Redpanda single node (Kafka API, built-in schema registry, lower memory than Apache Kafka) | Code only against the Kafka API so Apache Kafka (KRaft) can be swapped in; check Redpanda’s license terms for your use |
| Kafka client | `franz-go` or `segmentio/kafka-go` | Idempotent producer; manual offset handling in the sink |
| Table format and catalog | Apache Iceberg with an Iceberg REST catalog container | Decide in S0 whether `iceberg-go` covers append and snapshot-summary properties (see risk below) |
| Object storage | MinIO (S3-compatible, open source) | Stand-in for S3 or GCS |
| Parquet | `apache/arrow-go` (parquet) | Column IDs and field IDs must match Iceberg’s schema |
| Verification and demo queries | DuckDB (with its Iceberg support) and optionally PyIceberg for scripts | Never in the data path |
| Observability | Prometheus, Grafana, OpenTelemetry | Dashboard JSON committed |
| Fault injection | Toxiproxy, `docker kill`, scripted pauses | Seeded, reproducible schedules |
| Load generator | Go program generating e-commerce OLTP traffic and writing an oracle log | Oracle = the expected final state |
| Packaging | Docker Compose with memory limits | Budget about 4 GB RAM total |

**Top risk: Iceberg write support in Go.** The Go Iceberg library may not cover everything the sink needs. Week one is a spike to prove four things: create a table through the REST catalog, append a Parquet file, commit with custom snapshot summary properties, and read it back in DuckDB. Fallbacks, in order of preference: contribute the missing piece upstream (a strong profile signal), call the REST catalog commit API directly, or use a small PyIceberg helper for the commit step only (document the tradeoff).

## Sluice: data model, contracts and core algorithms

**Event envelope (Kafka value).** Use a codec interface from day one: JSON in S1 to S4, then Avro with the schema registry in S5, with no change to the rest of the code.

```json
{
  "op": "u",                       // r = snapshot read, c = insert, u = update, d = delete, t = truncate
  "table": "orders",
  "lsn": "0/16B3748",              // position in the WAL; the ordering authority
  "seq": 3,                         // index of this change within its transaction
  "tx_id": 48213,
  "ts": "2027-05-14T09:21:07.412Z",  // source commit time, UTC
  "schema_version": 4,
  "key": { "order_id": 9912 },
  "before": { "status": "PLACED" },
  "after": { "order_id": 9912, "status": "SHIPPED", "total": "1499.00" }
}
```

**Data contract (YAML, one per table)**

```yaml
table: public.orders
owner: data-platform
primary_key: [order_id]
freshness_slo_seconds: 30
evolution:
  allow: [add_nullable_column, widen_numeric]
  on_violation: dead_letter_and_pause_table
pii:
  - column: customer_email
    action: hash
```

**Iceberg tables per source table**

| Table | Contents | Partitioning | Maintained by |
| --- | --- | --- | --- |
| `orders_changelog` | Every change event: `op`, `lsn`, `seq`, `tx_id`, `commit_ts`, plus all columns (after image; before-key for deletes) | By day of `commit_ts` | Sink (append only) |
| `orders_current` | Latest row per primary key | Bucket of the primary key | Maintenance worker (merge) |

Each sink commit stores `sluice.offsets` in the snapshot summary, for example `orders:0:48213,orders:1:47990`. The table itself is the system of record for the sink’s position.

**Core algorithms**

1. **Snapshot-to-stream handoff.** Create the slot with an exported snapshot and record its consistent-point LSN. Copy rows inside that snapshot and emit them as `op=r` with the consistent-point LSN. Start streaming from that LSN. Anything written during the copy is replayed from the WAL; duplicates at the boundary are removed downstream by the key (`pk`, `lsn`, `seq`).
2. **WAL acknowledgement.** Track in-flight events per transaction. Advance the confirmed LSN to the commit LSN of the newest transaction whose events are all acknowledged by Kafka, never beyond.
3. **Sink commit protocol.** (a) Accumulate a batch per partition until size or time threshold. (b) Write Parquet files under a unique staging path. (c) Commit an Iceberg snapshot appending those files with the new offsets in the summary, using the catalog’s optimistic concurrency and retrying on conflict. (d) Optionally commit Kafka offsets afterwards for monitoring only; the snapshot summary is the truth. On start, read the last snapshot’s offsets and seek to them.
4. **Merge job.** Read changelog rows after the last merge watermark, keep the latest per key ordered by (`lsn`, `seq`), apply deletes, and rewrite only the affected buckets of `orders_current` (copy-on-write). Store the watermark in the merge snapshot’s summary.
5. **Schema evolution.** A new Relation message from `pgoutput` triggers a diff. The contract policy decides: allowed changes register a new schema version and evolve the Iceberg table (new field ID, never reuse IDs) before any file with that version is written; disallowed changes send affected events to the dead-letter topic and pause that table only.
6. **Backpressure.** Bounded channels between decode, publish and ack stages. When a stage is full, stop reading from the replication connection, and keep sending standby status updates so the connection is not dropped.

## Sluice: implementation plan

The MVP (S0 to S4 plus a basic chaos run) is the first deliverable. The stretch milestones (S5 to S8) come after it. If scope needs trimming, ship the MVP with a polished write-up rather than rushing the stretch set.

| Milestone | Scope | Acceptance (all automated) | Relative size |
| --- | --- | --- | --- |
| S0: spike and skeleton | Compose stack with memory limits; Iceberg spike (create table, append Parquet, commit with summary properties, read in DuckDB); CI; `docs/SPEC.md` | Spike passes, or a written go/no-go with the chosen fallback | Small |
| S1: source | Logical replication client, `pgoutput` decoder, Kafka publish, LSN acknowledgement discipline | Mixed workload of 1M changes: topic holds exactly those changes, in order per key (SL-F2, SL-F3, SL-F4) | Medium |
| S2: snapshot and handoff | Exported snapshot, chunked resumable copy, handoff at the consistent point | Writes during snapshot produce zero gaps or duplicates after de-duplication (SL-F1) | Medium |
| S3: sink | Batching, Parquet writer, Iceberg commit with offsets, restart recovery | Kill the sink 100 times mid-commit: changelog equals the oracle exactly (SL-F5, SL-F6); first benchmark baseline recorded | Large |
| S4: current state and verification | Merge job, reconciliation tool using DuckDB | Current table equals source at quiescence; tool reports injected differences (SL-F7, SL-F14) | Medium |
| S5: schema evolution and contracts (stretch) | Relation-message diffing, contracts, Avro and registry, dead-letter topic | Add column under load with zero errors; disallowed change pauses one table only (SL-F8, SL-F9, SL-F16) | Medium |
| S6: maintenance and backpressure (stretch) | Compaction, snapshot expiry, orphan cleanup, bounded buffers | Average file size above target after compaction; slow sink does not grow memory (SL-F10, SL-F11) | Medium |
| S7: observability, chaos and rebuild (stretch) | Metrics, dashboard, seeded fault schedules, replay and rebuild command, PII masking | 100 seeded schedules pass the invariants; rebuilt table equals original (SL-F12, SL-F13, SL-F15, SL-N1) | Medium |
| S8: benchmarks and packaging | Full benchmark suite, docs, blog post, demo GIF | `make bench` and `make demo` work from a clean clone | Medium |

**Task slicing guidance for the AI.** For each milestone: (1) types and interfaces, (2) the oracle and invariant checks, (3) an in-memory fake of the broker and the catalog so the logic is testable without Docker, (4) the real integration, (5) the fault scenario. The WAL decoder and the offset logic are where AI output most often looks right and is subtly wrong, so review those two by hand.

**Cut order if time runs short:** PII masking, then Avro (stay on JSON with explicit versions), then compaction tuning. Never cut the oracle comparison, the crash tests or the benchmarks.

## Sluice: edge cases and failure modes

Every row needs a named test. The first group is where CDC pipelines usually fail in practice, so give those the most care.

| Edge case | Expected behavior | How to test |
| --- | --- | --- |
| Writes happen during the initial snapshot | Handoff at the consistent point; duplicates removed by (`pk`, `lsn`, `seq`) | Heavy concurrent writer during snapshot; oracle comparison |
| Source restarts and re-reads WAL from the last confirmed LSN | Duplicate events tolerated and removed downstream | Kill source after Kafka ack, before LSN confirmation |
| Sink crashes after writing Parquet but before the Iceberg commit | Orphan files; no data visible; restart re-reads from recorded offsets | Kill between steps (b) and (c) of the commit protocol |
| Sink crashes after the commit | Offsets in the snapshot prevent reprocessing | Kill after (c); assert no duplicates |
| Consumer-group rebalance during a batch | Only the current owner may commit; stale owner fenced by offset check against the table | Force rebalance mid-batch |
| Iceberg commit conflicts with compaction | Retry against refreshed metadata; offsets unaffected | Run compaction and sink concurrently |
| Primary-key update | Emitted so that the old key is deleted and the new key inserted in the current table | Update PK test |
| Table without a primary key | Rejected at startup with a clear message | Contract validation test |
| Large transaction (millions of rows) | Streamed or spilled to disk within the memory budget; ack only at commit | 2M-row transaction under 512 MB |
| Unchanged TOASTed column in an update | Value is not in the WAL; carried forward from current state or marked unchanged; never written as null | Update a large-text row without touching that column |
| `TRUNCATE` | Recorded as `op=t` in the changelog; applied to the current table by policy | Truncate test |
| Replication slot dropped or WAL already removed | Detected; pipeline stops with a clear error and a documented re-snapshot path | Drop slot while stopped |
| Slot lag fills source disk | Lag metric and alert; backpressure pauses reading; document `max_slot_wal_keep_size` | Slow sink soak test |
| Add nullable column | Table evolves with a new field ID; old files remain readable | Under-load schema change |
| Incompatible type change | Affected events to dead-letter topic; only that table paused | Text to int change |
| Column rename | Appears as drop plus add; handled by an explicit `rename_map` in the contract, otherwise policy | Rename test |
| Type mapping | `timestamptz` to UTC microseconds, `numeric` to decimal or string by contract, `jsonb` to string; unsupported types fail fast at startup listing the columns | Type matrix test |
| Undecodable or poison message | Dead-letter with reason and offset; pipeline continues | Corrupt message injection |
| Out-of-order across partitions | Per-key order guaranteed; cross-table order not, documented; transaction IDs retained | Documented limitation plus test of per-key order |
| Object store or catalog down | Bounded retries with backoff, memory bounded, resumes without loss | Pause MinIO and the catalog container |
| Tiny batches at low traffic | Time-based flush with a minimum file size; compaction merges later | Low-rate soak test |
| Source database failover | Slot may be lost on promotion; documented limitation with recovery steps | Document, do not build |
| Hard deletes of sensitive data | Compaction and snapshot expiry eventually remove physical data; document retention behavior | Expiry test |

## Sluice: design decisions

Write each as an ADR in `docs/adr/`. The table is the starting draft.

| # | Decision | Alternatives considered | Why | Cost of the choice |
| --- | --- | --- | --- | --- |
| 1 | Build the CDC source and Iceberg sink in Go | Debezium plus Iceberg Kafka Connect | Shows you understand the protocol and commit mechanics, not only the configuration | Smaller feature surface; compare against Debezium only as an optional benchmark baseline |
| 2 | Offsets stored in the Iceberg snapshot summary | Kafka transactions, external offset store | The Iceberg commit is the one atomic unit across data and position; same idea as the Iceberg Kafka sink | Tied to catalogs that preserve summary properties; verify in S0 |
| 3 | Changelog table plus a merged current-state table | Equality-delete upserts directly | Simple, auditable, fast to write; merge cost is isolated in one job | Current table lags by the merge interval; equality deletes are a later experiment |
| 4 | Copy-on-write merge | Merge-on-read with delete files | Easier to reason about and verify | Higher write amplification; measure it and report it |
| 5 | Kafka between source and sink | Direct source-to-sink | Decoupling, replay, multiple consumers, and it matches the JD stack | Extra component to run; mitigate with Redpanda’s small footprint |
| 6 | Redpanda for development | Apache Kafka in KRaft mode | Lower memory, built-in registry | Different operational behavior; code only against the Kafka API and test on Apache Kafka before release |
| 7 | Codec interface: JSON first, Avro later | Avro from day one | Keeps S1 to S4 simple; Avro lands once the pipeline is correct | Migration step in S5; versions are explicit from the start |
| 8 | Ordering by LSN and sequence, never wall-clock time | Timestamps | Clocks skew; LSN is the WAL’s own order | Cross-table ordering is not provided |
| 9 | Contract-first schema evolution | Auto-evolve everything | Safe by default, and shows data-governance thinking | More configuration for the user |
| 10 | DuckDB as the independent verifier | Reusing pipeline code to verify | An independent reader catches shared bugs | Requires its Iceberg support to match your files; confirm in S0 |
| 11 | Oracle-based testing | Spot-check queries | An in-memory oracle of intended changes proves exact equality | Load generator needs care to record only committed transactions |

**Decisions left for you:** project name, license, whether to open the repo from day one, and how much of the Avro and contracts work to include if time is short.

## Sluice: evaluation, tests and benchmarks

Correctness is proven against an oracle; performance is reported with its methodology and its limits.

**Oracle-based verification.** The load generator writes to Postgres and, for every committed transaction only, appends the intended change to an oracle log. After a run reaches quiescence, compare three things: the oracle, the Iceberg changelog and the current-state table. The DuckDB reconciliation tool performs the same comparison independently of the pipeline code.

**Invariants**

- **S-I1:** The multiset of (`pk`, `lsn`, `seq`) in the changelog equals the oracle’s after de-duplication, with nothing missing.
- **S-I2:** At quiescence the current-state table equals the source table row for row.
- **S-I3:** Offsets recorded in snapshot summaries never move backwards.
- **S-I4:** Per-key event order in the changelog matches the WAL order.
- **S-I5:** No schema version is written to a file before the Iceberg schema contains it.

**Chaos suite.** Seeded schedules draw from these faults: `kill -9` of the source, sink, broker, catalog, MinIO and Postgres; network delay and partition via Toxiproxy; paused processes; a schema change in the middle of the run; replication slot loss; duplicate delivery injection; a long-running transaction. Run 100 schedules nightly; keep every failing seed as a permanent regression test.

**Benchmark workloads**

| ID | Workload | What it shows |
| --- | --- | --- |
| B1 | Steady mixed inserts, updates and deletes at 1k, 2k and 5k events per second | Freshness and throughput curve |
| B2 | Initial snapshot of 10M rows | Snapshot rows per second and memory |
| B3 | Burst of 50k events per second for 30 s, then drain | Backpressure and recovery time |
| B4 | Add-column schema change under B1 load | Disruption during evolution |
| B5 | `kill -9` of each component under B1 load | Recovery time and data integrity |
| B6 | Small-file profile before and after compaction | File count, average file size, query time in DuckDB |

**Metrics to report:** events per second at the source, in the broker and committed in the sink; freshness at p50, p95 and p99 (source commit to visible in Iceberg); commit latency; files per snapshot and average file size; merge job duration and write amplification; memory and CPU per process; recovery time after each fault; consumer and slot lag.

**Methodology (write it into `docs/bench/METHOD.md`)**

- Publish hardware, OS and every component version; apply fixed container memory and CPU limits.
- Open-loop load at fixed rates, 60 s warm-up, at least 3 runs per point, report medians and spread.
- Measure freshness with a heartbeat table written by the generator and observed by a DuckDB poller, so it does not depend on pipeline internals.
- Optional indicative baseline: Debezium plus the Iceberg Kafka sink on the same machine, labeled clearly as not a like-for-like comparison.
- Say plainly that laptop numbers show behavior and shape, not production capacity.

**Initial targets (hypotheses, revise after the S3 baseline):** freshness p95 under 10 s at 2,000 events per second; sustained sink throughput of 5,000 events per second or more; recovery within 30 s; zero invariant violations across 100 seeded schedules; memory under 512 MB per process. Report what you measure, including shortfalls and their causes.

## Plan, cost and portfolio packaging

Build the spike and MVP first, then the stretch set, and publish once the last gate passes. Finish each phase before starting the next; widening scope early is how projects end up half-finished.

*Diagram: Each phase starts when the previous gate passes (roadmap · 4 phases, 3 gates)*

Each gate must pass before the next phase starts; there are no calendar deadlines. If a gate is hard to reach, cut scope using the project’s cut order.

**Cost.** Everything in this doc builds and runs locally in Docker at zero cost. Use cloud credits only for an optional final multi-node benchmark, and activate any trial only on that day because trials start a clock. Student-program perks become available after you enroll, so treat them as a bonus for internship season, not part of the build plan.

**Packaging checklist for each repo**

- README: three-sentence pitch, architecture diagram, three-command quickstart, benchmark table, honest limitations, roadmap.
- `docs/`: `SPEC.md`, `adr/`, `bench/METHOD.md`, `bench/RESULTS.md`, `ai-log.md`.
- Public from day one, tagged releases, CI badge, issues used as the roadmap.
- A 2-minute demo GIF of the failure scenario (sink killed mid-commit) and the checker still passing.
- One blog post on the design, plus one on the hardest bug you found and how the oracle comparison caught it.
- One upstream contribution (a fix, a test or a well-written issue) to a related open-source project, if a gap turns up during the Iceberg spike or elsewhere.

**Resume bullet templates.** Fill the brackets only with numbers you measured and can reproduce.

- “Built Sluice, a Postgres-to-Iceberg CDC pipeline in Go with exactly-once commits via offsets stored in snapshot metadata; p95 freshness \[X\] s at \[Y\] events/s, verified against an independent oracle across \[N\] fault schedules.”

**Interview readiness.** Be able to explain the five hardest decisions and the worst bug, whiteboard the commit protocol, and describe where you corrected AI output (from `ai-log.md`).

**Risks**

| Risk | Mitigation |
| --- | --- |
| Scope creep | Follow the cut order in the implementation plan; ship the MVP with a polished write-up |
| Go Iceberg library gaps | Week-one spike with a written go/no-go and fallbacks |
| Laptop memory limits | Redpanda, container memory limits, run fewer components at a time |
| Losing momentum on a long build | A steady weekly cadence of your choosing; a milestone is done only when its tests pass |
| Subtle AI-generated concurrency or protocol bugs | Invariant tests first; review the decoder and offset code by hand |
| Benchmarks not credible | Published methodology, reproducible scripts, honest limits |
