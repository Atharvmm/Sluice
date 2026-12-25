# Planned test matrix

**Coverage plan.** Executed checks and results are tracked in IMPLEMENTATION_PLAN.md. Names below are proposed stable test names. Each maps to the TRD edge cases, requirements and checkpoint. Checkpoints: S0 spike, S1 source, S2 snapshot, S3 sink, S4 merge/verification, S5 contracts/evolution, S6 maintenance/backpressure, S7 observability/chaos/rebuild, S8 packaging/benchmarks.

## Invariants to assert

| ID | Planned invariant | Tests |
|---|---|---|
| S-I1 | Changelog multiset of (`pk`,`lsn`,`seq`) equals committed oracle after deduplication; no missing changes. | SinkCrashBeforeIcebergCommit, SinkCrashAfterIcebergCommit, SnapshotConcurrentWrites, ChaosSeedOracle |
| S-I2 | At quiescence current state equals source/oracle row-for-row. | MergePrimaryKeyUpdate, TruncateCurrentState, RebuildFromKafka, ChaosSeedOracle |
| S-I3 | Snapshot-summary offsets never move backward. | SinkCrashAfterIcebergCommit, CommitConflictWithCompaction, SinkRestartUsesSnapshotOffsets |
| S-I4 | Per-key changelog order follows WAL (`lsn`,`seq`); cross-table order is not promised. | PgoutputDecodeFixtures, KafkaPerKeyOrder, RebalanceDuringBatch |
| S-I5 | A file never uses a schema version before Iceberg schema registration. | AddNullableColumnUnderLoad, WidenNumericUnderLoad |

## Edge-case coverage

| Planned named test | SL ID(s) | Checkpoint | Pass condition |
|---|---|---|---|
| IcebergSpikeRoundTrip | SL-F5 | S0 | Create table, append Parquet, commit custom summary offsets, and read back in DuckDB; otherwise written go/no-go selects a fallback. |
| PgoutputDecodeFixtures | SL-F2, SL-F3 | S1 | Recorded fixtures decode insert/update/delete/truncate with available before/after images and correct envelope fields. |
| KafkaPerKeyOrder | SL-F3, SL-N1 | S1 | Mixed committed changes preserve WAL order for each key and expected table topic/key/envelope. |
| SourceAckAfterKafkaAck | SL-F4, SL-F6 | S1 | No confirmed LSN precedes Kafka acknowledgement for all corresponding events. |
| SourceRestartAfterKafkaAck | SL-F4, SL-F6 | S1 | Kill after broker ack before LSN confirmation; replay may duplicate delivery but downstream dedup yields exact oracle. |
| SnapshotConcurrentWrites | SL-F1, SL-F6 | S2 | Concurrent writes and resumable chunk restart yield zero gaps/duplicates after (`pk`,`lsn`,`seq`) dedup, matching oracle. |
| SinkCrashBeforeIcebergCommit | SL-F5, SL-F6 | S3 | Kill after Parquet write before commit; files are invisible, restart resumes recorded offsets and oracle matches. |
| SinkCrashAfterIcebergCommit | SL-F5, SL-F6 | S3 | Kill after commit; restart reads summary offsets, does not duplicate, offsets do not regress, oracle matches. |
| SinkRestartUsesSnapshotOffsets | SL-F5 | S3 | Consumer seeks to last committed table summary offsets regardless of broker consumer-group offsets. |
| RebalanceDuringBatch | SL-F5, SL-F6 | S3 | Stale owner is fenced; only owner consistent with table offsets commits, without loss/duplication. |
| CommitConflictWithCompaction | SL-F5, SL-F10 | S3/S6 | Concurrent conflict refreshes metadata and retries; offsets and changelog remain correct. |
| MergePrimaryKeyUpdate | SL-F7 | S4 | PK change removes old key and inserts new key; current state equals source. |
| ContractRejectsNoPrimaryKey | SL-F9 | S5 | Startup rejects table lacking configured primary key with clear diagnostic. |
| LargeTransactionMemoryBound | SL-F4, SL-F11, SL-N5 | S1/S6 | 2M-row transaction is streamed/spilled under 512 MB and LSN ack waits for transaction events. |
| UnchangedToastColumnPreserved | SL-F2, SL-F7 | S1/S4 | Update omitting unchanged TOAST value never writes null; prior value is preserved or explicit unchanged marker handled. |
| TruncateCurrentState | SL-F2, SL-F7 | S1/S4 | Truncate appears as `op=t` in changelog and current table follows documented policy. |
| LostReplicationSlot | SL-F4 | S1 | Dropped/expired slot stops with clear error and documented re-snapshot recovery path. |
| SlotLagBackpressure | SL-F11, SL-N5 | S6 | Slow sink keeps memory bounded, exposes lag/alert, pauses WAL reads and documents disk risk/max_slot_wal_keep_size. |
| AddNullableColumnUnderLoad | SL-F8, SL-F5 | S4/S5 | New field gets a fresh field ID; schema is committed before versioned files; old files remain readable. |
| IncompatibleTypeDeadLettersAndPausesTable | SL-F8, SL-F9, SL-F16 | S5 | Text-to-int violation is dead-lettered and pauses only affected table. |
| ColumnRenamePolicy | SL-F8, SL-F9 | S5 | Rename map preserves intended field identity; absent map follows explicit contract policy. |
| TypeMappingMatrix | SL-F2, SL-F8 | S1/S5 | timestamptz is UTC microseconds; numeric follows declared decimal/string policy; jsonb stringifies; unsupported type fails startup listing columns. |
| PoisonMessageDeadLetterContinues | SL-F16 | S5 | Corrupt event lands in DLQ with reason/source offset and subsequent valid event processes. |
| CrossPartitionOrderingBoundary | SL-F3 | S1 | Per-key WAL order holds; test documents/asserts no cross-table total-order guarantee and retains tx IDs. |
| ObjectStoreCatalogUnavailable | SL-F5, SL-F11, SL-N4 | S3/S6 | MinIO/catalog outage retries boundedly with bounded memory; recovery resumes without loss. |
| LowRateTimedFlush | SL-F5, SL-F10 | S3/S6 | Low traffic flushes by time; files are valid and compaction later consolidates tiny files. |
| SourceFailoverDocumentedLimitation | SL-F4 | S1 | Docs state slot-loss limitation and recovery steps; no failover behavior is claimed. |
| SensitiveDeleteExpiry | SL-F10 | S6 | Expiry removes eligible old snapshots and documented retention path eventually removes deleted sensitive data physically. |
| RebuildFromKafka | SL-F12 | S7 | Rebuild from offset zero is idempotent and matches original; fresh-snapshot route is separately documented/tested. |
| ReconciliationFindsInjectedDifference | SL-F14 | S4 | DuckDB verifier reports zero on equal data and identifies injected row-count/hash mismatch. |
| PiiMaskingAbsentFromParquet | SL-F15 | S7 | Contract hash/drop action applied and raw masked column value is absent from Parquet. |
| ChaosSeedOracle | SL-F6, SL-N1, SL-N4 | S7 | Each seeded schedule checks invariants after run; 100 schedules have zero violations and recovery target is measured. |
| BenchmarkWorkloadSmoke | SL-N2, SL-N3 | S8 | `make bench` runs B1–B6 and publishes measured results/methodology without asserting unmeasured targets as facts. |
| CleanCloneDemo | SL-N6 | S8 | From clean clone, documented `make demo` works with local Compose and no cloud spend. |
| WidenNumericUnderLoad | SL-F8 | S4/S5 | Supported widening preserves IDs and earlier rows. |
| SnapshotGenerationRestart | SL-F1 | S2 | Incomplete exports remain invisible. Sealed chunks resume at a stable event identity. |
| FreshRebuild | SL-F12 | S7 | A new bootstrap restores current state. Expired history is excluded. |
| DashboardFreshnessAlert | SL-F13 | S7 | Delayed heartbeats trigger the configured alert. |

The low-rate minimum file size is a tuning target after the baseline. A timed flush must still expose a partial batch. See ARCHITECTURE.md for proposed decisions on keys, truncation and replay.

## Executable S7 and S8 checks

| Command | Coverage |
| --- | --- |
| make test-operations | SL-F12/F15 isolated rebuilds, mask projection, two live sink schedules |
| SLUICE_CHAOS_100=1 make test-operations | SL-N1 live commit-boundary recovery on 100 fixture seeds |
| make test-faults | SL-N1/N4 Toxiproxy, KRaft, disposable Compose service restarts |
| make test-alerts | SL-F13 stale p95 histogram fixture evaluated by promtool |
| make demo | SL-F6/F14 asserted SIGKILL offsets and independent reconciliation |
| make pipeline | SL-N6 fresh four-table application and verifier |
| make bench | SL-N2–N6 reduced end-to-end rehearsal |
| SLUICE_BENCH=full make bench | SL-N2–N6 three full repetitions |
| make bench-capacity | SL-N3 additional sustained runs with 6k/s offered |

The B5 history comparison checks distinct event identities and operation counts against the transactional ledger, then compares all current rows. It cannot identify two different historical events with swapped payloads and the same final projection. The separate recorded-WAL oracle and seeded changelog comparisons check payloads and ordering independently. Recovery durations include health checks and quiescent reconciliation.
