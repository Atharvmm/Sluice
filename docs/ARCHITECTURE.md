# Sluice design

Approved direction, with implementation status in [the ledger](IMPLEMENTATION_PLAN.md).
The source, sink and maintenance worker run separately. Only the verifier and benchmark poller depend on DuckDB.

```mermaid
flowchart LR
  PG[(Postgres)] -->|exported snapshot + pgoutput| Source
  Source -->|keyed changes| Kafka[(Redpanda)]
  Kafka -->|ack before WAL feedback| Source
  Kafka --> Sink
  Sink -->|stage Parquet| Storage[(MinIO)]
  Sink -->|files + next offsets + replay positions| REST[Iceberg REST catalog]
  REST --> History[Changelog]
  History --> Merge[Bucket merge]
  Merge --> Current[Current state]
  Current --> DuckDB
  PG --> Verify
  DuckDB --> Verify
  Oracle[Committed workload log] --> Verify
```

## Proposed correctness boundaries

- SL-F1. Keep a snapshot exporter alive across copy worker retries. Spool ordered, immutable chunks with a generation manifest. Seal the generation before publishing. If the exporter dies before sealing, abandon the incomplete generation and start from a new point. Resume sealed generations without changing IDs. Test loss of the exporting session separately from interruption of one worker.
- SL-F2–F4. Use commit LSN as numeric ordering authority and transaction sequence as the tie-breaker. Order bootstrap rows before WAL and give them stable ordinals. Convert key changes to delete then insert. Confirm only the contiguous prefix of fully acknowledged transactions. Spill large transactions and keep feedback running under backpressure.
- SL-F5/F6. A Kafka seek position alone misses source replays at fresh offsets. Pin partitioning, serialize publication and retain the last accepted source position per partition. Require ordered input, test source retry across partial publication and fail closed on inconsistent progress. Commit all partitions' next offsets and source positions alongside data. On reassignment invalidate the old writer through a conditional metadata update. Refresh on uncertain outcomes and conflicts before retry. Reject any stale assignment, even with identical offsets.
- SL-F7/F10. Track changes by logical append, skipping maintenance rewrites. Merge affected buckets using per-key versions, including deletion state and a table truncate barrier. Atomically persist merge progress. Keep the last recovery information through compaction and expiry.
- SL-F8/F16. Evolve by immutable field ID before writing data. Explicit rename maps preserve IDs. Isolate incompatible schema changes to the affected table. Quarantine individual corrupt records durably before advancing the consumer.
- SL-F6/F14. Couple workload audit entries to the source transaction and derive actual commit identities independently of the decoder under test. Compare changelog identities and payloads against that oracle. Separately compare current rows with a quiescent Postgres snapshot using DuckDB and canonical per-key hashes.

## Limits

Stable partition counts, retained Kafka history and retained WAL are preconditions for normal recovery. Slot loss requires a fresh bootstrap. Rebuilding from that point restores current state only. A fresh snapshot cannot recover expired historical events. There is no cross-table ordering guarantee. A hard delete of a current row leaves append-only history and may leave old files. Expiry alone cannot erase values still referenced by history.

## Sink commit boundary (SL-F5/F6)

```mermaid
sequenceDiagram
  participant K as Kafka
  participant S as Sink
  participant C as Iceberg REST
  participant M as MinIO
  K->>S: Assign partitions and generation
  S->>C: Pin head and claim ownership in a summary
  C-->>S: Next offsets and source positions
  S->>K: Seek and fetch
  S->>M: Stage day-partitioned Parquet
  S->>C: Compare head and commit files plus progress
  alt Conflict or unknown outcome
    S->>C: Reload progress and verify ownership
    S->>S: Replan remaining records
  else Success
    S->>K: Continue fetching
  end
```

The demo pins each table to partition zero. Repartitioning and uncoordinated producer changes are unsupported. Snapshot sequence precedes WAL at the same numeric LSN. A lower tuple is interpreted as replay under the ordered producer contract. The log must contain no gaps from compaction, filtering or retention. Broker offsets are never committed by this consumer. Empty Iceberg appends persist ownership or advance progress after duplicate-only batches. The kill suite uses a test subprocess with explicit partition seeks and real Writer commits. A separate group-consumer test exercises the assignment callbacks.

## S7–S8 operations

The YAML contract is validated against the live publication. The source masks both images before serialization. A policy ID in Kafka headers and snapshot summaries prevents mixing transforms across generations. Snapshot staging lives inside the restricted PostgreSQL schema until delivery. See [decision 9](adr/0009-contracts.md).

Recovery creates a separate immutable topic, changelog and current table. Once staged, a seal binds the target broker ID, input mode, contract and row count. The recovery worker can repeat its merge without reaching the original source. This mechanism restores data at a fixed point. It does not recreate a lost live replication stream.

A table worker emits a committed-row metric only after a successful catalog response. Retried ambiguous commits can therefore undercount operational metrics. Benchmark reconciliation reads Iceberg separately. The broker defaults to durable writes before startup. The isolated fault suite applies load and verifies each component after a hard restart.
