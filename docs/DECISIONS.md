# Decision index

The eleven [numbered ADRs](adr) remain drafts for owner review. The [architecture](ARCHITECTURE.md) records the data path and commit sequence.

| Decision | Consequence |
| --- | --- |
| Store next offsets and source positions in each changelog snapshot | A reloaded head resolves ambiguous commits. Repartitioning needs a migration. |
| Export a snapshot, then seal staged chunks in PostgreSQL | Retry after sealing is bounded. Before sealing, losing the exporter requires a new copy. |
| Keep PostgreSQL values as text with original relation descriptors | Numeric widening is lossless. Consumers must cast values explicitly for analytics. |
| Merge using copy-on-write buckets | Current rows are easy to scan. Rewriting populated buckets amplifies small updates. |
| Publish masked events with a policy identifier | Replay is deterministic. A changed masking policy needs a fresh generation. |
| Compare against an independent DuckDB scan and a transactional SQL ledger | The [broker loss incident](articles/broker-recovery.md) reproduced a fault invisible to a single marker. |
