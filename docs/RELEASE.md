# Release checklist

- Review the [SL requirements and test coverage](TEST_MATRIX.md) and confirm the [checkpoint ledger](IMPLEMENTATION_PLAN.md) against the candidate commit.
- Reproduce the README quickstart on an empty Docker project, run the live fault suite and inspect the [benchmark evidence](bench/RESULTS.md). Keep the laptop and workload qualifications with all numbers.
- Review the eleven engineering decision drafts, especially the single-writer assumption and retention requirements. Make a fresh generation for incompatible masking changes or a recreated topic.
- The repository is public. The S8 branch carries the full implementation. Integration into the default branch, enabling its nightly workflow, tagging a release and posting roadmap issues are separate owner actions. The two [design](articles/commit-protocol.md) and [incident](articles/broker-recovery.md) articles are repository drafts.
- The candidate upstream report below requires review and permission to submit. Reproduce against a supported recent broker build before filing it.

## Draft registry issue

**Concurrent registration returned two IDs for the same Avro schema**

Observed once on an empty single-node Redpanda v25.2.2 registry. Two clients registered the identical record in internal/avro/envelope.avsc under the same subject during cold startup. One producer wrote an envelope tagged with ID 1. A consumer starting concurrently registered ID 2. Retrieving both schemas through the registry API and comparing their parsed JSON with object keys sorted yielded the same document. The subject showed version 2.

To investigate, synchronize two registration requests for one previously unused subject, repeat with a fresh subject each time, then compare both IDs, subject versions and schema bodies. Record whether both requests went to the same node. A reduced concurrent registration regression test or guidance on expected ID stability would help clients decide when to resolve alternate IDs. The Sluice consumer now handles this case by validating the complete schema.

## Measured résumé draft

Built a Go pipeline from PostgreSQL WAL to Apache Iceberg, committed Kafka offsets atomically with Parquet updates, and measured 1.43 s median p95 heartbeat visibility at 2,000 offered events/s on a laptop. Verified changelog and current rows across 100 seeded sink crash schedules and 18 loaded component restarts.
