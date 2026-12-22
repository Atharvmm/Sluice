# AI review log

- SL-F5/F6 — Review identified a gap in using only Kafka offsets. Added a planned source-replay test with new Kafka offsets and stable WAL identity.
- SL-N6 — The generated smoke check attempted to exec into an already exited bucket initializer and removed volumes on exit. Replaced it with non-destructive endpoint checks and a live warehouse write/read assertion.
- SL-F2/F6 — The first generator draft gave updates and deletes fresh keys and used a synthetic transaction ID. Corrected it to mutate existing keys, verify every affected row, and record PostgreSQL transaction IDs. Added a forced rollback and a second logical slot to check actual commit LSNs.
- SL-F3 — Broker auto-creation was disabled on an isolated Redpanda fixture. Added explicit topic provisioning to the local demo and exercised it against Redpanda.
- SL-F4/N5 — Review found a count-only buffer and a stalled publisher blocking feedback. Added an estimated byte cap, feedback while publishing, cancellation checks and filtered-publication rejection.
- SL-F1/F4 — Review found that stream-only initialization could replace a lost bootstrap slot and silently skip pending WAL. TestSnapshotGuards reproduced this before the fix. Blocked reinitialization, serialized startup with snapshot creation, rejected stale sealed positions, and made row-level security fail closed during copy.
- SL-F6 — Removed a proposed in-memory set of identities that would grow unboundedly and disappear on restart. Under the fixed, ordered source contract the snapshot stores each partition's greatest accepted WAL tuple. Added regression coverage for a full replay at new offsets.
- SL-F3/F5 — Rejected malformed LSN suffixes accepted by the library parser and oversized middle records that could allow a later event past a failed one. The local source now pins partition zero and preflights before enqueueing.
- SL-F5 — Concurrent catalog polling reproduced SQLITE_BUSY failures. Enabled SQLite WAL journaling with a busy timeout and serialized catalog clients. The consumer baseline then passed.
- SL-F14 — An early comparison zipped rows by position, which cascades into false differences after a missing key. Replaced it with a primary-key merge of independent ordered streams and tested three injected discrepancies.
- SL-F8 — PostgreSQL additions with defaults may change existing rows without producing WAL for them. Added catalog checks before accepting nullable additions and rejected ambiguous historical column name reuse.
- SL-F7 — Stale schema synchronization could reverse a newer rename before ancestry was checked. A regression test reproduced this. Pin current state first, verify the changelog lineage and publish schema changes with their own snapshot fence.
- SL-F7/N5 — The first split-key TOAST fallback loaded and rewrote all history. The replacement follows the previous key backwards one snapshot at a time. A test verifies the unrelated bucket stays untouched.
- SL-F9 — The draft validation queried key ordinality but still compared physical column order. Indexed the contract key by PostgreSQL ordinal and added a live reversed composite primary key with an included non-key column.
