# AI review log

- SL-F5/F6 — Review identified a gap in using only Kafka offsets. Added a planned source-replay test with new Kafka offsets and stable WAL identity.
- SL-N6 — The generated smoke check attempted to exec into an already exited bucket initializer and removed volumes on exit. Replaced it with non-destructive endpoint checks and a live warehouse write/read assertion.
- SL-F2/F6 — The first generator draft gave updates and deletes fresh keys and used a synthetic transaction ID. Corrected it to mutate existing keys, verify every affected row, and record PostgreSQL transaction IDs. Added a forced rollback and a second logical slot to check actual commit LSNs.
- SL-F3 — Broker auto-creation was disabled on an isolated Redpanda fixture. Added explicit topic provisioning to the local demo and exercised it against Redpanda.
- SL-F4/N5 — Review found a count-only buffer and a stalled publisher blocking feedback. Added an estimated byte cap, feedback while publishing, cancellation checks and filtered-publication rejection.
- SL-F1/F4 — Review found that stream-only initialization could replace a lost bootstrap slot and silently skip pending WAL. TestSnapshotGuards reproduced this before the fix. Blocked reinitialization, serialized startup with snapshot creation, rejected stale sealed positions, and made row-level security fail closed during copy.
