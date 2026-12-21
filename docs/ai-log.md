# AI review log

- SL-F5/F6 — Review identified a gap in using only Kafka offsets. Added a planned source-replay test with new Kafka offsets and stable WAL identity.
- SL-N6 — The generated smoke check attempted to exec into an already exited bucket initializer and removed volumes on exit. Replaced it with non-destructive endpoint checks and a live warehouse write/read assertion.
