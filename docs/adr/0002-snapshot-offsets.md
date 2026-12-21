# 0002 • Commit next offsets with files (SL-F5/F6)

Draft for owner review. S0 go decision for iceberg-go v0.8.0.

A broker offset committed separately from an append creates a crash window between writes. Use the Iceberg snapshot as the single authoritative commit and treat broker offsets as monitoring data. Store the next unread Kafka position for each partition in sluice.offsets. This requires preserving summary properties during maintenance and checking replayed source identities at new offsets.

The local spike created a REST table, appended an Arrow batch, loaded orders:0:1 from the committed snapshot and read id 42 through DuckDB. No helper or direct REST commit fallback was needed. Conditional fencing, lost responses and replay remain S3 tests.
