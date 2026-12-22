# 0009 • Require a contract before streaming (SL-F8/F9/F16)

Draft for owner review. The source checks the publication, actual primary keys in index order, configured PII columns, owner and freshness budget against strict per-table YAML before opening a slot. The sink applies the declared evolution policy and checks event keys. This requires configuration for every table but avoids accepting implicit destructive changes.

Avro uses one registry schema for the envelope. A full ordered relation descriptor travels with the event. The positive version is a compact fingerprint, and the sink compares the actual descriptor before authorizing any change. An explicitly mapped non-key rename preserves its Iceberg ID. Historical field names cannot be reused for a different column.

Publish only reason and original coordinates to the DLQ. Malformed events advance after an acknowledgement. Incompatible schemas keep their offset uncommitted and pause one consumer until an operator corrects the contract and restarts it. Diagnostic delivery is at least once.

S7 draft addition. Apply masking before serialization. A Kafka header binds each masked event to a deterministic digest of the transform version and sorted column actions. The changelog summary pins this identifier across restarts and compaction. Reject an in-place policy change. Legacy unmarked data remains valid for unmasked contracts. A policy identifier cannot authenticate writers. Use broker access controls and protect the temporary PostgreSQL staging schema.
