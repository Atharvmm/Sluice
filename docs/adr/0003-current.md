# 0003 • Separate change history and current rows (SL-F7)

Draft for owner review. Each source table has an append-only history partitioned by UTC commit day and a current projection bucketed by the serialized primary key. Analysts can query one row per key without reconstructing deletes. A merge pass introduces lag, but an independent audit trail remains available. Equality deletes in a single table would complicate replay and omit a durable event history.
