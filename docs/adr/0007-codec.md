# 0007 • Version the envelope (SL-F3/F8)

Draft for owner review. Start with JSON behind a codec boundary so test failures are inspectable. Preserve PostgreSQL text representations on the wire, including bigint and numeric values, to avoid float rounding. Encode a deterministic JSON object as the partition key. The Avro transition must preserve those key bytes and read old values.
