# 0007 • Version the envelope (SL-F3/F8)

Draft for owner review. Start with JSON behind a codec boundary so test failures are inspectable. Preserve PostgreSQL text representations on the wire, including bigint and numeric values, to avoid float rounding. Encode a deterministic JSON object as the partition key. The Avro transition must preserve those key bytes and read old values.

The live source and sink register the same envelope on startup. On a fresh Redpanda stack concurrent registration yielded two IDs for the same schema. Decode known IDs locally, validate alternate IDs against the full schema, and cache accepted aliases. A registry outage stops the worker without advancing the offset. Only a confirmed schema absence after bounded retries or an incompatible envelope enters the poison path. Qualification of nested record names is normalized while preserving logical types.
