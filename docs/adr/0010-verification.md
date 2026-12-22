# 0010 • Independent reconciliation (SL-F14)

Draft for owner review. PostgreSQL and DuckDB each produce an ordered stream of canonical text values with distinct NULL markers. Compare SHA-256 hashes of length-prefixed values by key. Using DuckDB instead of the Go writer guards against shared file interpretation bugs. The check requires a quiescent source, matching session output settings and DuckDB extensions. Result memory grows with the number of mismatches.
