# 0004 • Copy-on-write merge (SL-F7)

Draft for owner review. Read append tasks since the last merged changelog snapshot. Sort by numeric WAL position and sequence, carry forward unchanged TOAST values and honor truncation. Overwrite the affected keys and retain the new watermark in the current snapshot. Iceberg rewrites matching files, which increases write amplification. A merge-on-read design would move delete reconciliation into every reader. Keep the watermark and required ancestry during expiry.
