# Which offset survives a crash?

Consider one partition at offset 41. A sink downloads the record, writes a Parquet file and dies. The file exists. Should a new sink consume record 41?

Sluice answers that question by reading the current Iceberg snapshot. A metadata commit publishes the new file and the next unread offset, 42, together. Before that commit, readers cannot see the file and the next unread position remains 41. A crash after the catalog accepts the commit can lose the response. Reloading the snapshot resolves that ambiguity.

## Why a second position matters

A different crash happens upstream. PostgreSQL has committed a transaction and Kafka has acknowledged its events. The source dies before sending feedback to the replication slot. PostgreSQL can send that transaction again. Kafka then holds two copies at different offsets.

The sink records the last accepted source position alongside the next Kafka offset. Within an ordered partition, a repeated transaction prefix consumes broker offsets without adding lake rows. Sluice compares numeric WAL addresses and a sequence within the transaction. Sorting the printed addresses alphabetically would put 0/100 before 0/FF. A source that emits events out of order could make a legitimate row look old. This explains the demo's single writer, fixed partition and ordered delivery requirements.

## A rebalance can race a commit

Imagine that a slow writer is still uploading when another consumer takes ownership. Each assignment claims its partitions in snapshot metadata. A data append checks that ownership and conditions the commit on the same table head it inspected. If another commit wins, the losing attempt reloads the head. A fenced writer must stop. Simply checking ownership before uploading would leave a race during the upload.

## Check each claim separately

The live recovery suite kills a worker between staging and commit and after a successful commit. DuckDB checks the changelog multiset, including record identities. A separate merge materializes current state and compares it with expected rows. Observing just the final row would miss a duplicated update that wrote the same value twice.

Run `SLUICE_SEED=42 make test-operations` for a reproducible sink schedule. Run `make demo` for the PostgreSQL snapshot, two kills, schema changes, and deliberately introduced differences. A single-node broker still has to preserve every acknowledged record. The [broker incident](broker-recovery.md) shows what happens when that assumption fails.
