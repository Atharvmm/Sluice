# The ten rows missing after a broker crash

A one-row recovery test passed. We killed Redpanda, restarted it, waited for a marker and read the same row through PostgreSQL and DuckDB. The same test under continuous input caught a loss that the marker had hidden.

## A transaction you can recognize

The B5 generator commits a ledger entry with each group of 100 changes. It inserts 40 new rows, updates 30 of them, then deletes those 30. Each transaction leaves ten identifiable keys. No later batch reuses them. A single control row changes value after each fault.

In the first loaded broker test, PostgreSQL had 4,581 rows. DuckDB could find 4,571. The marker had arrived. The ten absent keys, 40631 through 40640, all belonged to one batch. Waiting through repeated merges produced the same result. The receipt of a later update had told us nothing about that earlier transaction.

## Follow the acknowledgement

The source sends PostgreSQL feedback after Kafka acknowledges its publishes. This protects the gap between reading WAL and receiving an acknowledgement. Recovery still depends on the broker retaining those acknowledged writes.

The development broker reported `write_caching_default=true`. A broker that acknowledges before durable storage can lose an acknowledged tail in a hard crash. The missing batch was consistent with that failure mode. We did not trace the individual disk flushes, so the setting and the repeat test are evidence for the diagnosis rather than a direct observation of a lost flush.

## Change the condition and retest

The Compose stack now sets write caching to false and reads back the setting before permitting the source to start. B5 still kills the broker with SIGKILL. The first reduced rerun verified the broker step through 46,006 cumulative mutations. The suite finished all six faults with 49,807 mutations. A second reduced run also passed the broker step.

The checker now requires agreement on all surviving rows, counts by operation and distinct event identities. Those checks answer different questions. A duplicate delete may leave no visible trace in current state. A missing insert can be invisible to a marker. A summary offset can advance past both.

To reproduce the test on an isolated local Docker host, install the prerequisites in the README and run `SLUICE_BENCH=smoke sh test/chaos/services.sh`. The script creates a temporary project with its own volumes. A single node still cannot survive permanent loss of its storage.
