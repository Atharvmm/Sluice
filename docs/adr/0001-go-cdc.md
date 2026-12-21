# 0001 • Implement the source and sink in Go (SL-F2/F5)

Draft for owner review. Use pgx and pglogrepl for PostgreSQL transport, and an owned pgoutput v1 decoder for row changes. Use iceberg-go with Arrow for the write path. Debezium and the Kafka Connect Iceberg sink would reduce implementation work, but would place the protocol decisions outside this repository. Support a restricted, explicitly tested input surface.
