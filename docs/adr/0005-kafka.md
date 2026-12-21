# 0005 • Use Kafka between capture and storage (SL-F3/F4)

Draft for owner review. A direct writer couples WAL retention to lakehouse availability. A durable log gives the sink a separate restart position and permits replay at the cost of another service and a retention budget. Use idempotent franz-go production and acknowledge PostgreSQL only after all batches of a committed transaction are accepted. New producer sessions may repeat deliveries.
