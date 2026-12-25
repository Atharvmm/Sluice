# 0006 • Run Redpanda locally (SL-N6)

Draft for owner review. The local single-node broker provides Kafka and registry APIs within a fixed memory limit. Use Kafka APIs only and exercise Apache Kafka in KRaft mode before release. This demo uses Community features locally. See [Redpanda licensing](https://docs.redpanda.com/streaming/26.1/get-started/licensing/overview/) for Business Source License restrictions on managed services. Single-node acknowledgements do not protect against loss of the disk.

S8 draft addition. In development mode explicitly disable write caching before accepting traffic. A loaded restart with caching enabled lost a transaction's ten surviving rows. Keep a file descriptor budget for long-running tests with fresh topics. Apache Kafka KRaft 3.9.1 passed an isolated producer pause and hard restart test.
