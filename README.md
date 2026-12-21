# Sluice

Sluice is a Go project for replicating PostgreSQL changes through Kafka into Iceberg. The S0 spike writes a Parquet row and a Kafka position in one Iceberg snapshot. The CDC source, recovery protocol and verifier are tracked in the [checkpoint ledger](docs/IMPLEMENTATION_PLAN.md).

## Run the local spike

Use Go with automatic toolchain selection, Docker with Compose, OpenSSL, curl and DuckDB CLI with its httpfs and iceberg extensions. Tested on macOS ARM64 with Go 1.27.5 and DuckDB 2.0.1. On this machine select the isolated VM with `export DOCKER_HOST="unix://$HOME/.colima/sluice/docker.sock"` after `colima start --profile sluice --memory 5 --cpu 3 --disk 24 --activate=false`. Other Docker hosts can use their default context.

```sh
duckdb :memory: 'INSTALL httpfs; INSTALL iceberg;'
make test lint
make spike
```

The first run generates local credentials in deploy/.env. Keep this file private and retain it alongside the volumes. The stack exposes loopback ports 5432, 9092, 9644, 8081, 9000 and 8181. Run `make down` to stop the services and retain their data. Each spike leaves a new small test table under sluice_spike.

## Evidence and limits

[Design](docs/ARCHITECTURE.md) · [Test plan](docs/TEST_MATRIX.md) · [Specification](docs/SPEC.md)

This checks a single successful commit. It does not establish crash safety, throughput, freshness or production readiness. The first benchmark baseline is scheduled for S3.
