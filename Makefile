COMPOSE ?= $(shell command -v docker-compose >/dev/null && echo docker-compose || echo docker compose)
STACK = $(COMPOSE) -f deploy/compose.yaml

.PHONY: up down test lint spike
deploy/.env:
	@umask 077; set -eu; pg=$$(openssl rand -hex 24); s3=$$(openssl rand -hex 24); \
	printf 'POSTGRES_PASSWORD=%s\nMINIO_PASSWORD=%s\n' "$$pg" "$$s3" > $@

up: deploy/.env
	$(STACK) up -d --wait --wait-timeout 180
	sh test/compose/validate.sh

down:
	$(STACK) down

test:
	go test -race ./...

lint:
	test -z "$$(gofmt -l .)"
	go vet ./...

spike: up
	@set -eu; . ./deploy/.env; export AWS_ACCESS_KEY_ID=sluice AWS_SECRET_ACCESS_KEY="$$MINIO_PASSWORD" AWS_REGION=us-east-1; \
	go test -race -tags=integration -count=1 -run TestIcebergSpikeRoundTrip -v ./test/integration

.PHONY: test-source test-chaos
test-source:
	SLUICE_MILLION=1 SLUICE_LARGE=1 GOMEMLIMIT=320MiB go test -race -tags=integration -count=1 -timeout=35m -v -run 'Test(Recorded|LostReplicationSlot|KafkaPerKeyOrder|LargeTransaction|SourceRestart)' ./test/integration

test-chaos: test-sink test-operations
	go test -race -count=1 ./test/chaos
	go test -race -tags=integration -count=1 -run TestSourceRestart ./test/integration

.PHONY: test-snapshot
test-snapshot:
	go test -race -count=1 -tags=integration -run TestSnapshot -v ./test/integration

.PHONY: test-sink
test-sink: up
	@set -eu; . ./deploy/.env; export AWS_ACCESS_KEY_ID=sluice AWS_SECRET_ACCESS_KEY="$$MINIO_PASSWORD" AWS_REGION=us-east-1; \
	go test -race -tags=integration -timeout 30m -count=1 -run TestSink -v ./test/integration

.PHONY: test-mvp
test-mvp: up
	@set -eu; . ./deploy/.env; export AWS_ACCESS_KEY_ID=sluice AWS_SECRET_ACCESS_KEY="$$MINIO_PASSWORD" AWS_REGION=us-east-1; \
	go test -race -tags=integration -count=1 -run TestMVP -v ./test/integration

.PHONY: test-contracts
test-contracts: up
	@set -eu; . ./deploy/.env; export AWS_ACCESS_KEY_ID=sluice AWS_SECRET_ACCESS_KEY="$$MINIO_PASSWORD" AWS_REGION=us-east-1; \
	go test -race -tags=integration -count=1 -run TestContracts -v ./test/integration

.PHONY: test-maintenance
test-maintenance: up
	@set -eu; . ./deploy/.env; export AWS_ACCESS_KEY_ID=sluice AWS_SECRET_ACCESS_KEY="$$MINIO_PASSWORD" AWS_REGION=us-east-1; \
	go test -race -tags=integration -count=1 -run TestMaintenance -v ./test/integration

.PHONY: test-operations
test-operations: up
	@set -eu; . ./deploy/.env; export AWS_ACCESS_KEY_ID=sluice AWS_SECRET_ACCESS_KEY="$$MINIO_PASSWORD" AWS_REGION=us-east-1; \
	go test -race -tags=integration -timeout 45m -count=1 -run 'Test(MaskFiles|SeededRecovery|Rebuild)' -v ./test/integration

.PHONY: observe test-faults
observe:
	$(COMPOSE) -f deploy/observability/compose.yaml up -d --wait

test-faults:
	SLUICE_NETWORK=1 SLUICE_KRAFT=1 go test -race -count=1 -tags=integration -timeout 12m -run 'Test(IcebergRESTProxyFaultRecovery|KafkaKRaft)' -v ./test/integration
	sh test/chaos/services.sh

.PHONY: test-alerts
test-alerts:
	docker run --rm --network none -v "$(CURDIR)/deploy/observability:/rules:ro" -w /rules --entrypoint /bin/promtool prom/prometheus:v3.5.0 test rules rules.test.yml
