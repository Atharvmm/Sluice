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
	go test -race -tags=integration -count=1 -v ./test/integration
