#!/bin/sh
# SL-N6. Verify all four tables, including on a restart with no new commits.
set -eu
. deploy/.env
export AWS_ACCESS_KEY_ID=sluice AWS_SECRET_ACCESS_KEY="$MINIO_PASSWORD" AWS_REGION=us-east-1
export DATABASE_URL="postgres://sluice:$POSTGRES_PASSWORD@127.0.0.1:${PG_PORT:-5432}/sluice"
mkdir -p bin
go build -o bin/verify ./cmd/verify
verify_all() {
  curl -fsS "http://127.0.0.1:${SOURCE_PORT:-9101}/metrics" >/dev/null || return 1
  curl -fsS "http://127.0.0.1:${SINK_PORT:-9102}/metrics" >/dev/null || return 1
  for table in orders order_items products price_history; do
    bin/verify -topic "public.$table" -catalog "http://127.0.0.1:${REST_PORT:-8181}" -endpoint "http://127.0.0.1:${S3_PORT:-9000}" || return 1
  done
}
for i in $(seq 1 45); do
  if verify_all >bin/pipeline-check.log 2>&1; then cat bin/pipeline-check.log; exit 0; fi
  sleep 2
done
cat bin/pipeline-check.log >&2
exit 1
