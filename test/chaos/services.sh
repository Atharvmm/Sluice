#!/bin/sh
# Run only on an isolated CI runner with the alternate ports free.
# No existing Compose project or host process is targeted.
set -eu
project="sluice-fault-$(openssl rand -hex 8)"
work=$(mktemp -d)
umask 077
printf 'POSTGRES_PASSWORD=%s\nMINIO_PASSWORD=%s\n' "$(openssl rand -hex 24)" "$(openssl rand -hex 24)" > "$work/env"
. "$work/env"
export POSTGRES_PASSWORD MINIO_PASSWORD
export DATABASE_URL="postgres://sluice:$POSTGRES_PASSWORD@127.0.0.1:15432/sluice"
export AWS_ACCESS_KEY_ID=sluice AWS_SECRET_ACCESS_KEY="$MINIO_PASSWORD" AWS_REGION=us-east-1
sed -E 's/127.0.0.1:([0-9]{4}):/127.0.0.1:1\1:/g;s/localhost:9092/localhost:19092/g' deploy/compose.yaml > "$work/compose.yaml"
export KAFKA_BROKERS=127.0.0.1:19092
catalog=http://127.0.0.1:18181
endpoint=http://127.0.0.1:19000
registry=http://127.0.0.1:18081
stack() {
  if command -v docker-compose >/dev/null; then
    docker-compose -p "$project" --env-file "$work/env" -f "$work/compose.yaml" "$@"
  else
    docker compose -p "$project" --env-file "$work/env" -f "$work/compose.yaml" "$@"
  fi
}
cleanup() {
  for pid in ${source_pid:-} ${sink_pid:-}; do kill "$pid" 2>/dev/null || true; done
  stack down -v
  unlink "$work/env"
  for name in loadgen source sink maintenance rebuild verify; do if [ -f "$work/$name" ]; then unlink "$work/$name"; fi; done
}
trap cleanup EXIT
go build -o "$work/" ./cmd/loadgen ./cmd/source ./cmd/sink ./cmd/maintenance ./cmd/verify
stack up -d --wait --wait-timeout 180
sql() { stack exec -T postgres psql -U sluice -v ON_ERROR_STOP=1 -c "$1"; }
"$work/loadgen" -n 0
sql "CREATE PUBLICATION sluice FOR TABLE orders, order_items, products, price_history; INSERT INTO orders VALUES(1,'first')"
workers() {
  if ! kill -0 "${source_pid:-99999999}" 2>/dev/null; then
    "$work/source" -metrics 127.0.0.1:19101 -catalog "$catalog" -endpoint "$endpoint" -registry "$registry" -snapshot >>"$work/source.log" 2>&1 &
    source_pid=$!
  fi
  if ! kill -0 "${sink_pid:-99999999}" 2>/dev/null; then
    "$work/sink" -metrics 127.0.0.1:19102 -brokers "$KAFKA_BROKERS" -catalog "$catalog" -endpoint "$endpoint" -registry "$registry" -topics public.orders -flush 200ms >>"$work/sink.log" 2>&1 &
    sink_pid=$!
  fi
}
check() {
  for attempt in $(seq 1 60); do
    workers
    if "$work/maintenance" -catalog "$catalog" -endpoint "$endpoint" -topics public.orders >"$work/merge.log" 2>&1 &&
      "$work/verify" -catalog "$catalog" -endpoint "$endpoint" >"$work/check.log" 2>&1; then
      cat "$work/check.log"
      return
    fi
    sleep 1
  done
  tail -n 5 "$work/"*.log
  exit 1
}
check
components="minio iceberg-rest redpanda postgres"
warm=0
case "${SLUICE_BENCH:-}" in
  smoke) warm=2 ;;
  full) warm=60 ;;
esac
if [ "$warm" -gt 0 ]; then
  components="source sink $components"
  sql "CREATE TABLE benchmark_ledger(id bigserial PRIMARY KEY)"
  stack exec -T postgres sh -c 'cat > /tmp/mixed.sql' < test/bench/mixed.sql
fi
markers=0
for component in $components; do
  if [ "$warm" -gt 0 ]; then
    stack exec -T postgres pgbench -U sluice --random-seed=42 -n -R 20 -T "$((warm+3))" -f /tmp/mixed.sql sluice >"$work/load.log" 2>&1 &
    load=$!
    for second in $(seq 1 "$warm"); do
      LC_ALL=C ps -p "$source_pid" -o rss=,pcpu= >> "$work/source-$component.stats"
      LC_ALL=C ps -p "$sink_pid" -o rss=,pcpu= >> "$work/sink-$component.stats"
      sleep 1
    done
    kill -0 "$load"
  fi
  start=$(date +%s)
  case "$component" in
    source) kill -9 "$source_pid"; wait "$source_pid" || true; workers ;;
    sink) kill -9 "$sink_pid"; wait "$sink_pid" || true; workers ;;
    *) stack kill -s SIGKILL "$component"
       stack start "$component"
       stack up -d --wait --wait-timeout 120 ;;
  esac
  if [ "$warm" -gt 0 ]; then
    if ! wait "$load" && [ "$component" != postgres ]; then cat "$work/load.log"; exit 1; fi
  fi
  sql "UPDATE orders SET value='$component' WHERE id=1"
  markers=$((markers+1))
  check
  elapsed=$(($(date +%s)-start))
  echo "$component verified after $elapsed seconds"
  if [ "$warm" -gt 0 ]; then
    batches=$(stack exec -T postgres psql -U sluice -Atc 'SELECT count(*) FROM benchmark_ledger')
    python3 test/bench/check.py "$batches" "$markers"
    python3 test/bench/process.py "$work" "$component"
    printf 'BENCH {"case":"B5-%s","recovery_s":%s,"cumulative_events":%s}\n' "$component" "$elapsed" "$((100*batches+markers+1))"
  fi
done
