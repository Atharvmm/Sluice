#!/bin/bash
# SL-N2–N5. Only rename an observation after its assertions passed.
set -euo pipefail
mode=${SLUICE_BENCH:-smoke}
case "$mode" in
  smoke) runs=1 ;;
  full) runs=3 ;;
  *) echo 'SLUICE_BENCH must be smoke or full' >&2; exit 2 ;;
esac
export SLUICE_BENCH="$mode"
. deploy/.env
export AWS_ACCESS_KEY_ID=sluice AWS_SECRET_ACCESS_KEY="$MINIO_PASSWORD" AWS_REGION=us-east-1
mkdir -p bin
if [[ -n ${SLUICE_BENCH_DIR:-} ]]; then
  out=$SLUICE_BENCH_DIR
  [[ -d "$out" && "$out" == bin/bench-"$mode"-* && "$out" != *..* ]]
else
  out=$(mktemp -d "bin/bench-$mode-XXXXXX")
fi
echo "Saving results to $out"
for i in $(seq 1 "$runs"); do
  for point in B1-1000 B1-2000 B1-5000 B2 B3 B4 B5; do
    dest="$out/$i-$point"
    if [[ -f "$dest.ok" ]]; then continue; fi
    echo "Repetition $i / $point"
    if [[ "$point" == B5 ]]; then
      sh test/chaos/services.sh 2>&1 | tee "$dest.pending"
    else
      go test -tags=integration -run "^TestBench$/^$point$" -timeout 2h -count=1 -v ./test/integration 2>&1 | tee "$dest.pending"
    fi
    grep -q 'BENCH {' "$dest.pending"
    mv "$dest.pending" "$dest.ok"
    cat "$out/$i-"*.ok > "$out/$i.log"
  done
done
python3 test/bench/summary.py "$out"/*.log | tee "$out/summary.json"
