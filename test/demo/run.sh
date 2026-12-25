#!/bin/sh
# Run after make up; captures real MVP test evidence and renders its terminal demo.
set -eu
root=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
cd "$root"
if [ ! -f deploy/.env ]; then echo "missing deploy/.env; run make up first" >&2; exit 1; fi
set -a
. ./deploy/.env
set +a
export AWS_ACCESS_KEY_ID=sluice AWS_SECRET_ACCESS_KEY="$MINIO_PASSWORD" AWS_REGION=us-east-1
if [ -z "${DOCKER_HOST:-}" ] && [ -S "$HOME/.colima/sluice/docker.sock" ]; then
  export DOCKER_HOST="unix://$HOME/.colima/sluice/docker.sock"
  export TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE=/var/run/docker.sock
fi
mkdir -p bin
if ! go test -race -v -tags=integration -count=1 -run '^TestMVP$' ./test/integration > bin/demo.log 2>&1; then
  cat bin/demo.log
  exit 1
fi
cat bin/demo.log
go run ./cmd/demo -log bin/demo.log -out docs/demo.gif
