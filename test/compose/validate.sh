#!/bin/sh
# SL-N6: verify the services from the same network as the local Go clients.
set -eu
for endpoint in 9644/v1/status/ready 9000/minio/health/ready 8181/v1/config; do
  curl --fail --silent --show-error --max-time 5 --retry 8 --retry-delay 2 --retry-all-errors \
    "http://127.0.0.1:$endpoint" >/dev/null
done
