#!/usr/bin/env bash
# Starts, inspects, or removes the persistent benchmark PostgreSQL
# (docker-compose.bench.yml).
#   scripts/bench-db.sh up        start and wait until it accepts connections
#   scripts/bench-db.sh down      stop; the data volume is kept
#   scripts/bench-db.sh destroy   stop and delete the data volume
#   scripts/bench-db.sh dsn       print the DSN
#   scripts/bench-db.sh settings  print the durability settings in effect
#   scripts/bench-db.sh fsync     measure WAL flush latency of the data volume
#                                 with pg_test_fsync (about 10 s)
set -euo pipefail

cd "$(dirname "$0")/.."
compose=(docker compose -f docker-compose.bench.yml)
dsn="host=127.0.0.1 port=15433 user=epochflow password=epochflow dbname=epochflow_bench"

case "${1:-}" in
  up)
    "${compose[@]}" up -d --wait
    echo "export EPOCHFLOW_BENCH_DSN='${dsn}'"
    ;;
  down)
    "${compose[@]}" down
    ;;
  destroy)
    "${compose[@]}" down --volumes
    ;;
  dsn)
    echo "${dsn}"
    ;;
  settings)
    psql "${dsn}" -X -q -tA -F '=' -c "SELECT name, setting FROM pg_settings WHERE name IN
      ('fsync', 'synchronous_commit', 'full_page_writes', 'wal_sync_method', 'shared_buffers',
       'max_wal_size', 'checkpoint_timeout', 'max_connections', 'server_version') ORDER BY name"
    ;;
  fsync)
    # Runs inside the container, on the data volume itself.
    "${compose[@]}" exec -T postgres sh -c \
      'cd /var/lib/postgresql/data && pg_test_fsync -s 2 -f pg_test_fsync.tmp; rm -f pg_test_fsync.tmp'
    ;;
  *)
    echo "usage: $0 up|down|destroy|dsn|settings|fsync" >&2
    exit 2
    ;;
esac
