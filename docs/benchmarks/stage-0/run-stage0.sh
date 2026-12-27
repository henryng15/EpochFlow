#!/usr/bin/env bash
# Stage 0 experiment queue, part 2 (after methodology amendment 2).
# Kept as run, for the record (AC0.8); only the benchmark database password is
# replaced by $BENCH_DB_PASSWORD (see docker-compose.bench.yml). Scratch paths:
# PROBE is the poller probe build (e4-pollers/README.md), s1.sql holds "SELECT 1;".
# Part 1 (E1 and the first E2/E3 runs) used the same commands before
# amendment 2; see run-stage0-part1.log.
set -uo pipefail
cd /home/hoan/VSCode/projects/epochflow
PERS="$(scripts/bench-db.sh dsn)"; TMPFS="$(scripts/test-db.sh dsn)"
REL=build-release/bin; DBG=build/bin
PROBE=/tmp/claude-1000/s/471782566015/scratchpad/probe-pollers/build-release/bin
OUT=docs/benchmarks/stage-0
CAP=scripts/bench_capacity.py
BP=bench-postgres; TP=test-postgres
BPC=epochflow-bench-postgres-1; TPC=epochflow-test-postgres-1
step() { echo "=== $1 $(date -Is)"; }
POLLERS="EPOCHFLOW_PROBE_NUM_CQS=4 EPOCHFLOW_PROBE_MIN_POLLERS=8 EPOCHFLOW_PROBE_MAX_POLLERS=64"

step E2
$CAP run --out $OUT/e2-paired --config "rel-persistent=$REL,$PERS" --pg-container rel-persistent=$BPC \
  --tasks payment,payment-naive --workers 1,4,16,64 --pool 4,16 --reps 5 --backlog 60000
$CAP aggregate --out $OUT/e2-paired

step E1
$CAP run --out $OUT/e1-capacity --config "rel-persistent=$REL,$PERS" --pg-container rel-persistent=$BPC \
  --tasks echo,payment --workers 1,2,4,8,16,32,64 --pool 1,2,4,8,16,32 --reps 3 --backlog 60000
$CAP aggregate --out $OUT/e1-capacity

step E3
$CAP run --out $OUT/e3-ablation --allow-debug --backlog 60000 \
  --config "rel-persistent=$REL,$PERS" --config "rel-tmpfs=$REL,$TMPFS" \
  --config "dbg-persistent=$DBG,$PERS" --config "dbg-tmpfs=$DBG,$TMPFS" \
  --pg-container rel-persistent=$BPC --pg-container dbg-persistent=$BPC \
  --pg-container rel-tmpfs=$TPC --pg-container dbg-tmpfs=$TPC \
  --tasks echo,payment --workers 1,16 --pool 16 --reps 5
$CAP aggregate --out $OUT/e3-ablation

step E3-memory
$CAP run --out $OUT/e3-ablation-memory --allow-debug --backlog 500000 \
  --config "rel-memory=$REL,memory" --config "dbg-memory=$DBG,memory" \
  --tasks echo,payment --workers 1,16 --pool 16 --reps 5
$CAP aggregate --out $OUT/e3-ablation-memory

step E4a
$CAP run --out $OUT/e4-diagnostic --diagnose --backlog 60000 \
  --config "rel-persistent=$REL,$PERS" --config "rel-persistent-async=$REL,$PERS" \
  --pg-options "rel-persistent-async=-csynchronous_commit=off" \
  --pg-container rel-persistent=$BPC --pg-container rel-persistent-async=$BPC \
  --tasks echo,payment --workers 1,16,64 --pool 4,16 --reps 1
$CAP aggregate --out $OUT/e4-diagnostic

step E4-memory
env $POLLERS $CAP run --out $OUT/e4-memory --diagnose --backlog 500000 \
  --config "rel-memory=$REL,memory" --config "probe-memory=$PROBE,memory" \
  --tasks echo,payment --workers 1,16,64 --pool 16 --reps 1
$CAP aggregate --out $OUT/e4-memory

step E4b
env $POLLERS $CAP run --out $OUT/e4-pollers --diagnose --backlog 60000 \
  --config "probe-persistent=$PROBE,$PERS" --pg-container probe-persistent=$BPC \
  --tasks echo,payment --workers 1,16,64 --pool 4,16 --reps 1
$CAP aggregate --out $OUT/e4-pollers

step round-trip
{ echo "pgbench SELECT 1, 1 client, 5 s ($(date -Is))";
  echo -n "host via forwarded port: "; PGPASSWORD="$BENCH_DB_PASSWORD" pgbench -n -f /tmp/claude-1000/s/471782566015/scratchpad/s1.sql -T 5 -c 1 -h 127.0.0.1 -p 15433 -U epochflow epochflow_bench 2>/dev/null | grep "latency average";
  echo -n "inside container (unix socket): "; docker exec $BPC sh -c 'echo "SELECT 1;" > /tmp/s1.sql; pgbench -n -f /tmp/s1.sql -T 5 -c 1 -U epochflow epochflow_bench 2>/dev/null' | grep "latency average";
  echo; scripts/bench-db.sh fsync; } > $OUT/e4-diagnostic/round-trip-and-fsync.txt 2>&1

step E5
scripts/bench_matrix.py run --bin $REL --dsn "$PERS" --out $OUT/e5-chaos --seeds 1-20 --workers 1,3,6 --jobs 200,1000 --exclude 1:1000
scripts/bench_matrix.py aggregate --out $OUT/e5-chaos
step DONE
