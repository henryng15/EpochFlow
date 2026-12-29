#!/usr/bin/env bash
# Phase B measured run (Story 7.3), kept as run for the record (AC-B12).
# Needs the owner's approval, a quiet host, and both builds made beforehand (no
# build or test runs during an experiment):
#   cmake --preset release && cmake --build --preset release
#   git worktree add ../epochflow-baseline 763a000   # main before Phase B code
#   (cd ../epochflow-baseline && cmake --preset release && cmake --build --preset release)
#   scripts/bench-db.sh up
# Order: the blocking correctness experiments first, then cost and resources.
# Stops at the first non-zero exit: the harness exits 1 at a blocking result.
# Rerun to resume: completed runs are skipped, errored ones retried.
# The DSN is read at run time; no password is written to this file or the log.
set -uo pipefail
cd "$(dirname "$0")/../../.."
DSN="$(scripts/bench-db.sh dsn)"
OUT=docs/benchmarks/phase-b
COMMON=(--bin build-release/bin --dsn "$DSN" --pg-container epochflow-bench-postgres-1 --out "$OUT")

echo "=== start $(date -Is) commit $(git rev-parse --short HEAD)"
for exp in e-b6 e-b6-chaos e-b4 e-b5 e-b1 e-b0 e-b2a e-b2b e-b2c e-b3; do
  echo "=== $exp $(date -Is)"
  extra=()
  [[ $exp == e-b0 ]] && extra=(--baseline-bin ../epochflow-baseline/build-release/bin)
  if ! scripts/bench_phase_b.py run --experiment "$exp" "${COMMON[@]}" "${extra[@]}"; then
    echo "=== $exp FAILED at $(date -Is); stopping"
    exit 1
  fi
done
echo "=== done $(date -Is)"
