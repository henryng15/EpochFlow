#!/usr/bin/env bash
# Phase A measured run (Story 6.3), kept as run for the record (AC-A11).
# Order: E-A4 first (blocking correctness criteria), then E-A0..E-A3.
# Stops at the first non-zero exit: the harness exits 1 at a blocking result
# (digest mismatch, invariant violation, duplicate effect, dangling reference).
# The DSN is read at run time; no password is written to this file or the log.
set -uo pipefail
cd "$(dirname "$0")/../../.."
DSN="$(scripts/bench-db.sh dsn)"
OUT=docs/benchmarks/phase-a
COMMON=(--bin build-release/bin --dsn "$DSN" --pg-container epochflow-bench-postgres-1 --out "$OUT")

echo "=== start $(date -Is) commit $(git rev-parse --short HEAD)"
for exp in e-a4 e-a0 e-a1 e-a2 e-a3; do
  echo "=== $exp $(date -Is)"
  extra=()
  [[ $exp == e-a0 ]] && extra=(--baseline-bin ../epochflow-baseline/build-release/bin)
  if ! scripts/bench_phase_a.py run --experiment "$exp" "${COMMON[@]}" "${extra[@]}"; then
    echo "=== $exp FAILED with status $? at $(date -Is); stopping"
    exit 1
  fi
done
echo "=== done $(date -Is)"
