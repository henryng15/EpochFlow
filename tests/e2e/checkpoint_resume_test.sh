#!/usr/bin/env bash
# End-to-end resume of a train job with real processes and PostgreSQL: the
# worker is killed with SIGKILL after its first checkpoint; once the lease
# expires another worker resumes from a saved step, not step 0, and produces the
# digest of an uninterrupted run.
# Usage: checkpoint_resume_test.sh <bin-dir>. Needs EPOCHFLOW_DSN and psql;
# exits 77 (skipped) without them.
set -euo pipefail

bin="${1:?usage: checkpoint_resume_test.sh <bin-dir>}"
if [[ -z "${EPOCHFLOW_DSN:-}" ]] || ! command -v psql >/dev/null; then
  echo "SKIP: needs EPOCHFLOW_DSN and psql"
  exit 77
fi

work="$(mktemp -d)"
schema="e2e_resume_$$_$RANDOM"
dsn="$EPOCHFLOW_DSN options='-csearch_path=$schema'"
steps=400
payload="task=train;steps=$steps;state_mib=4;checkpoint_every=10;seed=7"
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill -9 "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  psql "$EPOCHFLOW_DSN" -qc "DROP SCHEMA IF EXISTS $schema CASCADE" >/dev/null 2>&1 || true
  rm -rf "$work"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  for f in "$work"/*.log; do echo "--- $f" >&2; tail -n 20 "$f" >&2; done
  exit 1
}

psql "$EPOCHFLOW_DSN" -qc "CREATE SCHEMA $schema" >/dev/null
mkdir "$work/artifacts"

"$bin/epochflow-coordinator" --listen=127.0.0.1:0 --dsn="$dsn" --blob-dir="$work/artifacts" \
  --lease-ms=3000 --reclaim-interval-ms=100 >"$work/coordinator.out" 2>"$work/coordinator.log" &
pids+=($!)
for _ in $(seq 200); do
  grep -q '^listening on ' "$work/coordinator.out" && break
  sleep 0.05
done
addr="$(sed -n 's/^listening on //p' "$work/coordinator.out")"
[[ -n "$addr" ]] || fail "coordinator did not start"
ctl() { "$bin/epochflowctl" --coordinator="$addr" "$@"; }
field() { ctl get "$1" | sed -n "s/^$2=//p"; }

start_worker() {  # name, extra flags...
  local name="$1"
  shift
  "$bin/epochflow-worker" --coordinator="$addr" --worker-id="$name" --idle-backoff-ms=20 "$@" \
    2>"$work/$name.log" &
  pids+=($!)
  last_pid=$!
}
# The reserve is off so the test does not depend on the free space in TMPDIR.
shared=(--blob-dir="$work/artifacts" --blob-reserve-bytes=0)

# Reference: the same payload, uninterrupted and without checkpoints.
start_worker reference; reference=$last_pid
ref_id="$(ctl submit --payload="$payload")"
ctl wait "$ref_id" --timeout-ms=60000 || fail "reference job did not complete"
expected="$(field "$ref_id" result)"
[[ "$expected" == train_digest=*";steps=$steps" ]] || fail "unexpected reference result: $expected"
kill "$reference"
wait "$reference" || fail "reference worker did not stop cleanly"

start_worker w1 "${shared[@]}"; w1=$last_pid
id="$(ctl submit --payload="$payload")"
progress=
for _ in $(seq 600); do
  progress="$(field "$id" progress_step)"
  [[ -n "$progress" ]] && break
  sleep 0.05
done
[[ -n "$progress" ]] || fail "no checkpoint was committed"
{ kill -9 "$w1" && wait "$w1"; } 2>/dev/null || true
[[ "$(field "$id" state)" == RUNNING ]] || fail "the kill did not land mid-job"
progress="$(field "$id" progress_step)"  # may have advanced before the kill

start_worker w2 "${shared[@]}"
ctl wait "$id" --timeout-ms=60000 || fail "job did not complete after the kill"
[[ "$(field "$id" attempts)" == 2 ]] || fail "expected completion on attempt 2"
grep -q "reported success job=$id generation=2 status=ACCEPTED" "$work/w2.log" || fail "w2 did not complete the job"
resumed="$(sed -n 's/.*resumed from step=\([0-9]*\).*/\1/p' "$work/w2.log")"
[[ -n "$resumed" ]] && ((resumed > 0 && resumed >= progress)) ||
  fail "w2 resumed from step '$resumed', expected at least $progress"
[[ "$(field "$id" result)" == "$expected" ]] || fail "digest differs from the uninterrupted run"

echo "PASS: killed at step >= $progress, resumed from step $resumed"
