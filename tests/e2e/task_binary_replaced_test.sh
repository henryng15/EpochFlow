#!/usr/bin/env bash
# The task binary of a running worker is replaced by an incompatible one: the
# next job loses one attempt and the worker exits; a restarted worker fails its
# self-check and acquires nothing (ADR 0012).
# Usage: task_binary_replaced_test.sh <bin-dir> <fixture task>
set -euo pipefail

bin="${1:?usage: $0 <bin-dir> <fixture-task>}"
fixture="${2:?}"
work="$(mktemp -d)"
pids=()
cleanup() {
  for pid in "${pids[@]}"; do kill -9 "$pid" 2>/dev/null || true; done
  wait 2>/dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  for f in "$work"/*.log; do echo "--- $f" >&2; tail -n 20 "$f" >&2; done
  exit 1
}

"$bin/epochflow-coordinator" --listen=127.0.0.1:0 --lease-ms=5000 \
  >"$work/coordinator.out" 2>"$work/coordinator.log" &
pids+=($!)
for _ in $(seq 100); do
  grep -q '^listening on ' "$work/coordinator.out" && break
  sleep 0.05
done
addr="$(sed -n 's/^listening on //p' "$work/coordinator.out")"
[[ -n "$addr" ]] || fail "coordinator did not report its address"
ctl() { "$bin/epochflowctl" --coordinator="$addr" "$@"; }

cp "$bin/epochflow-task" "$work/epochflow-task"
start_worker() {  # log name
  "$bin/epochflow-worker" --coordinator="$addr" --worker-id="$1" --isolation=process \
    --task-binary="$work/epochflow-task" --artifact-failure-backoff-ms=100 \
    --idle-backoff-ms=20 2>"$work/$1.log" &
  pids+=($!)
  last_pid=$!
}

# The exit status of a worker that must end by itself.
status_of() {
  for _ in $(seq 200); do
    kill -0 "$1" 2>/dev/null || break
    sleep 0.05
  done
  kill -0 "$1" 2>/dev/null && fail "worker $1 is still running"
  local status=0
  wait "$1" || status=$?
  echo "$status"
}

start_worker w1; w1=$last_pid
id="$(ctl submit --payload=before)"
ctl wait "$id" --timeout-ms=20000 || fail "the first job did not complete"

# Replaced atomically, as an upgrade would. The fixture takes its behaviour
# from the name it is run as.
ln -s "$fixture" "$work/wrong-version"
printf '#!/bin/sh\nexec "%s" "$@"\n' "$work/wrong-version" >"$work/replacement"
chmod +x "$work/replacement"
mv "$work/replacement" "$work/epochflow-task"

id="$(ctl submit --payload=after --max-attempts=3)"
[[ "$(status_of "$w1")" != 0 ]] || fail "worker exited 0 after a worker-local fault"
ctl get "$id" | grep -qx 'state=PENDING' || fail "job was not re-queued"
ctl get "$id" | grep -qx 'attempts=1' || fail "expected exactly one attempt"
grep -q 'reported failure' "$work/w1.log" || fail "no failure report"
[[ "$(grep -c ' acquired job=' "$work/w1.log")" -eq 2 ]] || fail "expected 2 acquires"

start_worker w2; w2=$last_pid
[[ "$(status_of "$w2")" != 0 ]] || fail "restarted worker passed its self-check"
grep -q 'self-check' "$work/w2.log" || fail "no self-check error"
grep -q ' acquired job=' "$work/w2.log" && fail "restarted worker acquired a job"
ctl get "$id" | grep -qx 'attempts=1' || fail "the restarted worker cost an attempt"

echo "PASS"
