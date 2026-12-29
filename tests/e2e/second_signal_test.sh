#!/usr/bin/env bash
# Termination signals to a worker (FR-B10): the first lets the running job
# finish; with --isolation=process a second cancels its task, and one more during
# the grace kills it at once. Thread mode ignores further signals.
# Usage: second_signal_test.sh <bin-dir> <fixture task>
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

# Starts worker NAME and waits until it runs a new job, set in $worker and $id.
start() {  # name, flags...
  local name="$1"
  shift
  "$bin/epochflow-worker" --coordinator="$addr" --worker-id="$name" --idle-backoff-ms=20 "$@" \
    2>"$work/$name.log" &
  worker=$!
  pids+=("$worker")
  id="$(ctl submit --payload="$name")"
  # A task has started only once the supervisor says so.
  local expected=" acquired job=$id "
  [[ " $* " == *" --isolation=process "* ]] && expected=" started job=$id "
  for _ in $(seq 200); do
    grep -q "$expected" "$work/$name.log" && return
    sleep 0.05
  done
  fail "worker $name never ran job $id"
}

# Signals the worker and waits for it to log that it received it.
signal() {  # name, how many it must have logged
  kill -TERM "$worker"
  for _ in $(seq 100); do
    [[ "$(grep -c ' signal 15 received' "$work/$1.log")" -ge $2 ]] && return
    sleep 0.05
  done
  fail "worker $1 did not log signal $2"
}

# The worker, which must end by itself within 10 s, exited 0.
exits_cleanly() {
  for _ in $(seq 200); do
    kill -0 "$worker" 2>/dev/null || break
    sleep 0.05
  done
  ! kill -0 "$worker" 2>/dev/null || fail "worker is still running"
  wait "$worker" || fail "worker exited with status $?"
}

alive() {
  sleep 0.3
  kill -0 "$worker" 2>/dev/null || fail "the worker ended: $1"
}

# A stopped and resumed worker goes on waiting for signals.
stop_and_resume() {
  kill -STOP "$worker"
  sleep 0.2
  kill -CONT "$worker"
  alive "after SIGSTOP and SIGCONT"
}

job_is() {  # state
  ctl get "$id" | grep -qx "state=$1" || fail "job $id is not $1"
}

# One signal: the job finishes and is reported.
start one --isolation=process --work-ms=3000
stop_and_resume
signal one 1
exits_cleanly
job_is COMPLETED

# Two: the task is cancelled and the attempt reported.
start two --isolation=process --work-ms=60000
signal two 1
stop_and_resume
signal two 2
exits_cleanly
job_is PENDING
grep -q "reported failure job=$id " "$work/two.log" || fail "the cancel was not reported"

# Drain the queue for the workers below.
"$bin/epochflow-worker" --coordinator="$addr" --worker-id=drain --idle-backoff-ms=20 \
  2>"$work/drain.log" &
drain=$!
pids+=("$drain")
ctl wait "$id" --timeout-ms=20000 || fail "the cancelled job did not complete"
kill -TERM "$drain"
wait "$drain" || fail "drain worker failed"

# A task ignoring SIGTERM: the signal during the grace ends it at once.
ln -s "$fixture" "$work/ignore-sigterm"
start stubborn --isolation=process --task-binary="$work/ignore-sigterm" \
  --task-kill-grace-ms=60000
signal stubborn 1
signal stubborn 2
alive "during the grace"
signal stubborn 3
exits_cleanly
job_is PENDING
ctl get "$id" | grep -qx 'attempts=1' || fail "expected one attempt"

# Thread mode ignores further signals. The job left over goes first.
"$bin/epochflow-worker" --coordinator="$addr" --worker-id=drain2 --idle-backoff-ms=20 \
  2>"$work/drain2.log" &
drain=$!
pids+=("$drain")
ctl wait "$id" --timeout-ms=20000 || fail "the cancelled job did not complete"
kill -TERM "$drain"
wait "$drain" || fail "drain worker failed"
start thread --work-ms=3000
signal thread 1
kill -TERM "$worker"
stop_and_resume
exits_cleanly
job_is COMPLETED

echo "PASS"
