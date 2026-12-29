#!/usr/bin/env bash
# End-to-end smoke test with real processes:
#   1. a coordinator and two workers complete a batch of jobs;
#   2. workers stop gracefully on SIGTERM;
#   3. a worker killed with SIGKILL mid-job loses its lease, and another worker
#      completes the job on attempt 2.
# With --isolation=process the tasks must run in task processes, and it also
# checks the startup refusals and the second termination signal.
# Usage: smoke_test.sh <directory containing the EpochFlow binaries> [worker flags]
set -euo pipefail

bin="${1:?usage: smoke_test.sh <bin-dir> [worker flags]}"
shift
flags=("$@")
process=0
[[ " ${flags[*]} " == *" --isolation=process "* ]] && process=1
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

# Coordinator on a free port with a short lease so recovery is quick.
"$bin/epochflow-coordinator" --listen=127.0.0.1:0 --lease-ms=1000 --reclaim-interval-ms=100 \
  >"$work/coordinator.out" 2>"$work/coordinator.log" &
pids+=($!)
for _ in $(seq 100); do
  grep -q '^listening on ' "$work/coordinator.out" && break
  sleep 0.05
done
addr="$(sed -n 's/^listening on //p' "$work/coordinator.out")"
[[ -n "$addr" ]] || fail "coordinator did not report its address"
ctl() { "$bin/epochflowctl" --coordinator="$addr" "$@"; }

start_worker() {  # name, work-ms
  "$bin/epochflow-worker" --coordinator="$addr" --worker-id="$1" --work-ms="$2" \
    --idle-backoff-ms=20 "${flags[@]}" 2>"$work/$1.log" &
  pids+=($!)
  last_pid=$!
}

# 1. Batch through two workers.
start_worker w1 20; w1=$last_pid
start_worker w2 20; w2=$last_pid
mapfile -t ids < <(ctl submit --payload=hello --count=10)
[[ ${#ids[@]} -eq 10 ]] || fail "expected 10 job ids, got ${#ids[@]}"
ctl wait "${ids[@]}" --timeout-ms=20000 || fail "batch did not complete"
ctl get "${ids[0]}" | grep -qx 'result=processed:hello' || fail "unexpected result"

# A limit that does not fit in int is a usage error, never silently truncated.
for flag in --max-attempts=4294967297 --stall-limit=4294967297 --stall-limit=-4294967295; do
  status=0
  ctl submit --payload=x "$flag" >/dev/null 2>&1 || status=$?
  [[ $status -eq 2 ]] || fail "submit $flag exited $status, expected 2"
done

if (( process )); then
  grep -q ' task pid=[0-9]* started job=' "$work/w1.log" "$work/w2.log" ||
    fail "no job ran in a task process"
fi

# 2. Graceful shutdown.
kill -TERM "$w1" "$w2"
wait "$w1" || fail "worker w1 exited with an error after SIGTERM"
wait "$w2" || fail "worker w2 exited with an error after SIGTERM"

# 3. Crash mid-job and recover.
start_worker slow 10000; slow=$last_pid
id="$(ctl submit --payload=crash-me)"
for _ in $(seq 200); do
  ctl get "$id" | grep -qx 'state=RUNNING' && break
  sleep 0.05
done
ctl get "$id" | grep -qx 'worker_id=slow' || fail "slow worker never acquired the job"
if (( process )); then
  for _ in $(seq 100); do
    grep -q ' started job=' "$work/slow.log" && break
    sleep 0.05
  done
  task="$(sed -n 's/.* task pid=\([0-9]*\) started job=.*/\1/p' "$work/slow.log")"
  [[ -n "$task" ]] || fail "slow worker started no task process"
fi
{ kill -9 "$slow" && wait "$slow"; } 2>/dev/null || true
if (( process )); then
  # The task dies with its worker (I18).
  for _ in $(seq 100); do
    kill -0 "$task" 2>/dev/null || break
    sleep 0.05
  done
  ! kill -0 "$task" 2>/dev/null || fail "task $task outlived its worker"
fi
start_worker rescuer 20
ctl wait "$id" --timeout-ms=20000 || fail "crashed job was not recovered"
ctl get "$id" | grep -qx 'attempts=2' || fail "expected recovery on attempt 2"
ctl get "$id" | grep -qx 'generation=2' || fail "expected generation 2"
grep -q 'reclaimed' "$work/coordinator.log" || fail "coordinator did not log a reclaim"

if (( process )); then
  kill -TERM "$last_pid"
  wait "$last_pid" || fail "rescuer exited with an error after SIGTERM"

  # 4. A task flag without process isolation, or a failed self-check: the
  # worker exits non-zero and acquires nothing.
  id="$(ctl submit --payload=untouched)"
  refused() {  # expected status, worker flags
    local expected="$1" status=0
    shift
    timeout 10 "$bin/epochflow-worker" --coordinator="$addr" --worker-id=refused "$@" \
      2>>"$work/refused.log" || status=$?
    [[ $status -eq $expected ]] || fail "worker $* exited $status, expected $expected"
  }
  refused 2 --task-binary="$bin/epochflow-task"
  refused 2 --isolation=thread --task-kill-grace-ms=10
  refused 2 --task-reap-timeout-ms=1000
  refused 2 --task-timeout-ms=1000
  refused 2 --task-memory-mb=512
  refused 2 --fault=worker-crash-after-effect
  refused 2 --isolation=process --task-timeout-ms=-1
  refused 2 --isolation=process --task-memory-mb=255
  grep -q 'task-memory-mb must be 0 (no limit) or between 256 and' "$work/refused.log" ||
    fail "the memory minimum was not named"
  refused 2 --isolation=container
  refused 2 --isolation=process --task-reap-timeout-ms=0
  refused 1 --isolation=process --task-binary="$work/missing"
  refused 1 --isolation=process --task-binary=/bin/true
  refused 2 --isolation=process --task-kill-grace-ms=3000000000
  grep -q 'task-kill-grace-ms must be between 0 and 2147483647' "$work/refused.log" ||
    fail "the valid range was not named"
  ctl get "$id" | grep -qx 'attempts=0' || fail "a refused worker acquired a job"

  # 5. The first signal lets the job finish; the second cancels it.
  start_worker w3 60000; w3=$last_pid
  for _ in $(seq 200); do
    grep -q ' started job=' "$work/w3.log" && break
    sleep 0.05
  done
  kill -TERM "$w3"
  sleep 0.5
  kill -0 "$w3" 2>/dev/null || fail "one signal ended the running job"
  kill -TERM "$w3"
  wait "$w3" || fail "worker w3 exited with an error after the second signal"
  ctl get "$id" | grep -qx 'state=PENDING' || fail "the cancelled job was not re-queued"
  grep -q "reported failure job=$id " "$work/w3.log" || fail "the cancel was not reported"
fi

echo "PASS"
