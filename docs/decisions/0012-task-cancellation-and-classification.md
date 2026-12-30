# 0012. Task cancellation, escalation, limits, and failure classification

## Status

Accepted (2026-12-28) and implemented. Proposed 2026-12-27, amended after Phase
A was built.
Code: `src/worker/supervisor.cpp` (`Watch`,
`KillAndDrain`, `Classify`), `src/client/coordinator_client.cpp` (renewal
deadline).

## Context

A separate process can be killed, but killing it between an external call and
its confirmation turns a known charge into an unknown one. Each way a task can
end needs exactly one job outcome.

## Decision

1. Cancellation (lease lost, timeout, second worker signal): `SIGTERM` to the
   group, a 1 s grace, then `SIGKILL`. The task turns `SIGTERM` into the stop
   token its handler already honours.
2. After cancellation no new fenced request is forwarded except
   `ConfirmExternal`, and `CommitCheckpoint` unless the cause is lease loss.
   Under a timeout or shutdown the lease is still held, so refusing a commit
   whose blob is already written would lose valid progress and count a stalled
   attempt (I12); the coordinator still fences it (I9).
3. After lease loss nothing is reported; recovery is reclaim plus the I5 rule.
   In process mode the `RenewLease` deadline is clamped to lease/3, so loss is
   observed before the job can be reassigned.
4. With an open external intent, every end other than lease loss is `UNKNOWN`,
   a failed result included. Otherwise an end without a result is a retryable
   failure naming the cause, reported at once. A result already received
   counts, except that after a timeout or shutdown a failed result takes that
   cause as its reason and keeps its `retryable` flag. A failed result also
   keeps its backoff (clamped, ADR 0011), so "at once" applies only to ends
   without a result.
5. A worker-local fault (spawn or exec failure, `EMFILE`/`EAGAIN`, missing or
   bad `Hello`, wrong version, `Hello` timeout, `prlimit` failure) is one
   retryable failure after a backoff (`--artifact-failure-backoff-ms`); the
   worker then exits non-zero.
6. Core dumps are off. Optional wall-clock timeout and `RLIMIT_AS`; both off by
   default. An allocation failure under `RLIMIT_AS` is not reported as an OOM
   kill, since it cannot be told apart from other aborts.

Amended 2026-12-28: a cancel that arrives while `TaskStart` is not yet queued kills the
group with `SIGKILL` at once. No task work has started, and the task holds
`SIGTERM` back until `TaskStart`, so a grace would only delay.

## Consequences

- While the worker runs, stale code is dead at most grace after the job can be
  reassigned, plus up to two proxied-RPC timeouts when calls are in flight.
- A renewal slower than lease/3 counts as a lost lease in process mode.
- A broken worker spends one attempt, not every job's; it needs a restart.
- Limits are off by default, and descendants that leave the group or outlive a
  killed worker are not contained; cgroups are the upgrade path.
- Retries stay bounded by `max_attempts` and `stall_limit`, but failures now
  arrive quickly, so transient causes can use them up.
- No change to job states, transitions, or the coordinator.

## Alternatives considered

- **Keep the worker running after a worker-local fault:** it would fail every
  job it acquires. A circuit breaker on consecutive abnormal ends is the
  upgrade trigger for faults that look like task crashes.
- **Reject `--rpc-timeout-ms >= lease/3` at startup instead of clamping:** the
  worker learns the lease only with an assignment.
- **Immediate `SIGKILL`:** simplest and fastest; turns more in-flight charges
  into `UNKNOWN`.
- **Report `UNKNOWN` or `FAILED` after lease loss:** the generation is stale;
  the coordinator would reject it.
- **Retry a crash with an open intent and let the next attempt find it:** same
  end state, one wasted attempt, and a window where the job looks retryable.
- **cgroup memory limit for a true OOM signal:** accurate, needs delegation.
  Trigger: operators need to tell limit kills from crashes, or resident memory
  must be bounded.

## References

- [Phase B architecture](../../_bmad-output/planning-artifacts/phase-b/architecture.md)
- [ADR 0002](0002-job-state-model-and-fencing-rules.md), [ADR 0005](0005-idempotent-operations-and-unknown-outcomes.md), [ADR 0009](0009-progress-aware-bounded-retries.md)
