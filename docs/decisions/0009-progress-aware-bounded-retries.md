# 0009. Progress-aware bounded retries

## Status

Accepted (2026-12-27). Proposed the same day; open questions OQ-1 to OQ-7
were decided by the project owner before acceptance.

Implemented in both stores (migration `0006_stall_limit.sql`) and exposed as
`SubmitJobRequest.stall_limit` and `epochflowctl submit --stall-limit`. Only
`task=train` with `checkpoint_every > 0` commits checkpoints, so for every other
task each interrupted attempt counts as stalled.

## Context

`max_attempts` counts every assignment. With checkpoints, a long job can
advance on each attempt and still be failed because it was interrupted several
times. A larger `max_attempts` alone also gives a job that crashes at the same
point every time many useless retries.

## Decision

1. Each job has an optional **`stall_limit`** (NULL means `max_attempts`) and a
   counter **`stalled_attempts`**.
2. When an attempt ends by failure or lease expiry, the counter becomes 0 if
   that generation raised `progress_step`, and otherwise increases by 1.
3. The job is re-queued only if the failure is retryable, `attempts <
   max_attempts`, **and** `stalled_attempts < stall_limit`.
4. A job that is not re-queued ends `FAILED`, or `UNKNOWN` if it owns a
   `STARTED` external operation (invariant I5).
5. When the stall limit ends a job that still has attempts, `error` says so
   (`...; stall limit reached, attempts without progress: N`). Duplicate final
   failures are recognized by exact text, so the duplicate check rebuilds that
   note from the terminal row's counters.

## Consequences

- With the default, `stalled_attempts <= attempts`, so the stall condition can
  only hold when `attempts >= max_attempts`: behavior is exactly as before.
- Authors opt in with a larger `max_attempts` and a small `stall_limit`.
- Total attempts stay bounded by `max_attempts` (invariant I12).
- Recomputation after falling back to an older checkpoint does not count as
  progress until it passes the high-water mark.
- A task that commits tiny progress forever is still stopped by `max_attempts`.
- Progress is what the task reports through accepted checkpoints; a job without
  checkpoints never resets the counter.
- The migration's `ADD CONSTRAINT` scans `jobs` under `ACCESS EXCLUSIVE` at
  coordinator startup, acceptable at this project's scale. Upgrade trigger: a
  `jobs` table large enough for that pause to matter; then use `NOT VALID` and
  `VALIDATE` with one transaction per migration.

## Alternatives considered

- **Unbounded retry while progress is made** (no hard cap): a task whose
  progress is always lost or trivially small would run forever.
- **Reset `attempts` on progress:** loses the history, breaks the checker's
  generation and attempt accounting, and removes the hard bound.
- **Only raise `max_attempts`:** no code change, but slow detection of a
  deterministic crash.
- **Time-based retry budget:** depends on host speed and is harder to test.

## References

- [Phase A architecture](../../_bmad-output/planning-artifacts/phase-a/architecture.md)
- [ADR 0002](0002-job-state-model-and-fencing-rules.md), [ADR 0008](0008-generation-fenced-checkpoints.md)
