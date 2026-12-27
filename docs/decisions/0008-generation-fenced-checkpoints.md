# 0008. Generation-fenced checkpoint metadata

## Status

Accepted (2026-12-27). Proposed the same day; open questions OQ-1 to OQ-7
were decided by the project owner before acceptance.

## Context

A paused or partitioned worker can keep running after its job was reassigned
(ADR 0002). Its checkpoints must not replace or extend the new assignment's
progress. A resumed task re-executes everything after its checkpoint, including
any external operation, so a checkpoint must not let an attempt skip past an
external effect whose outcome is unknown (ADR 0005, 0006, invariants I5, I8).

## Decision

1. **`CommitCheckpoint` is fenced like every other effect:** the job must be
   `RUNNING` with the caller's generation. The job row stays locked until the
   transaction ends.
2. **Checks run in this order, after the lock, each in a new statement:**
   identical row already present -> accepted (idempotent); job owns a `STARTED`
   external operation -> conflict (invariant I13); the newest row was written
   by this generation and `step` does not exceed it -> conflict; otherwise
   commit.
3. **A newer generation supersedes** stored rows with `step` >= the step it
   commits; then only the newest two rows of the job are kept.
4. **`jobs.progress_step` is a high-water mark** that only rises;
   `progress_generation` is the generation that last raised it (ADR 0009).
5. **A save is never fatal**; a load that cannot be done is a retryable failure
   after a backoff, never a silent restart.
6. **The coordinator checks that the blob exists with the stated size** before
   committing (`ABORTED` otherwise; the worker writes it again once).
7. **Assignments carry the references** (newest first, at most two), read in
   the acquire transaction.

## Consequences

- A stale worker can write blobs (collected later) but cannot change what a job
  resumes from.
- The lock-then-new-statement order is required: under `READ COMMITTED` a single
  statement that waited on `BeginExternal`'s row lock would test `operations`
  with its older snapshot and miss the new intent (the same reason as the I5
  fix).
- Checkpoints taken before an external intent stay usable. A resumed attempt
  reaches `BeginExternalOperation` again and gets `IN_DOUBT` or `CONFIRMED`,
  so existing behavior applies unchanged.
- While an intent is unresolved, a job makes no new checkpoint.
- A task with external effects must be able to repeat the code after its
  checkpoint under the same `operation_id`; a checkpoint does not record
  effects.
- The migration's `ADD CONSTRAINT` scans `jobs` under `ACCESS EXCLUSIVE` at
  coordinator startup, acceptable at this project's scale. Upgrade trigger: a
  `jobs` table large enough for that pause to matter; then use `NOT VALID` and
  `VALIDATE` with one transaction per migration.

## Alternatives considered

- **Fencing by lease time** (accept while `lease_until > now()`): depends on
  timing, contradicts ADR 0002 (expiry alone does not end an assignment), and
  still admits a stale writer whose successor holds a live lease.
- **No fencing, highest step wins:** a stale worker ahead of its replacement
  would replace the replacement's progress.
- **Last write wins per job:** lets a slow old request regress progress.
- **Checkpoint refs fetched by a separate RPC:** one more round trip and a
  second fencing check, for data known at acquire time.
- **Recording external results inside the checkpoint:** duplicates the
  operations table and can disagree with it.

## References

- [Phase A architecture](../../_bmad-output/planning-artifacts/phase-a/architecture.md)
- [ADR 0002](0002-job-state-model-and-fencing-rules.md), [ADR 0005](0005-idempotent-operations-and-unknown-outcomes.md), [ADR 0006](0006-operation-level-reconciliation.md)
