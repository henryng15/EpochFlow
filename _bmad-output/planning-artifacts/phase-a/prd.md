---
title: "Phase A: checkpointing and resumable execution"
type: prd
status: draft (proposed, awaiting user review)
created: 2026-12-27
companions: [architecture.md, epics.md, ../../../docs/benchmarks/phase-a/methodology.md, ../../../docs/decisions/0007-content-addressed-artifact-store.md, ../../../docs/decisions/0008-generation-fenced-checkpoints.md, ../../../docs/decisions/0009-progress-aware-bounded-retries.md]
---

# PRD: Phase A, checkpointing and resumable execution

No performance number in this document is a measurement. Numbers are targets or pre-registered acceptance criteria.

## Problem

When a worker crashes, hangs, or loses its lease, EpochFlow reassigns the job and runs it again from the start. For a long job this has two costs:

1. All work done before the failure is computed again.
2. A job that is interrupted more often than it can finish uses up `max_attempts` and ends `FAILED`, however far each attempt got.

## Goals

| ID | Goal |
| --- | --- |
| G1 | A job that opts in resumes from its latest valid checkpoint on any replacement worker that can reach the artifact directory. |
| G2 | Resuming never weakens fencing, external-operation guarantees (invariants I5, I8), or result correctness. |
| G3 | Jobs that make progress are not failed only because they were interrupted several times; retries stay bounded. |
| G4 | The cost and benefit of checkpointing are measured by a method fixed before the data. |

## Non-goals

| Non-goal | Upgrade trigger |
| --- | --- |
| Distributed or replicated artifact storage, object storage | A replacement worker must run on a host that cannot mount the artifact directory, or loss of that one disk becomes unacceptable |
| Asynchronous or incremental checkpointing | Measured checkpoint overhead misses NFR-A2 at an interval the workload needs, and the time is shown to be in the blocking save |
| Compression, encryption, or delta encoding of checkpoints | Measured artifact disk use or write time limits a real workload |
| Checkpointing arbitrary process memory (CRIU-style) | A task that cannot serialize its own state must be supported |
| Cross-architecture portability of checkpoints | Workers of different CPU architectures share a deployment |
| More than one coordinator committing checkpoints or collecting garbage | A second coordinator process with an artifact directory is needed against one schema |
| Resuming a job after it is terminal or `UNKNOWN` | Operators need to resume a reconciled job |
| Process isolation and enforced cancellation | Phase B |

## Users

| Persona | Needs |
| --- | --- |
| Job author: writes a task handler and submits jobs | A per-job opt-in, a small save/load contract, and a resumed result identical to an uninterrupted one |
| Operator: runs the coordinator, workers, and database | To see where a job resumed from, why a checkpoint was rejected, how much disk artifacts use, and to trust that corrupt or missing data is never used |

## Functional requirements

| ID | Requirement |
| --- | --- |
| FR-A1 | Checkpointing is optional per job (`checkpoint_every` in the payload; absent or 0 = off, the default). A job without it behaves as before Phase A. |
| FR-A2 | Checkpoint bytes are stored in a content-addressed (SHA-256) directory shared by the workers and the coordinator, and are durable before any database row refers to them. |
| FR-A3 | A checkpoint is committed only by the job's current assignment (generation fencing). Duplicate commits are idempotent; a non-increasing step within one generation is rejected. |
| FR-A4 | An assignment carries up to two checkpoint references of the job, newest first. |
| FR-A5 | A worker verifies size, digest, and header before using a checkpoint, falls back to the older one, and starts from the beginning only if none is valid. It logs which it did. |
| FR-A6 | A job with checkpoint refs that the worker cannot load (no `--blob-dir`, unusable directory), or a runtime `EIO`/`EACCES` while loading, fails retryably after a backoff; it never starts from the beginning silently. A job with no refs on a worker without `--blob-dir` runs without saving and logs a warning. A worker whose `--blob-dir` is set but unusable (no marker, unwritable) exits non-zero at startup. A failed save is skipped, logged, and counted; the job continues. |
| FR-A7 | A job may set `stall_limit`: the number of consecutive attempts without progress after which it is not retried. `max_attempts` remains the hard cap. The default behaves exactly as today. |
| FR-A8 | A deterministic training-like task (`task=train`) produces a result digest that is identical whether or not it was interrupted and resumed, for the same build and CPU architecture. |
| FR-A9 | No checkpoint is accepted while the job has an unresolved (`STARTED`) external operation. |
| FR-A10 | The coordinator removes artifacts that no checkpoint row references and are older than a grace period (default 2 min, floor 30 s), and removes checkpoint rows of terminal jobs. Referenced artifacts are never removed. |
| FR-A15 | A coordinator with `--blob-dir` must hold a PostgreSQL session advisory lock and refuses to start without it, so only one coordinator per schema commits checkpoints and collects garbage. The artifact directory's marker holds a store identity (PostgreSQL `system_identifier` and schema name), and the coordinator refuses a marker with another identity. |
| FR-A16 | `Put` refuses a write that would leave less than a configured free-space reserve, and treats it like a full disk. |
| FR-A11 | Logs record checkpoint saved, rejected (with reason), resumed-from step, invalid checkpoint (with reason), start from scratch, and garbage-collection counts. `GetJob` shows progress and stall counters. |
| FR-A12 | The SQL invariant checker covers the new invariants; fault-injection tests cover crash, stale generation, duplicate, corruption, missing blob, GC race, and lease expiry. |

## Non-functional requirements

All thresholds are targets, evaluated by the [methodology](../../../docs/benchmarks/phase-a/methodology.md).

| ID | Area | Target | Criterion |
| --- | --- | --- | --- |
| NFR-A1 | No cost without opt-in | Echo-job capacity, Phase A build / pre-Phase-A build, paired median >= 0.95 | AC-A2 |
| NFR-A2 | Checkpoint overhead | With 64 MiB state and an interval of about 5 s of compute, job run time / run time with checkpointing off <= 1.10 | AC-A3 |
| NFR-A3 | Recovery efficiency | Recomputed steps <= `checkpoint_every` for every kill when the newest checkpoint is valid; p95 load-and-verify time, warm page cache, <= 1 s at 64 MiB | AC-A4, AC-A5 |
| NFR-A4 | Goodput under chaos | With the pre-registered SIGKILL schedule and the default `stall_limit` in both arms, median (steps of completed jobs / executed steps) >= 0.8 with checkpointing and at least 1.5 times the value without it | AC-A6 |
| NFR-A5 | Correctness under faults | 100% of completed jobs match the uninterrupted reference digest; 0 invariant violations; 0 duplicate effects (blocking) | AC-A7 |
| NFR-A6 | Durability | 0 committed checkpoint references to a missing or invalid artifact after any process kill, excluding deliberately injected damage (blocking) | AC-A8 |
| NFR-A7 | Resource bounds | At most 2 checkpoint rows per job; worker peak RSS <= 2 x state size + 100 MiB; artifact bytes <= referenced bytes + bytes written during the last grace period and GC interval; free space never driven below the reserve by one writer | AC-A9 |

## Constraints

- One host or one shared local-semantics filesystem: `rename` must be atomic and `fdatasync` must be honest.
- The artifact directory should be on a filesystem separate from PostgreSQL's: a full disk that holds the WAL makes PostgreSQL PANIC. The Compose demo puts both on one Docker disk and relies on the reserve.
- PostgreSQL remains the only source of truth for which checkpoint exists.
- Saving is synchronous on the task thread.
- SHA-256 comes from OpenSSL libcrypto (approved).
- External-operation behavior of ADR 0005/0006 is unchanged.
- Depends on the in-flight I5 fix (terminal failure of a job with a `STARTED` external operation ends `UNKNOWN`), which must merge first.
- AGENTS.md: test first, small commits, documentation in the same change.

## Risks

| Risk | Effect | Mitigation |
| --- | --- | --- |
| Disk fills with superseded checkpoints during the grace period | Saves fail; on a shared disk PostgreSQL can stop | Short default grace, free-space reserve, separate filesystem, saves that fail do not fail the job |
| GC deletes a blob whose commit is still unresolved (ambiguous `COMMIT`, coordinator crash) | Dangling reference; resume falls back | Grace as a safety margin, enforced floor; verification on load |
| A worker that cannot load re-acquires the same job and spends its attempts | Job fails | Startup validation; backoff before the report and before the next acquire |
| Large synchronous saves dominate run time | NFR-A2 missed | Report the overhead curve; trigger for asynchronous saving |
| Volume not mounted or wrong directory | Silent recomputation or lost checkpoints | Marker with store identity (checked by the coordinator), worker startup check, coordinator checks the blob at commit, FR-A6 |
| Old worker receives `task=train` | It runs the echo fallback and reports success without training | Upgrade all workers before submitting `train` jobs (documented) |
| Two database schemas pointed at one artifact directory | GC of one would remove the other's blobs | Store identity in the marker; the coordinator refuses a mismatch (FR-A15). Two databases of one cluster with the same schema name share an identity |
| Floating-point differences between builds | Resumed digest differs | `-ffp-contract=off`, no fast-math, reference computed by the same binary |

## Success metrics

Phase A is done when the blocking criteria AC-A1, AC-A7, AC-A8, AC-A10, and AC-A11 pass, every other criterion is reported as met or not met with its data, and the docs, invariants, and ADRs 0007-0009 are current.

## Open questions

All resolved.

| ID | Question | Decision |
| --- | --- | --- |
| OQ-1 | Only one coordinator may run GC. Accept, and how enforced? | **Decided 2026-12-27:** one coordinator, enforced: with `--blob-dir` it takes a PostgreSQL session advisory lock and refuses to start without it. The in-process gate stays. |
| OQ-2 | GC grace period? | **Decided 2026-12-27:** default 2 min, floor 30 s (lower only with a test-only flag); a safety margin for ambiguous commits. Plus a free-space reserve in `Put`. |
| OQ-3 | Is a shared directory on one host enough? | **Decided 2026-12-27:** yes; the marker holds the store identity, checked by the coordinator. |
| OQ-4 | A save fails: fail the attempt or continue? | **Decided 2026-12-27:** skip, log, count, continue. Startup validation and load-failure rules as in FR-A6. |
| OQ-5 | Default `stall_limit`? | **Decided 2026-12-27:** `max_attempts` (no behavior change). |
| OQ-6 | How many checkpoints per job? | **Decided 2026-12-27:** two. |
| OQ-7 | Accept the NFR thresholds? | **Decided 2026-12-27:** yes; frozen once the methodology fixes are in. |
