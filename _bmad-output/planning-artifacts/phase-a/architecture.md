---
title: "Phase A architecture: checkpointing and resumable execution"
type: arch-epic
status: draft (proposed, awaiting user review)
created: 2026-12-27
sources: [prd.md]
---

# Phase A architecture

## Purpose

How EpochFlow will save task progress, resume it on a replacement worker, and
keep its existing guarantees. Requirements are in [prd.md](prd.md); decisions in
ADRs [0007](../../../docs/decisions/0007-content-addressed-artifact-store.md),
[0008](../../../docs/decisions/0008-generation-fenced-checkpoints.md),
[0009](../../../docs/decisions/0009-progress-aware-bounded-retries.md).
Everything here is planned; nothing is implemented.

## Context and terminology

- **Blob:** an immutable file named by the SHA-256 of its bytes.
- **Checkpoint:** a row `(job_id, step, generation, digest, size_bytes)`
  referring to a blob that holds a task's serialized state after `step`.
- **Progress high-water mark:** the largest step ever committed for a job.
- **Stalled attempt:** an attempt that ended without raising it.

## Design

### Components

| Component | Change | Responsibility |
| --- | --- | --- |
| `FsBlobStore` (`src/blob/`) | new | Initialize, Put (hashes, checks the free-space reserve), Read and verify, Stat, list, delete |
| Store identity and coordinator lock (`src/store/`) | new | Identity from `pg_control_system()`, `current_database()` and `current_schema()`; session advisory lock |
| `JobStore` (both stores) | modified | Fenced checkpoint commit, refs on acquire, stall accounting, GC queries |
| `CoordinatorService` | modified | `CommitCheckpoint`; blob existence check |
| `Worker` and `JobFailed` (`src/worker/worker.*`) | modified | New `JobFailed::backoff`: wait before the report and before the next acquire |
| `BlobGc` (`src/coordinator/`) | new | Thread: prune terminal rows, delete unreferenced old blobs |
| `WorkSource`, client | modified | `CommitCheckpoint` |
| `train` task (`src/worker/train.*`) | new | Deterministic workload, state codec, save and resume |

### Data flow: normal execution

1. `AcquireJob`: no checkpoints yet.
2. The task computes steps. After step `k`, if `checkpoint_every > 0`,
   `k % checkpoint_every == 0`, `k < steps`, and the lease is not lost:
   serialize -> SHA-256 -> `Put` -> `CommitCheckpoint(job, generation, k,
   digest, size)`.
3. The coordinator takes the GC gate (shared), checks the blob's size on disk,
   calls the store, releases the gate after the store transaction ends.
4. The task continues, and reports the result as today.

A save is never fatal: each skipped save is logged and counted (the count is
logged when the attempt ends). On the outcomes of step 2:

| Outcome | Worker action |
| --- | --- |
| Accepted | Continue |
| Stale or not found | Stop the task; the assignment is gone |
| Conflict (unresolved external operation, or non-increasing step) | Log, continue without this checkpoint |
| Blob missing (`ABORTED`) | `Put` again, commit once more; then log and continue |
| `Put` error (disk full, reserve reached, I/O error) | Log, continue |
| Transport error | Retry up to the report retry count (idempotent); then log and continue |
| Coordinator has no artifact store (`UNIMPLEMENTED`) | Log, continue |

### Data flow: crash and resume

1. The worker dies; the lease expires; the reclaimer re-queues the job and
   updates `stalled_attempts`.
2. Another worker acquires generation `g+1`. The assignment carries up to two
   refs, newest first.
3. A job with refs on a worker without `--blob-dir`, or whose directory no
   longer opens: back off, then retryable `JobFailed` (see startup and backoff
   below). A job with no refs runs; without `--blob-dir` it logs a warning and
   does not save.
4. For each ref: read; check size, digest, header (magic, version, task
   parameters, step). Missing file or any mismatch: log, try the next. Any
   other I/O error (for example `EIO`, `EACCES`): back off, then retryable
   `JobFailed`, since the data may be fine.
5. Resume after the loaded step, or start from step 0 if none is valid, and log
   which.

### Worker startup and backoff

With `--blob-dir`, a worker checks before its first acquire that the marker
exists and that it can create and remove a temporary file in `tmp/`, and exits
non-zero otherwise. It does not check the store identity.

`JobFailed` gains one field, `backoff` (default zero). The handler sets it to
`--artifact-failure-backoff-ms` for a load failure; `Worker` does the waiting:

1. Before `keeper.Stop()`, so the lease is still renewed, it waits `backoff`,
   then reports.
2. After the report, it waits `backoff` again before its next acquire.

Both waits end early on lease loss or a stop request. The second wait is what
lets another worker take the job: `Acquire` returns the lowest `job_id`, and
`Worker::Run` has no pause after a job today. If every other worker stays busy,
the same worker can take the job again; the retry limits bound that. Phase B
reuses the field in both isolation modes and for spawn failures.

The result string must not mention resumption, so that it is identical to an
uninterrupted run; resume facts go to the log.

### Data flow: stale writer

`w1` (generation 1) pauses; the job is reclaimed; `w2` (generation 2) resumes
and commits. `w1` wakes and commits step `k`: the fenced lock matches no row,
the answer is `FAILED_PRECONDITION`, nothing changes. `w1`'s blob is
unreferenced and collected later. If `w1` wakes before reclaim, it is still the
current assignment and its commit is valid (ADR 0002).

### Data flow: garbage collection

Every `--blob-gc-interval-ms`:

1. Check the lock session; without the lock the cycle does nothing.
2. Delete checkpoint rows of `COMPLETED` and `FAILED` jobs. `UNKNOWN` jobs keep
   theirs until reconciled.
3. Without the gate, list blobs and `put-*` files in `tmp/` whose mtime is older
   than `--blob-gc-grace-ms`, keeping each one's inode and mtime.
4. Take the gate (exclusive; give up on blobs after 10 s). Query the distinct
   referenced digests on a pool connection (`statement_timeout` 5 s). Require the
   same lock session as in step 1. Unlink each unreferenced candidate whose
   inode and mtime are unchanged, checking the session again every 32 unlinks,
   for at most 1 s; the rest wait for the next cycle. Release.
5. Check the session again and delete the old `tmp/` files.

The query runs after the gate is taken. A commit that finished before is in the
result; a commit that starts after will stat the disk after the unlink, get
`ABORTED`, and the worker writes the blob again. `Put` does not take the gate:
if a re-put races with an unlink of the same digest, the same `ABORTED` path
covers it. The gate is a reader/writer lock that prefers the writer, so a steady
stream of commits cannot keep the collector out.

*Amended 2026-12-27 during implementation:* the reference query was to run on the
connection that holds the advisory lock. It runs on a pool connection between two
checks that the same session holds the lock, which is equivalent: the store
keeps its queries, and a session lost and retaken meanwhile has another number.
Also new: the inode and mtime comparison (was "stat again and unlink if still
old"), the writer-preferring gate and its 10 s bound, the session checks during
the unlinks, and the 1 s cap on unlinking.

### Single coordinator and store identity

With `--dsn` and `--blob-dir`, the coordinator takes
`pg_try_advisory_lock(<artifact class>, hashtext(current_schema()))` on a
dedicated connection outside the pool, with a class different from the
migration lock, and exits non-zero if it is not granted. Holding the lock, it
builds the store identity from `system_identifier` (`pg_control_system()`),
`current_database()` and `current_schema()`. On first start it writes that into the marker of an empty
directory; on later starts it compares and refuses to start on a mismatch. If
the lock session is lost, the coordinator stops GC and answers
`CommitCheckpoint` with `UNAVAILABLE` until it holds the lock again.
Coordinators without `--blob-dir` need no lock and never commit or collect.
Without `--dsn` the identity is random per process, so the in-memory mode needs
an empty directory.

Residual risks of this identity:

- A worker pointed at another coordinator's correctly marked directory is not
  detected. Its commits get `ABORTED` because this coordinator cannot see the
  blob, and loads verify digests, so results cannot be corrupted: checkpoints
  are only wasted or skipped.
- A physical copy of a cluster (a restored base backup or replica promoted
  elsewhere) keeps the same `system_identifier`, database and schema, so a
  copy pointed at the original's directory is not detected. GC of one could
  then delete the other's blobs (recomputation, not wrong results).

The gate stays in process. Moving it into PostgreSQL (advisory lock shared by
commits, exclusive for GC) was rejected: commits waiting on it would hold pool
connections and could starve `RenewLease`.

### Grace period and free space

The grace period is a safety margin, not only a liveness setting. The gate is
released when the store call returns or throws, but after an unknown `COMMIT`
outcome, or a coordinator crash during commit, the database backend can still
commit after that, or after a restarted coordinator's first reference query.
The blob is protected only by being younger than the grace. Default 120 s,
floor 30 s; a lower value is rejected unless
`--test-only-allow-short-gc-grace` is given. A commit delayed beyond the grace
can still leave a dangling reference, which verification on load catches.

`Put` checks `statvfs` and fails like `ENOSPC` if the free space left after the
write would be below `--blob-reserve-bytes`. Concurrent writers check
independently, so the reserve must also cover their combined size. Put the
artifact directory on a filesystem separate from PostgreSQL: in the Compose
demo both share one Docker disk, and filling it would make PostgreSQL PANIC on
WAL `ENOSPC`.

### Data model (proposed DDL, not yet a migration)

`0005_checkpoints.sql`:

```sql
ALTER TABLE jobs
    ADD COLUMN progress_step       BIGINT,
    ADD COLUMN progress_generation BIGINT,
    ADD CONSTRAINT progress_valid CHECK (
        (progress_step IS NULL) = (progress_generation IS NULL)
        AND progress_step >= 1 AND progress_generation >= 1);

CREATE TABLE checkpoints (
    job_id     BIGINT      NOT NULL REFERENCES jobs (job_id),
    step       BIGINT      NOT NULL CHECK (step >= 1),
    generation BIGINT      NOT NULL,
    digest     BYTEA       NOT NULL CHECK (octet_length(digest) = 32),
    size_bytes BIGINT      NOT NULL CHECK (size_bytes > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (job_id, step),
    FOREIGN KEY (job_id, generation) REFERENCES job_attempts (job_id, generation)
);
```

`0006_stall_limit.sql`:

```sql
ALTER TABLE jobs
    -- NULL means max_attempts.
    ADD COLUMN stall_limit      INTEGER,
    ADD COLUMN stalled_attempts INTEGER NOT NULL DEFAULT 0,
    ADD CONSTRAINT stall_valid CHECK (
        stall_limit >= 1
        AND stalled_attempts >= 0 AND stalled_attempts <= attempts);
```

`stall_limit` is nullable because a column default cannot refer to
`max_attempts`; existing rows need no backfill.

`MigrateDatabase` is unchanged: all pending files apply in one transaction, all
or nothing.

### Upgrade order and rollback

1. Merge and deploy the I5 fix.
2. Restart the coordinator with the new binary; it migrates at startup. A still
   running old coordinator keeps working, without stall accounting or
   checkpoint refs, until it is restarted. Restart every coordinator before
   submitting `train` jobs.
3. Upgrade all workers, then submit `task=train`. An old worker runs the echo
   fallback for it and reports success.

Migrations are forward-only. `PgJobStore` refuses to start unless the schema is
at its own latest version, so an old binary cannot be restarted on the migrated
schema. Rollback means restoring a database backup taken before the upgrade, or
fixing forward.

### Store transactions

**CommitCheckpoint**, one transaction:

1. `SELECT ... FROM jobs WHERE job_id = $1 AND generation = $2 AND state =
   'RUNNING' FOR UPDATE`. No row: `kNotFound` or `kStale`.
2. An identical row (step, generation, digest, size): `kAccepted`.
3. A `STARTED` `EXTERNAL` operation with this `job_id`: `kConflict`.
4. Newest row has this generation and `step <=` its step: `kConflict`.
5. Delete rows with `step >= $step`; insert; delete all but the newest two.
6. Raise `progress_step` and set `progress_generation` only if `$step` is
   higher than the current mark.

Steps 2 to 4 are separate statements after the lock (see ADR 0008).

**Fail and ReclaimExpired** extend the two-statement form of the I5 fix. In one
`UPDATE`, every `SET` expression sees the old row, so the `state` expression
repeats the counter expression instead of reading the new column:

```sql
-- new_stalled, written out wherever it is needed:
CASE WHEN progress_generation IS NOT DISTINCT FROM generation
     THEN 0 ELSE stalled_attempts + 1 END
```

`progress_generation IS NULL` never equals a generation, so it takes the `ELSE`
branch.

```text
requeue = retryable and attempts < max_attempts
          and new_stalled < coalesce(stall_limit, max_attempts)
state   = PENDING if requeue,
          else UNKNOWN if a STARTED external operation exists,
          else FAILED
```

(`retryable` is true for reclaim.) *Amended 2026-12-27 during implementation:* a stall termination appends `; stall limit reached, attempts without progress: N` to `error` (before any I5 suffix), and the duplicate check rebuilds that note from the stored counters, so a retried final `Fail` is still `kAccepted`; operators otherwise saw "no attempts left" with attempts remaining. Original text: a stall termination does not change `error`
beyond the existing rules: the I5 fix recognizes a duplicate final `Fail` by
exact comparison (`error == reason`, or `reason` plus the unconfirmed suffix),
so extra text would turn a retry after a lost acknowledgement into
`kConflict`. The stall facts are visible in `stalled_attempts`, `stall_limit`,
and the log. If text is ever needed, one helper must build it for both the
write and `ClassifyRejected`.

**Acquire** also returns `progress_step`; only when it is not null does it read
the two newest rows, so jobs without checkpoints pay no extra statement.

**New `JobStore` methods:** `CommitCheckpoint`, `ReferencedDigests`,
`PruneTerminalCheckpoints`; `JobSpec.stall_limit`; `Assignment.checkpoints`;
`JobRecord` progress and stall fields. The in-memory store and the contract
suite cover the same semantics.

### Protocol (proposed)

```proto
rpc CommitCheckpoint(CommitCheckpointRequest) returns (CommitCheckpointResponse);

message CheckpointRef {
  int64 step = 1;
  int64 generation = 2;
  bytes digest = 3;      // 32 bytes, SHA-256
  int64 size_bytes = 4;
}

message CommitCheckpointRequest {
  int64 job_id = 1;
  int64 generation = 2;
  int64 step = 3;
  bytes digest = 4;
  int64 size_bytes = 5;
}
message CommitCheckpointResponse {}

// Added fields
message Assignment       { repeated CheckpointRef checkpoints = 7; }  // newest first, <= 2
message SubmitJobRequest { int32 stall_limit = 3; }   // 0 = max_attempts; negative invalid
message Job {
  int64 progress_step = 11;      // 0 = none
  int32 stall_limit = 12;        // effective value
  int32 stalled_attempts = 13;
}
```

| `CommitCheckpoint` status | Meaning |
| --- | --- |
| `OK` | Committed, or identical duplicate |
| `INVALID_ARGUMENT` | `step < 1`, `size_bytes < 1`, or digest not 32 bytes |
| `NOT_FOUND` | Unknown job |
| `FAILED_PRECONDITION` | Stale assignment |
| `ALREADY_EXISTS` | Conflict (I13 or non-increasing step); the message says which |
| `ABORTED` | Blob absent or wrong size on the coordinator's directory |
| `UNIMPLEMENTED` | Coordinator runs without `--blob-dir` (or is older) |
| `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL` | Unknown outcome; safe to retry |

`rpc::ToCommitStatus` throws on `ABORTED` and `UNIMPLEMENTED`, so
`WorkSource::CommitCheckpoint` returns its own result type
(accepted, not found, stale, conflict, blob missing, unsupported). All new
fields are additive. An old worker ignores checkpoints, but it also does not
know `task=train` and would run the echo fallback: upgrade all workers before
submitting `train` jobs.

### Workload `task=train`

Payload: `task=train;steps=N;state_mib=M;checkpoint_every=K;seed=S`. The state
is float32 weights and momentum totalling `M` MiB (1 to 1024), an
xoshiro256** generator, and the step counter. All of it is checkpointed. The
result is `train_digest=<sha256 of final state>;steps=N`. The blob header holds
magic, format version, `seed`, `state_mib`, `steps`, and `step`. The task
checks the lost-lease token between steps.

Determinism rules, for the same build and CPU architecture:

- No `std::*_distribution`: they are implementation-defined, and
  `normal_distribution` caches a value that is not in the checkpoint. Random
  values come directly from generator output.
- No libm transcendental functions (glibc picks FMA variants at run time); only
  `+ - * /` and `sqrt`.
- Single-threaded steps, with reductions in a fixed order.
- `train.cpp` is built with `-ffp-contract=off` and without fast-math.
- The blob and the digest input are encoded field by field, little-endian, with
  no struct padding.

A codec version bump requires all workers to be upgraded together, and new
readers accept every older version. An old reader facing a newer blob would
skip it and then supersede it.

### Configuration

| Process | Key | Default | Meaning |
| --- | --- | --- | --- |
| coordinator | `--blob-dir` | unset | Artifact directory; unset disables commits and GC; set requires the advisory lock |
| coordinator | `--blob-gc-interval-ms` | 60000 | GC period |
| coordinator | `--blob-gc-grace-ms` | 120000 | Minimum age of a deletable file; floor 30000 |
| coordinator | `--test-only-allow-short-gc-grace` | off | Permits a grace below the floor, for race tests |
| worker | `--blob-dir` | unset | Artifact directory for save and load; validated at startup |
| worker | `--blob-reserve-bytes` | 1073741824 | Free space `Put` must leave |
| worker | `--artifact-failure-backoff-ms` | 5000 | Pause before reporting a load failure and before the next acquire |
| worker | `--fault` | unset | New points: `crash-mid-put`, `crash-before-commit`, `crash-after-commit`, `pause-before-commit` |
| `epochflowctl submit` | `--stall-limit` | 0 | 0 = `max_attempts` |
| payload | `checkpoint_every` | 0 | Steps between checkpoints; 0 = off |

Compose adds a volume `artifacts` mounted at `/var/lib/epochflow/artifacts` in
the coordinator and workers. The image must create that directory owned by the
`epochflow` user, or the named volume is not writable.

## Invariants and failure semantics

| ID | Invariant | Enforced in | Planned tests |
| --- | --- | --- | --- |
| I9 | A checkpoint is recorded only for the job's current assignment, and the progress mark never decreases. | Fenced lock in `CommitCheckpoint` (both stores) | `StaleGenerationCannotCommitCheckpoint`, `CommitAfterReclaimIsStale`, `ProgressNeverDecreases`, fault `stale_checkpoint_after_reassignment` |
| I10 | A blob is durable before a row refers to it, and verified before its content is used. | `FsBlobStore::Put` hashes the bytes it writes and orders the syncs; coordinator stat; load verification | `PutCrashAtEachStepLeavesNoPartialBlob`, `CorruptNewestFallsBackToOlder`, `AllCorruptStartsFromScratch`, `UnusableStoreNeverStartsFromScratch` |
| I11 | GC never deletes a referenced blob or one whose commit is in progress. After an ambiguous commit this holds only within the grace period. | One coordinator (advisory lock); gate held across stat and commit; refs queried under exclusive gate; grace age with a floor | `GcKeepsReferencedBlobs`, `GcRacingCommitNeverLeavesDanglingRef`, `GcKeepsYoungBlobs`, `SecondCoordinatorWithBlobDirRefusesToStart`, `GraceBelowFloorIsRejected` |
| I12 | A job runs at most `max_attempts` times and at most `stall_limit` consecutive times without progress. | Fail and reclaim statements (both stores), `CHECK attempts_within_limit` | `StallLimitStopsRetries`, `ProgressResetsStallCount`, `DefaultStallLimitMatchesOldBehaviour`, `StallTerminationWithStartedOperationIsUnknown` |
| I13 | No checkpoint is committed while the job has a `STARTED` external operation. | Check after the row lock in `CommitCheckpoint` | `CheckpointRejectedWhileExternalUnresolved`, `CheckpointRacingBeginExternalIsOrdered`, `CheckpointAllowedAfterConfirm` |

"External operation of the job" means `operations.job_id`, as in I5 and I8. An
operation id first recorded by another job does not block this job, which gets
`IN_DOUBT` or `CONFIRMED` from `BeginExternalOperation` as today.

`scripts/check-invariants.sql` gains: checkpoint generation not above the job's
(I9); checkpoint step not above `progress_step` (I9); more than two rows per
job; a `RUNNING` or `PENDING` job with `stalled_attempts >=` its effective
limit (I12); a checkpoint created after a still-`STARTED` external operation of
the same job (I13; reliable because one attempt's calls are sequential). Blob
presence (I10, I11) cannot be checked in SQL; tests and the benchmark harness
verify every referenced digest on disk.

### Crash consistency, step by step

**Put**

| Crash or error at | On disk | Database | Recovery |
| --- | --- | --- | --- |
| Creating the temp file | Nothing or empty temp | Unchanged | GC removes old temp |
| Writing (torn write) | Partial temp | Unchanged | Same; the final name never sees partial data |
| `fsync` of the temp file fails | Temp of unknown content, unlinked | Unchanged | Put fails; next save uses a new file |
| Before `rename` | Complete temp | Unchanged | GC removes it |
| After `rename`, before directory `fsync` | Final name; may vanish on power loss | Unchanged, since no commit was sent | Orphan or nothing |
| Directory `fsync` fails | Final name, durability unknown | Unchanged | Put fails; never committed; GC |
| Free space below the reserve | Nothing | Unchanged | Put fails like `ENOSPC` |
| After directory `fsync`, before commit | Durable orphan | Unchanged | GC after grace |

**CommitCheckpoint**

| Crash at | Result | Recovery |
| --- | --- | --- |
| Worker dies before sending | No row | Resume from the previous checkpoint |
| Request lost | No row | Worker retries |
| Coordinator dies before the stat or during the transaction | Rolled back (or connection loss) | Worker retries |
| Commit succeeds, reply lost | Row exists | Retry returns `OK` (identical row) |
| Database connection lost during `COMMIT` | Unknown; may commit after the gate is released | `UNAVAILABLE`; retry is idempotent; the grace protects the blob |
| Worker dies after the reply | Row exists | Resume from it |

Therefore a committed row refers to a blob that was durable when the commit was
made. Later damage (disk fault, manual deletion, a wrong directory) is caught
by verification on load.

### Failure semantics

| Fault | Resulting state |
| --- | --- |
| Worker killed between checkpoints | Job `PENDING` (or terminal by limits); next attempt resumes from the last committed step |
| Worker killed during `Put` | As above; orphan temp collected |
| Lease expires while saving | Commit is stale after reclaim; nothing changes |
| Stale worker commits | `FAILED_PRECONDITION`; unchanged |
| Duplicate commit | `OK`; unchanged |
| Newest blob corrupt or missing | Resume from the older one |
| Both corrupt or missing | Start from step 0, logged |
| Worker `--blob-dir` unusable at startup | Process exits non-zero; acquires nothing |
| Job with refs cannot be loaded, or `EIO`/`EACCES` on load | Backoff, retryable failure; counts as an attempt |
| Job with no refs on a worker without `--blob-dir` | Runs without saving; warning |
| Disk full or reserve reached | Checkpoint skipped and counted; job continues |
| Second coordinator with `--blob-dir` | Refuses to start |
| Coordinator loses the lock session | No GC; commits `UNAVAILABLE` until re-acquired |
| Coordinator and worker see different directories | Commits get `ABORTED`; job runs without checkpoints, logged |
| GC concurrent with commit | Row never refers to a deleted blob, or the worker re-puts |
| Coordinator restart | Rows and blobs survive; GC resumes |
| Terminal failure with `STARTED` operation | `UNKNOWN` (I5) |

## ADR 0001 amendment text (applied to ADR 0001 on 2026-12-27)

> **Amendment (date):** OpenSSL **libcrypto** is a direct dependency, used for
> SHA-256 through the EVP API to name and verify checkpoint artifacts
> ([ADR 0007](0007-content-addressed-artifact-store.md)). Sourced from Ubuntu
> (`libssl-dev`, runtime `libssl3t64`), found with
> `find_package(OpenSSL REQUIRED COMPONENTS Crypto)`. Only `libcrypto` is
> linked; this adds no TLS to the gRPC transport. It was already present
> transitively through gRPC. Alternative rejected: an in-tree SHA-256, which
> is code the project would have to verify and maintain.

## Implementation map (planned)

| Path | Change |
| --- | --- |
| `src/blob/sha256.*`, `src/blob/fs_blob_store.*` | New; library usable by worker and coordinator |
| `sql/migrations/0005_checkpoints.sql`, `0006_stall_limit.sql` | New |
| `src/store/pg_artifact_lock.*` | New: lock session and store identity |
| `src/core/job.h`, `job_store.h` | New records and methods |
| `src/store/in_memory_job_store.*`, `pg_job_store.*` | Checkpoints, stall accounting |
| `proto/epochflow/v1/epochflow.proto`, `src/rpc/convert.*` | Protocol |
| `src/coordinator/coordinator*.*`, `blob_gc.*` | RPC, gate, GC thread |
| `src/worker/worker.*` | `JobFailed::backoff`; wait before the report and before the next acquire |
| `src/client/coordinator_client.*`, `src/worker/work_source.h` | `CommitCheckpoint` |
| `src/worker/train.*`, `tasks.cpp` | Workload and dispatch |
| `apps/` | Flags, fault points, `--stall-limit` |
| `tests/support/forwarding_job_store.h`, `LossyWorkSource` in the worker app | New interface methods |
| `scripts/check-invariants.sql` | New checks |
| `CMakeLists.txt`, `src/CMakeLists.txt`, `Dockerfile`, `docker-compose.yml`, CI | libcrypto, volume |
| `scripts/bench_phase_a.py`, `tests/faults/`, `docs/` | Benchmarks, faults, documentation, diagram |

## Operating and testing

Stories and first failing tests are in [epics.md](epics.md); measurements in the
[methodology](../../../docs/benchmarks/phase-a/methodology.md). Run the TSan
preset for the gate and GC thread.

## Trade-offs and limitations

- Synchronous saving: compute stops for serialize, hash, write, flush, commit.
- One host; one artifact directory per schema; one coordinator with `--blob-dir`.
- Superseded blobs occupy disk until grace plus one interval.
- A commit that lands after the grace following an ambiguous outcome can leave
  a dangling reference; the job falls back on load.
- The free-space reserve is checked per writer, not atomically.
- `ADD CONSTRAINT` scans `jobs` under `ACCESS EXCLUSIVE` during the startup
  migration. Acceptable at this project's scale. Upgrade trigger: a deployment
  whose `jobs` table is large enough for that pause to matter; then use `NOT
  VALID` and `VALIDATE` with one transaction per migration.
- Workers do not check the store identity (see the residual risks above).
  (Amended 2026-12-27: this bullet also said that the identity omits the database
  name; it includes it, per Story 2.4 AC5 and the identity section above.)
- Verification hashes the whole blob on each resume.
- A fault that only breaks saving after startup degrades to no checkpoints,
  visible in logs and `progress_step`, not as a job failure (PRD OQ-4).
- Power-loss durability is argued from the call order, not tested.
- Checkpoints are trusted input from workers on an unauthenticated transport,
  like every other worker report.

## Related documents

- [PRD](prd.md), [Epics](epics.md)
- [Architecture of the current system](../../../docs/architecture.md)
- [Invariants](../../../docs/invariants.md), [Storage](../../../docs/storage.md), [Protocol](../../../docs/protocol.md)
