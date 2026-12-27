---
title: "Phase A epics and stories"
type: epics
status: draft (proposed, awaiting user review)
created: 2026-12-27
sources: [prd.md, architecture.md]
---

# Phase A: epics and stories

## Order and rules

E0 -> E1 -> E2 -> E3 -> E4 -> E5 -> E6. Each story is one reviewable unit (one commit, or a short series split as interface, implementation, tests, docs per AGENTS.md), leaves the build and existing tests green, and leaves the system usable: until E5 blobs only accumulate; until E4 no task writes checkpoints. Write the listed tests first and see them fail. Test names are proposals.

| Safety case | Story |
| --- | --- |
| Stale generation | 2.1, 2.3, 4.2, 6.1 |
| Crash mid-write | 1.3, 6.1 |
| Corrupt or missing blob | 1.2, 4.3, 6.1 |
| Duplicate request | 2.1, 4.2 |
| GC race | 5.2 |
| Second coordinator, lost lock | 2.4, 5.2, 6.1 |
| Disk full or reserve | 1.3, 1.4, 6.1 |
| Misconfigured worker | 4.4, 6.1 |
| Lease expiry | 2.1, 3.1, 4.5, 6.1 |
| Unresolved external operation | 2.1, 3.1, 6.1 |

## E0: Decisions and method are fixed before code

**Outcome:** The user approves what will be built and how it will be judged.

**Done when:** ADRs 0007-0009 Accepted, methodology frozen, I5 fix on main.

### Story 0.1: Accept the Phase A decisions

As the project owner, I want the decisions and their open questions settled, so that stories do not change direction mid-way.

Covers: all FR (planning). Depends on: none.

**Acceptance criteria**

1. **Given** the PRD open questions OQ-1..OQ-7, decided 2026-12-27, **when** the user reviews the revised package, **then** ADRs 0007-0009 are marked Accepted or revised, with 0 unresolved OQ.
2. **Given** ADR 0001 lacks libcrypto, **when** the decisions are accepted, **then** ADR 0001 gains the amendment text from architecture.md.

**Failing tests first:** None: documentation only; verification is review.

**Docs:** ADRs 0001, 0007-0009; README links; architecture.md link.

### Story 0.2: Freeze the benchmark methodology

As a reader of the results, I want criteria fixed before data, so that they cannot be tuned to the outcome.

Covers: G4, NFR-A1..A7. Depends on: 0.1.

**Acceptance criteria**

1. **Given** the methodology draft, **when** it is committed before any Phase A run, **then** AC-A1..AC-A11 each have a numeric or yes/no threshold and later changes appear only as dated amendments.

**Failing tests first:** None: documentation only.

**Docs:** docs/benchmarks/phase-a/methodology.md.

### Story 0.3: Merge the I5 fix

As an operator, I want a job with an unconfirmed charge never to end FAILED, so that new terminal paths inherit that rule.

Covers: FR-A7, I5. Depends on: none (separate branch `fix/i5-unconfirmed-failure`).

**Acceptance criteria**

1. **Given** a job owning a STARTED external operation on its last attempt, **when** it fails or its lease expires, **then** its state is UNKNOWN in both stores and the checker reports 0 rows.

**Failing tests first:** Already part of that fix (contract tests for Fail and reclaim).

**Docs:** Delivered by the fix (ADR 0005 amendment).

## E1: A verified artifact store exists

**Outcome:** Workers and the coordinator can write and read checkpoint bytes safely.

**Done when:** Every `FsBlobStore` test passes, including crash and corruption cases; no job behavior changed.

### Story 1.1: Hash with libcrypto

As a maintainer, I want one SHA-256 helper on libcrypto, so that naming and verification share it.

Covers: FR-A2. Depends on: 0.1.

**Acceptance criteria**

1. **Given** the NIST test messages (empty, "abc", 448-bit, one million 'a'), **when** each is hashed, in one call and in chunks, **then** all digests equal the published values.
2. **Given** CI and the Docker image, **when** they build, **then** the build and existing test suite pass with OpenSSL::Crypto linked.

**Failing tests first:** `Sha256.MatchesNistVectors`; `Sha256.ChunkedEqualsOneShot`

**Docs:** ADR 0001, README prerequisites, Dockerfile and CI notes.

### Story 1.2: Put and read blobs

As a task, I want to store bytes under their digest and get back only verified bytes, so that a damaged file is never used.

Covers: FR-A2, FR-A5, I10. Depends on: 1.1.

**Acceptance criteria**

1. **Given** an empty directory, **when** the coordinator-side initializer runs twice with one store identity, **then** the marker holding it, tmp/, and 256 shards exist, root, sha256/, and every new shard were fsynced, and the second run changes nothing.
2. **Given** a marker with another identity, **when** the store is opened, **then** opening fails.
3. **Given** any bytes, **when** Put is called, **then** it takes no digest and returns the SHA-256 of exactly the bytes written.
4. **Given** a stored blob, **when** it is read, **then** size and digest match and bytes are identical.
5. **Given** a blob with one flipped byte or a truncated file, **when** it is read, **then** the read reports invalid, never returns bytes.
6. **Given** a corrupt file at the final name, **when** the same content is put again, **then** the file is replaced and reads correctly.
7. **Given** a directory without the marker, **when** a worker opens it, **then** opening fails and nothing is created.

**Failing tests first:** `FsBlobStore.InitIsIdempotent`; `FsBlobStore.RoundTrip`; `FsBlobStore.DetectsCorruptAndTruncatedBlob`; `FsBlobStore.PutRepairsCorruptCopy`; `FsBlobStore.OpenWithoutMarkerFails`; `FsBlobStore.IdentityMismatchFails`; `FsBlobStore.PutReturnsDigestOfWrittenBytes`; `FsBlobStore.InitFsyncsEveryDirectory`

**Docs:** New docs/storage.md section on artifacts; invariants.md I10.

### Story 1.3: Survive crashes and I/O errors during Put

As an operator, I want an interrupted write to leave no partial blob, so that restarts are safe.

Covers: FR-A2, I10. Depends on: 1.2.

**Acceptance criteria**

1. **Given** a child process killed after temp creation, mid-write, before rename, or after rename, **when** the store is reopened, **then** the final name is absent or holds the complete content in 4 of 4 points.
2. **Given** an injected ENOSPC, EIO on the temp-file fsync (fdatasync before the 2026-12-27 review), or directory fsync failure, **when** Put runs, **then** it reports failure, removes the temp file, and does not retry fsync on that file.
3. **Given** tmp/ and a shard on different devices (injected), **when** the store opens, **then** opening fails.

**Failing tests first:** `FsBlobStore.CrashMidWriteLeavesNoPartialBlob` (fork and SIGKILL through a step hook); `FsBlobStore.DiskFullFailsPutCleanly`; `FsBlobStore.FsyncFailureFailsPut`; `FsBlobStore.RejectsSplitDevices`

**Docs:** docs/testing.md fault list.

### Story 1.4: Keep a free-space reserve

As an operator, I want artifact writes to stop before the disk is full, so that a shared disk does not stop PostgreSQL.

Covers: FR-A16, NFR-A7. Depends on: 1.3.

**Acceptance criteria**

1. **Given** free space minus the blob size below the reserve (injected statvfs), **when** Put runs, **then** it fails like ENOSPC and writes no file.
2. **Given** enough space, **when** Put runs, **then** it succeeds.

**Failing tests first:** `FsBlobStore.RefusesWriteBelowReserve`; `FsBlobStore.WritesAboveReserve`

**Docs:** operations.md (--blob-reserve-bytes, separate filesystem, Compose limitation).

## E2: Checkpoints are recorded only by the current assignment

**Outcome:** A fenced, idempotent record of progress exists end to end.

**Done when:** Contract suite and gRPC tests pass for both stores; jobs without checkpoints behave as before.

### Story 2.1: Commit checkpoints in both stores

As the current worker, I want my progress recorded atomically, so that a stale worker cannot replace it.

Covers: FR-A3, FR-A9, I9, I13. Depends on: 0.3, 0.1.

**Acceptance criteria**

1. **Given** a RUNNING job at generation g, **when** g commits step 10, **then** one row exists and progress_step is 10.
2. **Given** the job was reassigned to g+1, **when** g commits, **then** the result is kStale and no row or mark changes.
3. **Given** the lease expired and the job was reclaimed, not reacquired, **when** g commits, **then** kStale.
4. **Given** an identical commit repeated, **when** it arrives, **then** kAccepted and row count unchanged.
5. **Given** the same step with another digest, or a lower step, in one generation, **when** it arrives, **then** kConflict, nothing changes.
6. **Given** generation g+1 resumed from step 10 while a row for step 20 exists, **when** g+1 commits 15, **then** the step-20 row is removed and progress_step stays 20.
7. **Given** a job with a STARTED external operation, **when** it commits, **then** kConflict; after confirmation a commit is accepted.
8. **Given** BeginExternal holding its share lock, **when** a commit runs concurrently, **then** the commit waits and returns kConflict.
9. **Given** three accepted commits, **when** rows are counted, **then** exactly the newest 2 remain.

**Failing tests first:** Contract: `StaleGenerationCannotCommitCheckpoint`, `CommitAfterReclaimIsStale`, `DuplicateCheckpointIsIdempotent`, `NonIncreasingStepConflicts`, `NewerGenerationSupersedesHigherSteps`, `CheckpointRejectedWhileExternalUnresolved`, `KeepsNewestTwo`; PostgreSQL: `CheckpointRacingBeginExternalIsOrdered`, `MigrationFiveKeepsExistingRows`

**Docs:** storage.md (migration 0005, the constraint-scan limitation, upgrade order, rollback, transaction), invariants.md I9/I13, checker queries with their tests.

### Story 2.2: Deliver checkpoint references with the assignment

As a replacement worker, I want the refs with the job, so that I can resume without another call.

Covers: FR-A4. Depends on: 2.1.

**Acceptance criteria**

1. **Given** a job with two rows, **when** it is acquired, **then** the assignment lists them newest first.
2. **Given** a job that never committed, **when** it is acquired, **then** the list is empty and no checkpoint query runs.

**Failing tests first:** Contract: `AssignmentCarriesNewestCheckpointsFirst`, `AssignmentWithoutCheckpointsIsEmpty`

**Docs:** storage.md (acquire).

### Story 2.3: Expose CommitCheckpoint over gRPC

As a remote worker, I want to commit over the API, so that only a verified-present blob is referenced.

Covers: FR-A3, FR-A11, I10. Depends on: 1.2, 2.2.

**Acceptance criteria**

1. **Given** a coordinator with --blob-dir and the blob present, **when** a valid request arrives, **then** OK.
2. **Given** the blob is absent or its size differs, **when** it arrives, **then** ABORTED and no row.
3. **Given** no --blob-dir, **when** it arrives, **then** UNIMPLEMENTED.
4. **Given** a stale generation, duplicate, or conflict, **when** it arrives, **then** FAILED_PRECONDITION, OK, ALREADY_EXISTS.
5. **Given** a 31-byte digest or step 0, **when** it arrives, **then** INVALID_ARGUMENT.
6. **Given** an acquired job with refs, **when** the client converts it, **then** refs equal the store's.

**Failing tests first:** gRPC: `CommitCheckpointStatusMapping`, `MissingBlobIsAborted`, `NoBlobStoreIsUnimplemented`, `AssignmentRefsRoundTrip`

**Docs:** protocol.md, operations.md (--blob-dir).

### Story 2.4: Identify the directory and lock the coordinator

As an operator, I want one coordinator per schema to own the artifact directory, so that nothing else can collect its blobs.

Covers: FR-A15, I11. Depends on: 1.2, 2.3.

**Acceptance criteria**

1. **Given** a coordinator running with --blob-dir, **when** a second one starts with --blob-dir on the same schema, **then** it exits non-zero naming the lock.
2. **Given** the first coordinator ends or its lock session is terminated, **when** another starts, **then** it gets the lock.
3. **Given** a running coordinator whose lock session is terminated, **when** a commit arrives, **then** UNAVAILABLE and no GC until the lock is held again.
4. **Given** a second coordinator without --blob-dir, **when** it starts, **then** it runs and answers CommitCheckpoint with UNIMPLEMENTED.
5. **Given** an empty directory, **when** the coordinator first starts, **then** the marker holds system_identifier, the database name and the schema name.
6. **Given** a directory initialized for another schema, **when** the coordinator starts, **then** it refuses.

**Failing tests first:** `SecondCoordinatorWithBlobDirRefusesToStart`; `LockReleasedWhenSessionEnds`; `LostLockSessionSuspendsCommits`; `DirectoryOfAnotherSchemaIsRejected`; `FirstStartWritesStoreIdentity`

**Docs:** operations.md (lock, identity, residual risks).

## E3: Retries stop on lack of progress

**Outcome:** Interrupted but progressing jobs continue; stuck jobs stop early.

**Done when:** I12 tests pass in both stores and the default is unchanged.

### Story 3.1: Count stalled attempts

As a job author, I want a stall limit, so that a long job survives interruptions without endless retries.

Covers: FR-A7, I12, I5. Depends on: 2.1.

**Acceptance criteria**

1. **Given** default stall_limit, **when** any sequence of failures and expiries, **then** states equal those of the pre-change contract tests.
2. **Given** max_attempts=10, stall_limit=2, no commits, **when** two attempts end by lease expiry, **then** the job is FAILED with attempts=2.
3. **Given** the same, with a new high step each attempt, **when** four attempts expire, **then** the job is PENDING with stalled_attempts=0.
4. **Given** an attempt commits only below the high-water mark, **when** it expires, **then** stalled_attempts increases by 1.
5. **Given** stall limit reached with a STARTED external operation, **when** Fail or reclaim runs, **then** the job is UNKNOWN.
6. **Given** a non-retryable failure, **when** it is reported, **then** terminal regardless of counters.
7. **Given** a final Fail caused by the stall limit, acknowledgement lost, **when** the same Fail is retried, **then** kAccepted, and error equals the reason (plus the I5 suffix if UNKNOWN). *Amended 2026-12-27:* when the stall limit (not `max_attempts`) ends the job, error also carries the stall note (`; stall limit reached, attempts without progress: N`) before any I5 suffix, and the duplicate check accepts the retried reason.
8. **Given** progress_generation is NULL, **when** an attempt ends, **then** stalled_attempts increases and the state uses the new count.

**Failing tests first:** Contract: `DefaultStallLimitMatchesOldBehaviour`, `StallLimitStopsRetries`, `ProgressResetsStallCount`, `RecomputationIsNotProgress`, `StallTerminationWithStartedOperationIsUnknown`, `RetriedFinalFailAfterStallIsAccepted`

**Docs:** storage.md (migration 0006), invariants.md I12, ADR 0009, checker query.

### Story 3.2: Set and see the limit

As a job author, I want to submit a stall limit and read the counters, so that I can see why a job stopped.

Covers: FR-A7, FR-A11. Depends on: 3.1.

**Acceptance criteria**

1. **Given** `submit --stall-limit=3`, **when** the job is read, **then** stall_limit=3, stalled_attempts and progress_step are shown.
2. **Given** a negative stall_limit, **when** submitted, **then** INVALID_ARGUMENT.
3. **Given** stall_limit 0, **when** submitted, **then** the effective value equals max_attempts.

**Failing tests first:** gRPC: `SubmitStallLimit`, `JobShowsProgressAndStalls`

**Docs:** protocol.md, operations.md.

## E4: A deterministic job resumes on another worker

**Outcome:** The user can kill a worker and get a bit-identical result without redoing all work.

**Done when:** Resumed and uninterrupted digests are equal through real processes.

### Story 4.1: Train deterministically

As a job author, I want a training-like task with a reproducible result, so that correctness of resume can be tested.

Covers: FR-A8. Depends on: 1.1.

**Acceptance criteria**

1. **Given** the same payload, **when** run twice, **then** identical result strings.
2. **Given** state serialized after step k and restored, **when** the run continues to N, **then** the digest equals the uninterrupted one for k in {1, N/2, N-1}.
3. **Given** a header with another seed, state_mib, steps, or version, **when** decoded, **then** rejected.
4. **Given** a lost lease, **when** between two steps, **then** the task returns without further steps.
5. **Given** a fixed payload, **when** the state is encoded, **then** bytes match a golden little-endian field-by-field vector.
6. **Given** train.cpp, **when** inspected by a test, **then** it uses no std distribution and no libm transcendental function, and is built with -ffp-contract=off.
7. **Given** a blob of every older codec version, **when** decoded, **then** it is accepted.
8. **Given** state_mib outside 1..1024, **when** submitted, **then** fails without retry.

**Failing tests first:** `Train.SameSeedSameDigest`; `Train.RestoreEqualsUninterrupted`; `Train.CodecRejectsMismatchedHeader`; `Train.StopsOnLostLease`; `Train.InvalidPayloadFailsWithoutRetry`; `Train.EncodingMatchesGoldenBytes`; `Train.NoForbiddenMathOrDistributions`

**Docs:** operations.md payloads and codec upgrade rule; README note to upgrade all workers first.

### Story 4.2: Save checkpoints

As a worker, I want to save every K steps, so that progress survives my death.

Covers: FR-A1, FR-A2, FR-A3. Depends on: 2.3, 4.1.

**Acceptance criteria**

1. **Given** checkpoint_every=0 or absent, **when** a train job runs, **then** 0 blobs and 0 CommitCheckpoint calls.
2. **Given** steps=10, checkpoint_every=3, **when** it runs, **then** commits at steps 3, 6, 9.
3. **Given** Put fails, or the answer is conflict or unsupported, **when** during a save, **then** the job still completes with the reference digest, logs the reason, and logs the skipped count at the end.
4. **Given** no --blob-dir and a job with no refs, **when** it runs, **then** it completes without saving and logs one warning.
5. **Given** ABORTED once, **when** during a save, **then** the blob is put again and the second commit is accepted.
6. **Given** a stale answer, **when** during a save, **then** no further step runs and nothing is reported as success.
7. **Given** a lost commit acknowledgement, **when** the worker retries, **then** OK and one row.

**Failing tests first:** `Train.NoCheckpointWhenDisabled`; `Train.CommitsAtInterval`; `Train.SaveFailureDoesNotFailJob`; `Train.ReputsMissingBlobOnce`; `Train.StaleCommitStopsTask`; `Train.RetriesLostCommitAck`; `Train.RunsWithoutBlobDirWhenNoRefs`

**Docs:** architecture.md data flow; operations.md.

### Story 4.3: Resume from the newest valid checkpoint

As a replacement worker, I want to continue from verified state, so that only work since the last checkpoint is repeated.

Covers: FR-A5, FR-A6, I10. Depends on: 4.2.

**Acceptance criteria**

1. **Given** a job with a valid ref at step 6, **when** a new worker runs it, **then** the first executed step is 7 and the digest equals the reference.
2. **Given** the newest blob is corrupt or missing, **when** resume, **then** it uses the older ref and logs the reason.
3. **Given** both are invalid, **when** resume, **then** it starts at step 1, logs it, and the digest equals the reference.
4. **Given** the directory is unset, no longer opens, or reading returns EIO or EACCES, **when** the job has refs, **then** retryable failure and 0 steps executed.

**Failing tests first:** `Train.ResumesFromNewest`; `Train.CorruptNewestFallsBackToOlder`; `Train.AllCorruptStartsFromScratch`; `Train.UnusableStoreNeverStartsFromScratch`

**Docs:** invariants.md I10; operations.md troubleshooting.

### Story 4.4: Validate at startup and back off

As an operator, I want a misconfigured worker to stop or slow down, so that it cannot spend a job attempts in a tight loop.

Covers: FR-A6. Depends on: 1.2, 4.3.

**Acceptance criteria**

1. **Given** --blob-dir with no marker or an unwritable tmp/, **when** the worker starts, **then** it exits non-zero and acquires 0 jobs.
2. **Given** a load failure, **when** it is reported, **then** the report happens at least the backoff after the failure, the lease stays renewed, and the next acquire is at least the backoff after the report.
3. **Given** a faulty and a healthy idle worker, **when** a job with refs is taken by the faulty one, **then** the healthy worker takes the next attempt and the job completes.
4. **Given** lease lost or shutdown during the backoff, **when** it happens, **then** the wait ends early.
5. **Given** a handler returning `JobFailed` with a non-zero `backoff`, **when** `Worker` runs it, **then** `Worker` (not the handler) performs both waits; with `backoff` zero it behaves as before.

**Change to `Worker`:** `JobFailed` gains `backoff`; `Worker::Execute` waits before stopping the lease keeper and again after the report. Phase B reuses the field.

**Failing tests first:** `Worker.ExitsOnUnusableBlobDir`; `Worker.BacksOffBeforeReportAndNextAcquire`; `Worker.ZeroBackoffDoesNotWait`; `HealthyWorkerTakesOverAfterLoadFailure`

**Docs:** operations.md (startup errors, --artifact-failure-backoff-ms).

### Story 4.5: Deploy with a shared volume

As an operator, I want the demo to share artifacts, so that a replacement container resumes.

Covers: FR-A2, FR-A11. Depends on: 4.4.

**Acceptance criteria**

1. **Given** docker compose up, **when** a train job's worker container is killed mid-job, **then** another worker logs a resume step > 0 and the job completes with the reference digest.

**Failing tests first:** e2e: `checkpoint_resume_test.sh` (real processes, SIGKILL, then lease expiry)

**Docs:** operations.md, README quick start, docker-compose.yml comments.

## E5: Artifacts are bounded and safe to delete

**Outcome:** Disk use stops growing without ever losing a referenced blob.

**Done when:** GC tests including races pass, also under TSan.

### Story 5.1: Prune rows and list references

As the collector, I want terminal rows removed and live digests listed, so that only dead blobs are candidates.

Covers: FR-A10, I11. Depends on: 2.1.

**Acceptance criteria**

1. **Given** COMPLETED, FAILED, UNKNOWN, PENDING, RUNNING jobs with rows, **when** prune runs, **then** only COMPLETED and FAILED rows are removed.
2. **Given** two jobs sharing a digest, one terminal, **when** prune then list, **then** the digest is still listed.

**Failing tests first:** Contract: `PruneRemovesOnlyTerminalCheckpoints`, `SharedDigestStaysReferenced`

**Docs:** storage.md.

### Story 5.2: Collect garbage behind the gate

As an operator, I want unreferenced old blobs deleted, so that the disk does not fill.

Covers: FR-A10, FR-A11, I11. Depends on: 2.4, 5.1.

**Acceptance criteria**

1. **Given** referenced, young unreferenced, and old unreferenced blobs, **when** one GC cycle, **then** only old unreferenced files are deleted and counts are logged.
2. **Given** a commit paused between its stat and its transaction commit, **when** GC runs, **then** GC waits; the blob survives.
3. **Given** GC unlinks a blob before the commit's stat, **when** the commit arrives, **then** ABORTED, the worker re-puts, then OK.
4. **Given** 1000 randomized commit/GC interleavings, **when** they finish, **then** 0 rows refer to a missing blob.
5. **Given** an old temp file, **when** GC runs, **then** it is deleted.
6. **Given** grace below 30000 ms without --test-only-allow-short-gc-grace, **when** the coordinator starts, **then** it refuses; the default is 120000 ms.
7. **Given** the lock session is lost, **when** a GC cycle runs, **then** 0 files are deleted.

**Failing tests first:** `BlobGc.DeletesOnlyOldUnreferenced`; `BlobGc.RacingCommitNeverLeavesDanglingRef`; `BlobGc.RePutAfterCollection`; `BlobGc.RemovesStaleTempFiles`; `BlobGc.GraceBelowFloorIsRejected`; `BlobGc.LostLockDeletesNothing`

**Docs:** operations.md (GC flags, grace as safety margin, one coordinator, one directory per schema), invariants.md I11.

## E6: Behavior under faults and cost are demonstrated

**Outcome:** The user has evidence for correctness and measured cost.

**Done when:** AC-A7 and AC-A8 pass; the summary reports every criterion.

### Story 6.1: Inject faults with real processes

As the project owner, I want each failure reproduced end to end, so that the guarantees are shown, not asserted.

Covers: FR-A12, NFR-A5, NFR-A6. Depends on: 4.5, 5.2, 3.2.

**Acceptance criteria**

1. **Given** each of: kill mid-put, before commit, after commit; pause past lease then commit; corrupt newest; delete all; kill coordinator; second coordinator; disk full; free space at the reserve; unusable worker directory, **when** the scenario runs, **then** final state matches the failure table, digest equals reference, checker reports 0 rows.
2. **Given** an external-effect job with an unresolved intent, **when** a checkpoint is attempted, **then** it is rejected and the job ends UNKNOWN with 1 provider charge.

**Failing tests first:** `tests/faults/test_faults.py`: `test_crash_mid_put`, `test_crash_before_commit`, `test_crash_after_commit`, `test_stale_checkpoint_after_reassignment`, `test_corrupt_checkpoint_falls_back`, `test_missing_checkpoints_start_from_scratch`, `test_disk_full_job_completes`, `test_reserve_reached_job_completes`, `test_second_coordinator_refuses_to_start`, `test_unusable_worker_exits`, `test_no_checkpoint_over_unresolved_charge`

**Docs:** testing.md scenario table; invariants.md implementation map.

### Story 6.2: Build the benchmark harness

As a reader, I want one command per experiment, so that results can be reproduced.

Covers: NFR-A1..A7. Depends on: 6.1, 0.2.

**Acceptance criteria**

1. **Given** the harness plan logic, **when** unit-tested, **then** seeded order is stable, resume skips finished runs, excluded runs keep a reason.
2. **Given** a smoke configuration, **when** run, **then** every experiment produces raw rows and a summary.

**Failing tests first:** `bench.phase_a_logic`; `bench.phase_a_smoke`

**Docs:** testing.md, operations.md.

### Story 6.3: Run and report

As the project owner, I want measured answers, so that claims match data.

Covers: G4, AC-A1..A11. Depends on: 6.2.

**Acceptance criteria**

1. **Given** the frozen methodology, **when** E-A1..E-A4 run on a quiet host, **then** summary.md marks each of AC-A1..AC-A11 met, not met, or inconclusive with data and lists every excluded or failed run.

**Failing tests first:** None: measurement; blocking checks are in the harness.

**Docs:** docs/benchmarks/phase-a/summary.md and raw data.

### Story 6.4: Finish the documentation

As a new reader, I want the docs to describe the system as built, so that I do not need the planning files.

Covers: AGENTS.md done criteria. Depends on: 6.3.

**Acceptance criteria**

1. **Given** Phase A merged, **when** docs are reviewed, **then** architecture, protocol, storage, invariants, operations, testing, README, and a D2 diagram (current plus Phase A, with the existing/modified/new legend) match the code, and no performance statement lacks a result link.

**Failing tests first:** None: documentation.

**Docs:** All of the above.
