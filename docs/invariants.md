# Invariants

## Purpose

Lists the safety properties EpochFlow must preserve under failures and where
each one is enforced and tested. Each entry is updated when its enforcement code
lands.

## Context and terminology

See [architecture.md](architecture.md) for job, lease, generation, and reclaim.

## Invariants and failure semantics

| ID | Invariant | Status |
| --- | --- | --- |
| I1 | A job changes state only along an allowed transition. | In-memory (M1) and PostgreSQL (M3) stores |
| I2 | At most one assignment of a job is current at any time, and each assignment has a unique generation. | In-memory (M1) and PostgreSQL (M3) stores |
| I3 | A renewal, result, or side effect is accepted only from the job's current assignment: the job is `RUNNING` with the caller's generation. | Both stores, over gRPC, and for side effects (M1-M4) |
| I4 | One `operation_id` produces at most one logical side effect: exactly one ledger entry, at most one external call whose outcome is known to EpochFlow. | Both stores (M4) |
| I5 | An unconfirmed external effect is recorded as `UNKNOWN`, never silently retried or marked failed. | Both stores and workers (M4) |
| I6 | Committed job state survives a coordinator restart. | PostgreSQL store (M3) |
| I7 | Once a job is terminal, its outcome (`result` or `error`) never changes. | Both stores (M1, M3) |
| I8 | A job is completed with a provider effect only after the durable operation record confirms that operation, request, and provider answer: a worker needs a recorded confirmation, and an operator decision resolves the operation together with the job. | Workers (Phase 2, P0); both stores (P1) |
| I9 | A checkpoint is recorded only for the job's current assignment, and the progress mark never decreases. | Both stores and over gRPC; workers commit under their assignment's generation |
| I10 | A blob is durable before a row refers to it, and verified before its content is used. | Blob store and the coordinator's existence check; workers that save write the blob before committing it; they verify size, digest and header before using one |
| I11 | Garbage collection never deletes a referenced blob or one whose commit is in progress (after an ambiguous commit, only within the grace period). | Holds within the limits under [operations](operations.md#artifact-garbage-collection): one coordinator per schema owns the directory; commits hold the collection gate from the blob check to the end of the store call; the collector reads the references and unlinks under the exclusive gate, only old files, and only if one lock session held the lock across the read |
| I12 | A job runs at most `max_attempts` times, and is not re-queued once `stall_limit` consecutive attempts ended without raising its progress mark. | Both stores |
| I13 | No checkpoint is committed while the job has a `STARTED` external operation. | Both stores |
| I14 | A worker reports or acquires only when no process of the previous attempt's process group exists. | Supervisor (Phase B, reachable from tests only) |
| I15 | A task process has no assignment authority: fenced requests are sent only by the supervisor, with the current assignment's job id and generation; only the worker reports. | Task protocol and supervisor (Phase B, reachable from tests only) |
| I18 | The task process does not outlive its worker (the group leader only). | Task process hardening and supervisor (Phase B, reachable from tests only) |

External effects are at most once, not exactly once: a provider without
idempotency keys cannot be deduplicated, so EpochFlow guarantees only that it
never repeats a call whose outcome it does not know (see
[ADR 0005](decisions/0005-idempotent-operations-and-unknown-outcomes.md)).

**Checking from data.** `scripts/check-invariants.sql` verifies I2-I4 from the
tables at rest (attempt numbering, one open attempt, one deciding attempt from
the current generation, state matching the deciding attempt, one ledger entry
per operation, effects applied by real assignments), I5 (no `FAILED` job owns a
`STARTED` external operation), I8 (no completed job
owns an external operation that is `STARTED` or `FAILED`, and every
operator-resolved operation agrees with its job), I9 (no checkpoint from a
generation above the job's or with a step above `progress_step`), at most two
checkpoints per job, I12 (no `PENDING` or `RUNNING` job whose
`stalled_attempts` has reached its effective limit), I13 (no checkpoint created after a still-`STARTED` external
operation of the job), plus stalled recovery.
Every PostgreSQL contract test and every fault-injection scenario ends by
running it.

An expired lease permits recovery; it does not prove the previous worker
stopped. I3 is what makes recovery safe while that worker may still be running.
Lease timing affects liveness only: clock jumps can expire a lease early or
late, but cannot let two assignments both commit.

**Known gap in I5: several external operations per job.** `ReconcileExternal`
decides the job from the one operation it resolves. If a job owned two
`STARTED` external operations, resolving one as `FAILED` would mark the job
`FAILED` while the other stays `STARTED`; the checker reports that state as an
I5 violation. No shipped task creates more than one external operation per job
(every attempt of `task=external` reuses one `operation_id`), so the gap is
recorded rather than closed. Upgrade trigger: a task that issues several
external operations in one job; then `ReconcileExternal` should resolve the
operation and leave the job `UNKNOWN` until its last `STARTED` operation is
resolved.

## Implementation map

| ID | Enforcement | Tests |
| --- | --- | --- |
| I1 | `IsAllowedTransition` (`src/core/job_state.cpp`); in memory, every change goes through `TransitionTo`, which throws `std::logic_error` on a violation; in PostgreSQL, each statement only performs one allowed transition (its `WHERE` names the source state) and `CHECK` constraints reject impossible rows (`sql/migrations/0001_jobs.sql`) | `JobState.*`, `SchemaRejectsRowsNoTransitionCanProduce` |
| I2 | In memory: claim and generation bump under the store mutex. In PostgreSQL: one `UPDATE` claims a `FOR UPDATE SKIP LOCKED` row and bumps the generation, re-checking `state = 'PENDING'` | `ConcurrentAcquiresAssignEachJobExactlyOnce`, `RunningJobIsNotAssignedAgain` (both stores) |
| I3 | In memory: `IsCurrentAssignment` check in `Renew`, `Complete`, `Fail`, in the same critical section as the update. In PostgreSQL: the same predicate in the `WHERE` clause of each `UPDATE` (`src/store/pg_job_store.cpp`). In both: `ReclaimExpired` moves expired jobs out of `RUNNING`; `Worker` never reports after a lost lease; over gRPC, stale maps to `FAILED_PRECONDITION` (`src/rpc/convert.cpp`) | `StaleWorkerCannotCompleteAfterReassignment`, `CompleteAfterReclaimBeforeReacquireIsStale`, `RenewAfterReclaimIsStale`, `LostLeaseCancelsTaskAndDiscardsItsResult`, `CoordinatorGrpcTest.StaleWorkerIsFencedAfterReassignment`, `CrashedWorkersJobIsRecoveredByAnotherWorker`, `e2e.smoke` |
| I4 | Ledger: fenced share lock, operation insert, and entry insert in one transaction; `UNIQUE (operation_id)` on `ledger_entries`; in memory, the same steps under the store mutex. External: intent row (`STARTED`) before the provider call; another attempt's unconfirmed intent yields `kInDoubt` | `ApplyLedger*` and `ConcurrentApplyOfOneOperationCreatesOneEntry` (both stores), `test_crash_after_effect_is_deduplicated`, `test_duplicate_requests_create_one_effect`, `test_coordinator_crash_mid_run_loses_and_duplicates_nothing`, checker `I4 ledger operation has entry` |
| I5 | `ExternalState::kInDoubt` and provider timeouts become `JobUnknown` in the external task (`src/worker/tasks.cpp`); `MarkUnknown` parks the job outside reclaim and acquire; a terminal `Fail` or a reclaim that does not re-queue a job with a `STARTED` external operation also ends `UNKNOWN` instead of `FAILED` (both stores; in PostgreSQL the job rows are locked before a second statement decides, so a concurrently committed intent is seen); only `Reconcile` or `ReconcileExternal` leaves `UNKNOWN` | `MarkUnknownParksJobOutsideRetryAndRecovery`, `UnconfirmedIntentFromEarlierAttemptIsInDoubt`, `test_external_timeout_is_unknown_until_reconciled`, `test_crash_during_external_call_is_never_charged_twice`, `NonRetryableFailureWithUnconfirmedIntentParksJobUnknown`, `LastRetryableFailureWithUnconfirmedIntentParksJobUnknown`, `RetryableFailureWithUnconfirmedIntentStillRequeues`, `ReclaimOfLastAttemptWithUnconfirmedIntentParksJobUnknown`, `ReclaimWithAttemptsLeftAndUnconfirmedIntentStillRequeues`, `StallTerminationWithStartedOperationIsUnknown`, `ResolvedOrLedgerOperationsDoNotParkAFailedJob`, `ParkedFailureIsResolvedByReconcileExternal` (both stores), `ParkedUnconfirmedFailureDecidesTheAttemptAsUnknown`, `FailWaitingBehindBeginExternalSeesItsCommittedIntent`, `ReclaimSkipsAJobRowInUseAndThenSeesItsCommittedIntent`, checker `I5 failed job has unconfirmed external operation` |
| I6 | Every acknowledged change is committed before the RPC returns; the coordinator keeps no state of its own | `StateSurvivesStoreRestart`, `e2e.restart` |
| I7 | Duplicate check for the finishing generation returns `kAccepted`/`kConflict` without writing; this is what makes `Worker` report retries safe | `DuplicateCompleteWithDifferentResultConflicts`, `DuplicateFinalFailureIsIdempotent`, `CompleteAfterFinalFailureIsStale`, `RetriesReportWhenAcknowledgementIsLost` |
| I8 | After the provider call, the external task (`src/worker/tasks.cpp`) succeeds only if `ConfirmExternal` returns `kAccepted` (an identical duplicate counts, so a lost acknowledgement is safe); a rejection, or three transport failures, returns `JobUnknown` without calling the provider again. `ReconcileExternal` changes the operation and the job in one transaction (both stores); job-only `Reconcile` is refused while the job has a `STARTED` external operation | `RejectedConfirmationMakesTheOutcomeUnknownWithoutCallingTheProviderAgain`, `ConfirmationThatNeverReachesTheStoreMakesTheOutcomeUnknown`, `LostConfirmationAcknowledgementIsRecognizedOnRetry`, `UnrecordedConfirmationLeavesTheJobUnknownNotCompleted`, `test_lost_confirmation_is_unknown_not_completed`, `ReconcileExternal*` and `JobOnlyReconcileIsRefusedWhileAnExternalOperationIsUnresolved` (both stores), `FailedReconciliationLeavesJobAndOperationUnchanged`, `InvariantCheckerReportsJobOperationDivergence`, checker `I8 completed job has unresolved external operation` and `I8 reconciled operation disagrees with job` |
| I9 | `CommitCheckpoint`: the current-assignment check, under the store mutex in memory and a `FOR UPDATE` job-row lock in PostgreSQL, before any read or write; `progress_step` is only raised. `CommitCheckpoint` over gRPC is that one store call | `StaleGenerationCannotCommitCheckpoint`, `CommitAfterReclaimIsStale`, `NewerGenerationSupersedesHigherSteps`, `ProgressNeverDecreases`, `NonIncreasingStepConflicts`, `DuplicateCheckpointIsIdempotent` (both stores), checker `I9 checkpoint generation above job` and `I9 checkpoint step above progress`, `CheckpointGrpcTest.CommitCheckpointStatusMapping`, fault `stale_checkpoint_after_reassignment` |
| I10 | Blob side only: `FsBlobStore::Put` hashes the bytes it writes, syncs the file before `rename` and the shard directory before reporting success; `Read` returns bytes only if size and digest match (`src/blob/fs_blob_store.cpp`). `CommitCheckpoint` stats the blob (regular file, exact size) before the store call, else `ABORTED` (`src/coordinator/coordinator_service.cpp`). On load, `Read` checks size and digest and the worker checks the header and step; a read error that says nothing about the data fails the attempt instead of restarting the job (`src/worker/train_checkpoint.cpp`) | `FsBlobStore.RoundTrip`, `DetectsCorruptAndTruncatedBlob`, `PutRepairsCorruptCopy`, `PutReturnsDigestOfWrittenBytes`, `InitFsyncsEveryDirectory`, `CrashMidWriteLeavesNoPartialBlob`, `DiskFullFailsPutCleanly`, `FsyncFailureFailsPut`, `StatChecksTypeAndSizeWithoutReading`, `CheckpointGrpcTest.MissingBlobIsAborted`, `Train.CorruptNewestFallsBackToOlder`, `Train.AllCorruptStartsFromScratch`, `Train.BlobOfAnotherStepIsNotUsed`, `Train.UnusableStoreNeverStartsFromScratch`, `Train.FailedLoadBacksOffWithoutRunningAStep`, faults `crash_mid_put`, `crash_before_commit`, `crash_after_commit`, `corrupt_checkpoint_falls_back`, `both_checkpoints_corrupt_start_from_scratch`, `missing_checkpoints_start_from_scratch`, `disk_full_job_completes`, `reserve_reached_job_completes` |
| I11 | Store side: `PruneTerminalCheckpoints` removes rows of `COMPLETED` and `FAILED` jobs only; `ReferencedDigests` lists the digest of every remaining row. Coordinator side: a session advisory lock on a dedicated connection (`src/store/pg_artifact_lock.*`), checked before every commit; the directory's marker holds the database and schema identity (`src/coordinator/artifact_store.*`); commits hold the collection gate shared across the blob check and the store call. Collector (`src/coordinator/blob_gc.*`): takes `GcGate` (writer-preferring, bounded wait) exclusively, queries `ReferencedDigests`, verifies that the lock session is the same as before the query, then unlinks unreferenced files older than the grace whose inode and mtime are unchanged, asking for the session again every 32 unlinks and stopping after 1 s; grace floor 30 s. The query uses a pool connection, so the session comparison stands in for running it on the lock connection. Residual: the check and the unlinks are not atomic. If this coordinator's session dies after its last check, a second one can take the lock and commit a blob this cycle then unlinks: one re-put between the collector's `lstat` and `unlink`, or one already older than the grace whose commit is retried without a re-put. The row then has no blob, which verification on load catches. The window is at most 32 unlinks | `PruneRemovesOnlyTerminalCheckpoints`, `SharedDigestStaysReferenced` (both stores), `InvariantCheckerPassesAfterPruning`, `SecondCoordinatorWithBlobDirRefusesToStart`, `LockReleasedWhenSessionEnds`, `LostLockSessionSuspendsCommits`, `DirectoryOfAnotherSchemaIsRejected`, `FirstStartWritesStoreIdentity`, `HungPingDoesNotStallOtherCommits`, `ReacquireRefusesAChangedIdentity`, `FsBlobStore.ConcurrentInitializersCannotBothSucceed`, `BlobGc.DeletesOnlyOldUnreferenced`, `BlobGc.RacingCommitNeverLeavesDanglingRef`, `BlobGc.RePutAfterCollection`, `BlobGc.RemovesStaleTempFiles`, `BlobGc.GraceBelowFloorIsRejected`, `BlobGc.CoordinatorFlagsEnforceTheGraceFloor`, `BlobGc.LostLockDeletesNothing`, `BlobGc.SessionLostMidwayStopsTheUnlinks`, `BlobGc.DefersUnlinksBeyondTheTimeBudget`, `BlobGc.ReferenceQueryGivesUpOnALockedTable`, `BlobGc.FailedReferenceQueryReleasesTheGate`, `BlobGc.QueuedCommitProceedsOnceGcGivesUp`, `BlobGc.GivesUpOnBlobsWhileACommitHangs`, `GcGate.OverlappingReadersDoNotStarveTheWriter`, `FsBlobStoreListing.RemovesOnlyTheFileThatWasListed`, faults `second_coordinator_refuses_to_start`, `gc_racing_commit_never_leaves_dangling_ref` |
| I12 | `ReclaimExpired` and `Fail` count the ending attempt (0 if `progress_generation` is its generation, else +1) and re-queue only below both limits, in the statement that changes the state (both stores); `CHECK attempts_within_limit` and `stall_valid` | `DefaultStallLimitMatchesOldBehaviour`, `StallLimitStopsRetries`, `ProgressResetsStallCount`, `RecomputationIsNotProgress`, `StallTerminationWithStartedOperationIsUnknown`, `RetriedFinalFailAfterStallIsAccepted` (both stores), `InvariantCheckerReportsStallLimitViolations`, `ReclaimSkipsACommittingCheckpointAndThenCountsItAsProgress`, `FailWaitingBehindACheckpointCommitCountsItAsProgress`, checker `I12 stall limit reached but job still runnable` |
| I13 | `CommitCheckpoint` checks for a `STARTED` external operation of the job after the lock, in a new statement, so an intent committed by a `BeginExternal` it waited for is seen | `CheckpointRejectedWhileExternalUnresolved`, `CheckpointAllowedAfterConfirm` (both stores), `CheckpointRacingBeginExternalIsOrdered`, checker `I13 checkpoint while external operation unresolved`, fault `no_checkpoint_over_unresolved_charge` |
| I14 | The supervisor returns, or lets an exception out, only after it sent `SIGKILL` to the group while the leader was still unreaped (so the group id cannot have been reused), reaped the leader, and `waitid(P_PGID)` answered `ECHILD`; as child subreaper the worker is the parent of orphaned members. The session's destructor does this on every unwind path. One deadline (`SupervisorOptions::reap_timeout`, 60 s) covers both, and on expiry the worker exits (`src/worker/supervisor.cpp`). A descendant that leaves the group is logged, not contained. Precondition: one `Supervisor` per process and no other child-spawning code, since leftovers are reaped with `waitid(P_ALL)`; a second live `Supervisor` is refused, and `Run` refuses to spawn until `SelfCheck` made the process the subreaper with `SIGCHLD` at its default | `Supervisor.GrandchildIsKilledAndReaped`, `SignalsGroupBeforeReapingLeader`, `RunRequiresSelfCheck`, `SecondSupervisorInProcessIsRefused`, `ReapDeadlineExitsWorker`, `ExceptionInSupervisorStillReapsBeforeReturn`, `NoLeakOver1000Tasks`, `LogsEscapedDescendant` |
| I15 | The task protocol has no job id or generation field and no report message (`proto/epochflow/task/v1/task.proto`); `IpcWorkSource` ignores those arguments and throws on `Acquire`, `Renew` and the report methods. The supervisor adds the id and generation of the assignment it runs, forwards one request at a time, and once cancelled answers a new one `STALE` without forwarding it (`src/worker/supervisor.cpp`). The coordinator fences the forwarded call as in thread mode (I3) | `Supervisor.ChildRequestCarriesAssignmentGeneration`, `StaleGenerationThroughProxyIsRejected`, `SecondOutstandingRequestIsViolation`, `SameOperationFromTwoAttemptsMakesOneEntry`, `ThrowingCallReachesTheTaskAsCallFailed`, `IpcWorkSource.*` |
| I18 | The task arms `PR_SET_PDEATHSIG(SIGKILL)` first and exits if `getppid()` is not the pid in `--parent-pid` (`src/ipc/task_process.cpp`). The signal follows the spawning thread, which stays in the supervisor until the task is reaped. Descendants of a task do not inherit it | `Supervisor.WorkerSigkillKillsTask`, `TaskBinary.ExitsIfParentIsWrong`, `TaskProcess.HardeningIsApplied` |

## Related documents

- [Architecture](architecture.md)
- [Testing](testing.md)
- [ADR 0002: job state model and fencing rules](decisions/0002-job-state-model-and-fencing-rules.md)
- [Storage](storage.md)
- [ADR 0005: idempotent operations and UNKNOWN outcomes](decisions/0005-idempotent-operations-and-unknown-outcomes.md)
- [ADR 0006: operation-level reconciliation](decisions/0006-operation-level-reconciliation.md)
- [ADR 0008: generation-fenced checkpoints](decisions/0008-generation-fenced-checkpoints.md)
