---
title: "Phase B epics and stories"
type: epics
status: draft (proposed, awaiting user review)
created: 2026-12-27
sources: [prd.md, architecture.md]
---

# Phase B: epics and stories

## Order and rules

E0 -> E1 -> E2 -> E3 -> E4 -> E5 -> E6 -> E7. Each story is one reviewable unit
(one commit, or a short series split as interface, implementation, tests, docs
per AGENTS.md), leaves the build and existing tests green, and leaves
`--isolation=thread` behaving as before. The `--isolation` flag appears only in
story 3.4, after cancellation on lease loss (3.3), when process mode can run
every built-in task safely; before that the supervisor is reachable from tests
only. Story 3.2b comes before 3.4 because `train` with checkpoints is a built-in
task, so process mode cannot be enabled without commit forwarding. The I5 fix and
Phase A are already on `main` (story 0.3). Write the listed tests first and see
them fail. Test names are proposals.

| Safety case | Story |
| --- | --- |
| Lease loss mid-effect | 3.3, 4.1, 7.1 |
| Worker-local fault | 2.4, 7.1 |
| Exception in the supervisor | 2.3 |
| Stale generation via the proxy | 3.1, 3.2b, 7.1 |
| Child crash with an open intent | 3.2, 5.1, 7.1 |
| Duplicate request | 1.2, 3.1, 3.2 |
| Worker crash leaving a child | 2.1, 7.1 |
| Grandchild ignoring `SIGTERM` | 2.3, 3.3, 7.1 |
| Process-group id reuse | 2.3 |

## E0: Decisions and method are fixed before code

**Outcome:** The user approves what will be built and how it will be judged.
**Done when:** ADRs 0010-0012 Accepted, methodology committed, prerequisites on
`main`.

### Story 0.1: Accept the Phase B decisions

Covers: all FR (planning). Depends on: none. **Status: done** (accepted 2026-12-28).

1. **Given** OQ-B1..B9, decided 2026-12-27, **when** the user reviews the revised
   package, **then** ADRs 0010-0012 are Accepted or revised.

**Failing tests first:** none (documentation).
**Docs:** ADRs 0010-0012, README links, architecture.md "Planned evolution".

### Story 0.2: Freeze the benchmark methodology

Covers: G5, NFR-B1..B9. Depends on: 0.1. **Status: done** (frozen 2026-12-28).

1. **Given** the draft, **when** it is committed before any Phase B run,
   **then** AC-B1..B12 each have a numeric or yes/no threshold and later changes
   are dated amendments.

**Failing tests first:** none. **Docs:** docs/benchmarks/phase-b/methodology.md.

### Story 0.3: Prerequisites on main

Covers: FR-B7, FR-B11. Depends on: none. **Status: done.**

1. **Given** the I5 fix and Phase A, **when** Phase B code starts, **then** both
   are merged: the I5 fix is commit `ab6fea7`, and Phase A (including
   `JobFailed::backoff`) is on `main`.

**Failing tests first:** delivered by those changes.

## E1: A task binary speaks the protocol

**Outcome:** A task can run over a socket with no coordinator.

### Story 1.1: Frame and message the protocol

Covers: FR-B3. Depends on: 0.1.

1. **Given** frames split at every byte boundary, **when** decoded, **then** the
   messages equal the originals.
2. **Given** length 0 or above 8 MiB, **when** the header arrives, **then** an
   error before any allocation of that size.
3. **Given** non-UTF-8 bytes in an operation id or reason, **when** round
   tripped, **then** they are preserved.
4. **Given** the `epochflow-task` link line, **when** inspected, **then** no gRPC
   library is linked.

**Failing tests first:** `Frame.ReassemblesSplitInput`, `Frame.RejectsOversizeAndZero`,
`TaskProto.PreservesNonUtf8`.
**Docs:** protocol.md "Task protocol".

### Story 1.2: Proxy work source in the child

Covers: FR-B2, FR-B3, I15. Depends on: 1.1.

1. **Given** each of the four proxied calls against a scripted peer, **when**
   called, **then** the request omits job id and generation and the reply maps
   to the same `WorkSource` result.
2. **Given** `call_failed`, **then** the call throws.
3. **Given** a reply of the wrong kind, **then** it throws and no later call
   succeeds.
5. **Given** a closed peer, **when** writing, **then** an error, not `SIGPIPE`.
4. **Given** `Renew` or a report method, **then** `std::logic_error`.

**Failing tests first:** `IpcWorkSource.MapsEveryReply`,
`IpcWorkSource.FailedCallThrows`, `IpcWorkSource.WrongReplyIsFatal`,
`IpcWorkSource.ClosedPeerIsNotSigpipe`.
**Docs:** protocol.md.

### Story 1.3: The `epochflow-task` binary

Covers: FR-B2, FR-B9, I18, I19. Depends on: 1.2.

1. **Given** a parent pid that is not `getppid()`, **when** started, **then** it
   exits without sending anything.
2. **Given** start, **then** it sends `Hello` and nothing else before
   `TaskStart`, is non-dumpable, and fd 3 is `CLOEXEC`.
3. **Given** an echo `TaskStart`, **then** a success `Result` equal to the
   thread-mode result, and exit 0.
4. **Given** `SIGTERM` during simulated work, **then** the handler sees the stop
   token and a `Result` is sent.
5. **Given** a throwing handler, **then** a retryable failed `Result`.

**Failing tests first:** `TaskBinary.ExitsIfParentIsWrong`,
`TaskBinary.EchoMatchesThreadMode`, `TaskBinary.SigtermRequestsStop`,
`TaskBinary.SendsNothingBeforeTaskStart`.
**Docs:** architecture.md implementation map; Dockerfile note.

## E2: The worker can spawn, watch, and reap a task

**Outcome:** A supervisor runs an echo task and never leaves a process behind.

### Story 2.1: Spawn with a clean state

Covers: FR-B2, FR-B9, FR-B12, I18. Depends on: 1.3.

1. **Given** a parent with `SIGTERM` blocked, `SIGPIPE` ignored and extra open
   descriptors, **when** a task is spawned, **then** it reports an empty mask,
   default dispositions, descriptors 0-3 only, and its own process group.
2. **Given** the parent is `SIGKILL`ed, **then** the task exits.
3. **Given** a missing binary, another protocol version, or `pidfd_open`,
   `prlimit` or the subreaper `prctl` failing (injected), **when** the
   self-check runs, **then** it fails.

**Failing tests first:** `Supervisor.ChildStartsWithCleanSignalsAndFds`,
`Supervisor.WorkerSigkillKillsTask`, `Supervisor.SelfCheckRejectsMismatch`.
**Docs:** architecture.md; testing.md.

### Story 2.2: Run a task to its result

Covers: FR-B2, FR-B4, FR-B13. Depends on: 2.1.

1. **Given** an echo assignment, **then** the returned `HandlerResult` equals the
   thread handler's and the child is reaped.
2. **Given** a 4 MiB payload and a child that reads slowly, **then** the loop
   does not block and the task completes.
3. **Given** a `Result` followed by a hang, **then** the group is killed after
   the grace and the result is returned.

**Failing tests first:** `Supervisor.EchoMatchesThreadHandler`,
`Supervisor.LargeAssignmentDoesNotBlockLoop`, `Supervisor.HangAfterResultIsKilled`.
**Docs:** architecture.md data flow.

### Story 2.3: Reap the whole group

Covers: FR-B4, I14. Depends on: 2.2.

1. **Given** a task that forks a grandchild ignoring `SIGTERM` and exits, **when**
   the supervisor returns, **then** no process of the group exists.
2. **Given** the reap sequence, **then** the group signal is sent before the
   leader is reaped (so the id cannot have been reused), verified through an
   injected system-call seam.
3. **Given** a descendant that called `setsid`, **then** a leftover is logged,
   and once it has exited it is reaped after a later task (no zombie).
4. **Given** reaping that exceeds `--task-reap-timeout-ms` (injected, leader or
   member), **then** the worker process exits non-zero without reporting; no
   wait call blocks and the loop does not spin.
5. **Given** 1000 consecutive echo tasks, **then** the open fd count does not
   grow and no zombie exists.
6. **Given** an exception thrown inside the supervisor while the child lives
   (injected), **then** the group is killed and reaped before it leaves.

**Failing tests first:** `Supervisor.GrandchildIsKilledAndReaped`,
`Supervisor.SignalsGroupBeforeReapingLeader`, `Supervisor.LogsEscapedDescendant`,
`Supervisor.ReapDeadlineExitsWorker`, `Supervisor.NoLeakOver1000Tasks`,
`Supervisor.ExceptionInSupervisorStillReapsBeforeReturn`.
**Docs:** invariants.md I14, I18.

### Story 2.4: A worker-local fault costs one attempt, then the worker stops

Covers: FR-B15. Depends on: 2.3.

1. **Given** each of: spawn or exec failure, `EMFILE`/`EAGAIN`, no `Hello`
   (exit or 5 s), a bad `Hello`, a wrong version, a `prlimit` failure, **when**
   a job runs, **then** exactly one retryable `Fail` is reported after the
   backoff, no further `Acquire` happens, and `Run` returns as unusable.
2. **Given** a running worker whose task binary is replaced by an incompatible
   one, **when** it takes the next job, **then** that job loses one attempt, the
   worker exits non-zero, and a restarted worker fails its self-check and
   acquires nothing.
3. **Given** the report fails or the lease is lost meanwhile, **then** the
   worker still exits.
4. **Given** a lease loss or shutdown during the handshake, **then** it is a
   cancel, not a fault.
5. **Given** the backoff before that report is
   `--artifact-failure-backoff-ms`, **then** the one flag's help text and
   operations.md describe both uses (checkpoints that could not be loaded, and a
   worker-local fault).

**Failing tests first:** `Supervisor.WorkerFaultsAreOneRetryableFailure`,
`Worker.StopsAfterWorkerFault`,
`e2e.task_binary_replaced_with_incompatible_version`.
**Docs:** operations.md troubleshooting; ADR 0012.

## E3: Fenced operations go through the supervisor

**Outcome:** Payment and external tasks work in process mode.

### Story 3.1: Proxy the ledger operation

Covers: FR-B3, I15, I3, I4. Depends on: 2.3.

1. **Given** a payment job, **then** the forwarded call has the assignment's job
   id and generation and the result equals thread mode.
2. **Given** the job was reassigned, **when** the old task applies, **then** the
   store rejects it and no entry is added.
3. **Given** the same operation by two attempts, **then** one entry,
   `deduplicated=true`.
4. **Given** a second request before the reply (a duplicate included), **then**
   a violation, group killed, at most one call forwarded.
5. **Given** the call throws, **then** the child gets `call_failed` and the
   outcome equals thread mode.

**Failing tests first:** `Supervisor.ChildRequestCarriesAssignmentGeneration`,
`Supervisor.StaleGenerationThroughProxyIsRejected`,
`Supervisor.SecondOutstandingRequestIsViolation`.
**Docs:** protocol.md; invariants.md I15.

### Story 3.2: Proxy external operations and track the open intent

Covers: FR-B7, I17, I5, I8. Depends on: 3.1.

1. **Given** an external job, **then** results in the confirmed, in-doubt,
   reconciled-failed, timeout, and lost-confirm cases equal thread mode.
2. **Given** `START`, then the task is killed before confirming, **then**
   `UNKNOWN`, and the provider log has at most one charge.
3. **Given** a complete `ConfirmExternal` still buffered when the child dies,
   **then** it is forwarded (the group killed first) and the failure is retryable;
   the next attempt gets `CONFIRMED`. A buffered `BeginExternal` is not
   forwarded.
4. **Given** a half-written confirm frame, **then** `UNKNOWN`.
5. **Given** a confirmation without a preceding `START`, **then** a violation and
   nothing is forwarded.
6. **Given** two short-lived processes with the same pid (injected), **then**
   their provider confirmations differ.
7. **Given** that forwarded confirm fails once with a transport error, **then**
   the supervisor retries it before classifying.
8. **Given** a failed `Result` while the intent is open, **then** `UNKNOWN`.

**Failing tests first:** `Supervisor.CrashWithOpenIntentIsUnknown`,
`Supervisor.BufferedConfirmClosesIntent`, `Supervisor.ConfirmWithoutStartIsViolation`,
`Supervisor.BufferedBeginIsNotForwarded`, `Supervisor.RetriesFailedBufferedConfirm`,
`Supervisor.FailedResultWithOpenIntentIsUnknown`,
`FileProvider.ConfirmationsAreUniqueAcrossProcesses`.
**Docs:** invariants.md I17; ADR 0005 note.

### Story 3.2b: Proxy checkpoint commits

Covers: FR-B11, FR-B14, I9, I10, I15. Depends on: 3.2.

1. **Given** a `CommitCheckpoint` from the task, **then** the forwarded call has
   the assignment's job id and generation, and each `CheckpointStatus` of
   `src/core/job.h` (`kAccepted`, `kNotFound`, `kStale`, `kConflict`,
   `kBlobMissing`, `kUnsupported`) reaches the task unchanged.
2. **Given** a `train` assignment, **then** `TaskStart` carries its refs, and
   `TaskConfig` the blob directory, reserve, load-failure backoff, `log_steps`,
   commit attempts and commit backoff.
3. **Given** an unusable blob directory at load, **then** a retryable failure
   whose `backoff` crosses the IPC and is applied by `Worker`.
4. **Given** a child `backoff_ms` above `--artifact-failure-backoff-ms`, **then**
   it is clamped to that value; **given** a negative one, a protocol violation.
5. **Given** a `train` task, **then** its log lines keep the `worker=<id>` prefix
   and the `saved step=`, `resumed from step=` and `step=` formats that
   `parse_line` in `scripts/bench_phase_a.py` reads.
6. **Given** a `--fault` with `--fault-skip` and `--fault-count`, **then** only
   the first `TaskStart` of the worker is armed, skip and count apply inside that
   task, and the next task runs unfaulted. The hooks live in
   `src/worker/faults.*`, shared by both binaries; thread mode is unchanged.

**Failing tests first:** `Supervisor.CommitStatusesReachTheTask`,
`Supervisor.LoadFailureBacksOffInWorker`, `Supervisor.ChildBackoffIsClamped`,
`Supervisor.TrainLogLinesParse`, `Supervisor.FaultIsArmedOnce`.
**Docs:** protocol.md; invariants.md I9/I10 wording (the supervisor commits with
the assignment's generation; the task process writes and syncs the blob before
sending the commit).

### Story 3.3: Escalate on lease loss

Covers: FR-B5, I16, NFR-B5. Depends on: 3.2b.

1. **Given** a cooperating task, **when** the lease is lost, **then** it exits
   on `SIGTERM` and nothing is reported.
2. **Given** a task ignoring `SIGTERM` with two grandchildren also ignoring it,
   **then** all are dead and reaped after the grace.
3. **Given** the lease is lost during the handshake, **then** the group is
   killed and no `TaskStart` work happens.
4. **Given** `--isolation=process` and a lease of L, **then** the `RenewLease`
   deadline is at most L/3; thread mode keeps `--rpc-timeout-ms`.
5. **Given** dropped renewals, **then** the group is dead no later than grace
   after the coordinator reclaims the job (no call in flight).

**Failing tests first:** `Supervisor.SigtermIgnoringTaskIsKilledAfterGrace`,
`Supervisor.LostLeaseDuringStartupCancels`,
`Client.RenewDeadlineIsClampedToThirdOfLease`,
`Supervisor.GroupDeadBeforeReassignmentPlusGrace`.
**Docs:** architecture.md recovery flow.

### Story 3.4: Enable `--isolation=process`

Covers: FR-B1, FR-B12, FR-B14. Depends on: 3.3.

1. **Given** no flag or `--isolation=thread`, **then** behaviour and all existing
   tests are unchanged.
2. **Given** `--isolation=process`, **then** the e2e smoke and restart tests pass.
3. **Given** process mode and each existing fault, the Phase A ones included,
   **then** the faults that live in the handler act in the task
   (table in architecture.md) and the invariant checker reports 0 rows.
5. **Given** `pause-before-effect`, **when** the child is resumed first and then
   the worker, **then** the stale rejection is logged and no effect is applied.
4. **Given** a task flag with thread mode, or a failed self-check, **then** exit
   non-zero and 0 jobs acquired.
6. **Given** a process-mode worker with a `--fault`, **when** it runs further
   jobs after the fault fired in a task, **then** it does not fire again.

**Failing tests first:** `e2e.smoke_process`, `e2e.restart_process`,
`test_faults.py` process-mode variants.
**Docs:** operations.md (flags, deploy both binaries), README.

## E4: Cancellation is enforced

**Outcome:** A task stops after lease loss whether or not it cooperates.

### Story 4.1: No new effects after cancellation

Covers: FR-B5, I16. Depends on: 3.4.

1. **Given** cancellation, **when** the task sends a ledger or begin request,
   **then** it gets `STALE` and nothing is forwarded. A checkpoint commit gets
   the same after lease loss; under timeout or shutdown (lease still held) it is
   forwarded and the coordinator fences it.
2. **Given** a provider call in progress when the lease is lost and finishing
   within the grace, **then** the confirmation is recorded.
3. **Given** the same taking longer than the grace, **then** the intent stays
   `STARTED`; the next attempt (or reclaim on the last one) ends `UNKNOWN`, with
   one charge.
4. **Given** the lease is lost while a proxied call is blocked, **then**
   `SIGTERM` follows the call's return and the coordinator's fencing decides the
   call.

**Failing tests first:** `Supervisor.NoNewEffectAfterLeaseLost`,
`Supervisor.ConfirmIsForwardedAfterLeaseLost`,
`Supervisor.CommitIsForwardedAfterTimeout`,
`Supervisor.LeaseLostMidRequestCancelsAfterReply`.
**Docs:** invariants.md I16.

### Story 4.2: Forced worker shutdown

Covers: FR-B10. Depends on: 4.1.

1. **Given** one `SIGTERM`, **then** the running job finishes and is reported.
2. **Given** a second, **then** the task is cancelled, a retryable failure (or
   `UNKNOWN`) is reported, and the worker exits 0.
3. **Given** a second signal during a grace, **then** `SIGKILL` at once.
5. **Given** `SIGSTOP`/`SIGCONT` while `main` waits for signals, **then** the
   wait resumes (`EINTR`).
4. **Given** thread mode, **then** as today.

**Failing tests first:** `e2e.second_signal`,
`Supervisor.ShutdownWithOpenIntentIsUnknown`.
**Docs:** operations.md.

## E5: Limits and classification

### Story 5.1: Classify every ending

Covers: FR-B6, FR-B13. Depends on: 4.2.

1. **Given** fixtures for `SIGSEGV`, `SIGABRT`, `SIGKILL`, `exit(0)`/`exit(3)`
   without a result, and a garbage frame, **then** each yields the reason in the
   classification table, retryable without an open intent and `UNKNOWN` with one.
2. **Given** a deterministic crash and `max_attempts=3`, **then** `FAILED` after
   3 attempts, attempt outcomes `REQUEUED, REQUEUED, FAILED`, same worker alive,
   no delay before any report.
3. **Given** a timeout or shutdown and a child result with `retryable=false`,
   **then** the reported failure stays non-retryable.

**Failing tests first:** `Supervisor.ClassifiesEachEnding` (table-driven),
`Supervisor.CancelKeepsNonRetryable`, `test_task_crash_is_retried_and_bounded`, `test_task_crash_with_open_intent_is_unknown`.
**Docs:** operations.md troubleshooting; architecture.md failure table.

### Story 5.2: Timeout and memory limit

Covers: FR-B8, I19, NFR-B6. Depends on: 5.1.

1. **Given** a spinning task and a timeout, **then** cancelled and reported with
   reason "timeout", not the handler's text.
2. **Given** a success within the grace after the timeout, **then** success.
3. **Given** an allocating task above `--task-memory-mb`, **then** a failed
   result or signal, never a success, and the log shows limit and peak RSS. For
   `train`, two cases differ: `bad_alloc` while loading checkpoints is a
   retryable failure with the load backoff (5 s default), not reported at once;
   while saving, the checkpoint is skipped and the task continues (and may then
   succeed).
4. **Given** any task, **then** `RLIMIT_CORE` is 0 and limits are readable in the
   child when `TaskStart` arrives.
5. **Given** a memory limit below 256 MiB, **then** startup fails.

**Failing tests first:** `Supervisor.TimeoutOverridesHandlerText`,
`Supervisor.MemoryLimitFailsAllocation`, `Supervisor.LimitsAreSetBeforeTaskStart`.
**Docs:** operations.md (sizing rule), invariants.md I19.

## E6: Checkpoints work under isolation

### Story 6.1: Checkpoint recovery under isolation

Covers: FR-B11, I9-I13. Depends on: 5.1, 3.2b.

1. **Given** a `train` job in process mode, **then** the digest equals the
   thread-mode reference.
2. **Given** the task is killed after a commit, **then** the attempt is
   `REQUEUED` (not `LEASE_EXPIRED`) and the next one resumes from that commit.
3. **Given** a commit after reassignment, **then** stale, no row, task stops.
4. **Given** kill during `Put`, between `Put` and commit, and with a commit
   buffered at exit, **then** 0 dangling references.
5. **Given** progress and then a crash, **then** `stalled_attempts` resets.

**Failing tests first:** `Supervisor.TrainMatchesThreadDigest`,
`test_task_crash_resumes_from_checkpoint`.
**Docs:** architecture.md, protocol.md.

## E7: Faults, measurements, and documentation

### Story 7.1: Process-level fault scenarios

Covers: FR-B14, NFR-B8, NFR-B9. Depends on: 6.1.

1. **Given** each of: task crash after a ledger effect; task crash after a
   charge; worker `SIGKILL` mid-task; frozen worker reassigned and resumed; lease
   lost mid-provider-call; grandchild ignoring `SIGTERM`; duplicate jobs with
   one operation id; coordinator `SIGKILL` during proxied calls; task binary
   replaced mid-run; dropped renewals, **then** the state matches the failure
   table, 0 checker rows, no duplicate effect, and no
   task process remains.
2. **Given** the chaos matrix in process mode with a task-kill action added and
   "pause" stopping the worker and its task group, **then** every run passes its
   existing checks.

**Failing tests first:** `test_worker_sigkill_leaves_no_task`,
`test_lease_lost_mid_charge`, `test_grandchild_ignoring_sigterm`,
`bench.matrix_smoke` with `--isolation=process`.
**Docs:** testing.md.

### Story 7.2: Benchmark harness

Covers: NFR-B1..B9. Depends on: 7.1, 0.2.

1. **Given** plan logic, **then** seeded order is stable, resume skips finished
   runs, exclusions keep a reason.
2. **Given** reaped children, **then** their CPU is counted as worker CPU.
3. **Given** a smoke configuration, **then** every experiment produces rows and a
   summary.

**Failing tests first:** `bench.phase_b_logic`, `bench.phase_b_smoke`,
`capacity_logic` child-CPU case.
**Docs:** testing.md, operations.md.

### Story 7.3: Run, report, and apply the gate

Covers: G5, AC-B1..B12. Depends on: 7.2.

1. **Given** the frozen methodology on a quiet host, **then** summary.md marks
   each AC met, not met, or inconclusive with data.
2. **Given** the gate result, **then** the default of `--isolation` follows it,
   as its own commit.

**Failing tests first:** none (measurement); blocking checks are in the harness.
**Docs:** docs/benchmarks/phase-b/summary.md.

### Story 7.4: Finish documentation and diagrams

Covers: AGENTS.md done criteria. Depends on: 7.3.

1. **Given** Phase B merged, **then** architecture, protocol, invariants,
   operations, testing, README and the D2 diagrams match the code (including no
   `seq` in the IPC flow and kill before drain), and no performance statement lacks a
   result link.

**Failing tests first:** none (documentation).
