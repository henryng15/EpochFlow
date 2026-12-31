# Architecture

## Purpose

Describes EpochFlow's components and their data and control flows. This page
tracks what exists.

## Context and terminology

- **Job:** a unit of work with a payload, a lifecycle state, and a result.
- **Coordinator:** assigns jobs, grants leases, and decides recovery.
- **Worker:** acquires a job, renews its lease, executes the job, and reports a
  result.
- **Lease:** time-limited permission for one worker to execute one job.
- **Generation:** a per-job counter incremented on every assignment; it is the
  fencing token that rejects requests from stale assignments.
- **Reclaim:** recovery of jobs whose lease deadline has passed.

## Design

Current status: **version 1 complete**, Phase 2 P0 and P1 done
([roadmap](../README.md#status)). A coordinator process serves the gRPC API over
PostgreSQL (`--dsn`) or, without it, an in-memory store; worker processes pull jobs and run demonstration tasks
whose side effects are deduplicated (owned ledger) or guarded against blind
repetition (external provider). The in-process `LocalRunner` remains for tests
and runs the same `Worker` code.

**Phase A (checkpoints and resumable execution) is implemented.** With
`--blob-dir`, workers save content-addressed checkpoints of `task=train` to a
shared directory and record them with the generation-fenced `CommitCheckpoint`;
a later attempt resumes from the newest valid one
([data flow](#checkpoint-save-and-resume)). The coordinator owns the directory
(one per schema, advisory lock, I11), checks a blob before recording it (I10,
[protocol](protocol.md#checkpoints)), and collects unreferenced blobs behind a
gate that commits hold shared
([operations](operations.md#artifact-garbage-collection)). `--stall-limit`
bounds attempts that make no checkpoint progress (I12). The Compose deployment
shares the directory as a named volume
([operations](operations.md#docker-compose)). **Phase B (process isolation and
enforced cancellation) is implemented** behind `--isolation=process`
([design](#phase-b-process-isolation)); `thread` stays the default because the
benchmark gate was not met ([report](benchmarks/phase-b/report.md)).

### Diagram walkthrough

Read the maps in order: **system A–F → job #42 → component internals →
failure and effect paths**. Letters in the detailed diagrams refer to the
components in the system map; the job example spells out their names.

### 1. System map: A–F

![Distributed deployment: CLI, coordinator, workers, PostgreSQL, simulated provider, artifact directory](diagrams/architecture.svg)

The arrows describe communication, not a chronological sequence. Workers poll
the coordinator independently; the coordinator does not push assignments.
The provider is a file-backed simulator, not a network payment integration.
F, the artifact directory, is used only with `--blob-dir`. Colours mark what
Phase A changed ([legend](diagrams/README.md)).

### 2. A–D: follow job #42

This is one payment through the system map above. The same job, worker, and
generation appear in the component and recovery diagrams below.

![Job 42 through client, coordinator, database, and worker](diagrams/job-execution-example.svg)

### 3. B–C: coordinator and store

- **Coordinator:** `CoordinatorService` makes one atomic `JobStore` call per
  RPC; the `Reclaimer` returns expired leases to `PENDING`. Without `--dsn` it
  uses `InMemoryJobStore` instead of PostgreSQL. With `--blob-dir` it also
  holds the schema's artifact lock and runs the `BlobGc` thread.
- **Worker:** a `Worker` over `CoordinatorClient` (a `WorkSource`); its
  `LeaseKeeper` thread renews every lease/3, the task gets a `lease_lost`
  token, and reports carry the generation and are retried if the ack is lost.
  With `--blob-dir`, a `train` task reads and writes checkpoint blobs through
  `FsBlobStore`.
- gRPC is plaintext (see Trade-offs).

The store makes every change atomically and enforces fencing; the coordinator
service, workers, and runner hold no authoritative state, so a coordinator can
crash and restart without losing jobs. PostgreSQL uses conditional updates and
transactions to enforce these rules, and its clock decides lease expiry. Details:
[protocol.md](protocol.md), [storage.md](storage.md).

![Worker claim through the coordinator and PostgreSQL](diagrams/coordinator-flow.svg)

On concurrent claims PostgreSQL locks a pending row with `SKIP LOCKED`, then
atomically marks it running and increments its generation and attempt. The
coordinator returns the resulting assignment to the requesting worker. Other
RPCs similarly delegate state changes to the store; the reclaimer runs on a
separate thread in the coordinator process.

### 4. D: worker execution

![Worker polling, execution, lease renewal, and reporting](diagrams/worker-flow.svg)

Each worker runs one job at a time, on a worker thread by default or, with
`--isolation=process`, in an `epochflow-task` process per job
([Phase B](#phase-b-process-isolation)). While its handler runs, a separate
`LeaseKeeper` thread renews the lease. An empty poll is followed by backoff;
after reporting or discarding a result, the worker polls again. Failed reports
are retried with the same generation; exhausted retries leave recovery to lease
expiry.

### 5. D: task choices

This expands “Execute task” above. Job #42 in the README takes the payment path;
echo and external are alternatives for other payloads. The external path reaches
E, the simulated provider in the system map.

![Worker task choices: echo, payment, and external](diagrams/task-paths.svg)

### 6. B–D: lease recovery and fencing

![Lease expiry, reassignment, and stale worker rejection](diagrams/recovery-flow.svg)

The reclaimer marks an expired job `PENDING` if attempts remain and the stall
limit is not reached (I12), otherwise `FAILED` (`UNKNOWN` if it has an
unconfirmed external operation). The next claim increments its generation. Expiry alone does not fence the old worker: a
result can still be accepted after the deadline but before reclaim changes the
state.

A worker that cannot renew discards its result. In thread mode the handler is
only asked to stop. With `--isolation=process` it is stopped: the supervisor
sends `SIGTERM` to the task's process group and `SIGKILL` after
`--task-kill-grace-ms` (at once if the task has not been given its work yet),
and returns only when the group is reaped (I14). `RenewLease` then gets at most
a third of the lease, so the loss is seen before the job can be reclaimed and
the old group is dead within the grace of that reassignment (I16). A proxied
RPC in flight delays this by up to one `--rpc-timeout-ms` (two if a
confirmation is also forwarded), and a frozen worker acts only once it runs
again; fencing covers both.

### 7. C: job lifecycle

![Job lifecycle: PENDING, RUNNING, COMPLETED, FAILED, UNKNOWN](diagrams/job-lifecycle.svg)

Only the current assignment can move a job out of `RUNNING`; only an operator
moves it out of `UNKNOWN`. Rules and their rationale:
[ADR 0002](decisions/0002-job-state-model-and-fencing-rules.md).

### Fencing in detail

![Fencing: a frozen worker's late CompleteJob is rejected as stale](diagrams/fencing.svg)

A worker that loses its lease keeps running until it notices. Its late report
carries the old generation, matches no row, and is rejected with
`FAILED_PRECONDITION`; the newer assignment's result stands (invariant I3).

### 8. B–E: side effects

- **Payment (owned ledger):** `ApplyLedgerOperation(op)` is one store
  transaction: fence check, operation row, ledger entry. Repeating `op` returns
  the same entry.

![Payment operation checks and deduplication](diagrams/ledger-flow.svg)

- **External provider:** EpochFlow cannot deduplicate the provider, so it
  records intent first and never calls twice when the outcome is unclear:

![External effect: intent, confirmation, UNKNOWN, reconciliation](diagrams/external-effect.svg)

An `operation_id` (payload `op`, default `job-<id>`) names one logical effect
across attempts and duplicate jobs. Details:
[ADR 0005](decisions/0005-idempotent-operations-and-unknown-outcomes.md),
[ADR 0006](decisions/0006-operation-level-reconciliation.md).

### Checkpoint save and resume

After step `k` of a `task=train` job, if `checkpoint_every > 0` divides `k`,
`k < steps` and the lease is not lost, the worker serializes the state, writes it
with `FsBlobStore::Put` and calls `CommitCheckpoint(job, generation, k, digest,
size)`. Saving is synchronous and never fatal:

| Outcome | Worker action |
| --- | --- |
| Accepted | Continue |
| Stale or not found | Stop the task before the next step |
| Conflict, or coordinator without an artifact store | Log, continue without this checkpoint |
| Blob missing (`ABORTED`) | Write again, commit once more; then log and continue |
| Write error (disk full, reserve reached, I/O) | Log, continue |
| Commit outcome unknown (transport error) | Retry up to the report retry count (the commit is idempotent), then log and continue |

On the next attempt the assignment carries up to two refs, newest first. The
worker takes the first whose blob reads back with that size and digest and whose
header matches the job and the ref's step; it skips a missing or mismatching
one, and starts from step 0 if none is left. If it cannot read at all (no
`--blob-dir`, the directory does not open, `EIO`, `EACCES`, or loading throws,
for example out of memory), it runs no step and
reports a retryable failure carrying a backoff (`JobFailed::backoff`): the
`Worker` waits before reporting, still renewing the lease, and again before its
next acquire, so that another worker can take the job. A worker with
`--blob-dir` also checks the directory before its first acquire and exits if it
cannot use it.

### In-process mode

`LocalRunner` wires N `Worker`s to the store through `StoreWorkSource` and runs
one `Reclaimer`: the same components without gRPC.

## Invariants and failure semantics

See [invariants.md](invariants.md).

| Failure | Behavior |
| --- | --- |
| Second termination signal (`--isolation=process`) | Task cancelled; retryable failure, or `UNKNOWN` with an unconfirmed external operation; the worker exits 0 |
| Task process crashes, exits without a result or breaks the protocol (`--isolation=process`) | Retryable failure naming how it ended, reported at once; `UNKNOWN` with an unconfirmed external operation; the worker keeps running |
| Task timeout (`--task-timeout-ms`) | Task cancelled; retryable failure `task cancelled: timeout`, or `UNKNOWN` with an unconfirmed external operation; a success within the grace counts |
| Allocation beyond `--task-memory-mb` | Fails inside the task: a failed result or a crash, as above. `train`: while loading checkpoints a retryable failure after the load backoff; while saving the checkpoint is skipped |
| Handler throws | Retryable failure; re-queued while attempts remain and the stall limit is not reached (I12) |
| Renewal rejected or errors (including RPC failure) | Handler is cancelled via its stop token; result discarded |
| Result report fails in transport | Retried with the same generation (idempotent); if all tries fail, lease expiry recovers the job |
| Worker killed (SIGKILL) | Lease expires, job reclaimed and re-run with a new generation |
| Worker crashes after an owned effect, before reporting | Re-run deduplicates: the original ledger entry is returned |
| Worker paused, resumes after reassignment | Its effect and its report are rejected as stale; nothing changes |
| Same logical request submitted twice | One effect; the second job reports the deduplicated entry |
| `operation_id` reused with different content | Job fails without retry (conflict) |
| External provider times out | Job `UNKNOWN`; not retried until an operator reconciles the job and its operation together ([ADR 0006](decisions/0006-operation-level-reconciliation.md)) |
| Worker crashes during an external call | Next attempt finds the unconfirmed intent and reports `UNKNOWN` instead of charging again |
| Provider charged, but the confirmation is rejected or never recorded | Job `UNKNOWN`, not `COMPLETED` (I8); the provider is not called again |
| Coordinator crash and restart (PostgreSQL) | All committed state survives; leases keep their deadlines; expired ones are reclaimed after restart |
| Coordinator restart (in-memory mode) | All state lost |
| PostgreSQL unavailable | RPCs fail with `UNAVAILABLE`; no state changes; work resumes when it returns |
| Database connection lost | Outcome of the in-flight call unknown (`UNAVAILABLE`); the pool reconnects |
| Worker stops renewing (crash, pause) | Reclaim re-queues the job after the deadline; the old generation is rejected afterwards |
| Result arrives after the deadline, before reclaim | Accepted (no newer assignment exists) |
| Duplicate result for the same generation | Same content: accepted, no change. Different: conflict, no change |
| Store throws during a worker step | Worker backs off; any held lease expires and is reclaimed |

## Implementation map

| Path | Contents |
| --- | --- |
| `src/core/job_state.*` | States and transition table |
| `src/core/job.*`, `src/core/clock.h` | Records, assignment, commit status, time types |
| `src/core/job_store.h` | `JobStore` contract (atomicity, fencing, errors) |
| `src/store/in_memory_job_store.*` | Mutex-guarded reference store |
| `src/store/pg_job_store.*`, `src/store/pg_connection_pool.*` | PostgreSQL store and connection pool |
| `src/store/migrations.*`, `sql/migrations/` | Schema and embedded migrations |
| `src/blob/*` | Content-addressed artifact store and SHA-256 |
| `src/store/pg_artifact_lock.*` | One coordinator per schema: advisory lock session and store identity |
| `src/coordinator/artifact_store.*`, `src/coordinator/artifact_access.h` | Coordinator startup with `--blob-dir`; what `CommitCheckpoint` needs of it |
| `src/worker/lease_keeper.*` | Background lease renewal with lost-lease signal |
| `src/worker/work_source.h`, `src/worker/worker.*` | Worker loop over a `WorkSource`; report retries |
| `src/coordinator/reclaimer.*` | Periodic expired-lease recovery |
| `src/coordinator/blob_gc.*`, `src/coordinator/gc_gate.*` | Periodic artifact garbage collection; the gate between it and checkpoint commits |
| `src/coordinator/coordinator*.*` | gRPC service and server |
| `src/client/coordinator_client.*` | gRPC client (`WorkSource`); with process isolation, `RenewLease` deadline of at most a third of the lease |
| `src/rpc/convert.*` | Wire conversion and status mapping |
| `src/worker/tasks.*`, `src/worker/external_provider.*` | Demonstration tasks and the simulated provider |
| `src/worker/train.*`, `src/worker/train_checkpoint.*` | `task=train` workload; saving and resuming its checkpoints |
| `src/worker/faults.*` | `--fault` hooks on effects, checkpoint saves and commits, linked by the worker and the task; `kTaskFaults` lists those that act in the task process. Lost-message, lease-loss and `checkpoint-over-charge` faults stay in `apps/worker_main.cpp` |
| `src/runner/local_runner.*` | In-process workers and reclaimer |
| `proto/epochflow/task/v1/`, `src/ipc/frame.*`, `src/ipc/channel.*` | Task protocol messages (protobuf only) and framing |
| `src/ipc/ipc_work_source.*`, `src/ipc/task_process.*` | `WorkSource` and process hardening inside a task process |
| `apps/task_main.cpp` | `epochflow-task`: one attempt over fd 3 |
| `src/worker/task_spawn.*`, `src/worker/supervisor.*` | Spawn, handshake, watch, kill and reap one task process; proxy its fenced operations to the worker's `WorkSource` and track open external intents (`--isolation=process`) |
| `scripts/check-invariants.sql` | SQL invariant checker |
| `apps/` | `epochflow-coordinator`, `epochflow-worker`, `epochflow-task`, `epochflowctl` |
| `Dockerfile`, `docker-compose.yml` | Image and demo deployment |
| `scripts/bench.py`, `scripts/demo-docker.sh` | Chaos benchmark and Docker demo |
| `proto/epochflow/v1/` | Protocol schema |
| `tests/contract/` | Behavioral suite every `JobStore` must pass |

## Trade-offs and limitations

- The in-memory store is not durable; use `--dsn` for anything beyond tests.
- One coordinator; no coordinator replication in v1.
- Plaintext, unauthenticated gRPC (see [protocol.md](protocol.md)).
- PostgreSQL unavailability blocks all state transitions (by design in v1).
- `LocalRunner::Stop` and worker shutdown wait for the in-flight job; a task
  that ignores its stop token can delay shutdown indefinitely.

## Phase A: checkpoints and resumable execution (implemented)

Workers save content-addressed checkpoints to a shared directory and commit them
under the generation fence, so a later attempt resumes instead of restarting.
The fault experiment passed all of its 300 runs
([E-A4](benchmarks/phase-a/e-a4/summary.md)). Recovery time is still dominated
by lease-expiry detection, not by loading
([report](benchmarks/phase-a/report.md)); all measurements are in the
[Phase A summary](benchmarks/phase-a/summary.md). Decisions:
ADR [0007](decisions/0007-content-addressed-artifact-store.md),
[0008](decisions/0008-generation-fenced-checkpoints.md),
[0009](decisions/0009-progress-aware-bounded-retries.md).

![Phase A: blob store, checkpoint commit and blob garbage collection](diagrams/evolution-1-phase-a.svg)

Flows: [checkpoint and recovery](diagrams/flow-checkpoint-recovery.svg),
[stale worker rejection](diagrams/flow-stale-worker-rejection.svg). The starting
point, with the limitations Phases A and B address, is
[evolution-0-current](diagrams/evolution-0-current.svg).

## Phase B: process isolation

`epochflow-worker --isolation=process` runs each job in an `epochflow-task`
process; `thread`, the default, is unchanged
([operations](operations.md#process-isolation)). Before its first acquire the
worker becomes the child subreaper and checks the task binary. The supervisor,
a `JobHandler` inside the `Worker` loop, then does this per attempt:

1. spawn `epochflow-task` in its own process group and open its pidfd;
2. on a valid `Hello`, set `RLIMIT_CORE=0` and, with `--task-memory-mb`,
   `RLIMIT_AS`, then send `TaskStart`;
3. wait on the socket, the pidfd and an eventfd (lost lease, forced shutdown),
   with `--task-timeout-ms` also until that deadline;
   a cancel sends `SIGTERM` to the group, then `SIGKILL` after the grace, or
   `SIGKILL` at once if `TaskStart` is not queued yet;
4. `SIGKILL` the group, read what is left, and reap every member;
5. return the task's `Result`, or a retryable failure saying how it ended. A
   failed result of a task stopped by a timeout or shutdown names that cause instead of
   the handler's text and keeps its `retryable` flag.

A worker-local fault (no usable task process) returns a failure with
`exit_worker`: `Worker` reports it after the backoff, stops acquiring, and the
process exits non-zero. Fenced requests (ledger, external operations,
checkpoint commits) are forwarded under the assignment's job id and generation,
and an external operation left open ends `UNKNOWN`
([task protocol](protocol.md#task-protocol)). A second termination signal
cancels the running task, and one that arrives while a grace is running kills it
at once.

[Checkpoint save and resume](#checkpoint-save-and-resume) works the same way
with the task process in the worker's place. The task loads, serializes and
writes the blobs in `--blob-dir`; only `CommitCheckpoint` goes through the
supervisor, under the assignment's generation. A task that dies is reported as a
failure while the lease is still held, so the attempt is re-queued without
waiting for the lease to expire, and the next one resumes from the newest
committed checkpoint. A commit the task sent before it died is still forwarded
(not after lease loss); its blob was stored before it was sent (I10).

![Phase B: supervisor in the worker and an isolated task process](diagrams/evolution-2-phase-b.svg)

One attempt, from the proxied calls to the classification of how it ended (the
frames carry no sequence number, and the group is killed before the socket is
drained):

![Cancelling and classifying an isolated task](diagrams/phase-b-cancellation.svg)

Sequence diagrams: [process isolation](diagrams/flow-process-isolation.svg),
[cancellation on lease loss](diagrams/flow-cancellation.svg),
[crash recovery](diagrams/flow-crash-recovery.svg). Decisions: ADR
[0010](decisions/0010-process-per-task-supervisor.md),
[0011](decisions/0011-task-ipc-and-fenced-proxy.md),
[0012](decisions/0012-task-cancellation-and-classification.md).

**Limits.** A SIGKILL of the worker kills only the task's group leader
(`PR_SET_PDEATHSIG`), so its grandchildren survive; descendants that leave the
group are logged, not contained. This is not a sandbox. A frozen worker cannot
enforce cancellation until it resumes.

**Measured** ([report](benchmarks/phase-b/report.md),
[methodology](benchmarks/phase-b/methodology.md)): p95 crash recovery 11 to
13 ms against about 1 to 10 s in thread mode; 3 to 4 ms added per job;
zero-work throughput 0.50 to 0.61 of thread mode. `thread` stays the default
because AC-B6 was not met (reclaim-to-reaped of a frozen worker includes the
freeze); process mode is opt-in.

### End state

All processes, the protocols between them, and the data stores after both
phases. The task process exists only with `--isolation=process`.

![End-to-end architecture after Phases A and B](diagrams/evolution-3-final.svg)

## Related documents

- [Invariants](invariants.md)
- [Testing](testing.md)
- [Protocol](protocol.md)
- [Storage](storage.md)
- [Operations](operations.md)
- [ADR 0001: toolchain and dependencies](decisions/0001-cpp-toolchain-and-dependencies.md)
- [ADR 0002: job state model and fencing rules](decisions/0002-job-state-model-and-fencing-rules.md)
- [ADR 0003: coordinator protocol](decisions/0003-coordinator-protocol.md)
- [ADR 0004: PostgreSQL job store](decisions/0004-postgresql-job-store.md)
- [ADR 0005: idempotent operations and UNKNOWN outcomes](decisions/0005-idempotent-operations-and-unknown-outcomes.md)
- [ADR 0006: operation-level reconciliation](decisions/0006-operation-level-reconciliation.md)
- [ADR 0007: content-addressed artifact store](decisions/0007-content-addressed-artifact-store.md) (Phase A, accepted and implemented)
- [ADR 0008: generation-fenced checkpoints](decisions/0008-generation-fenced-checkpoints.md) (Phase A, accepted and implemented)
- [ADR 0009: progress-aware bounded retries](decisions/0009-progress-aware-bounded-retries.md) (Phase A, accepted and implemented: migration `0006_stall_limit.sql`, `--stall-limit`)
- [ADR 0010](decisions/0010-process-per-task-supervisor.md), [0011](decisions/0011-task-ipc-and-fenced-proxy.md), [0012](decisions/0012-task-cancellation-and-classification.md): (Phase B, accepted and implemented: `src/worker/supervisor.*`, `src/ipc/*`, `apps/task_main.cpp`)
