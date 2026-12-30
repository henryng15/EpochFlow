# Protocol

## Purpose

Semantics of the `epochflow.v1.Coordinator` gRPC API: what each RPC does,
which errors it returns, and which calls are safe to retry. The schema is
[`proto/epochflow/v1/epochflow.proto`](../proto/epochflow/v1/epochflow.proto).

## Context and terminology

- **Client:** submits and inspects jobs (`epochflowctl`).
- **Worker:** pulls work, renews leases, reports outcomes (`epochflow-worker`).
- **Generation:** fencing token returned by `AcquireJob`; every later request
  about that assignment must carry it.
- **Ambiguous outcome:** the client got no answer (timeout, connection loss),
  so the request may or may not have been applied.

## Design

Unary RPCs only; workers **pull** (`AcquireJob`) and `RenewLease` doubles as
the heartbeat. The coordinator chooses the lease length and returns it as
`Assignment.lease_ms`; workers renew every `lease_ms / 3`, measured on their
own monotonic clock, so worker and coordinator clocks need not agree.

| RPC | Effect | Retry after ambiguous outcome |
| --- | --- | --- |
| `SubmitJob` | New `PENDING` job; `max_attempts` 0 means default 3, `stall_limit` 0 means `max_attempts` | **Not idempotent**: may create a duplicate job |
| `GetJob` | Read a job snapshot | Safe |
| `AcquireJob` | Oldest `PENDING` job becomes `RUNNING` with generation + 1; empty response if none | May assign a second job; the orphan is reclaimed after its lease |
| `RenewLease` | Lease deadline = now + lease | Safe |
| `CompleteJob` | `RUNNING` to `COMPLETED` | Safe: a duplicate with the same result returns `OK` |
| `FailJob` | Re-queue (retryable, attempts left, stall limit not reached), else `FAILED`, or `UNKNOWN` if the job has an unconfirmed external operation | Safe: final failure duplicate returns `OK`; re-queued duplicate returns `FAILED_PRECONDITION` |
| `ApplyLedgerOperation` | Ledger entry once per `operation_id` (fenced); returns `entry_id`, `deduplicated` | Safe: returns the original entry |
| `BeginExternalOperation` | Records intent (fenced); returns `START`, `IN_DOUBT`, or `CONFIRMED` (+ confirmation) | Safe within the same attempt (`START` again) |
| `ConfirmExternalOperation` | Stores the provider's confirmation (not fenced) | Safe: same confirmation returns `OK` |
| `CommitCheckpoint` | Records that a stored blob holds the job's state after `step` (fenced) | Safe: an identical commit returns `OK` |
| `MarkJobUnknown` | `RUNNING` to `UNKNOWN` (fenced) | Safe: same reason returns `OK` |
| `ReconcileJob` | Operator: `UNKNOWN` to `COMPLETED`/`FAILED` with `detail`; with `operation_id`, the job's external operation becomes `CONFIRMED`/`FAILED` in the same transaction | Safe: same decision returns `OK` |

**Retry limits.** `Job.stall_limit` is the effective limit on consecutive
attempts that end (failure or lease expiry) without committing a step above
`progress_step`; `stalled_attempts` is the current count and `progress_step` is
0 until the first checkpoint. A job stopped by this limit while it still had
attempts says `stall limit reached, attempts without progress: N` in `error`
(invariant I12).

**External operation states:** `START` means call the provider, then confirm;
`IN_DOUBT` means another attempt recorded the intent and never confirmed, so
the worker must not call the provider and reports `UNKNOWN` instead;
`CONFIRMED` returns the earlier answer for reuse; `FAILED` means an operator
proved the effect never happened, so the worker fails the job without retry
(the evidence is in `confirmation`).

### Checkpoints

A worker first makes the blob durable in the artifact directory, then calls
`CommitCheckpoint(job_id, generation, step, digest, size_bytes)`. The
coordinator checks only that its directory holds a regular file of that digest
and size (it does not read it; loads verify the content), then makes one store
call. `Assignment.checkpoints` returns up to two `CheckpointRef`s (`step`,
committing `generation`, 32-byte `digest`, `size_bytes`), newest first, so a
later attempt can resume. Old workers ignore the field.

| `CommitCheckpoint` status | Meaning | Client result (`CheckpointStatus`) |
| --- | --- | --- |
| `OK` | Committed, or identical duplicate | `kAccepted` |
| `NOT_FOUND` | Unknown job | `kNotFound` |
| `FAILED_PRECONDITION` | Stale assignment | `kStale` |
| `ALREADY_EXISTS` | The job has an unconfirmed external operation, or `step` does not exceed this generation's newest checkpoint; the message names both | `kConflict` |
| `ABORTED` | Blob absent, not a regular file, or of another size in the coordinator's directory; nothing recorded | `kBlobMissing` |
| `UNIMPLEMENTED` | Coordinator has no artifact directory (or is older) | `kUnsupported` |
| `INVALID_ARGUMENT` | `step < 1`, `size_bytes < 1`, or digest not 32 bytes | throws `RpcError` |
| `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL` | Outcome unknown, the coordinator does not hold its artifact lock, or its blob check failed with another I/O error; safe to retry | throws `RpcError` |

`epochflow-worker` with `--blob-dir` commits these for `task=train`; its
reaction to each result is in
[architecture](architecture.md#checkpoint-save-and-resume).

### Error model

| Code | Meaning | Worker action |
| --- | --- | --- |
| `OK` | Applied, or identical duplicate recognized | Continue |
| `INVALID_ARGUMENT` | Malformed request (negative `max_attempts` or `stall_limit`, empty `worker_id` or `operation_id`, non-terminal reconcile outcome) | Fix the request |
| `NOT_FOUND` | Unknown job id (reconcile: or unknown `operation_id`) | Drop |
| `FAILED_PRECONDITION` | Stale assignment: job not `RUNNING` with this generation (reconcile: job not `UNKNOWN`, or no `operation_id` while the job has an unconfirmed external operation) | **Stop work, discard result** |
| `ALREADY_EXISTS` | Duplicate of the finishing request with different content, or an `operation_id` reused with different content or kind (reconcile: not this job's external operation, or the decision contradicts its recorded confirmation) | Drop; outcome unchanged; for operations, fail the job without retry |
| `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL` | Outcome unknown | Retry idempotent calls with the same generation |

## Invariants and failure semantics

- **Fencing is decided by the store**, not by the coordinator process: each
  RPC is a single atomic store call (invariant I3).
- **Lost renewal = lost lease.** If `RenewLease` returns `FAILED_PRECONDITION`
  or fails in transport, the worker cancels the task and never reports. This
  is conservative: a transient network error can cost a retry, but a worker
  never keeps working without a confirmed lease.
- **Lost report is retried.** `CompleteJob`/`FailJob` are retried (default 3
  tries) after transport errors. Because duplicates are idempotent per
  generation, a retry after a lost acknowledgement returns `OK` instead of
  looking stale. If every try fails, the job stays `RUNNING` until its lease
  expires and is reclaimed, then runs again.
- **Duplicate attempts are possible** (crash after work, before report). Their
  side effects are not duplicated: ledger effects go through
  `ApplyLedgerOperation` (deduplicated by `operation_id`), and external calls
  are bracketed by `BeginExternalOperation`/`ConfirmExternalOperation` so an
  attempt never repeats a call whose outcome is unknown.
- **Success needs a recorded confirmation** (invariant I8). After the
  provider answers, the worker retries `ConfirmExternalOperation` up to three
  times on transport errors (an identical duplicate returns `OK`, so a lost
  acknowledgement is harmless). If every try fails, or the coordinator answers
  `ALREADY_EXISTS` or `NOT_FOUND`, the worker reports `MarkJobUnknown` instead
  of `CompleteJob`, and never calls the provider again.
- **Uncertainty is reported, not guessed.** A provider timeout or an
  unconfirmed earlier intent becomes `MarkJobUnknown`; the job waits for
  `ReconcileJob`, which resolves its external operation in the same
  transaction (ADR 0006).

## Implementation map

| Path | Contents |
| --- | --- |
| `proto/epochflow/v1/epochflow.proto` | Schema and per-RPC comments |
| `src/coordinator/coordinator_service.*` | Server: one store call per RPC, exception-to-status mapping; blob check before `CommitCheckpoint` |
| `src/coordinator/coordinator.*` | gRPC server plus `Reclaimer` |
| `src/client/coordinator_client.*` | Client; implements `WorkSource`; throws `RpcError` |
| `src/rpc/convert.*` | Domain/proto conversion and status mapping, shared by both sides |
| `src/worker/worker.*` | Renewal cadence, lost-lease handling, report retries |
| `proto/epochflow/task/v1/task.proto` | Task protocol schema |
| `src/ipc/*` | Task protocol framing, the blocking channel, `IpcWorkSource` |
| `apps/task_main.cpp` | The task's side of the handshake and result |

## Operating and testing

`tests/grpc/coordinator_grpc_test.cpp` checks every status mapping over a real
loopback connection; `tests/grpc/distributed_test.cpp` and
`tests/e2e/smoke_test.sh` check recovery of a crashed worker. See
[testing.md](testing.md).

## Trade-offs and limitations

- **Plaintext, unauthenticated transport.** Any client that reaches the port
  can submit, acquire, or complete jobs. Bind to loopback or a trusted network.
  Upgrade trigger: any deployment beyond one trusted host (add TLS and worker
  credentials).
- `SubmitJob` has no idempotency key; a client retry can duplicate a job.
- A new client against a coordinator that is not yet upgraded silently loses
  `stall_limit` (proto3 ignores the unknown field), so the job gets no limit
  beyond `max_attempts`.
- Polling: idle workers call `AcquireJob` every `idle-backoff-ms`. Fine for a
  handful of workers; a long-poll or stream would be needed for many.
- Timestamps on the wire are Unix milliseconds (`int64`), for display only.

## Task protocol

The private channel between a worker's supervisor and the `epochflow-task`
process it spawned for one attempt ([ADR
0011](decisions/0011-task-ipc-and-fenced-proxy.md)). It is not a public API:
both ends come from one build. Schema:
[`proto/epochflow/task/v1/task.proto`](../proto/epochflow/task/v1/task.proto).

**Framing.** A `socketpair` inherited by the task as fd 3. Each frame is a
4-byte big-endian length followed by one serialized message. The length is 1 to
8 MiB and is checked when the header arrives, before anything of that size is
allocated. The task sends `ChildMessage`, the supervisor `SupervisorMessage`.
One request is outstanding at a time, so messages carry no sequence number.

**Messages.**

| From the task | Answered with | Meaning |
| --- | --- | --- |
| `Hello{protocol_version}` | `TaskStart` | First message; the task does nothing until `TaskStart` |
| `ApplyLedger` | `OperationReply` | `ApplyLedgerOperation` |
| `BeginExternal` | `ExternalReply` | `BeginExternalOperation` |
| `ConfirmExternal` | `StatusReply` | `ConfirmExternalOperation` |
| `CommitCheckpoint` | `CheckpointReply` | `CommitCheckpoint` |
| `TaskResult` | nothing | Success, failure or unknown; the last message |

Requests carry no job id or generation; the supervisor supplies those of the
current assignment. `call_failed` answers a request whose proxied call threw:
its outcome is unknown. Free-form text is `bytes`, because proto3 `string`
rejects the non-UTF-8 that payloads may hold.

**Version.** `Hello` carries `protocol_version` (currently 1). A supervisor
refuses any other value.

**Settings.** The supervisor sets every `TaskConfig` field, because proto3
zeros are used as given: `blob_reserve_bytes = 0` disables the reserve,
`load_failure_backoff_ms = 0` means no wait and `commit_attempts = 0` means a
single try. The task treats a negative reserve or backoff as a violation.

**Violations.** A length of 0 or above 8 MiB, an unparseable message, a message
without a body, anything out of the order above, a confirmation of an operation
that was not answered `START`, a checkpoint digest that is not 32 bytes, a
missing enum value or a negative failure backoff is a protocol violation, and
the supervisor kills the task's process group. A failure backoff above
`--artifact-failure-backoff-ms` is not a violation: the supervisor lowers it to
that value, since the worker waits it with the lease renewed. Any byte the task sends between a request and the whole
reply to it is a violation too. The task treats a reply of the wrong kind, or one it cannot read, as
fatal: it sends nothing further and exits.

**In the task.** `IpcWorkSource` makes the four proxied calls look like any
`WorkSource`: it writes the request and blocks for the reply. `call_failed`
becomes an exception, as a transport error does in thread mode, and a later call
may still succeed. A closed peer is an error, not `SIGPIPE`. `Acquire`,
`Renew` and the report methods throw `std::logic_error`.

**Task process.** `epochflow-task --parent-pid=<worker pid>` takes the channel
on fd 3, which must be a socket. It exits, sending nothing, if that pid is not
its parent. Otherwise it is killed when the thread that spawned it exits, is not
dumpable, makes fd 3 close-on-exec and blocking, and sends `Hello`. A handler
exception becomes a retryable failed result, as in thread mode. The exit status
is 0 after a result or after the channel closed before `TaskStart`, and
non-zero otherwise.

**Faults in the task.** `fault` may be `external-timeout`,
`crash-after-effect`, `pause-before-effect`, `crash-mid-put`,
`crash-before-commit`, `crash-after-commit`, `pause-before-commit`, `disk-full`
or `reserve-reached`, with the meaning of the worker's `--fault`; a crash kills
the task, not the worker, and a pause stops the worker and then the task. Any
other name, or a negative `fault_skip` or `fault_count`, ends the task with
status 1 and no result. The supervisor sets the three fields only in the first
`TaskStart` of the worker process, so a fault happens at most once per worker
(`external-timeout` too, unlike thread mode, where every call times out);
`fault_skip` and `fault_count` count within that one task.

The task ends with status 1, sending no result, as soon as its channel breaks:
a lost peer, an unreadable or wrong reply, or a frame it did not ask for (also
one that arrives with `TaskStart`). It does not wait for the handler.

**SIGTERM.** It stops the handler through its stop token, and the task still
sends its `TaskResult` (a task stopped during simulated work reports the
retryable failure `lease lost`). Two cases matter to a supervisor that cancels
during startup:

- A `SIGTERM` after the task started waiting for it but before `TaskStart` is
  held: the task does not exit, and answers `TaskStart` at once with `Failed`
  `lease lost`. A grace would therefore only delay: a supervisor that cancels
  and has not yet queued `TaskStart` kills the group with `SIGKILL` at once.
- A `SIGTERM` before that, early in startup, kills the task by the default
  action, before `Hello`. The supervisor must check its own cancel cause first
  and not classify this death as a worker-local fault.

**Supervisor.** `src/worker/supervisor.*` spawns the task with its own process
group, an empty signal mask, default dispositions, `/dev/null` on stdin, stderr
as stdout and only fd 3 besides. Its end of the socket is non-blocking. It
waits 5 s for `Hello`, sets `RLIMIT_CORE=0` (and `RLIMIT_AS` with
`--task-memory-mb`) and sends `TaskStart` with every `TaskConfig` field set. The
task timeout (`--task-timeout-ms`) runs from then and cancels like a shutdown. A missing or invalid `Hello`, another version or a
failed `prlimit` is a worker-local fault. A lost lease or forced shutdown before
`TaskStart` is queued kills the group with `SIGKILL` at once, since no work has run; afterwards it sends
`SIGTERM` to the group and `SIGKILL` after the grace (`--task-kill-grace-ms`, 1 s). The same grace
bounds the exit after a result or after the channel closed. A forced shutdown
requested while such a grace (or a cancel's) is already running kills the group
at once. The process group is killed and reaped on every path (I14).

**Proxied calls.** The supervisor makes each call on the worker's `WorkSource`
under the job id and generation of the assignment it runs (I15) and answers with
the outcome; a call that throws is answered `call_failed`. The call blocks the
supervisor's loop, so a cancel is acted on when it returns. Once the attempt is
cancelled, `ApplyLedger` and `BeginExternal` are answered `STATUS_STALE`,
logged and not forwarded; so is `CommitCheckpoint` when the cause is lease loss.
From a task that has exited, only `ConfirmExternal` and `CommitCheckpoint` (not
after lease loss) are forwarded, after its group is killed; a buffered
`BeginExternal` is dropped, since it would record an intent for a call that
never happened. A buffered result still counts. A task can leave at most one
request unanswered, so a second buffered request is a violation and is not
forwarded.

**Checkpoints.** The task writes and syncs the blob itself, then sends
`CommitCheckpoint`; the supervisor never touches blob bytes and commits under
the assignment's generation (I9, I10). Each of the six checkpoint statuses
reaches the task unchanged, so the task acts on them as a thread-mode handler
does: on `STATUS_STALE` or `STATUS_NOT_FOUND` it runs no further step and sends
a retryable `Failed`. The next attempt's `TaskStart.checkpoints` carries the refs
of the assignment. A commit still buffered when the task exits gets no reply;
forwarded or not, a recorded checkpoint always names a blob that was already
written and synced.

**Open intent (I17).** A `BeginExternal` answered `START` opens an intent, which
an accepted `ConfirmExternal` for the same operation and request closes. A
confirmation without that `START` is a violation and is not forwarded. If the
forwarded confirmation threw and the task ended with the intent still open, the
supervisor tries it up to 3 more times. With the intent still open and the lease
held, whatever else ended the attempt is reported `UNKNOWN`, including a failed
or successful result and an exception inside the supervisor.

## Related documents

- [Architecture](architecture.md)
- [Cancellation and classification diagram](diagrams/phase-b-cancellation.svg)
- [Invariants](invariants.md)
- [Operations](operations.md)
- [ADR 0003: coordinator protocol](decisions/0003-coordinator-protocol.md)
- [ADR 0005: idempotent operations and UNKNOWN outcomes](decisions/0005-idempotent-operations-and-unknown-outcomes.md)
- [ADR 0006: operation-level reconciliation](decisions/0006-operation-level-reconciliation.md)
