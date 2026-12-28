---
title: "Phase B architecture: process isolation and enforced cancellation"
type: arch-epic
status: draft (proposed, awaiting user review)
created: 2026-12-27
sources: [prd.md]
---

# Phase B architecture

## Purpose

How a worker will run each task in a child process, stop it when it must, and
keep the existing guarantees. Requirements are in [prd.md](prd.md); decisions in
ADRs [0010](../../../docs/decisions/0010-process-per-task-supervisor.md),
[0011](../../../docs/decisions/0011-task-ipc-and-fenced-proxy.md),
[0012](../../../docs/decisions/0012-task-cancellation-and-classification.md).
Everything here is planned; nothing is implemented. It builds on Phase A, which
is merged.

## Context and terminology

- **Supervisor:** the worker-side `JobHandler` that runs one attempt in a child.
- **Task process (child):** an `epochflow-task` process; the group leader.
- **Group:** the child's process group (`pgid` = child pid), including
  descendants that stay in it.
- **Open intent:** the coordinator answered `START` to `BeginExternal` in this
  attempt and no `ConfirmExternal` for that operation was accepted.
- **Cancel:** the supervisor's decision to stop the child: lease lost, timeout,
  or forced shutdown.

## Design

### Components

| Component | Change | Responsibility |
| --- | --- | --- |
| `Supervisor` (`src/worker/supervisor.*`, `MakeProcessHandler`) | new | Spawn, limit, watch, proxy, cancel, reap, classify |
| IPC framing (`src/ipc/`) and `proto/epochflow/task/v1/task.proto` | new | Frames and messages; protobuf only, no gRPC |
| `IpcWorkSource` (`src/ipc/`) | new | `WorkSource` in the child over fd 3 |
| `epochflow-task` (`apps/task_main.cpp`) | new | Hardening, handshake, run `MakeTaskHandler`, send result |
| Fault hooks (`src/worker/faults.*`) | moved from `apps/worker_main.cpp` | `FaultPoint`, `FaultWindow`, put and commit hooks, linked by both binaries |
| `Worker`, `JobFailed` | modified | `exit_worker` after a worker-local fault (`backoff` comes from Phase A) |
| `CoordinatorClient` | modified | Renew deadline clamp in process mode |
| `LeaseKeeper` | unchanged | Renew |
| `apps/worker_main.cpp` | modified | Flags, subreaper, self-check, second signal |
| `FileProvider` | modified | Confirmation ids unique across short-lived processes |
| Coordinator, stores, schema, public proto | unchanged | |

The supervisor is a `JobHandler` inside the unchanged `Worker` loop. It returns
only after the group is killed and reaped, so `Worker` cannot report or acquire
while the attempt's processes are alive (FR-B4). While it runs, `LeaseKeeper`
keeps renewing. A `std::stop_callback` on the lease-lost token sets the cancel
cause and writes the eventfd; `LeaseKeeper` itself does not change. A lost lease
is still discarded by `Worker::Execute`, whatever the supervisor returns.

### Process tree and boundaries

```text
epochflow-worker            gRPC, lease, reports; child subreaper
 |  worker thread           supervisor: poll loop (spawns the child)
 |  lease keeper thread     RenewLease; wakes the eventfd
 |
 +-- epochflow-task         pgid = its pid; fd 3 = socketpair end
       |  main thread       task handler
       |  signal thread     SIGTERM -> stop token
       +-- (descendants)    same group unless they leave it
```

The boundary isolates **faults** (crash, leak, hang), not trust. The child has
the same user, filesystem, and network access as the worker. It calls the
provider and reads and writes checkpoint blobs itself; only coordinator
operations are proxied. Both sides of the socket are built from one source tree.

### Startup

With `--isolation=process` the worker, before its first acquire:

1. Sets `SIGCHLD` to the default disposition (an inherited `SIG_IGN` would
   auto-reap children) and calls `prctl(PR_SET_CHILD_SUBREAPER, 1)`.
2. Spawns the task binary once, opens its pidfd, reads `Hello`, checks the
   protocol version, applies `RLIMIT_CORE=0` with `prlimit`, closes the socket,
   and reaps it. Any failure, including of the subreaper `prctl`: exit non-zero
   (FR-B12). This exercises `pidfd_open`, `prlimit` and `prctl`, which older
   Docker seccomp profiles can reject.

The binary is `epochflow-task` next to `/proc/self/exe`, or `--task-binary`.

### Spawn sequence

`socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC)`, then `posix_spawn` with:

| Setting | Why |
| --- | --- |
| `POSIX_SPAWN_SETPGROUP`, pgroup 0 | The child leads its own group, so the whole attempt can be signalled, and a terminal Ctrl-C does not reach it |
| `POSIX_SPAWN_SETSIGMASK`, empty set | **Load-bearing:** `BlockTerminationSignals` blocks `SIGINT`/`SIGTERM` in every worker thread and the mask survives `exec`; without this `SIGTERM` would never be delivered |
| `POSIX_SPAWN_SETSIGDEF`, all signals | Ignored dispositions (for example `SIGPIPE`) survive `exec` |
| `adddup2(child_end, 3)` | The IPC channel is at a fixed number; `dup2` clears `CLOEXEC` |
| `addopen(0, /dev/null)`, `adddup2(2, 1)` | No stdin; task output goes to the worker's log stream |
| `addclosefrom_np(4)` | Nothing else is inherited (gRPC and library descriptors are not guaranteed `CLOEXEC`); no window after `exec` |
| argv: `--parent-pid=<worker pid>` | For the orphan check below |

Then `pidfd_open(pid, 0)`. This cannot hit a reused pid: only the supervisor
reaps the child, and it has not yet done so.

The child, first thing in `main`:

| Step | Why |
| --- | --- |
| `prctl(PR_SET_PDEATHSIG, SIGKILL)`, then `getppid() != parent-pid` -> exit | The child dies with the worker; the check closes the window before `prctl` |
| `prctl(PR_SET_DUMPABLE, 0)` | Set after `exec`, which resets it. Suppresses core dumps even with a piped `core_pattern`, where `RLIMIT_CORE=0` does not. Side effects: `/proc/<task>/environ`, `fd` and `maps` are unreadable to the same user, and `gdb` cannot attach (root can) |
| `fcntl(3, F_SETFD, FD_CLOEXEC)` | A program run by a task must not hold the channel |
| Block `SIGTERM`, start a `sigwait` thread that requests stop | The handler gets the grace period to finish, for example to confirm a charge already made |
| Send `Hello{version}` | Handshake. All child writes use `MSG_NOSIGNAL`: spawn reset `SIGPIPE` to default |

The supervisor, on `Hello`: applies limits with `prlimit(pid, ...)`
(`RLIMIT_CORE=0`; `RLIMIT_AS` if configured), then sends `TaskStart`. No task
work can precede `TaskStart`, so no work runs without its limits (I19).
`posix_spawn` cannot set limits itself. The timeout clock starts at
`TaskStart`.

`PR_SET_PDEATHSIG` fires when the **thread** that created the child exits. The
supervisor spawns from the worker thread and does not return before reaping, so
that thread always outlives the child.

### IPC protocol

Framing: 4-byte big-endian length, then one protobuf message. Length must be
1 to 8 MiB. (Payloads and results are bounded by gRPC's default 4 MiB message
limit today.) Proposed `proto/epochflow/task/v1/task.proto`:

```proto
syntax = "proto3";
package epochflow.task.v1;

// Free-form text is `bytes`: proto3 `string` rejects non-UTF-8, and payloads,
// operation ids and error texts come from user payloads.

message ChildMessage {
  // One request is outstanding at a time, so messages carry no sequence number.
  oneof body {
    Hello hello = 1;
    ApplyLedger apply_ledger = 2;
    BeginExternal begin_external = 3;
    ConfirmExternal confirm_external = 4;
    CommitCheckpoint commit_checkpoint = 5;
    TaskResult result = 6;
  }
}

message SupervisorMessage {
  oneof body {
    TaskStart start = 1;
    OperationReply apply_ledger = 2;
    ExternalReply begin_external = 3;
    StatusReply confirm_external = 4;
    CheckpointReply commit_checkpoint = 5;
    bytes call_failed = 6;  // the proxied call threw; outcome unknown
  }
}

message Hello { uint32 protocol_version = 1; }

message TaskStart {
  int64 job_id = 1;
  int64 generation = 2;
  int32 attempt = 3;
  int64 lease_ms = 4;
  bytes payload = 5;
  repeated CheckpointRef checkpoints = 6;  // Phase A, newest first, <= 2
  TaskConfig config = 7;
}

message TaskConfig {
  int64 work_ms = 1;
  int64 work_after_effect_ms = 2;
  bytes provider_log = 3;
  bytes blob_dir = 4;
  int64 blob_reserve_bytes = 5;
  bytes worker_id = 6;   // log prefix
  string fault = 7;      // fault injection inside the task process
  int64 load_failure_backoff_ms = 8;  // --artifact-failure-backoff-ms
  bool log_steps = 9;                 // --log-steps
  int32 commit_attempts = 10;         // WorkerOptions::report_attempts
  int64 commit_backoff_ms = 11;       // WorkerOptions::report_backoff
  int64 fault_skip = 12;              // --fault-skip
  int64 fault_count = 13;             // --fault-count
}

message CheckpointRef {
  int64 step = 1; int64 generation = 2; bytes digest = 3; int64 size_bytes = 4;
}

// Requests carry no job id or generation: the supervisor supplies them.
message ApplyLedger { bytes operation_id = 1; bytes account = 2; int64 amount_cents = 3; }
message BeginExternal { bytes operation_id = 1; bytes request = 2; }
message ConfirmExternal { bytes operation_id = 1; bytes request = 2; bytes confirmation = 3; }
message CommitCheckpoint { int64 step = 1; bytes digest = 2; int64 size_bytes = 3; }

enum Status {
  STATUS_UNSPECIFIED = 0;
  STATUS_ACCEPTED = 1;
  STATUS_NOT_FOUND = 2;
  STATUS_STALE = 3;
  STATUS_CONFLICT = 4;
  STATUS_BLOB_MISSING = 5;  // checkpoint only
  STATUS_UNSUPPORTED = 6;   // checkpoint only
}
enum ExternalState {
  EXTERNAL_STATE_UNSPECIFIED = 0;
  EXTERNAL_STATE_START = 1;
  EXTERNAL_STATE_IN_DOUBT = 2;
  EXTERNAL_STATE_CONFIRMED = 3;
  EXTERNAL_STATE_FAILED = 4;
}

message StatusReply { Status status = 1; }
message CheckpointReply { Status status = 1; }
message OperationReply { Status status = 1; bytes entry_id = 2; bool deduplicated = 3; }
message ExternalReply { Status status = 1; ExternalState state = 2; bytes result = 3; }

message TaskResult {
  oneof outcome {
    bytes succeeded = 1;
    Failed failed = 2;
    bytes unknown = 3;
  }
}
message Failed {
  bytes reason = 1;
  bool retryable = 2;
  int64 backoff_ms = 3;  // Phase A JobFailed::backoff; Worker does the waiting
}
```

Validation. Each of these is a **protocol violation** (the supervisor kills the
group): length 0 or above the maximum (checked before allocating); unparseable
message; no `body`; anything before `Hello` or a second `Hello`; a request
before the previous one was answered; a `ConfirmExternal` whose
`(operation_id, request)` did not get `START` in this attempt; an unspecified
enum where one is required; a negative `Failed.backoff_ms`. A `backoff_ms` above
`--artifact-failure-backoff-ms` is not a violation: the supervisor clamps it to
that value, because `Worker::Execute` keeps renewing the lease while it waits,
so a buggy child could otherwise hold the job indefinitely
(`Supervisor.ChildBackoffIsClamped`). In the child, a reply of the wrong kind is fatal. A
missing, unparseable or wrong-version `Hello` is a worker-local fault.

The child's `IpcWorkSource` implements the four proxied `WorkSource` calls with
a blocking write and read; `call_failed` becomes an exception, exactly as a
transport error does today. It ignores the job id and generation arguments.
`Acquire`, `Renew`, `Complete`, `Fail`, `MarkUnknown` throw `std::logic_error`.
`MakeTaskHandler` is reused unchanged.

The supervisor's socket is **non-blocking** in both directions: a child that
does not read a large `TaskStart` must not block timeouts or cancellation.
Writes use `MSG_NOSIGNAL`; partial frames are buffered.

### Supervisor loop

One thread, one `poll` over: the socket (read; write when output is pending),
the pidfd, and one eventfd. A cause variable says why the eventfd was written
(lease lost, or forced shutdown, which is sticky across jobs; lease loss wins).
The poll timeout is the nearest deadline (handshake 5 s, task timeout, kill
grace).

| State | Event | Action | Next |
| --- | --- | --- | --- |
| Starting | `socketpair`, spawn, exec or `pidfd_open` fails (`EMFILE`, `EAGAIN`, ...) | worker-local fault | Done |
| Starting | `Hello` ok | apply limits, queue `TaskStart` | Running |
| Starting | bad or wrong-version `Hello`, EOF or exit before it, 5 s passed, `prlimit` fails | `SIGKILL`, reap; worker-local fault | Done |
| Running | request frame | proxy (blocking RPC), queue reply | Running |
| Running | `Result` frame | store it | Finishing |
| Running | violation | `SIGKILL` | Reaping (abnormal) |
| Starting, Running | lease lost / timeout / forced shutdown | record cause, `SIGTERM` to group, arm grace | Cancelling |
| Cancelling | `ConfirmExternal` | forward | Cancelling |
| Cancelling | `CommitCheckpoint`, cause is not lease loss | forward | Cancelling |
| Cancelling | other request, or `CommitCheckpoint` after lease loss | reply `STATUS_STALE`, log, do not forward | Cancelling |
| Cancelling | `Result` frame | store it | Cancelling |
| Cancelling | second cause | keep the first; lease loss overrides for reporting | Cancelling |
| Cancelling | grace expires | `SIGKILL` to group | Reaping |
| Finishing | grace expires (child did not exit) | `SIGKILL` | Reaping |
| Finishing | further frames | ignore, log | Finishing |
| any | socket EOF | stop reading; if not yet exiting, arm grace | unchanged |
| any | pidfd readable | `SIGKILL` the group, then drain | Reaping |
| Reaping | group empty | classify | Done |

A **worker-local fault** returns one retryable `JobFailed` naming it, with
`backoff` set to `--artifact-failure-backoff-ms` (so a supervised restart loop
spends at most one attempt per backoff) and `exit_worker` set. `Worker` reports
it, stops acquiring, and the process exits non-zero, whether or not the report
succeeded. A binary replaced by an incompatible version while the worker runs
is caught by the next `Hello`; the restarted worker then fails its self-check
and acquires nothing. A cancel during startup is a cancel, not a fault.

**Exceptions inside the supervisor.** From the moment the child exists, an RAII
guard owns it: on every unwind path it runs `kill(-pgid, SIGKILL)` and the full
reap before the exception leaves. Without it, `InvokeHandler`
(`src/worker/worker.cpp`) would turn the exception into a retryable failure and
report it while the child still ran (I14). The supervisor then classifies the
exception as an abnormal end, so an open intent still gives `UNKNOWN`.

### Races

| Race | Resolution |
| --- | --- |
| Child exits with frames still buffered | On pidfd readable, `SIGKILL` the group **first** (no descendant can write more), then read non-blocking until EOF or `EAGAIN`. From a dead child only two requests are forwarded: `ConfirmExternal` for an operation that got `START` in this attempt, and `CommitCheckpoint` unless the attempt lost its lease (I16). Never `BeginExternal`: it would record a `STARTED` intent for a call that never happened. A buffered `Result` still counts |
| Child exits while its request is in an RPC | The RPC completes and updates the open-intent record; only then is the exit handled |
| Lease lost during a proxied RPC | The loop is inside the call; on return it sees the eventfd and sends `SIGTERM`. The coordinator fences the request itself (stale after reclaim, valid before, as today). See the cancellation bound |
| Lease lost just before a request | Forwarding one more fenced request is harmless: the coordinator fences it. Refusal is an optimization of the enforced rule I16 |
| Socket EOF before pidfd readable | Normal during exit. Not an error; wait for the exit status up to the grace |
| Partial frame then exit | Discarded; classified by exit status |
| Oversize or garbage frame | Violation before allocation; `SIGKILL` |
| A descendant keeps fd 3 open (forked, no `exec`) | EOF may never come; the group is killed before the non-blocking drain, so nothing waits for EOF |
| `Result` then crash in exit code | `Result` counts |
| Worker's second signal during the grace | The cause is already recorded; skip the rest of the grace and `SIGKILL` |
| Worker is `SIGKILL`ed | `PDEATHSIG` kills the child. Subreaping is irrelevant then: the worker is gone |
| Subreaper vs `PDEATHSIG` | Independent: the first moves orphaned descendants to the worker so it can reap them; the second signals the child when the worker dies. Descendants do not inherit `PDEATHSIG` |

### Reaping

In this order:

1. `kill(-pgid, SIGKILL)` while the leader is running or a zombie. Until the
   leader is reaped its pid, and so the group id, cannot be reused.
2. Drain the socket (above).
3. `poll` the pidfd with the remaining time, then `wait4(pid, WNOHANG)`: exit
   status and `rusage`. Never `wait4` without `WNOHANG`, which could block
   forever on an uninterruptible process.
4. Loop `waitid(P_PGID, pgid, WEXITED | WNOHANG)`, with a short sleep, until
   `ECHILD`. Because the worker is a subreaper, a descendant is re-parented to
   it when its parent exits, before that parent can be reaped, so `ECHILD`
   means no member is left. The number stays reserved while any member exists.
5. Leftovers: `waitid(P_ALL, WEXITED | WNOHANG | WNOWAIT)` with `si_pid`
   zeroed before and checked after (without `WEXITED` the call returns
   `EINVAL`). An exited non-group child is logged and reaped; a live one is
   logged. No task is running, so reaping any child is safe, and escaped
   processes do not pile up as zombies (the worker is a subreaper, or PID 1 in
   compose). This detects, it does not contain.

Steps 3 and 4 share **one** deadline, `--task-reap-timeout-ms`, default 60 s: a
Phase A `Put` of up to 1 GiB stuck in `fdatasync` must fit. On expiry the worker
logs and `_exit`s; renewal stops and lease recovery takes over, which keeps I14.
No `SIGCHLD` handler and no `waitpid(-1)`: nothing else can reap the leader.

### Cancellation bound

The bound that matters counts from **reassignment**, not from when the worker
notices. In process mode `CoordinatorClient` clamps the `RenewLease` deadline
to `min(--rpc-timeout-ms, lease/3)`, using the lease of the last assignment.
Clamping is chosen over rejecting `--rpc-timeout-ms >= lease/3` at startup
because the coordinator grants the lease with each assignment, so the worker
does not know it at startup, and the worker default (5000 ms) would be rejected
against short leases. Thread mode is unchanged.

Let the coordinator process the last successful renewal at `t0` (expiry
`t0 + L`). The reply arrives by `t0 + L/3`, the next renewal is sent `L/3`
later and fails within another `L/3`: loss is observed by `t0 + L`, before the
job can be reclaimed. From then:

| Situation | Old group dead by |
| --- | --- |
| No proxied call in flight | reassignment + grace |
| A call in flight at loss | + one RPC timeout |
| Plus a confirmation forwarded near the end of the grace | + one more RPC timeout |
| Worker process frozen or starved | 2L/3 + grace after it runs again (unbounded while frozen; fencing covers) |

It assumes the `AcquireJob` reply took at most `L/3` (else add the excess) and
excludes scheduling delay and uninterruptible processes (reap deadline). The
cost: a renewal slower than `L/3` now counts as lost.

### Classification

`open` below means the attempt has an open intent, evaluated **after** the
drain. If it is still open and the supervisor holds a confirmation text (from a
`ConfirmExternal` whose forwarded call failed), it first retries the confirm
itself, up to 3 times: the call is idempotent and unfenced. "Cancel" means the
supervisor sent the first signal.

One rule comes first: **with an open intent, every end other than lease loss is
`UNKNOWN`**, including a failed `Result` and a success (I8 defense).

| How it ended (no open intent) | Returned by the supervisor |
| --- | --- |
| `Result`, no cancel | The result |
| Cancelled by timeout or shutdown, success `Result` | The success: the work is done and still fenced |
| `Result` `unknown` | `UNKNOWN` |
| Cancelled by timeout or shutdown, failed `Result` | Failure naming the cause (not the handler's "lease lost" text), keeping the child's `retryable`, so `retryable=false` stays |
| Cancelled by timeout or shutdown, no `Result` | Retryable failure naming the cause |
| Lease lost | Anything; `Worker` discards it |
| No `Result`, after the handshake: signal, exit (any status), violation | Retryable failure: `task killed by signal N (NAME)`, `task exited with status N without a result`, `task protocol violation: ...`. No delay |
| Worker-local fault | One retryable failure; the worker exits |

A handler exception is caught in the child and sent as a failed `Result`, as
`InvokeHandler` does today. With an open intent it becomes `UNKNOWN` at once,
where thread mode re-queues and the next attempt finds `IN_DOUBT`.

`RLIMIT_AS` makes allocation **fail**; it is not a kernel OOM kill. The usual
outcomes are a `Result` carrying `std::bad_alloc`, or `SIGABRT` from
`std::terminate`, and occasionally `SIGSEGV` on stack growth. None proves the
limit was the cause, so the log records the signal or reason together with the
configured limit and peak RSS. A kernel OOM kill appears as `SIGKILL`.

The supervisor never calls `MarkUnknown` or `Fail` itself: it returns a
`HandlerResult` and `Worker` reports it with its existing retries.

### How the guarantees are preserved

**Fencing (I3, I9).** (1) The child has no coordinator channel. (2) Its
requests carry no job id or generation. (3) The supervisor adds those of the
current assignment. (4) The coordinator checks them as today. (5) Only `Worker`
reports, and never after a lost lease.

**Idempotency (I4).** Operation ids are still derived in the handler from
payload, job id and attempt, which `TaskStart` carries. A proxied call that is
retried has the same content. `ApplyLedger` deduplicates as before.

**UNKNOWN (I5), case by case for an external job:**

| Point of death | What happens |
| --- | --- |
| Before `BeginExternal` is forwarded | Nothing recorded; retryable |
| `START` received, before or during the provider call | Lease held: `UNKNOWN` |
| Charged, `ConfirmExternal` not sent or half sent | Lease held: `UNKNOWN` |
| `ConfirmExternal` fully sent | Forwarded during the drain (retried by the supervisor if the call fails); if accepted, intent closed and the retry reuses it (`CONFIRMED`) |
| `ConfirmExternal` still failing after the supervisor's retries, or rejected | Stays open: `UNKNOWN`; reconciliation accepts the matching evidence (ADR 0006) |
| Any of these after lease loss | No report: `MarkUnknown` would be stale. Recovery is by reclaim: on the last attempt the I5 rule (`ab6fea7`) ends the job `UNKNOWN`; otherwise the job is re-queued and the next `BeginExternal` returns `IN_DOUBT` (-> `UNKNOWN`) or `CONFIRMED` |
| `BeginExternal` threw (outcome unknown) | The intent is not treated as open: the child got no `START` and cannot call the provider. A recorded intent is found by the next attempt, or by the I5 rule on the last one |

**I8.** `ConfirmExternal` acceptance is still decided by the store; the handler
still succeeds only after it; the supervisor adds the two checks above.

**I6, I7.** Coordinator and stores are unchanged; duplicate reports are handled
as today.

**Stale code after lease loss.** The child can still finish a provider call it
had already been told to make, within the grace. Fencing cannot cover the
provider; enforced cancellation bounds the window.

### Phase A checkpoint integration

1. `TaskStart` carries the refs; `TaskConfig` the blob directory and reserve.
2. The child builds `FsBlobStore`, verifies and loads, and `Put`s (with its
   `fdatasync` and `rename`) before asking to commit. The supervisor never
   touches blob bytes.
3. `CommitCheckpoint` is proxied; the reply maps the six Phase A results.
4. A load failure comes back as `Failed{backoff_ms}`; the supervisor copies it
   into `JobFailed::backoff` and `Worker` waits as in Phase A, in both modes.
   The startup check of `--blob-dir` stays in the worker.
5. A child killed during `Put` leaves a file in `tmp/`, which `BlobGc` removes
   once it is older than the grace (`src/coordinator/blob_gc.cpp`, test
   `BlobGc.RemovesStaleTempFiles`); killed after `Put` and before the commit, an
   orphan blob that GC collects after the grace. Both are Phase A cases (I10,
   I11).
6. A commit forwarded from the drain after the child died is valid progress.
7. I12: a crash is reported through `Fail`, so committed progress resets the
   stall counter. I13 is enforced by the coordinator, unchanged.
8. When the code lands, the I9 and I10 wording in `docs/invariants.md` must say:
   the supervisor commits with the assignment's generation; the task process
   writes and syncs the blob before sending the commit (story 3.2b).

### Worker shutdown

First `SIGINT`/`SIGTERM`: as today, finish and report the job. Second (process
mode only): set the shutdown cause and write the eventfd. `main` must therefore
keep receiving signals while joining the worker thread: a `sigtimedwait` loop
that retries on `EINTR` (chaos sends `SIGSTOP`/`SIGCONT`) and also notices a
worker thread that ended on a worker-local fault. Thread mode ignores further
signals, as today.

### Fault injection

Today `apps/worker_main.cpp` holds every fault: the commit faults
(`crash-before-commit`, `pause-before-commit`, `crash-after-commit`) are hooks of
`LossyWorkSource` around `CoordinatorClient`; `crash-mid-put`, `disk-full` and
`reserve-reached` are `BlobStoreHooks` closures; `FaultPoint` fires once per
process and `FaultWindow` counts saves per process. Left in place, in process
mode they would kill the worker or never run.

`FaultPoint`, `FaultWindow`, the put hooks and the commit hooks move to
`src/worker/faults.*`, linked by both binaries. In process mode the commit hooks
wrap `IpcWorkSource` in the child. The supervisor puts `fault`, `fault_skip` and
`fault_count` only in the first `TaskStart` of the worker process and disarms
afterwards, so a fault still happens at most once per worker (a fresh child
would otherwise fire it again on every attempt). Skip and count apply inside
that one task process: unlike thread mode they do not carry over to later jobs,
and a fault its first task never reaches does not fire.

| `--fault` in process mode | Effect |
| --- | --- |
| `crash-after-effect` | The **task** dies; the worker reports it |
| `crash-mid-put`, `crash-before-commit`, `crash-after-commit` (Phase A) | The **task** dies at that point; the attempt is re-queued, not lease-expired |
| `disk-full`, `reserve-reached` (Phase A) | Run in the task; saves in the window are skipped |
| `checkpoint-over-charge` (Phase A) | Stays in the worker: its hook calls `Put` and `CoordinatorClient::CommitCheckpoint` directly, bypassing the proxy. Acceptable: the coordinator still enforces I13 |
| `pause-before-effect`, `pause-before-commit` (Phase A) | The child sends `SIGSTOP` to its parent, then to itself. The harness resumes the child first, then the worker, preserving the "whole worker frozen" scenario; the stale rejection (from the coordinator or the supervisor) must be logged |
| `external-timeout` | `FileProvider` in the child |
| `lose-confirm`, `drop-report-ack`, `crash-before-work`, `pause-before-report` | Unchanged, in the worker |
| new `worker-crash-after-effect` | The child `SIGKILL`s its parent: the old worker-crash scenario |
| new `lose-lease` | `Renew` answers stale after a delay; the time is logged |
| new `drop-renewals` | Renewals never reach the coordinator, so it really reclaims the job |

Task behaviours needed by tests and by the limit experiments (ignore `SIGTERM`,
fork descendants, allocate, spin, `SIGSEGV`, write a bad frame) live in a
separate test binary, `epochflow_fixture_task`, never in `epochflow-task`. A run
selects it through the task-binary path (`--task-binary`), and the name it is
run as selects the behaviour (amended 2026-12-28).

### Configuration

| Worker flag | Default | Meaning |
| --- | --- | --- |
| `--isolation` | `thread` until the default-mode gate passes, then `process` | Where tasks run |
| `--task-binary` | sibling of the worker | Task executable |
| `--task-kill-grace-ms` | 1000 | `SIGTERM` to `SIGKILL` |
| `--task-timeout-ms` | 0 (none) | Wall clock from `TaskStart` |
| `--task-reap-timeout-ms` | 60000 | Deadline for reaping; then the worker exits |
| `--task-memory-mb` | 0 (none) | `RLIMIT_AS`; minimum 256 if set |

Fixed constants: handshake 5 s, maximum frame 8 MiB,
`RLIMIT_CORE=0`. Task flags are rejected with `--isolation=thread`.

`RLIMIT_AS` counts virtual address space: binary and libraries, thread stacks,
allocator arenas, and data. For `train`, allow at least twice the state size
plus 256 MiB. Check this rule against Phase A NFR-A7 (peak RSS <= 2 x state +
100 MiB) before documenting it: address space is larger than resident memory. It
is incompatible with sanitizer builds (tests skip there).
`RLIMIT_NPROC` is not offered: it counts per user, not per task.
`RLIMIT_NOFILE` is not offered: no measured need.

## Invariants and failure semantics

| ID | Invariant | Enforced in | Planned tests |
| --- | --- | --- | --- |
| I14 | The worker reports or acquires only when no process of the previous attempt's group exists. | Supervisor returns, or lets an exception out, only after step 4 of reaping (RAII guard), else the worker exits | `ReturnsOnlyAfterGroupIsReaped`, `ExceptionInSupervisorStillReapsBeforeReturn`, `GrandchildIgnoringSigtermIsKilledAndReaped`, `ReapDeadlineExitsWorker` |
| I15 | A task process has no assignment authority: fenced requests are sent only by the supervisor with the current job id and generation; only the worker reports. | IPC schema (no such fields or messages), supervisor | `ChildRequestCarriesAssignmentGeneration`, `StaleGenerationThroughProxyIsRejected`, `ConfirmWithoutStartIsViolation` |
| I16 | After the supervisor observes cancellation, it forwards no new request except `ConfirmExternal`, and `CommitCheckpoint` when the cause is not lease loss (the lease is still held; the coordinator still fences, I9). While the worker runs, the old group is dead at most grace (plus up to two proxied-RPC timeouts when calls are in flight) after the job can be reassigned (see the cancellation bound). | Cancelling state; Renew deadline clamp | `NoNewEffectAfterLeaseLost`, `ConfirmIsForwardedAfterLeaseLost`, `CommitIsForwardedAfterTimeout`, `SigtermIgnoringTaskIsKilledAfterGrace`, `RenewDeadlineIsClampedToThirdOfLease` |
| I17 | With an open intent, every end other than lease loss is reported `UNKNOWN`: no success, no failure. | Classification | `CrashWithOpenIntentIsUnknown`, `TimeoutWithOpenIntentIsUnknown`, `FailedResultWithOpenIntentIsUnknown`, `BufferedConfirmClosesIntent` |
| I18 | The task process does not outlive its worker. (The leader only; see limitations.) | `PDEATHSIG` and parent check | `WorkerSigkillKillsTask`, `TaskExitsIfParentAlreadyGone` |
| I19 | No task work runs before the task process has its limits and hardening. | `TaskStart` sent after `prlimit` | `LimitsAreSetBeforeTaskStart`, `TaskSendsNothingBeforeTaskStart` |

`scripts/check-invariants.sql` needs no new query: I14-I19 are process
properties, checked by tests and the benchmark harness. Existing checks
(I2-I4, I8, I9-I13) run after every fault scenario.

### Failure semantics

"Attempt" is the `job_attempts.outcome`. With no attempts left or the stall
limit reached, `REQUEUED`/`PENDING` becomes `FAILED`/`FAILED`, or `UNKNOWN`
with an unresolved external operation.

| Fault (process mode) | Report | Job state | Attempt |
| --- | --- | --- | --- |
| Task crash (`SIGSEGV`, `SIGABRT`, `SIGKILL`, non-zero exit), no open intent | `FailJob` retryable | `PENDING` | `REQUEUED` |
| Same with an open intent | `MarkJobUnknown` | `UNKNOWN` | `UNKNOWN` |
| Allocation failure under the memory limit | As a failed result or crash above | | |
| Same while `train` loads checkpoints | `FailJob` retryable after the load backoff (5 s default), not at once | `PENDING` | `REQUEUED` |
| Same while `train` saves a checkpoint | None for the save: it is skipped and the task continues | Unchanged | |
| Timeout | As crash, reason "timeout" | | |
| Protocol violation after the handshake | As crash | | |
| Worker-local fault (spawn, exec, `Hello`, version, `prlimit`) | One `FailJob` retryable after backoff; worker exits non-zero | `PENDING` | `REQUEUED` |
| Exception inside the supervisor | Group reaped, then as crash | | |
| Handler returns failure or unknown | Same as thread mode | | |
| Lease lost, task cooperates or not | None | Unchanged until reclaim | `LEASE_EXPIRED` |
| Proxied call returns stale | None new; handler's result, discarded or rejected | Owner's state | Owner's |
| Proxied call throws | `call_failed` to the child; handler behaves as today | | |
| Worker `SIGKILL` | None; task dies | `PENDING` after expiry | `LEASE_EXPIRED` |
| Forced shutdown, no open intent | `FailJob` retryable | `PENDING` | `REQUEUED` |
| Descendant left the group | Normal report; leftover logged | | |
| Reap deadline exceeded | None; worker exits | `PENDING` after expiry | `LEASE_EXPIRED` |

## Implementation map (planned)

| Path | Change |
| --- | --- |
| `proto/epochflow/task/v1/task.proto`, `proto/CMakeLists.txt` | New library `epochflow_task_proto`, protobuf only (`epochflow_proto` links gRPC) |
| `src/ipc/frame.*`, `ipc_work_source.*` | New |
| `src/worker/supervisor.*` | New |
| `src/worker/worker.*` | `exit_worker` |
| `src/client/coordinator_client.*` | Renew deadline clamp |
| `apps/task_main.cpp`, `apps/CMakeLists.txt` | New binary; links `epochflow` and `epochflow_blob` (so `OpenSSL::Crypto`; loading libcrypto adds startup cost), no gRPC |
| `src/worker/faults.*` | Fault hooks moved from `apps/worker_main.cpp`, shared by both binaries |
| `apps/worker_main.cpp` | Flags, subreaper, self-check, signals, faults |
| `src/worker/external_provider.cpp` | Confirmation is `ch_<pid>_<counter>`; with one process per job, reused pids can repeat it. Add a per-process nonce |
| `Dockerfile` | Build and ship `epochflow-task` |
| `scripts/epochflow_cluster.py` | Worker arguments, resume of task pid |
| `scripts/bench_capacity.py` | Count reaped children's CPU (`cutime`, `cstime`), else process mode looks cheaper and its CPU is booked as "other" |
| `scripts/bench_phase_b.py`, `tests/`, `docs/`, `docs/diagrams/` | Harness, tests, documentation |

## Operating and testing

Stories and first failing tests are in [epics.md](epics.md); measurements in the
[methodology](../../../docs/benchmarks/phase-b/methodology.md). Supervisor unit
tests use the real task binary, and `epochflow_fixture_task` where the task has
to misbehave; frame and `IpcWorkSource` tests
use an in-process socketpair. Run the TSan preset for the eventfd and signal
paths (limit tests excluded).

### Upgrade and rollback

Worker-only change: no migration, no coordinator or public protocol change.
Old and new workers run side by side. Upgrade: install both binaries from one
build, then restart workers. Rollback: `--isolation=thread`, or the previous
worker binary. A worker and task binary of different protocol versions refuse
to run.

## Trade-offs and limitations

- A process per job costs startup time and memory; no pool.
- Fault isolation only; not a sandbox.
- Descendants that leave the group are not killed; descendants of a task whose
  worker is `SIGKILL`ed survive (only the leader has `PDEATHSIG`). In a
  container where the worker is PID 1, its death ends them all. Trigger for
  cgroups: a task type that spawns processes in a non-container deployment.
- One thread: an in-flight RPC delays escalation by up to the RPC timeout.
- A hung task without a configured timeout keeps its lease, as today. Memory
  and time limits are off by default; cgroups are the upgrade path.
- A worker-local fault stops the worker; without a supervisor that restarts it,
  capacity drops until an operator acts. No circuit breaker on consecutive
  abnormal ends (upgrade trigger in the PRD).
- `PR_SET_DUMPABLE 0` blocks same-user debugging of a running task.
- Fast crash reporting can use up `max_attempts` quickly on transient causes.
- `RLIMIT_AS` is a coarse memory bound.
- A large save does not fit the grace. E-A1 medians at 256 MiB are about 265 ms
  to serialize, 65 ms to hash and 150 ms to put
  (`docs/benchmarks/phase-a/e-a1/summary.md`); extrapolated to 1 GiB that
  exceeds the 1 s grace, so a cancelled large save is likely killed mid-`Put`
  and its temp file left for GC.

## Related documents

- [PRD](prd.md), [Epics](epics.md)
- [Phase A architecture](../phase-a/architecture.md)
- [Architecture](../../../docs/architecture.md), [Invariants](../../../docs/invariants.md), [Protocol](../../../docs/protocol.md)
