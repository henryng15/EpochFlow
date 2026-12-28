---
title: "Phase B: process isolation and enforced cancellation"
type: prd
status: draft (proposed, awaiting user review)
created: 2026-12-27
companions: [architecture.md, epics.md, ../../../docs/benchmarks/phase-b/methodology.md, ../../../docs/decisions/0010-process-per-task-supervisor.md, ../../../docs/decisions/0011-task-ipc-and-fenced-proxy.md, ../../../docs/decisions/0012-task-cancellation-and-classification.md]
---

# PRD: Phase B, process isolation and enforced cancellation

No performance number in this document is a measurement. Numbers are targets or
pre-registered acceptance criteria.

## Problem

A task runs on a thread inside the worker process. Therefore:

1. A task that crashes (signal, `std::terminate`, out of memory) takes the
   worker with it. Nothing is reported, so the job waits for lease expiry and
   the worker must be restarted.
2. Cancellation is cooperative. A handler that ignores the lost-lease token
   keeps running, keeps using CPU and memory, and can still call the external
   provider.
3. A task has no memory or time bound of its own.

Fencing already stops a stale attempt from committing (I3). It does not stop
the stale code from running.

## Goals

| ID | Goal |
| --- | --- |
| G1 | A task crash does not stop the worker and is reported without waiting for lease expiry. |
| G2 | After lease loss the task stops within a bounded time, whether or not it cooperates. |
| G3 | Fencing, idempotency, external-operation guarantees (ADR 0005/0006, I3-I8) and Phase A checkpoint guarantees (I9-I13) are unchanged or stronger. |
| G4 | A task can be bounded in memory and wall-clock time. |
| G5 | Cost and benefit are measured by a method fixed before the data. |

## Non-goals

| Non-goal | Upgrade trigger |
| --- | --- |
| Security sandbox for untrusted task code (seccomp, namespaces, separate user) | Task code comes from someone the operator does not trust |
| cgroups (memory, CPU, pids, whole-tree kill) | A task spawns processes that leave its group or survive the worker, or measured memory use shows `RLIMIT_AS` cannot express the needed bound |
| CPU quota | One task measurably starves lease renewal or other workers |
| Long-lived or pre-forked task processes (pool) | The default-mode gate (NFR-B2, NFR-B3) is not met and the time is shown to be process startup |
| More than one task per worker | Running one worker process per slot costs measurably too much memory or connections |
| Loading user code (plugins, other languages) | A second task runtime is required |
| Circuit breaker on consecutive abnormal ends | A worker-side fault that looks like task crashes (every task on one host dies) is observed to use up attempts across jobs |
| Retry delay or backoff in the store | Fast failure is measured to exhaust `max_attempts` on transient causes |
| Non-Linux workers | A worker must run elsewhere |

## Users

| Persona | Needs |
| --- | --- |
| Job author: writes a task handler | The same handler interface as today; a crash costs one attempt, not the worker |
| Operator: runs coordinator, workers, database | To see why a task ended (signal, exit status, timeout, limit), to bound resource use, to stop a worker, and to switch isolation off |

## Functional requirements

| ID | Requirement |
| --- | --- |
| FR-B1 | `--isolation=process\|thread` on the worker. `thread` behaves as before Phase B. |
| FR-B2 | In process mode each assignment runs in a new `epochflow-task` process in its own process group, using the same task handlers; results for the same payload are the same as in thread mode. |
| FR-B3 | The task process has no coordinator connection. Every fenced operation goes through the supervisor, which supplies job id and generation. Only the worker reports outcomes. |
| FR-B4 | The worker reports an outcome or acquires a job only after the attempt's process group has been killed and reaped. |
| FR-B5 | On lease loss the group gets `SIGTERM`, then `SIGKILL` after a grace period; nothing is reported. After the loss is observed, only external confirmations are forwarded. |
| FR-B6 | A crash, protocol violation after the handshake, or timeout is reported at once, with no delay, as a retryable failure naming the cause, bounded by `max_attempts` and `stall_limit`. |
| FR-B7 | Any non-success end of an attempt, other than lease loss, while it was told to call the provider and no confirmation was recorded is reported `UNKNOWN`, including a failed result. A success is never reported in that state. |
| FR-B8 | Core dumps are always off for task processes. Optional per-worker memory limit and wall-clock timeout. Limits are in force before the task starts. |
| FR-B9 | A task process does not survive its worker. |
| FR-B10 | A second `SIGINT`/`SIGTERM` to a process-mode worker cancels the running task and reports a retryable failure (or `UNKNOWN`, FR-B7). |
| FR-B11 | Phase A checkpoints work in process mode: the task reads and writes blobs; the supervisor commits the metadata. |
| FR-B12 | A process-mode worker verifies at startup that the task binary exists and speaks the same protocol version, and that `pidfd_open`, `prlimit` and the subreaper `prctl` work, and exits non-zero otherwise. |
| FR-B15 | A worker-local fault while running a job (spawn or exec failure, `EMFILE`/`EAGAIN`, missing or bad `Hello`, wrong protocol version, `Hello` timeout, `prlimit` failure) is reported as one retryable failure of that job, after which the worker exits non-zero. |
| FR-B13 | Logs record task start (pid), end cause (result, exit status, signal, timeout, cancellation), escalation to `SIGKILL`, refused requests, leftover processes, and the task's peak RSS and CPU time. |
| FR-B14 | Fault injection and fault tests cover task crash, worker crash, lease loss, a task ignoring `SIGTERM` with descendants, and open external intents, in process mode; existing scenarios still pass in thread mode. |

FR-B6 note: under `--task-memory-mb`, an allocation failure while `train` loads
checkpoints is a retryable failure reported after the load backoff (5 s by
default), not at once; during a save the checkpoint is skipped and the task goes
on.

## Non-functional requirements

All thresholds are targets, evaluated by the
[methodology](../../../docs/benchmarks/phase-b/methodology.md).

| ID | Area | Target | Criterion |
| --- | --- | --- | --- |
| NFR-B1 | No cost in thread mode | Capacity, Phase B thread mode / pre-Phase-B build, paired median >= 0.95 | AC-B2 |
| NFR-B2 | Throughput cost with real work | With 100 ms of simulated work, process / thread throughput, paired median >= 0.95 | AC-B3 |
| NFR-B3 | Per-job cost | One worker, zero work: median added time from acquire to accepted report <= 10 ms | AC-B4 |
| NFR-B4 | Crash recovery | Task killed to next attempt's task start, p95 <= 250 ms with an idle worker available | AC-B5 |
| NFR-B5 | Cancellation latency | No RPC in flight: lease-lost observation to group reaped, p95 <= 200 ms for a cooperating task and maximum <= grace + 200 ms for one that ignores `SIGTERM`; reclaim of the job to old group reaped, maximum <= grace + 200 ms | AC-B6 |
| NFR-B6 | Limit enforcement | Every over-limit fixture is stopped and classified as specified; timeout overshoot <= grace + 200 ms | AC-B7 |
| NFR-B7 | Resource stability | Over 10,000 jobs on one worker: no fd growth trend, final count within 4 of the count after the first job and the same change as thread mode (within 4), 0 zombie or leftover processes, worker RSS growth <= 20 MiB | AC-B8 |
| NFR-B8 | Correctness under faults | 0 duplicate effects, 0 invariant violations, 0 wrong results (blocking) | AC-B9 |
| NFR-B9 | No orphans | 0 live task processes after any tested fault, within the documented scope (blocking) | AC-B10 |

## Constraints

- Linux, kernel >= 5.4 (`pidfd_open`, `waitid`), glibc >= 2.34
  (`posix_spawn_file_actions_addclosefrom_np`); Ubuntu 24.04 satisfies both.
- Modern C++20 and POSIX/Linux calls; no new third-party dependency.
- **Cancellation bound.** In process mode the `RenewLease` deadline is at most
  lease/3. While the worker is schedulable and `AcquireJob` was answered within
  lease/3, loss is observed by the time the job can be reassigned, and the old
  group is dead at most grace later; a proxied call in flight adds up to one RPC
  timeout, and a confirmation forwarded near the end of the grace up to one
  more. A frozen worker observes the loss within 2/3 of a lease after resuming.
- No coordinator, database schema, or public protobuf change.
- The I5 fix (`ab6fea7`) and Phase A, on which FR-B11 depends, are on main.
- AGENTS.md: test first, small commits, documentation in the same change.

## Risks

| Risk | Effect | Mitigation |
| --- | --- | --- |
| Process startup dominates short jobs | Process mode cannot be the default | Small task binary without gRPC; pre-registered gate; thread mode stays |
| Fast crash reporting burns `max_attempts` in under a second on a transient cause | Jobs `FAILED` that would have succeeded later | Documented; OQ-B2; `stall_limit` |
| A worker-side fault burns attempts of every job | Jobs `FAILED` by one broken host | One retryable failure, then the worker exits (FR-B15); a restart fails the startup self-check |
| A busy host misses the lease/3 renew deadline | Spurious lease loss and rework | Process mode only; counted in E-B6 |
| Task killed between the provider call and the confirmation | `UNKNOWN` needing an operator | Child turns `SIGTERM` into the stop token; confirmations are still forwarded during the grace |
| A descendant leaves the process group, or outlives a killed worker | Stray process | Stated scope of I14/I18; detection log; cgroups trigger |
| `RLIMIT_AS` bounds address space, not resident memory | Limit too low kills healthy tasks, or too high to help | Documented sizing rule; off by default |
| A blocking RPC delays escalation | Cancellation takes up to one RPC timeout longer | Stated bound; one request outstanding means the task's fenced work is blocked meanwhile |
| Hung reap (uninterruptible sleep) | Worker stuck while renewing | Reap deadline; worker exits, lease recovery takes over |
| Behavior differs between modes | Bugs found only in one | Same handlers; contract-style tests run in both modes |

## Success metrics

Phase B is done when the blocking criteria (AC-B1, AC-B9, AC-B10, AC-B11,
AC-B12) pass, every other criterion is reported met or not met with its data,
and docs, invariants I14-I19, diagrams, and ADRs 0010-0012 are current. Process
mode becomes the default only through the gate in the methodology (cost,
correctness, and benefit).

## Open questions

All resolved.

| ID | Question | Decision |
| --- | --- | --- |
| OQ-B1 | What decides the default mode? | **Decided 2026-12-27:** process becomes default only if cost, correctness and benefit all pass: AC-B3, B4, B5, B6, B7, B8, B9, B10. Zero-work throughput ratios are reported and do not gate. |
| OQ-B2 | Delay before reporting a task crash? | **Decided 2026-12-27:** no delay for crashes caused by the task. Worker-local faults: one retryable failure, then the worker exits (FR-B15). |
| OQ-B3 | Second signal to the worker? | **Decided 2026-12-27:** report a retryable failure. |
| OQ-B4 | Default memory limit and timeout? | **Decided 2026-12-27:** off; documented as a limitation, cgroups the upgrade path. |
| OQ-B5 | Descendants that leave the group, or outlive a killed worker? | **Decided 2026-12-27:** not contained; documented as a limitation, cgroups the upgrade path. |
| OQ-B6 | Accept added kill latency while an RPC is in flight (single thread)? | **Decided 2026-12-27:** yes. |
| OQ-B7 | Kill grace period? | **Decided 2026-12-27:** 1 s, configurable. |
| OQ-B8 | Abnormal end with an open intent? | **Decided 2026-12-27:** `UNKNOWN` at once, widened to every non-success end other than lease loss, including a failed result. |
| OQ-B9 | Accept the NFR thresholds as pre-registered? | **Decided 2026-12-27:** yes; frozen by committing the methodology before any run. |
