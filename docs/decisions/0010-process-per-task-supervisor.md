# 0010. One task process per assignment, supervised by the worker

## Status

Accepted (2026-12-28) and implemented. Proposed 2026-12-27, amended after Phase
A was built.
Code: `src/worker/supervisor.*`,
`src/worker/task_spawn.*`, `src/ipc/task_process.*`, `apps/task_main.cpp`,
`apps/worker_main.cpp` (`--isolation`).

## Context

Tasks run on a thread of the worker. A crashing task kills the worker, a task
that ignores the stop token cannot be stopped, and a task has no resource bound
of its own. The worker is multithreaded (gRPC, lease keeper).

## Decision

1. Each assignment runs in a new process of a dedicated `epochflow-task`
   binary, which does not link gRPC, in its own process group.
2. The worker starts it with `posix_spawn` and watches it with `pidfd_open`.
3. The supervisor is a `JobHandler` inside the `Worker` loop. It returns, or
   lets an exception out, only after the group is killed and reaped (RAII
   guard), under one reap deadline (default 60 s) after which the worker exits.
   The worker is a child subreaper.
4. The task dies with the worker (`PR_SET_PDEATHSIG`); limits are applied with
   `prlimit` before the task is told to start.
5. `--isolation=thread` keeps the old path. `process` becomes the default only
   through the pre-registered default-mode gate.
6. A worker-local fault (ADR 0012) costs one attempt and stops the worker.

## Consequences

- A crash, leak, or hang is contained in one process and reported at once.
- Every job pays process startup: 3 to 4 ms per job, and zero-work throughput
  0.50 to 0.61 of thread mode. A task crash is recovered in 11 to 13 ms at p95
  against about 1 to 10 s.
- The default-mode gate was not met (AC-B6: a frozen worker cannot enforce
  cancellation until it resumes), so `thread` stays the default and `process` is
  opt-in ([Phase B report](../benchmarks/phase-b/report.md)).
- A second binary must be deployed from the same build.
- The task binary links libcrypto (checkpoints are hashed in the task), which
  adds to its startup cost.
- Fault-injection hooks move from the worker binary to code shared by both.
- Containment covers the process group, not descendants that leave it, and is
  not a security sandbox.

## Alternatives considered

- **`fork` without `exec`:** cheap, but the child of a multithreaded gRPC
  process inherits locked mutexes and library state; only async-signal-safe
  calls are defined.
- **Thread with cancellation points:** no crash isolation, and cancellation
  stays cooperative; `pthread_cancel` in C++ cannot safely unwind.
- **Long-lived task server or pool:** amortizes startup, but state and leaks
  carry between jobs, and limits and kill become per server. Trigger: the
  default-mode gate fails because of startup.
- **cgroups or `systemd-run`:** contains whole process trees and resident
  memory, but needs delegation or privileges and ties the worker to the host's
  init. Trigger: see ADR 0012 and the PRD non-goals.
- **A container per task:** strongest isolation; needs a container runtime and
  adds startup far above the job sizes used here.

## References

- [Phase B architecture](../../_bmad-output/planning-artifacts/phase-b/architecture.md)
- [ADR 0011](0011-task-ipc-and-fenced-proxy.md), [ADR 0012](0012-task-cancellation-and-classification.md)
