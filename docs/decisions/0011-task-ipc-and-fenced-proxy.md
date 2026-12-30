# 0011. Task IPC and proxying of fenced operations

## Status

Accepted (2026-12-28) and implemented. Proposed 2026-12-27, amended after Phase
A was built.
Code: `proto/epochflow/task/v1/task.proto`,
`src/ipc/`, `src/worker/supervisor.cpp`.

## Context

A task needs to apply ledger entries, begin and confirm external operations,
and commit checkpoints. Those calls are fenced by job id and generation
(invariants I3, I9), and the worker must know whether an external intent is
open to apply I5 when the task dies.

## Decision

1. The task and the worker talk over a `socketpair` inherited as fd 3, with
   length-prefixed protobuf frames (`epochflow.task.v1`) and one outstanding
   request, so no sequence numbers. Any violation kills the task.
2. The task opens no coordinator connection. The supervisor forwards each
   request over the worker's existing `WorkSource`, adding the assignment's job
   id and generation. Requests carry neither; reporting messages do not exist.
3. The task reuses `MakeTaskHandler` through an `IpcWorkSource`.
4. The supervisor tracks the open external intent, and accepts a confirmation
   only for an operation it saw answered with `START`. After the task dies it
   kills the group, then forwards from the buffer only such confirmations (and
   checkpoint commits of an attempt that has not lost its lease), never
   `BeginExternal`, and retries a failed confirmation itself. A negative failure
   backoff from the task is a violation; a larger one than
   `--artifact-failure-backoff-ms` is clamped to it, since the worker renews the
   lease while it waits.
5. The task calls the provider and reads and writes checkpoint blobs itself, so
   it needs write access to the blob directory's `tmp/`. A killed task's temp
   files and orphan blobs are collected by the coordinator's GC (I10, I11).
6. The protocol is private: both ends come from one build and check a version.

## Consequences

- One place holds assignment authority and the facts needed for I5.
- One extra hop per fenced operation; payload and result are copied once more.
- The supervisor must handle every `WorkSource` side effect: adding one needs a
  new message.
- The check in point 4 guards against bugs, not against hostile task code,
  which could reach the network itself.

## Alternatives considered

- **The task speaks gRPC with its own channel:** no proxy, but the worker
  cannot know whether an intent is open, every task pays gRPC startup and a
  connection, the generation is in the hands of the code being isolated, and
  stopping new effects after lease loss would rely on killing alone.
- **Pipes with text lines:** hand-written escaping for binary payloads.
- **Shared memory:** faster for large data; needless at one small request at a
  time, and harder to validate.
- **A local gRPC server in the worker:** reuses the schema but keeps gRPC in
  the task binary and adds a listening endpoint.

## References

- [Phase B architecture](../../_bmad-output/planning-artifacts/phase-b/architecture.md)
- [ADR 0005](0005-idempotent-operations-and-unknown-outcomes.md), [ADR 0006](0006-operation-level-reconciliation.md)
- [ADR 0007](0007-content-addressed-artifact-store.md), [ADR 0008](0008-generation-fenced-checkpoints.md)
