#pragma once

// The worker's --fault hooks that need only the WorkSource, TaskHooks and
// BlobStore seams (no gRPC), so that any binary running tasks can link them.
// A binary keeps one FaultPoint and one FaultWindow for its whole life: a
// fault fires once per process, and skip/count span all its jobs.

#include "blob/fs_blob_store.h"
#include "core/job.h"
#include "worker/tasks.h"
#include "worker/work_source.h"

#include <sys/types.h>

#include <atomic>
#include <cstdint>
#include <functional>
#include <string>

namespace epochflow {

// The --fault names that act inside a task, so in the task process under
// process isolation. The others stay in the worker.
inline constexpr const char* kTaskFaults[] = {
    "external-timeout",    "crash-after-effect", "pause-before-effect", "crash-mid-put",
    "crash-before-commit", "crash-after-commit", "pause-before-commit", "disk-full",
    "reserve-reached",     "worker-crash-after-effect"};

// Raises `signal` the first time Fire is called, after logging where, so tests
// can see the process reach the fault point. Later calls do nothing: each
// process injects its fault once.
//
// raise() targets the calling thread, so it stops (or dies) before raise()
// returns. kill(getpid(), ...) would not do: the kernel may deliver a
// process-directed signal to another thread, and this thread could run on
// into the side effect before the whole process stops.
class FaultPoint {
 public:
  // `parent`, if positive, is signalled before this process by a SIGSTOP fault
  // (a task process stops its worker, so that the whole worker freezes) and by
  // worker-crash-after-effect (the task kills its worker, then itself).
  FaultPoint(std::string worker, std::string name, pid_t parent = 0);

  void Fire(const Assignment& a, int signal);
  void Fire(JobId job, Generation generation, int signal);
  void Fire(const std::string& where, int signal);

 private:
  std::string worker_;
  std::string name_;
  pid_t parent_;
  std::atomic<bool> fired_{false};
};

// The calls of one kind that a checkpoint fault applies to: after `skip`
// calls, the next `count`. Thread-safe.
class FaultWindow {
 public:
  FaultWindow(std::int64_t skip, std::int64_t count);

  // Counts one call; true if it is inside the window.
  bool Next();

 private:
  std::int64_t skip_;
  std::int64_t count_;
  std::atomic<std::int64_t> seen_{0};
};

// The before/after-effect hooks for `fault` (pause-before-effect,
// crash-after-effect, worker-crash-after-effect); empty for any other. `point` must outlive the hooks.
TaskHooks EffectFaultHooks(const std::string& fault, FaultPoint& point);

// Fails or interrupts Put according to `fault` (crash-mid-put, disk-full,
// reserve-reached), through the store's test seam; empty for any other.
// `window` counts saves; it and `point` must outlive the store.
blob::BlobStoreHooks PutFaultHooks(const std::string& fault, const std::string& worker,
                                   FaultWindow& window, FaultPoint& point);

using CommitHook = std::function<void(JobId, Generation)>;

struct CommitFaultHooks {
  CommitHook before_commit;
  CommitHook after_commit;  // only when accepted
};

// The hooks for `fault` (crash-before-commit, pause-before-commit,
// crash-after-commit); empty for any other. `window` counts commits; it and
// `point` must outlive the hooks.
CommitFaultHooks MakeCommitFaultHooks(const std::string& fault, FaultWindow& window,
                                      FaultPoint& point);

// Forwards every call to `inner`, running the hooks around CommitCheckpoint.
// `inner` must outlive this object.
class CommitFaultWorkSource final : public WorkSource {
 public:
  CommitFaultWorkSource(WorkSource& inner, CommitFaultHooks hooks);

  std::optional<Assignment> Acquire(const WorkerId& worker) override;
  CommitStatus Renew(JobId id, Generation generation) override;
  CommitStatus Complete(JobId id, Generation generation, const std::string& result) override;
  CommitStatus Fail(JobId id, Generation generation, const std::string& reason,
                    bool retryable) override;
  CommitStatus MarkUnknown(JobId id, Generation generation, const std::string& reason) override;
  OperationOutcome ApplyLedger(JobId id, Generation generation, const std::string& operation_id,
                               const LedgerEntry& entry) override;
  ExternalBegin BeginExternal(JobId id, Generation generation, const std::string& operation_id,
                              const std::string& request) override;
  CommitStatus ConfirmExternal(const std::string& operation_id, const std::string& request,
                               const std::string& confirmation) override;
  CheckpointStatus CommitCheckpoint(JobId id, Generation generation, std::int64_t step,
                                    const CheckpointDigest& digest,
                                    std::int64_t size_bytes) override;

 private:
  WorkSource& inner_;
  CommitFaultHooks hooks_;
};

}  // namespace epochflow
