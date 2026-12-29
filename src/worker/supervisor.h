#pragma once

// The worker-side JobHandler of process isolation (ADRs 0010-0012,
// docs/protocol.md "Task protocol"): runs one attempt in an epochflow-task
// process and returns only once that process's group is gone (I14).

#include "blob/fs_blob_store.h"
#include "common/log.h"
#include "core/job.h"
#include "worker/task_spawn.h"
#include "worker/work_source.h"
#include "worker/worker.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <stop_token>
#include <string>

namespace epochflow {

struct SupervisorOptions {
  std::filesystem::path task_binary;
  // Spawn to Hello. Fixed at 5 s outside tests.
  std::chrono::milliseconds handshake_timeout{5000};
  // SIGTERM (or a Result) to SIGKILL of the group.
  std::chrono::milliseconds kill_grace{1000};
  // Deadline for reaping the group; then the worker exits.
  std::chrono::milliseconds reap_timeout{60000};
  // Wall clock from TaskStart to the cancel; 0 = no timeout.
  std::chrono::milliseconds task_timeout{0};
  // RLIMIT_AS of the task in MiB, set before TaskStart; 0 = no limit. An
  // allocation beyond it fails; it is not reported as an OOM kill (ADR 0012).
  std::int64_t memory_mb = 0;
  // --artifact-failure-backoff-ms: how long a failure from checkpoints that
  // could not be loaded, or from a worker-local fault, waits before it is
  // reported.
  std::chrono::milliseconds artifact_failure_backoff{5000};

  // Sent to the task in TaskConfig; see TaskOptions and CheckpointOptions.
  std::chrono::milliseconds work{0};
  std::chrono::milliseconds work_after_effect{0};
  std::string provider_log;
  std::string blob_dir;
  std::int64_t blob_reserve_bytes = static_cast<std::int64_t>(blob::kDefaultReserveBytes);
  std::string worker_id;
  bool log_steps = false;
  int commit_attempts = 3;
  std::chrono::milliseconds commit_backoff{100};

  // A --fault the task injects (src/worker/faults.h, or external-timeout). Only
  // the first TaskStart of this Supervisor carries it, so it is injected at most
  // once per worker; skip and count apply inside that one task.
  std::string fault;
  std::int64_t fault_skip = 0;
  std::int64_t fault_count = 1;

  LogFn log;
};

// Run is called by one thread at a time; ForceShutdown by any thread. The
// spawning thread must stay alive while Run runs (PR_SET_PDEATHSIG).
//
// One per process, and no other code in the process may spawn children: after a
// task, any exited child is taken for a descendant that left the task's group
// and is reaped (waitid(P_ALL)), which would steal another owner's status. A
// second live Supervisor is refused; other spawning cannot be detected.
class Supervisor {
 public:
  // Proxies the task's fenced operations to `source`, the one the Worker
  // reports to; it must outlive this object. Throws std::logic_error while
  // another Supervisor exists in this process.
  Supervisor(SupervisorOptions options, WorkSource& source, ProcessApi& api = SystemProcessApi());
  ~Supervisor();
  Supervisor(const Supervisor&) = delete;

  // Run before the first acquire. Makes this process the child subreaper with
  // SIGCHLD at its default, then spawns the task binary once and checks its
  // Hello. Throws std::runtime_error. Run refuses to spawn until it succeeded.
  void SelfCheck();

  // One attempt. A worker-local fault is a retryable JobFailed with
  // exit_worker set.
  HandlerResult Run(const Assignment& assignment, std::stop_token lease_lost);

  // Cancels the running attempt and fails every later one without spawning. A
  // call while a grace is already running (from an earlier call, a lost lease,
  // the task timeout, a result received, or a closed channel) kills the group
  // at once.
  // Those are retryable failures that cost the job an attempt, so also request
  // the Worker's stop (first), or it keeps acquiring jobs to fail them.
  void ForceShutdown();

 private:
  class Session;
  // Held by the one live Supervisor of the process.
  struct Claim {
    Claim();
    ~Claim();
    Claim(const Claim&) = delete;
  };

  Claim claim_;  // first: released if the constructor fails later
  SupervisorOptions options_;
  WorkSource& source_;
  ProcessApi& api_;
  std::atomic<int> shutdowns_{0};  // ForceShutdown calls
  std::atomic<bool> ready_{false};  // SelfCheck succeeded
  bool fault_armed_ = true;         // no TaskStart has carried the fault yet
  int wake_ = -1;  // eventfd: a cancel cause may have appeared
};

// `supervisor` must outlive the handler.
JobHandler MakeProcessHandler(Supervisor& supervisor);

}  // namespace epochflow
