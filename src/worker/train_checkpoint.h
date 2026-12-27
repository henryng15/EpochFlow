#pragma once

// Checkpoints of `task=train`: the task saves its state as a blob in the
// artifact directory (ADR 0007) and records it with CommitCheckpoint under the
// assignment's generation (ADR 0008).

#include "blob/fs_blob_store.h"
#include "common/log.h"
#include "worker/train.h"
#include "worker/work_source.h"
#include "worker/worker.h"

#include <chrono>
#include <filesystem>
#include <optional>
#include <stop_token>

namespace epochflow {

struct CheckpointOptions {
  // The artifact directory shared with the coordinator; unset disables saving.
  // Opened again by every attempt that needs it, so a directory that went away
  // after startup is noticed.
  std::optional<std::filesystem::path> blob_dir;
  blob::BlobStoreOptions store;
  // Set as JobFailed::backoff when the checkpoints of a job cannot be loaded.
  std::chrono::milliseconds load_failure_backoff{5000};
  // Tries per commit when the source throws (outcome unknown). The worker
  // binary sets both from WorkerOptions::report_attempts and report_backoff.
  int commit_attempts = 3;
  std::chrono::milliseconds commit_backoff{100};
  // Optional event log: resume, save timings and skipped saves.
  LogFn log;
  // Also log "step=S" after every step, so a harness can count the steps of an
  // attempt that was killed. One line per step; off by default.
  bool log_steps = false;
};

// Runs a train assignment. With refs in the assignment it first loads the newest
// one that reads back and matches the job, falling back to older refs and then
// to step 0, and logs which. If the refs cannot be read at all (no blob_dir, the
// directory does not open, an I/O error such as EIO or EACCES, or an exception
// while loading), no step runs
// and the result is a retryable failure carrying load_failure_backoff. The
// result string is the same whether or not the run resumed.
//
// It then saves after step k when checkpoint_every > 0 is a
// divisor of k, k < steps and the lease is not lost.
//
// A save is never fatal: it is logged, counted and skipped (the count is logged
// when the attempt ends). A blob the coordinator does not see is written and
// committed once more; a commit whose outcome is unknown is retried, which is
// safe because an identical commit is idempotent. A stale or unknown
// assignment stops the task before the next step with a retryable failure.
HandlerResult RunCheckpointedTrain(WorkSource& source, const CheckpointOptions& options,
                                   const TrainConfig& config, const Assignment& assignment,
                                   std::stop_token lease_lost);

}  // namespace epochflow
