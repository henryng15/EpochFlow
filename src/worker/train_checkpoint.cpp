#include "worker/train_checkpoint.h"

#include "common/interruptible_sleep.h"

#include <exception>
#include <format>
#include <memory>
#include <string>
#include <utility>

namespace epochflow {
namespace {

// The saves of one attempt. Not thread-safe.
class Saver {
 public:
  Saver(WorkSource& source, const CheckpointOptions& options, const Assignment& a,
        const blob::FsBlobStore& blobs, std::stop_token lease_lost)
      : source_(source), options_(options), a_(a), blobs_(blobs), lease_lost_(lease_lost) {}

  // False if the assignment is no longer current and the task must stop.
  // Every other failure is logged, counted and absorbed.
  bool Save(const TrainState& state) {
    try {
      const std::vector<std::byte> data = EncodeTrainState(state);
      // The second round writes a blob the coordinator did not see once more.
      for (int round = 1;; ++round) {
        const blob::PutResult put = blobs_.Put(data);
        if (!put.ok()) return Skip(state.step, put.error);
        switch (Commit(state.step, put)) {
          case CheckpointStatus::kAccepted:
            return true;
          case CheckpointStatus::kNotFound:
          case CheckpointStatus::kStale:
            Log(std::format("assignment no longer current at step={}; stopping", state.step));
            return false;
          case CheckpointStatus::kConflict:
            return Skip(state.step,
                        "conflict (unresolved external operation or step not newer)");
          case CheckpointStatus::kUnsupported:
            return Skip(state.step, "the coordinator has no artifact store");
          case CheckpointStatus::kBlobMissing:
            if (round == 2) return Skip(state.step, "the coordinator does not see the blob");
            break;
        }
      }
    } catch (const std::exception& e) {
      return Skip(state.step, e.what());
    }
  }

  void LogSkipped() const {
    if (skipped_ > 0) Log(std::format("skipped_checkpoints={}", skipped_));
  }

 private:
  // Retries while the outcome is unknown; an identical commit is idempotent.
  CheckpointStatus Commit(std::uint64_t step, const blob::PutResult& put) {
    for (int attempt = 1;; ++attempt) {
      try {
        return source_.CommitCheckpoint(a_.job_id, a_.generation, static_cast<std::int64_t>(step),
                                        put.digest, static_cast<std::int64_t>(put.size));
      } catch (const std::exception&) {
        if (attempt >= options_.commit_attempts || lease_lost_.stop_requested()) throw;
      }
      InterruptibleSleep(lease_lost_, options_.commit_backoff);
    }
  }

  bool Skip(std::uint64_t step, const std::string& why) {
    ++skipped_;
    Log(std::format("skipped checkpoint step={}: {}", step, why));
    return true;
  }

  void Log(const std::string& line) const {
    if (options_.log) {
      options_.log(std::format("train job={} generation={} {}", a_.job_id, a_.generation, line));
    }
  }

  WorkSource& source_;
  const CheckpointOptions& options_;
  const Assignment& a_;
  const blob::FsBlobStore& blobs_;
  std::stop_token lease_lost_;
  int skipped_ = 0;
};

}  // namespace

HandlerResult RunCheckpointedTrain(WorkSource& source, const CheckpointOptions& options,
                                   const TrainConfig& config, const Assignment& a,
                                   std::stop_token lease_lost) {
  const std::uint64_t every = config.checkpoint_every;
  std::unique_ptr<blob::FsBlobStore> blobs;
  if (every > 0) {
    std::string why = "no --blob-dir";
    if (options.blob_dir) {
      blob::OpenResult opened = blob::FsBlobStore::Open(*options.blob_dir, std::nullopt,
                                                        options.store);
      why = opened.error;
      blobs = std::move(opened.store);
    }
    if (!blobs && options.log) {
      options.log(std::format("train job={} generation={} running without saving checkpoints: {}",
                              a.job_id, a.generation, why));
    }
  }
  if (!blobs) return RunTrain(InitTrainState(config), lease_lost);

  // Stops the task on lease loss, and also when a commit says the assignment
  // is gone before the lease keeper has noticed.
  std::stop_source stop;
  const std::stop_callback forward(lease_lost, [&stop] { stop.request_stop(); });
  Saver saver(source, options, a, *blobs, lease_lost);
  bool superseded = false;
  HandlerResult result =
      RunTrain(InitTrainState(config), stop.get_token(), [&](const TrainState& state) {
        if (state.step % every != 0 || state.step >= config.steps) return;
        if (lease_lost.stop_requested() || saver.Save(state)) return;
        superseded = true;
        stop.request_stop();
      });
  saver.LogSkipped();
  if (superseded) return JobFailed{"assignment no longer current", true};
  return result;
}

}  // namespace epochflow
