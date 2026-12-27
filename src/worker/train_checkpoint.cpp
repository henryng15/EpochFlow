#include "worker/train_checkpoint.h"

#include "common/interruptible_sleep.h"

#include <chrono>
#include <exception>
#include <format>
#include <memory>
#include <string>
#include <utility>

namespace epochflow {
namespace {

using SteadyClock = std::chrono::steady_clock;

double Ms(std::chrono::nanoseconds duration) {
  return std::chrono::duration<double, std::milli>(duration).count();
}

void LogLine(const CheckpointOptions& options, const Assignment& a, const std::string& line) {
  if (options.log) {
    options.log(std::format("train job={} generation={} {}", a.job_id, a.generation, line));
  }
}

void LogStep(const CheckpointOptions& options, const Assignment& a, const TrainState& state) {
  if (options.log_steps) LogLine(options, a, std::format("step={}", state.step));
}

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
      const auto start = SteadyClock::now();
      const std::vector<std::byte> data = EncodeTrainState(state);
      const auto serialize = SteadyClock::now() - start;
      // The second round writes a blob the coordinator did not see once more.
      for (int round = 1;; ++round) {
        const auto put_start = SteadyClock::now();
        const blob::PutResult put = blobs_.Put(data);
        const auto commit_start = SteadyClock::now();
        if (!put.ok()) return Skip(state.step, put.error);
        switch (Commit(state.step, put)) {
          case CheckpointStatus::kAccepted:
            // put_ms excludes the hashing done while writing.
            Log(std::format(
                "saved step={} bytes={} serialize_ms={:.3f} hash_ms={:.3f} put_ms={:.3f} "
                "commit_ms={:.3f}",
                state.step, put.size, Ms(serialize), Ms(put.hash_time),
                Ms(commit_start - put_start - put.hash_time),
                Ms(SteadyClock::now() - commit_start)));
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

  void Log(const std::string& line) const { LogLine(options_, a_, line); }

  WorkSource& source_;
  const CheckpointOptions& options_;
  const Assignment& a_;
  const blob::FsBlobStore& blobs_;
  std::stop_token lease_lost_;
  int skipped_ = 0;
};

struct Loaded {
  // The load failed in a way that says nothing about the data: run no step.
  // Kept apart from `error`, so an empty message never means "start over".
  bool failed = false;
  std::string error;
  // When not failed; unset if no ref holds a usable state (start from step 0).
  std::optional<TrainState> state;
};

// Tries the refs newest first. A missing blob or one that does not match its
// ref or the job is skipped (I10); any other read error gives up, because the
// data may be fine.
Loaded Load(const CheckpointOptions& options, const Assignment& a, const TrainConfig& config,
            const blob::FsBlobStore& blobs) {
  for (const CheckpointRef& ref : a.checkpoints) {
    std::string why;
    // NFR-A7 (peak RSS <= 2 x state + 100 MiB) relies on read.data being freed
    // at the end of this block or on return, before the task runs.
    {
      const blob::ReadResult read =
          blobs.Read(ref.digest, static_cast<std::uint64_t>(ref.size_bytes));
      if (read.ok()) {
        std::optional<TrainState> state = DecodeTrainState(config, read.data, why);
        if (state && state->step == static_cast<std::uint64_t>(ref.step)) {
          return {false, {}, std::move(state)};
        }
        if (state) why = std::format("the blob holds step {}", state->step);
      } else if (read.status == blob::BlobStatus::kNotFound ||
                 read.status == blob::BlobStatus::kInvalid) {
        why = read.error;
      } else {
        return {true, read.error, std::nullopt};
      }
    }
    LogLine(options, a, std::format("checkpoint step={} unusable: {}", ref.step, why));
  }
  return {};
}

}  // namespace

HandlerResult RunCheckpointedTrain(WorkSource& source, const CheckpointOptions& options,
                                   const TrainConfig& config, const Assignment& a,
                                   std::stop_token lease_lost) {
  const std::uint64_t every = config.checkpoint_every;
  std::unique_ptr<blob::FsBlobStore> blobs;
  std::string why = "no --blob-dir";
  if ((every > 0 || !a.checkpoints.empty()) && options.blob_dir) {
    blob::OpenResult opened =
        blob::FsBlobStore::Open(*options.blob_dir, std::nullopt, options.store);
    why = opened.error;
    blobs = std::move(opened.store);
  }

  Loaded loaded;
  if (!a.checkpoints.empty()) {
    const auto load_start = SteadyClock::now();
    try {
      loaded = blobs ? Load(options, a, config, *blobs) : Loaded{true, why, std::nullopt};
    } catch (const std::exception& e) {  // for example std::bad_alloc or libcrypto
      // Left to the Worker this would be a failure without backoff.
      loaded = Loaded{true, e.what(), std::nullopt};
    }
    if (loaded.failed) {
      LogLine(options, a, "cannot load checkpoints: " + loaded.error);
      return JobFailed{"cannot load checkpoints: " + loaded.error, true,
                       options.load_failure_backoff};
    }
    const double load_ms = Ms(SteadyClock::now() - load_start);
    LogLine(options, a,
            loaded.state
                ? std::format("resumed from step={} load_ms={:.3f}", loaded.state->step, load_ms)
                : std::format("no valid checkpoint; starting from step 0 load_ms={:.3f}", load_ms));
  }
  TrainState state = loaded.state ? std::move(*loaded.state) : InitTrainState(config);

  if (every > 0 && !blobs) {
    LogLine(options, a, "running without saving checkpoints: " + why);
  }
  if (every == 0 || !blobs) {
    return RunTrain(std::move(state), lease_lost,
                    [&](const TrainState& done) { LogStep(options, a, done); });
  }

  // Stops the task on lease loss, and also when a commit says the assignment
  // is gone before the lease keeper has noticed.
  std::stop_source stop;
  const std::stop_callback forward(lease_lost, [&stop] { stop.request_stop(); });
  Saver saver(source, options, a, *blobs, lease_lost);
  bool superseded = false;
  HandlerResult result =
      RunTrain(std::move(state), stop.get_token(), [&](const TrainState& state) {
        LogStep(options, a, state);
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
