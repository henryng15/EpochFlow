#include "coordinator/blob_gc.h"

#include "common/interruptible_sleep.h"

#include <ctime>
#include <exception>
#include <format>
#include <mutex>
#include <set>
#include <stdexcept>
#include <utility>
#include <vector>

namespace epochflow {
namespace {

constexpr const char* kLockNotHeld = "the artifact lock is not held";

// Keeps the files old enough to delete. One dated more than the grace ahead of
// this host's clock would stay for long, so that is logged.
std::vector<blob::StoreFile> OlderThan(std::vector<blob::StoreFile> files, Duration grace,
                                       const LogFn& log) {
  timespec now{};
  clock_gettime(CLOCK_REALTIME, &now);  // the clock mtimes are set from
  const std::int64_t now_ms =
      static_cast<std::int64_t>(now.tv_sec) * 1000 + now.tv_nsec / 1'000'000;
  std::size_t future = 0;
  std::string example;
  std::erase_if(files, [&](const blob::StoreFile& file) {
    const std::int64_t age_ms = now_ms - file.mtime_ns / 1'000'000;
    if (-age_ms > grace.count() && ++future == 1) example = file.name;
    return age_ms < grace.count();
  });
  if (future > 0 && log) {
    log(std::format(
        "blob gc: {} file(s) dated more than the grace in the future, for example {}; "
        "check that the clocks are synchronized",
        future, example));
  }
  return files;
}

}  // namespace

void CheckBlobGcOptions(const BlobGcOptions& options) {
  if (options.interval <= Duration::zero()) {
    throw std::invalid_argument("blob GC interval must be positive");
  }
  if (options.gate_wait <= Duration::zero()) {
    throw std::invalid_argument("blob GC gate wait must be positive");
  }
  if (options.grace < Duration::zero()) {
    throw std::invalid_argument("blob GC grace must not be negative");
  }
  if (options.grace < kMinGcGrace && !options.allow_short_grace) {
    throw std::invalid_argument(std::format(
        "blob GC grace must be at least {} ms (lower only with --test-only-allow-short-gc-grace)",
        kMinGcGrace.count()));
  }
}

BlobGc::BlobGc(JobStore& store, ArtifactAccess access, GcGate& gate, BlobGcOptions options,
               LogFn log, BlobGcHooks hooks)
    : store_(store),
      access_(std::move(access)),
      gate_(gate),
      options_(options),
      log_(std::move(log)),
      hooks_(std::move(hooks)) {
  CheckBlobGcOptions(options_);
  if (options_.session_check_every == 0) {
    throw std::invalid_argument("blob GC session check interval must be positive");
  }
  if (access_.blobs == nullptr) throw std::invalid_argument("blob GC needs an artifact directory");
  thread_ = std::jthread([this](std::stop_token stop) { Run(stop); });
}

BlobGc::~BlobGc() { Stop(); }

void BlobGc::Stop() {
  thread_.request_stop();
  if (thread_.joinable()) thread_.join();
}

void BlobGc::Run(std::stop_token stop) {
  while (true) {
    InterruptibleSleep(stop, options_.interval);
    if (stop.stop_requested()) return;
    try {
      RunOnce();
    } catch (const std::exception& e) {
      if (log_) log_(std::format("blob gc failed: {}", e.what()));
    } catch (...) {
      if (log_) log_("blob gc failed");
    }
  }
}

std::optional<std::uint64_t> BlobGc::LockSession() const {
  if (access_.lock_session) return access_.lock_session();
  if (access_.lock_held && !access_.lock_held()) return std::nullopt;
  return 0;
}

BlobGcStats BlobGc::RunOnce() {
  BlobGcStats stats;
  Collect(stats);
  if (log_) {
    log_(std::format(
        "blob gc: pruned={} deleted_blobs={} deleted_temps={} skipped={} deferred={}{}{}",
        stats.pruned, stats.deleted_blobs, stats.deleted_temps, stats.skipped, stats.deferred,
        stats.abandoned.empty() ? "" : " stopped short: ", stats.abandoned));
  }
  return stats;
}

void BlobGc::Collect(BlobGcStats& stats) {
  // Also the periodic check of the lock session: an idle coordinator notices a
  // lost one here.
  const std::optional<std::uint64_t> session = LockSession();
  if (!session) {
    stats.abandoned = kLockNotHeld;
    return;
  }
  stats.pruned = store_.PruneTerminalCheckpoints();

  // Listed without the gate: a file only gets younger or goes away meanwhile,
  // and each is checked again before its unlink.
  const auto list = [&](blob::FileList found) {
    if (!found.ok() && log_) log_(std::format("blob gc: listing incomplete: {}", found.error));
    return OlderThan(std::move(found.files), options_.grace, log_);
  };
  const std::vector<blob::StoreFile> blobs = list(access_.blobs->ListBlobs());
  const std::vector<blob::StoreFile> temps = list(access_.blobs->ListTemps());

  const auto count = [&](const blob::BlobResult& removed, std::size_t& deleted) {
    if (removed.ok()) {
      ++deleted;
      return;
    }
    ++stats.skipped;
    if (removed.status != blob::BlobStatus::kNotFound && log_) {
      log_(std::format("blob gc: {}", removed.error));
    }
  };

  if (!blobs.empty()) {
    if (!gate_.try_lock_for(options_.gate_wait)) {
      stats.abandoned = "commits in flight did not finish in time; blobs kept";
    } else {
      // Held until the last unlink, so no commit is between its blob check and
      // its store transaction while this decides (I11).
      const std::lock_guard gate(gate_, std::adopt_lock);
      std::set<std::string> referenced;
      for (const CheckpointDigest& digest : store_.ReferencedDigests()) {
        referenced.insert(blob::ToHex(digest));
      }
      if (hooks_.after_references) hooks_.after_references();
      // The query ran on a pool connection. The same session before and after
      // it means the lock was ours while it ran.
      if (LockSession() != session) {
        stats.abandoned = kLockNotHeld;
        return;
      }
      const auto deadline = std::chrono::steady_clock::now() + options_.unlink_budget;
      std::size_t tried = 0;
      for (const blob::StoreFile& file : blobs) {
        if (referenced.contains(file.name)) continue;
        // Commits wait behind the gate, so the rest is left for the next cycle.
        if (tried > 0 && std::chrono::steady_clock::now() >= deadline) {
          ++stats.deferred;
          continue;
        }
        // A session lost by now may mean another coordinator is committing.
        if (tried > 0 && tried % options_.session_check_every == 0 && LockSession() != session) {
          stats.abandoned = kLockNotHeld;
          return;
        }
        ++tried;
        count(access_.blobs->RemoveBlob(file), stats.deleted_blobs);
        if (hooks_.after_unlink) hooks_.after_unlink();
      }
    }
  }

  if (!temps.empty()) {
    if (LockSession() != session) {
      stats.abandoned = kLockNotHeld;
      return;
    }
    // A Put still writing one fails at its rename (ENOENT) and reports it.
    for (const blob::StoreFile& file : temps) {
      count(access_.blobs->RemoveTemp(file), stats.deleted_temps);
    }
  }
}

}  // namespace epochflow
