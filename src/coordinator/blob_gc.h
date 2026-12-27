#pragma once

#include "common/log.h"
#include "coordinator/artifact_access.h"
#include "coordinator/gc_gate.h"
#include "core/clock.h"
#include "core/job_store.h"

#include <chrono>
#include <cstddef>
#include <functional>
#include <optional>
#include <string>
#include <thread>

namespace epochflow {

// Lowest grace without BlobGcOptions::allow_short_grace. The grace is what
// protects a blob whose commit reached the database after an ambiguous outcome.
inline constexpr Duration kMinGcGrace = std::chrono::seconds{30};

struct BlobGcOptions {
  Duration interval = std::chrono::seconds{60};
  // Minimum age (by mtime) of a file that may be deleted.
  Duration grace = std::chrono::seconds{120};
  bool allow_short_grace = false;  // tests only
  // How long a cycle waits for commits in flight before it gives up on blobs.
  Duration gate_wait = std::chrono::seconds{10};
};

// Throws std::invalid_argument for a non-positive interval or gate_wait, a
// negative grace, or a grace below kMinGcGrace that is not allowed.
void CheckBlobGcOptions(const BlobGcOptions& options);

// Fault-injection seam for tests; production leaves it empty.
struct BlobGcHooks {
  // Called between the reference query and the first unlink, gate held.
  std::function<void()> after_references;
};

struct BlobGcStats {
  std::size_t pruned = 0;  // checkpoint rows of terminal jobs
  std::size_t deleted_blobs = 0;
  std::size_t deleted_temps = 0;
  std::size_t skipped = 0;  // old when listed, but changed, gone or not removable
  std::string abandoned;    // why the cycle stopped short; empty if it did not
};

// Garbage collection of the artifact directory (I11): every `interval`, prunes
// the checkpoint rows of terminal jobs and deletes blobs that are older than
// the grace and that no row names, and files in tmp/ older than the grace. It
// deletes a blob only if one lock session held the artifact lock from before
// the reference query until after it, with the gate held. Errors are logged and
// retried on the next tick.
//
// Thread-safe. `store`, `access.blobs` and `gate` must outlive it; `gate` must
// be the one commits hold shared.
class BlobGc {
 public:
  // Starts the thread; the first cycle runs one interval later. Throws
  // std::invalid_argument for bad options (CheckBlobGcOptions).
  BlobGc(JobStore& store, ArtifactAccess access, GcGate& gate, BlobGcOptions options,
         LogFn log = {}, BlobGcHooks hooks = {});
  ~BlobGc();

  BlobGc(const BlobGc&) = delete;
  BlobGc& operator=(const BlobGc&) = delete;

  // One cycle on the calling thread, logging its counts. Throws what the store
  // throws.
  BlobGcStats RunOnce();

  // Idempotent; a cycle in progress finishes first. Must not race with
  // destruction.
  void Stop();

 private:
  void Run(std::stop_token stop);
  std::optional<std::uint64_t> LockSession() const;
  void Collect(BlobGcStats& stats);

  JobStore& store_;
  const ArtifactAccess access_;
  GcGate& gate_;
  const BlobGcOptions options_;
  const LogFn log_;
  const BlobGcHooks hooks_;
  // Declared last: stopped and joined before the members it uses go away.
  std::jthread thread_;
};

}  // namespace epochflow
