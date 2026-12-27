#pragma once

#include "core/clock.h"
#include "core/job_state.h"

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace epochflow {

using JobId = std::int64_t;
// Fencing token: incremented on every assignment of a job, never reused.
using Generation = std::int64_t;
using WorkerId = std::string;

// SHA-256 of a checkpoint blob's bytes; the same type as blob::Digest.
using CheckpointDigest = std::array<std::uint8_t, 32>;

// A stored checkpoint: the state after `step` is the blob named by `digest`.
struct CheckpointRef {
  std::int64_t step = 0;
  // Assignment that committed it.
  Generation generation = 0;
  CheckpointDigest digest{};
  std::int64_t size_bytes = 0;

  bool operator==(const CheckpointRef&) const = default;
};

// Both stores add this, followed by stalled_attempts, to the error of a job that
// the stall limit ended while attempts remained (invariant I12).
inline constexpr std::string_view kStallLimitNote =
    "; stall limit reached, attempts without progress: ";

// Input for a new job.
struct JobSpec {
  std::string payload;
  // Total executions allowed, including the first. Must be >= 1.
  int max_attempts = 3;
  // Attempts allowed to end in a row, by failure or lease expiry, without
  // raising the progress mark (ADR 0009, invariant I12). 0 means max_attempts;
  // must not be negative.
  int stall_limit = 0;
};

// Snapshot of a job as stored. Copies are not kept in sync with the store.
struct JobRecord {
  JobId id = 0;
  JobState state = JobState::kPending;
  // 0 until the first assignment.
  Generation generation = 0;
  // Holder of the current lease; set only while RUNNING.
  std::optional<WorkerId> worker_id;
  // Lease deadline; set only while RUNNING.
  std::optional<TimePoint> lease_until;
  // Assignments started so far.
  int attempts = 0;
  int max_attempts = 0;
  std::string payload;
  // Set when COMPLETED.
  std::optional<std::string> result;
  // Reason for the most recent failure or recovery, if any.
  std::optional<std::string> error;
  // Progress high-water mark: the largest step ever committed with
  // CommitCheckpoint. Never decreases; unset until the first commit.
  std::optional<std::int64_t> progress_step;
  // Generation that last raised progress_step; set exactly when it is.
  std::optional<Generation> progress_generation;
  // Effective stall limit: the submitted one, or max_attempts.
  int stall_limit = 0;
  // Consecutive attempts, up to the last one ended by Fail or reclaim, that did
  // not raise the progress mark.
  int stalled_attempts = 0;
};

// What a worker receives from a successful acquire. The generation must be
// sent back with every renewal and result for this assignment.
struct Assignment {
  JobId job_id = 0;
  Generation generation = 0;
  std::string payload;
  TimePoint lease_until;
  // Length of the granted lease. Workers derive their renewal interval from it
  // rather than from lease_until, so their clocks need not match the store's.
  Duration lease{};
  // 1-based attempt number of this assignment.
  int attempt = 0;
  // Where to resume from: the job's kept checkpoints, newest (highest step)
  // first, at most two; empty if it never committed one.
  std::vector<CheckpointRef> checkpoints{};
};

// Outcome of a checkpoint commit through a WorkSource: the store's
// CommitStatus values plus the two answers only a coordinator gives.
enum class CheckpointStatus {
  kAccepted,
  kNotFound,
  kStale,
  kConflict,
  // The coordinator does not see a blob of that digest and size; write it
  // again. Nothing was recorded.
  kBlobMissing,
  // The coordinator has no artifact store (or is older); nothing was recorded.
  kUnsupported,
};

// Outcome of a generation-checked request (renew, complete, fail).
enum class CommitStatus {
  kAccepted,
  kNotFound,
  // The caller's assignment is no longer current: the job has a newer
  // generation or is not RUNNING. The caller must discard its work.
  kStale,
  // Duplicate of an already applied request for the same generation, but with
  // different content. Nothing was changed.
  kConflict,
};

std::string_view ToString(CommitStatus status);

// An entry in the ledger owned by EpochFlow: the demonstration side effect
// whose idempotency the store guarantees (invariant I4).
struct LedgerEntry {
  std::string account;
  std::int64_t amount_cents = 0;
};

// Outcome of an idempotent operation (see JobStore::ApplyLedger).
struct OperationOutcome {
  CommitStatus status = CommitStatus::kNotFound;
  // Ledger entry id when status is kAccepted.
  std::string result;
  // True when the operation already existed and its earlier result was
  // returned instead of creating another effect.
  bool deduplicated = false;
};

// What the caller of BeginExternal must do next.
enum class ExternalState {
  // The intent is recorded for this attempt: call the provider, then confirm.
  kStart,
  // An earlier attempt recorded the intent and never confirmed; it may or may
  // not have reached the provider. Do not call it again: report UNKNOWN.
  kInDoubt,
  // An earlier call was confirmed; `result` holds the provider's answer.
  kConfirmed,
  // An operator established that the provider never performed the effect
  // (ADR 0006); `result` holds that evidence. Do not call the provider: the
  // job fails without retry. Charging again needs a new operation id.
  kFailed,
};

std::string_view ToString(ExternalState state);

struct ExternalBegin {
  CommitStatus status = CommitStatus::kNotFound;
  // Meaningful only when status is kAccepted.
  ExternalState state = ExternalState::kStart;
  // Provider confirmation when state is kConfirmed; the operator's evidence
  // when state is kFailed.
  std::string result;
};

struct RenewResult {
  CommitStatus status = CommitStatus::kNotFound;
  // New lease deadline; meaningful only when status is kAccepted.
  TimePoint lease_until;
};

}  // namespace epochflow
