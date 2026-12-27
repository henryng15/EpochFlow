#include "store/in_memory_job_store.h"

#include <algorithm>
#include <stdexcept>
#include <string>
#include <string_view>

namespace epochflow {
namespace {

// Appended to the error of a job parked because of an unconfirmed external
// operation (invariant I5).
constexpr std::string_view kUnconfirmedSuffix =
    "; external operation unconfirmed, outcome unknown: reconcile against the provider";

// Applies a state change only if the transition table allows it (invariant
// I1). A violation is a bug in this store, not a caller error.
void TransitionTo(JobRecord& job, JobState to) {
  if (!IsAllowedTransition(job.state, to)) {
    throw std::logic_error("illegal job transition " + std::string(ToString(job.state)) +
                           " -> " + std::string(ToString(to)));
  }
  job.state = to;
}

void ReleaseLease(JobRecord& job) {
  job.worker_id.reset();
  job.lease_until.reset();
}

bool IsCurrentAssignment(const JobRecord& job, Generation generation) {
  return job.state == JobState::kRunning && job.generation == generation;
}

// Stall accounting for an attempt ending by failure or expiry (I12, ADR 0009):
// the counter resets if this generation raised the progress mark. Returns
// whether both limits allow another attempt.
bool CountStall(JobRecord& job) {
  job.stalled_attempts =
      job.progress_generation == job.generation ? 0 : job.stalled_attempts + 1;
  return job.attempts < job.max_attempts && job.stalled_attempts < job.stall_limit;
}

// What a job ended by the stall limit, with attempts left, adds to its error;
// empty otherwise. Stable once the job is terminal, so Fail can rebuild it to
// recognize a duplicate.
std::string StallNote(const JobRecord& job) {
  if (job.attempts >= job.max_attempts || job.stalled_attempts < job.stall_limit) return {};
  return std::string(kStallLimitNote) + std::to_string(job.stalled_attempts);
}

void ValidateLease(Duration lease) {
  if (lease <= Duration::zero()) throw std::invalid_argument("lease must be positive");
}

}  // namespace

InMemoryJobStore::InMemoryJobStore(const Clock& clock) : clock_(clock) {}

JobId InMemoryJobStore::Submit(const JobSpec& spec) {
  if (spec.max_attempts < 1) throw std::invalid_argument("max_attempts must be >= 1");
  if (spec.stall_limit < 0) throw std::invalid_argument("stall_limit must be >= 0");
  std::lock_guard lock(mu_);
  const JobId id = next_id_++;
  JobRecord job;
  job.id = id;
  job.max_attempts = spec.max_attempts;
  job.stall_limit = spec.stall_limit == 0 ? spec.max_attempts : spec.stall_limit;
  job.payload = spec.payload;
  jobs_.emplace(id, std::move(job));
  pending_.insert(id);
  return id;
}

std::optional<JobRecord> InMemoryJobStore::Get(JobId id) const {
  std::lock_guard lock(mu_);
  const auto it = jobs_.find(id);
  if (it == jobs_.end()) return std::nullopt;
  return it->second;
}

std::optional<Assignment> InMemoryJobStore::Acquire(const WorkerId& worker, Duration lease) {
  ValidateLease(lease);
  std::lock_guard lock(mu_);
  if (pending_.empty()) return std::nullopt;
  const JobId id = *pending_.begin();
  JobRecord& job = jobs_.at(id);
  // Claim and generation bump happen under one lock, so no two callers can
  // hold the same generation (invariant I2).
  TransitionTo(job, JobState::kRunning);
  pending_.erase(pending_.begin());
  ++job.generation;
  ++job.attempts;
  job.worker_id = worker;
  job.lease_until = clock_.Now() + lease;
  Assignment assignment{id, job.generation, job.payload, *job.lease_until, lease, job.attempts};
  if (const auto it = checkpoints_.find(id); it != checkpoints_.end()) {
    assignment.checkpoints.assign(it->second.rbegin(), it->second.rend());  // newest first
  }
  return assignment;
}

RenewResult InMemoryJobStore::Renew(JobId id, Generation generation, Duration lease) {
  ValidateLease(lease);
  std::lock_guard lock(mu_);
  const auto it = jobs_.find(id);
  if (it == jobs_.end()) return {CommitStatus::kNotFound, {}};
  JobRecord& job = it->second;
  if (!IsCurrentAssignment(job, generation)) return {CommitStatus::kStale, {}};
  job.lease_until = clock_.Now() + lease;
  return {CommitStatus::kAccepted, *job.lease_until};
}

CommitStatus InMemoryJobStore::Complete(JobId id, Generation generation,
                                        const std::string& result) {
  std::lock_guard lock(mu_);
  const auto it = jobs_.find(id);
  if (it == jobs_.end()) return CommitStatus::kNotFound;
  JobRecord& job = it->second;
  // The generation never changes after a terminal transition, so a match here
  // means this assignment is the one that completed the job.
  if (job.state == JobState::kCompleted && job.generation == generation) {
    return job.result == result ? CommitStatus::kAccepted : CommitStatus::kConflict;
  }
  if (!IsCurrentAssignment(job, generation)) return CommitStatus::kStale;
  TransitionTo(job, JobState::kCompleted);
  job.result = result;
  ReleaseLease(job);
  return CommitStatus::kAccepted;
}

CommitStatus InMemoryJobStore::Fail(JobId id, Generation generation, const std::string& reason,
                                    bool retryable) {
  std::lock_guard lock(mu_);
  const auto it = jobs_.find(id);
  if (it == jobs_.end()) return CommitStatus::kNotFound;
  JobRecord& job = it->second;
  if (job.state == JobState::kFailed && job.generation == generation) {
    // A non-retryable failure never carries the note, so both forms match.
    return job.error == reason || job.error == reason + StallNote(job) ? CommitStatus::kAccepted
                                                                       : CommitStatus::kConflict;
  }
  // A duplicate of the failure that parked the job UNKNOWN.
  if (job.state == JobState::kUnknown && job.generation == generation) {
    const std::string suffix{kUnconfirmedSuffix};
    return job.error == reason + suffix || job.error == reason + StallNote(job) + suffix
               ? CommitStatus::kAccepted
               : CommitStatus::kConflict;
  }
  if (!IsCurrentAssignment(job, generation)) return CommitStatus::kStale;
  const bool may_requeue = CountStall(job);
  const bool requeue = retryable && may_requeue;
  // Invariant I5: never FAILED while an external effect may have happened.
  const bool park = !requeue && HasUnresolvedExternal(id);
  TransitionTo(job, requeue ? JobState::kPending
                    : park  ? JobState::kUnknown
                            : JobState::kFailed);
  if (requeue) pending_.insert(id);
  job.error = retryable && !requeue ? reason + StallNote(job) : reason;
  if (park) *job.error += kUnconfirmedSuffix;
  ReleaseLease(job);
  return CommitStatus::kAccepted;
}

CommitStatus InMemoryJobStore::CheckCurrent(JobId id, Generation generation) const {
  const auto it = jobs_.find(id);
  if (it == jobs_.end()) return CommitStatus::kNotFound;
  return IsCurrentAssignment(it->second, generation) ? CommitStatus::kAccepted
                                                     : CommitStatus::kStale;
}

bool InMemoryJobStore::HasUnresolvedExternal(JobId id) const {
  // Scans every operation: acceptable for the reference store.
  for (const auto& [op_id, op] : operations_) {
    if (op.job_id == id && op.kind == "EXTERNAL" && op.status == "STARTED") return true;
  }
  return false;
}

OperationOutcome InMemoryJobStore::ApplyLedger(JobId id, Generation generation,
                                               const std::string& operation_id,
                                               const LedgerEntry& entry) {
  if (operation_id.empty()) throw std::invalid_argument("operation_id is required");
  if (entry.account.empty()) throw std::invalid_argument("account is required");
  const std::string request = entry.account + "\n" + std::to_string(entry.amount_cents);
  std::lock_guard lock(mu_);
  // Fencing first, under the same lock as the effect (invariant I3).
  if (const CommitStatus s = CheckCurrent(id, generation); s != CommitStatus::kAccepted) {
    return {s, {}, false};
  }
  if (const auto it = operations_.find(operation_id); it != operations_.end()) {
    const Operation& op = it->second;
    if (op.kind != "LEDGER" || op.request != request) return {CommitStatus::kConflict, {}, false};
    return {CommitStatus::kAccepted, op.result, true};
  }
  const std::string entry_id = std::to_string(next_ledger_entry_++);
  operations_.emplace(operation_id,
                      Operation{"LEDGER", request, "APPLIED", id, generation, entry_id});
  return {CommitStatus::kAccepted, entry_id, false};
}

ExternalBegin InMemoryJobStore::BeginExternal(JobId id, Generation generation,
                                              const std::string& operation_id,
                                              const std::string& request) {
  if (operation_id.empty()) throw std::invalid_argument("operation_id is required");
  std::lock_guard lock(mu_);
  if (const CommitStatus s = CheckCurrent(id, generation); s != CommitStatus::kAccepted) {
    return {s, ExternalState::kStart, {}};
  }
  const auto it = operations_.find(operation_id);
  if (it == operations_.end()) {
    operations_.emplace(operation_id,
                        Operation{"EXTERNAL", request, "STARTED", id, generation, {}});
    return {CommitStatus::kAccepted, ExternalState::kStart, {}};
  }
  const Operation& op = it->second;
  if (op.kind != "EXTERNAL" || op.request != request) {
    return {CommitStatus::kConflict, ExternalState::kStart, {}};
  }
  if (op.status == "CONFIRMED") return {CommitStatus::kAccepted, ExternalState::kConfirmed, op.result};
  if (op.status == "FAILED") return {CommitStatus::kAccepted, ExternalState::kFailed, op.result};
  const bool same_attempt = op.job_id == id && op.generation == generation;
  return {CommitStatus::kAccepted, same_attempt ? ExternalState::kStart : ExternalState::kInDoubt,
          {}};
}

CommitStatus InMemoryJobStore::ConfirmExternal(const std::string& operation_id,
                                               const std::string& request,
                                               const std::string& confirmation) {
  std::lock_guard lock(mu_);
  const auto it = operations_.find(operation_id);
  if (it == operations_.end()) return CommitStatus::kNotFound;
  Operation& op = it->second;
  if (op.kind != "EXTERNAL" || op.request != request) return CommitStatus::kConflict;
  if (op.status == "CONFIRMED") {
    return op.result == confirmation ? CommitStatus::kAccepted : CommitStatus::kConflict;
  }
  // An operator proved the effect never happened; a confirmation contradicts it.
  if (op.status == "FAILED") return CommitStatus::kConflict;
  op.status = "CONFIRMED";
  op.result = confirmation;
  return CommitStatus::kAccepted;
}

CommitStatus InMemoryJobStore::MarkUnknown(JobId id, Generation generation,
                                           const std::string& reason) {
  std::lock_guard lock(mu_);
  const auto it = jobs_.find(id);
  if (it == jobs_.end()) return CommitStatus::kNotFound;
  JobRecord& job = it->second;
  if (job.state == JobState::kUnknown && job.generation == generation) {
    return job.error == reason ? CommitStatus::kAccepted : CommitStatus::kConflict;
  }
  if (!IsCurrentAssignment(job, generation)) return CommitStatus::kStale;
  TransitionTo(job, JobState::kUnknown);
  job.error = reason;
  ReleaseLease(job);
  return CommitStatus::kAccepted;
}

CommitStatus InMemoryJobStore::Reconcile(JobId id, JobState outcome, const std::string& detail) {
  if (outcome != JobState::kCompleted && outcome != JobState::kFailed) {
    throw std::invalid_argument("reconcile outcome must be COMPLETED or FAILED");
  }
  std::lock_guard lock(mu_);
  const auto it = jobs_.find(id);
  if (it == jobs_.end()) return CommitStatus::kNotFound;
  JobRecord& job = it->second;
  if (job.state == JobState::kUnknown) {
    // Resolving the job alone would leave its intent STARTED (ADR 0006).
    if (HasUnresolvedExternal(id)) return CommitStatus::kStale;
    TransitionTo(job, outcome);
    (outcome == JobState::kCompleted ? job.result : job.error) = detail;
    return CommitStatus::kAccepted;
  }
  // Repeating the decision that resolved the job is idempotent.
  const auto& recorded = outcome == JobState::kCompleted ? job.result : job.error;
  return job.state == outcome && recorded == detail ? CommitStatus::kAccepted
                                                    : CommitStatus::kStale;
}

CommitStatus InMemoryJobStore::ReconcileExternal(JobId id, const std::string& operation_id,
                                                 JobState outcome, const std::string& evidence) {
  if (operation_id.empty()) throw std::invalid_argument("operation_id is required");
  if (outcome != JobState::kCompleted && outcome != JobState::kFailed) {
    throw std::invalid_argument("reconcile outcome must be COMPLETED or FAILED");
  }
  const bool completed = outcome == JobState::kCompleted;
  const std::string resolved = completed ? "CONFIRMED" : "FAILED";
  // Everything below runs under one lock: both records change, or neither.
  std::lock_guard lock(mu_);
  const auto job_it = jobs_.find(id);
  if (job_it == jobs_.end()) return CommitStatus::kNotFound;
  const auto op_it = operations_.find(operation_id);
  if (op_it == operations_.end()) return CommitStatus::kNotFound;
  JobRecord& job = job_it->second;
  Operation& op = op_it->second;
  if (op.kind != "EXTERNAL" || op.job_id != id) return CommitStatus::kConflict;

  if (job.state != JobState::kUnknown) {
    // Repeating the decision that resolved the pair is idempotent.
    const auto& recorded = completed ? job.result : job.error;
    const bool same = job.state == outcome && recorded == evidence && op.status == resolved &&
                      op.result == evidence;
    return same ? CommitStatus::kAccepted : CommitStatus::kStale;
  }
  if (op.status == "STARTED") {
    op.status = resolved;
    op.result = evidence;
  } else if (!(op.status == "CONFIRMED" && completed && op.result == evidence)) {
    // The evidence contradicts what is already recorded for the operation.
    return CommitStatus::kConflict;
  }
  TransitionTo(job, outcome);
  (completed ? job.result : job.error) = evidence;
  return CommitStatus::kAccepted;
}

CommitStatus InMemoryJobStore::CommitCheckpoint(JobId id, Generation generation,
                                                std::int64_t step, const CheckpointDigest& digest,
                                                std::int64_t size_bytes) {
  if (step < 1) throw std::invalid_argument("step must be >= 1");
  if (size_bytes < 1) throw std::invalid_argument("size_bytes must be >= 1");
  // One lock for the fence, the checks, and the change (invariants I9, I13).
  std::lock_guard lock(mu_);
  if (const CommitStatus s = CheckCurrent(id, generation); s != CommitStatus::kAccepted) return s;
  auto& rows = checkpoints_[id];
  const bool duplicate = std::ranges::any_of(rows, [&](const CheckpointRef& c) {
    return c.step == step && c.generation == generation && c.digest == digest &&
           c.size_bytes == size_bytes;
  });
  if (duplicate) return CommitStatus::kAccepted;
  if (HasUnresolvedExternal(id)) return CommitStatus::kConflict;
  if (!rows.empty() && rows.back().generation == generation && step <= rows.back().step) {
    return CommitStatus::kConflict;
  }
  // Rows at or above `step` belong to an earlier generation and are superseded.
  std::erase_if(rows, [&](const CheckpointRef& c) { return c.step >= step; });
  rows.push_back({step, generation, digest, size_bytes});
  if (rows.size() > 2) rows.erase(rows.begin());
  JobRecord& job = jobs_.at(id);
  if (!job.progress_step || step > *job.progress_step) {
    job.progress_step = step;
    job.progress_generation = generation;
  }
  return CommitStatus::kAccepted;
}

std::size_t InMemoryJobStore::PruneTerminalCheckpoints() {
  std::lock_guard lock(mu_);
  std::size_t removed = 0;
  std::erase_if(checkpoints_, [&](const auto& entry) {
    const JobState state = jobs_.at(entry.first).state;
    if (state != JobState::kCompleted && state != JobState::kFailed) return false;
    removed += entry.second.size();
    return true;
  });
  return removed;
}

std::set<CheckpointDigest> InMemoryJobStore::ReferencedDigests() const {
  std::lock_guard lock(mu_);
  std::set<CheckpointDigest> digests;
  for (const auto& [id, rows] : checkpoints_) {
    for (const CheckpointRef& c : rows) digests.insert(c.digest);
  }
  return digests;
}

std::size_t InMemoryJobStore::ReclaimExpired() {
  std::lock_guard lock(mu_);
  const TimePoint now = clock_.Now();
  std::size_t reclaimed = 0;
  for (auto& [id, job] : jobs_) {
    if (job.state != JobState::kRunning || !(now > *job.lease_until)) continue;
    const bool requeue = CountStall(job);
    const bool park = !requeue && HasUnresolvedExternal(id);  // invariant I5
    TransitionTo(job, requeue ? JobState::kPending
                      : park  ? JobState::kUnknown
                              : JobState::kFailed);
    if (requeue) pending_.insert(id);
    job.error = "lease expired";
    if (!requeue) {
      *job.error += job.attempts < job.max_attempts ? StallNote(job) : "; no attempts left";
    }
    if (park) *job.error += kUnconfirmedSuffix;
    ReleaseLease(job);
    ++reclaimed;
  }
  return reclaimed;
}

}  // namespace epochflow
