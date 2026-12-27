#pragma once

#include "core/clock.h"
#include "core/job_store.h"

#include <map>
#include <mutex>
#include <vector>
#include <set>

namespace epochflow {

// JobStore kept in process memory, guarded by one mutex. State is lost when the
// process exits, so it is not durable (invariant I6 needs the PostgreSQL store);
// it exists for the in-process runner and as the reference implementation of
// the JobStore contract.
//
// Lease expiry is judged with the injected clock, which must outlive the store.
// Acquire scans jobs in id order, so it is O(number of jobs): fine for tests
// and demos, not for large backlogs.
class InMemoryJobStore final : public JobStore {
 public:
  explicit InMemoryJobStore(const Clock& clock);

  JobId Submit(const JobSpec& spec) override;
  std::optional<JobRecord> Get(JobId id) const override;
  std::optional<Assignment> Acquire(const WorkerId& worker, Duration lease) override;
  RenewResult Renew(JobId id, Generation generation, Duration lease) override;
  CommitStatus Complete(JobId id, Generation generation, const std::string& result) override;
  CommitStatus Fail(JobId id, Generation generation, const std::string& reason,
                    bool retryable) override;
  OperationOutcome ApplyLedger(JobId id, Generation generation, const std::string& operation_id,
                               const LedgerEntry& entry) override;
  ExternalBegin BeginExternal(JobId id, Generation generation, const std::string& operation_id,
                              const std::string& request) override;
  CommitStatus ConfirmExternal(const std::string& operation_id, const std::string& request,
                               const std::string& confirmation) override;
  CommitStatus MarkUnknown(JobId id, Generation generation, const std::string& reason) override;
  CommitStatus Reconcile(JobId id, JobState outcome, const std::string& detail) override;
  CommitStatus ReconcileExternal(JobId id, const std::string& operation_id, JobState outcome,
                                 const std::string& evidence) override;
  CommitStatus CommitCheckpoint(JobId id, Generation generation, std::int64_t step,
                                const CheckpointDigest& digest, std::int64_t size_bytes) override;
  std::size_t ReclaimExpired() override;

 private:
  // One idempotent operation, keyed by operation_id (mirrors the operations
  // table of the PostgreSQL store).
  struct Operation {
    std::string kind;     // "LEDGER" or "EXTERNAL"
    std::string request;  // canonical content, compared on reuse
    std::string status;   // "APPLIED", "STARTED", "CONFIRMED", or "FAILED"
    JobId job_id = 0;
    Generation generation = 0;
    std::string result;   // ledger entry id, or provider confirmation
  };

  // Mirrors a row of the checkpoints table of the PostgreSQL store.
  struct Checkpoint {
    std::int64_t step = 0;
    Generation generation = 0;
    CheckpointDigest digest{};
    std::int64_t size_bytes = 0;
  };

  // kAccepted if `id` is RUNNING with `generation`; else kStale / kNotFound.
  // Requires mu_.
  CommitStatus CheckCurrent(JobId id, Generation generation) const;

  // Whether `id` owns an EXTERNAL operation still STARTED. Requires mu_.
  bool HasUnresolvedExternal(JobId id) const;

  const Clock& clock_;
  mutable std::mutex mu_;
  // Ordered by id, which is submission order.
  std::map<JobId, JobRecord> jobs_;
  // Ids of the PENDING jobs, oldest first, so Acquire need not scan finished
  // jobs. Kept in step with every transition into or out of PENDING: Submit
  // and the two requeue paths (retryable Fail, ReclaimExpired) insert;
  // Acquire erases. Requires mu_.
  std::set<JobId> pending_;
  JobId next_id_ = 1;
  std::map<std::string, Operation> operations_;
  // Kept checkpoints per job (at most two), in ascending step order.
  std::map<JobId, std::vector<Checkpoint>> checkpoints_;
  std::int64_t next_ledger_entry_ = 1;
};

}  // namespace epochflow
