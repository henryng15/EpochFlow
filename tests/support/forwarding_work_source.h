#pragma once

#include "worker/work_source.h"

namespace epochflow::testing {

// Passes every call to `inner`; tests override the calls they watch or break.
class ForwardingWorkSource : public WorkSource {
 public:
  explicit ForwardingWorkSource(WorkSource& inner) : inner_(inner) {}

  std::optional<Assignment> Acquire(const WorkerId& w) override { return inner_.Acquire(w); }
  CommitStatus Renew(JobId id, Generation g) override { return inner_.Renew(id, g); }
  CommitStatus Complete(JobId id, Generation g, const std::string& r) override {
    return inner_.Complete(id, g, r);
  }
  CommitStatus Fail(JobId id, Generation g, const std::string& r, bool retry) override {
    return inner_.Fail(id, g, r, retry);
  }
  CommitStatus MarkUnknown(JobId id, Generation g, const std::string& r) override {
    return inner_.MarkUnknown(id, g, r);
  }
  OperationOutcome ApplyLedger(JobId id, Generation g, const std::string& op,
                               const LedgerEntry& e) override {
    return inner_.ApplyLedger(id, g, op, e);
  }
  ExternalBegin BeginExternal(JobId id, Generation g, const std::string& op,
                              const std::string& req) override {
    return inner_.BeginExternal(id, g, op, req);
  }
  CommitStatus ConfirmExternal(const std::string& op, const std::string& req,
                               const std::string& conf) override {
    return inner_.ConfirmExternal(op, req, conf);
  }
  CheckpointStatus CommitCheckpoint(JobId id, Generation g, std::int64_t step,
                                    const CheckpointDigest& digest, std::int64_t size) override {
    return inner_.CommitCheckpoint(id, g, step, digest, size);
  }

 protected:
  WorkSource& inner_;
};

}  // namespace epochflow::testing
