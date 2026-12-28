#pragma once

#include "ipc/channel.h"
#include "worker/work_source.h"

#include "epochflow/task/v1/task.pb.h"

#include <functional>
#include <string>
#include <utility>

namespace epochflow::ipc {

// The task process's WorkSource: the four side-effect and checkpoint calls are
// forwarded by the supervisor, which adds the current assignment's job id and
// generation (invariant I15), so the id and generation arguments are ignored.
//
// A call whose proxied RPC threw (call_failed) throws std::runtime_error, like
// a transport error. So does a call that loses the channel or gets a reply of
// the wrong kind or without its status; after that the stream cannot be
// trusted: `on_broken` runs, and every later call throws without sending
// anything (broken()). The task binary passes an `on_broken` that ends the
// process, because a handler may catch the exception and keep working.
// Acquire, Renew and the report methods throw std::logic_error: only the
// worker has that authority.
//
// Not thread-safe: the protocol allows one outstanding request.
class IpcWorkSource final : public WorkSource {
 public:
  // `channel` must outlive this object.
  explicit IpcWorkSource(Channel& channel,
                         std::function<void(const std::string& why)> on_broken = {})
      : channel_(channel), on_broken_(std::move(on_broken)) {}

  bool broken() const { return broken_; }

  std::optional<Assignment> Acquire(const WorkerId& worker) override;
  CommitStatus Renew(JobId id, Generation generation) override;
  CommitStatus Complete(JobId id, Generation generation, const std::string& result) override;
  CommitStatus Fail(JobId id, Generation generation, const std::string& reason,
                    bool retryable) override;
  CommitStatus MarkUnknown(JobId id, Generation generation, const std::string& reason) override;

  OperationOutcome ApplyLedger(JobId id, Generation generation, const std::string& operation_id,
                               const LedgerEntry& entry) override;
  ExternalBegin BeginExternal(JobId id, Generation generation, const std::string& operation_id,
                              const std::string& request) override;
  CommitStatus ConfirmExternal(const std::string& operation_id, const std::string& request,
                               const std::string& confirmation) override;
  CheckpointStatus CommitCheckpoint(JobId id, Generation generation, std::int64_t step,
                                    const CheckpointDigest& digest,
                                    std::int64_t size_bytes) override;

 private:
  // Sends `request` and returns the reply, which must be of kind `expected`.
  task::v1::SupervisorMessage Call(const task::v1::ChildMessage& request,
                                   task::v1::SupervisorMessage::BodyCase expected);
  // Marks the channel unusable and throws.
  [[noreturn]] void Break(const std::string& why);

  Channel& channel_;
  std::function<void(const std::string&)> on_broken_;
  bool broken_ = false;
};

}  // namespace epochflow::ipc
