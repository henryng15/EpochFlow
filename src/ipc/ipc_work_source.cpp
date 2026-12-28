#include "ipc/ipc_work_source.h"

#include <format>

namespace epochflow::ipc {
namespace {

namespace v1 = epochflow::task::v1;
using Body = v1::SupervisorMessage::BodyCase;

std::optional<CommitStatus> ToCommitStatus(v1::Status status) {
  switch (status) {
    case v1::STATUS_ACCEPTED:
      return CommitStatus::kAccepted;
    case v1::STATUS_NOT_FOUND:
      return CommitStatus::kNotFound;
    case v1::STATUS_STALE:
      return CommitStatus::kStale;
    case v1::STATUS_CONFLICT:
      return CommitStatus::kConflict;
    default:
      return std::nullopt;
  }
}

std::optional<CheckpointStatus> ToCheckpointStatus(v1::Status status) {
  switch (status) {
    case v1::STATUS_ACCEPTED:
      return CheckpointStatus::kAccepted;
    case v1::STATUS_NOT_FOUND:
      return CheckpointStatus::kNotFound;
    case v1::STATUS_STALE:
      return CheckpointStatus::kStale;
    case v1::STATUS_CONFLICT:
      return CheckpointStatus::kConflict;
    case v1::STATUS_BLOB_MISSING:
      return CheckpointStatus::kBlobMissing;
    case v1::STATUS_UNSUPPORTED:
      return CheckpointStatus::kUnsupported;
    default:
      return std::nullopt;
  }
}

std::optional<ExternalState> ToExternalState(v1::ExternalState state) {
  switch (state) {
    case v1::EXTERNAL_STATE_START:
      return ExternalState::kStart;
    case v1::EXTERNAL_STATE_IN_DOUBT:
      return ExternalState::kInDoubt;
    case v1::EXTERNAL_STATE_CONFIRMED:
      return ExternalState::kConfirmed;
    case v1::EXTERNAL_STATE_FAILED:
      return ExternalState::kFailed;
    default:
      return std::nullopt;
  }
}

[[noreturn]] void NotTheTasksCall(const char* call) {
  throw std::logic_error(std::format("{} is the worker's call, not the task's", call));
}

}  // namespace

std::optional<Assignment> IpcWorkSource::Acquire(const WorkerId&) { NotTheTasksCall("Acquire"); }
CommitStatus IpcWorkSource::Renew(JobId, Generation) { NotTheTasksCall("Renew"); }
CommitStatus IpcWorkSource::Complete(JobId, Generation, const std::string&) {
  NotTheTasksCall("Complete");
}
CommitStatus IpcWorkSource::Fail(JobId, Generation, const std::string&, bool) {
  NotTheTasksCall("Fail");
}
CommitStatus IpcWorkSource::MarkUnknown(JobId, Generation, const std::string&) {
  NotTheTasksCall("MarkUnknown");
}

void IpcWorkSource::Break(const std::string& why) {
  broken_ = true;
  if (on_broken_) on_broken_(why);
  throw std::runtime_error("task channel: " + why);
}

v1::SupervisorMessage IpcWorkSource::Call(const v1::ChildMessage& request, Body expected) {
  if (broken_) throw std::runtime_error("task channel is unusable");
  // Anything waiting now would be taken for this request's reply.
  if (!channel_.Quiet()) Break("unsolicited frame, or closed by the supervisor");
  v1::SupervisorMessage reply;
  try {
    channel_.Send(request);
    channel_.Receive(reply);
  } catch (const std::invalid_argument&) {
    throw;  // the request cannot be framed; nothing was sent
  } catch (const std::exception& e) {
    Break(e.what());
  }
  if (reply.body_case() == Body::kCallFailed) {
    throw std::runtime_error("proxied call failed: " + reply.call_failed());
  }
  if (reply.body_case() != expected) Break("reply of the wrong kind");
  return reply;
}

OperationOutcome IpcWorkSource::ApplyLedger(JobId, Generation, const std::string& operation_id,
                                            const LedgerEntry& entry) {
  v1::ChildMessage request;
  auto& body = *request.mutable_apply_ledger();
  body.set_operation_id(operation_id);
  body.set_account(entry.account);
  body.set_amount_cents(entry.amount_cents);
  const auto reply = Call(request, Body::kApplyLedger);
  const auto status = ToCommitStatus(reply.apply_ledger().status());
  if (!status) Break("ledger reply without a status");
  return {*status, reply.apply_ledger().entry_id(), reply.apply_ledger().deduplicated()};
}

ExternalBegin IpcWorkSource::BeginExternal(JobId, Generation, const std::string& operation_id,
                                           const std::string& request_text) {
  v1::ChildMessage request;
  auto& body = *request.mutable_begin_external();
  body.set_operation_id(operation_id);
  body.set_request(request_text);
  const auto reply = Call(request, Body::kBeginExternal);
  const auto status = ToCommitStatus(reply.begin_external().status());
  if (!status) Break("external reply without a status");
  ExternalBegin begin;
  begin.status = *status;
  begin.result = reply.begin_external().result();
  // The state means something only for an accepted begin.
  if (*status == CommitStatus::kAccepted) {
    const auto state = ToExternalState(reply.begin_external().state());
    if (!state) Break("external reply without a state");
    begin.state = *state;
  }
  return begin;
}

CommitStatus IpcWorkSource::ConfirmExternal(const std::string& operation_id,
                                            const std::string& request_text,
                                            const std::string& confirmation) {
  v1::ChildMessage request;
  auto& body = *request.mutable_confirm_external();
  body.set_operation_id(operation_id);
  body.set_request(request_text);
  body.set_confirmation(confirmation);
  const auto reply = Call(request, Body::kConfirmExternal);
  const auto status = ToCommitStatus(reply.confirm_external().status());
  if (!status) Break("confirm reply without a status");
  return *status;
}

CheckpointStatus IpcWorkSource::CommitCheckpoint(JobId, Generation, std::int64_t step,
                                                 const CheckpointDigest& digest,
                                                 std::int64_t size_bytes) {
  v1::ChildMessage request;
  auto& body = *request.mutable_commit_checkpoint();
  body.set_step(step);
  body.set_digest(std::string(digest.begin(), digest.end()));
  body.set_size_bytes(size_bytes);
  const auto reply = Call(request, Body::kCommitCheckpoint);
  const auto status = ToCheckpointStatus(reply.commit_checkpoint().status());
  if (!status) Break("checkpoint reply without a status");
  return *status;
}

}  // namespace epochflow::ipc
