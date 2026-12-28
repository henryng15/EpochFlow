// The task's WorkSource against a scripted supervisor on a socketpair. Replies
// are queued in the socket before the call, so no thread is needed.

#include "ipc/ipc_work_source.h"

#include <gtest/gtest.h>
#include <sys/socket.h>
#include <unistd.h>

#include <memory>
#include <stdexcept>
#include <string>

namespace epochflow::testing {
namespace {

namespace v1 = epochflow::task::v1;

class IpcWorkSource : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, fds_), 0);
    task_ = std::make_unique<ipc::Channel>(fds_[0]);
    supervisor_ = std::make_unique<ipc::Channel>(fds_[1]);
    source_ = std::make_unique<ipc::IpcWorkSource>(*task_);
  }
  void TearDown() override {
    for (const int fd : fds_) {
      if (fd >= 0) ::close(fd);
    }
  }
  void CloseSupervisor() {
    ::close(fds_[1]);
    fds_[1] = -1;
  }
  void Reply(const v1::SupervisorMessage& reply) { supervisor_->Send(reply); }
  v1::ChildMessage Request() {
    v1::ChildMessage request;
    supervisor_->Receive(request);
    return request;
  }
  // True if the task sent nothing more.
  bool NothingSent() {
    char byte = 0;
    return ::recv(fds_[1], &byte, 1, MSG_DONTWAIT) < 0;
  }

  int fds_[2] = {-1, -1};
  std::unique_ptr<ipc::Channel> task_;
  std::unique_ptr<ipc::Channel> supervisor_;
  std::unique_ptr<ipc::IpcWorkSource> source_;
};

v1::SupervisorMessage LedgerReply(v1::Status status) {
  v1::SupervisorMessage m;
  m.mutable_apply_ledger()->set_status(status);
  return m;
}

CheckpointDigest Digest() {
  CheckpointDigest d{};
  for (std::size_t i = 0; i < d.size(); ++i) d[i] = static_cast<std::uint8_t>(200 + i);
  return d;
}

// The job id and generation arguments below are never on the wire: the request
// messages have no field for them, and each request equals one built without.
TEST_F(IpcWorkSource, MapsEveryReply) {
  {
    v1::SupervisorMessage reply = LedgerReply(v1::STATUS_ACCEPTED);
    reply.mutable_apply_ledger()->set_entry_id("41");
    reply.mutable_apply_ledger()->set_deduplicated(true);
    Reply(reply);
    const OperationOutcome o = source_->ApplyLedger(7, 3, "op-1", {"alice", -5});
    EXPECT_EQ(o.status, CommitStatus::kAccepted);
    EXPECT_EQ(o.result, "41");
    EXPECT_TRUE(o.deduplicated);
    v1::ChildMessage expected;
    expected.mutable_apply_ledger()->set_operation_id("op-1");
    expected.mutable_apply_ledger()->set_account("alice");
    expected.mutable_apply_ledger()->set_amount_cents(-5);
    EXPECT_EQ(Request().SerializeAsString(), expected.SerializeAsString());
  }
  const std::pair<v1::Status, CommitStatus> statuses[] = {
      {v1::STATUS_ACCEPTED, CommitStatus::kAccepted},
      {v1::STATUS_NOT_FOUND, CommitStatus::kNotFound},
      {v1::STATUS_STALE, CommitStatus::kStale},
      {v1::STATUS_CONFLICT, CommitStatus::kConflict}};
  for (const auto& [wire, status] : statuses) {
    SCOPED_TRACE(v1::Status_Name(wire));
    Reply(LedgerReply(wire));
    EXPECT_EQ(source_->ApplyLedger(7, 3, "op", {"a", 1}).status, status);
    Request();
    v1::SupervisorMessage confirm;
    confirm.mutable_confirm_external()->set_status(wire);
    Reply(confirm);
    EXPECT_EQ(source_->ConfirmExternal("op-2", "req", "ch_1"), status);
    v1::ChildMessage expected;
    expected.mutable_confirm_external()->set_operation_id("op-2");
    expected.mutable_confirm_external()->set_request("req");
    expected.mutable_confirm_external()->set_confirmation("ch_1");
    EXPECT_EQ(Request().SerializeAsString(), expected.SerializeAsString());
  }
  const std::pair<v1::ExternalState, ExternalState> states[] = {
      {v1::EXTERNAL_STATE_START, ExternalState::kStart},
      {v1::EXTERNAL_STATE_IN_DOUBT, ExternalState::kInDoubt},
      {v1::EXTERNAL_STATE_CONFIRMED, ExternalState::kConfirmed},
      {v1::EXTERNAL_STATE_FAILED, ExternalState::kFailed}};
  for (const auto& [wire, state] : states) {
    SCOPED_TRACE(v1::ExternalState_Name(wire));
    v1::SupervisorMessage reply;
    reply.mutable_begin_external()->set_status(v1::STATUS_ACCEPTED);
    reply.mutable_begin_external()->set_state(wire);
    reply.mutable_begin_external()->set_result("evidence");
    Reply(reply);
    const ExternalBegin b = source_->BeginExternal(7, 3, "op-3", "req");
    EXPECT_EQ(b.status, CommitStatus::kAccepted);
    EXPECT_EQ(b.state, state);
    EXPECT_EQ(b.result, "evidence");
    v1::ChildMessage expected;
    expected.mutable_begin_external()->set_operation_id("op-3");
    expected.mutable_begin_external()->set_request("req");
    EXPECT_EQ(Request().SerializeAsString(), expected.SerializeAsString());
  }
  {
    // A refused begin has no state.
    v1::SupervisorMessage reply;
    reply.mutable_begin_external()->set_status(v1::STATUS_STALE);
    Reply(reply);
    EXPECT_EQ(source_->BeginExternal(7, 3, "op", "req").status, CommitStatus::kStale);
    Request();
  }
  const std::pair<v1::Status, CheckpointStatus> checkpoints[] = {
      {v1::STATUS_ACCEPTED, CheckpointStatus::kAccepted},
      {v1::STATUS_NOT_FOUND, CheckpointStatus::kNotFound},
      {v1::STATUS_STALE, CheckpointStatus::kStale},
      {v1::STATUS_CONFLICT, CheckpointStatus::kConflict},
      {v1::STATUS_BLOB_MISSING, CheckpointStatus::kBlobMissing},
      {v1::STATUS_UNSUPPORTED, CheckpointStatus::kUnsupported}};
  for (const auto& [wire, status] : checkpoints) {
    SCOPED_TRACE(v1::Status_Name(wire));
    v1::SupervisorMessage reply;
    reply.mutable_commit_checkpoint()->set_status(wire);
    Reply(reply);
    EXPECT_EQ(source_->CommitCheckpoint(7, 3, 12, Digest(), 99), status);
    v1::ChildMessage expected;
    expected.mutable_commit_checkpoint()->set_step(12);
    const CheckpointDigest d = Digest();
    expected.mutable_commit_checkpoint()->set_digest(std::string(d.begin(), d.end()));
    expected.mutable_commit_checkpoint()->set_size_bytes(99);
    EXPECT_EQ(Request().SerializeAsString(), expected.SerializeAsString());
  }
  EXPECT_FALSE(source_->broken());
}

TEST_F(IpcWorkSource, FailedCallThrows) {
  v1::SupervisorMessage failed;
  failed.set_call_failed("UNAVAILABLE: reset");
  Reply(failed);
  try {
    source_->ApplyLedger(7, 3, "op", {"a", 1});
    FAIL() << "did not throw";
  } catch (const std::runtime_error& e) {
    EXPECT_NE(std::string(e.what()).find("UNAVAILABLE: reset"), std::string::npos);
  }
  // Like a transport error, the next call may still succeed.
  Reply(LedgerReply(v1::STATUS_ACCEPTED));
  EXPECT_EQ(source_->ApplyLedger(7, 3, "op", {"a", 1}).status, CommitStatus::kAccepted);
}

TEST_F(IpcWorkSource, WrongReplyIsFatal) {
  v1::SupervisorMessage wrong;
  wrong.mutable_confirm_external()->set_status(v1::STATUS_ACCEPTED);
  Reply(wrong);
  EXPECT_THROW(source_->ApplyLedger(7, 3, "op", {"a", 1}), std::runtime_error);
  Request();
  EXPECT_TRUE(source_->broken());
  Reply(LedgerReply(v1::STATUS_ACCEPTED));
  EXPECT_THROW(source_->ApplyLedger(7, 3, "op", {"a", 1}), std::runtime_error);
  EXPECT_THROW(source_->ConfirmExternal("op", "req", "ch"), std::runtime_error);
  EXPECT_TRUE(NothingSent());
}

TEST_F(IpcWorkSource, MissingStatusIsFatal) {
  Reply(LedgerReply(v1::STATUS_UNSPECIFIED));
  EXPECT_THROW(source_->ApplyLedger(7, 3, "op", {"a", 1}), std::runtime_error);
  EXPECT_TRUE(source_->broken());
}

TEST_F(IpcWorkSource, ClosedPeerIsNotSigpipe) {
  CloseSupervisor();
  // SIGPIPE has its default action here: it would kill the test binary.
  EXPECT_THROW(source_->ApplyLedger(7, 3, "op", {"a", 1}), std::runtime_error);
  EXPECT_TRUE(source_->broken());
}

TEST_F(IpcWorkSource, ReportingCallsAreLogicErrors) {
  EXPECT_THROW(source_->Acquire("w"), std::logic_error);
  EXPECT_THROW(source_->Renew(7, 3), std::logic_error);
  EXPECT_THROW(source_->Complete(7, 3, "r"), std::logic_error);
  EXPECT_THROW(source_->Fail(7, 3, "r", true), std::logic_error);
  EXPECT_THROW(source_->MarkUnknown(7, 3, "r"), std::logic_error);
  EXPECT_TRUE(NothingSent());
}

}  // namespace
}  // namespace epochflow::testing
