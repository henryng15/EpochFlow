#include "worker/faults.h"

#include <gtest/gtest.h>

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <vector>

namespace epochflow {
namespace {

std::atomic<int> raised{0};

// Counts SIGUSR1 deliveries for the duration of a test.
class FaultPointTest : public testing::Test {
 protected:
  void SetUp() override {
    raised = 0;
    previous_ = ::signal(SIGUSR1, [](int) { ++raised; });
  }
  void TearDown() override { ::signal(SIGUSR1, previous_); }

 private:
  void (*previous_)(int) = nullptr;
};

TEST_F(FaultPointTest, FiresOnceAndLogsWhere) {
  FaultPoint point("w1", "pause-before-effect");
  testing::internal::CaptureStderr();
  point.Fire(JobId{7}, Generation{3}, SIGUSR1);
  point.Fire(JobId{8}, Generation{1}, SIGUSR1);
  point.Fire(std::string(), SIGUSR1);
  const std::string log = testing::internal::GetCapturedStderr();
  EXPECT_EQ(raised, 1);
  EXPECT_NE(log.find("worker=w1 fault=pause-before-effect firing job=7 generation=3\n"),
            std::string::npos)
      << log;
  EXPECT_EQ(log.find("job=8"), std::string::npos) << log;
}

// A pause fault in a task process freezes the worker too, and first.
TEST_F(FaultPointTest, PauseAlsoStopsTheGivenProcess) {
  const pid_t parent = ::fork();
  ASSERT_GE(parent, 0);
  if (parent == 0) {
    while (true) ::pause();
  }
  const pid_t task = ::fork();
  ASSERT_GE(task, 0);
  if (task == 0) {
    FaultPoint point("w1", "pause-before-effect", parent);
    point.Fire(std::string(), SIGSTOP);
    while (true) ::pause();
  }
  for (const pid_t pid : {task, parent}) {
    int status = 0;
    ASSERT_EQ(::waitpid(pid, &status, WUNTRACED), pid);
    EXPECT_TRUE(WIFSTOPPED(status));
    ::kill(pid, SIGKILL);
    ::waitpid(pid, &status, 0);
  }
}

TEST(FaultWindow, SkipsThenCounts) {
  FaultWindow window(2, 3);
  std::vector<bool> hits;
  for (int i = 0; i < 7; ++i) hits.push_back(window.Next());
  EXPECT_EQ(hits, (std::vector<bool>{false, false, true, true, true, false, false}));
}

TEST(PutFaultHooks, DiskFullFailsWritesOfSavesInTheWindow) {
  FaultWindow window(1, 1);
  FaultPoint point("w1", "disk-full");
  const auto hooks = PutFaultHooks("disk-full", "w1", window, point);
  std::vector<int> errors;
  for (int i = 0; i < 3; ++i) {
    hooks.at_step(blob::PutStep::kTempCreated);
    errors.push_back(hooks.write_error());
  }
  EXPECT_EQ(errors, (std::vector<int>{0, ENOSPC, 0}));
}

TEST(PutFaultHooks, ReserveReachedReportsNoFreeSpaceInTheWindow) {
  FaultWindow window(0, 1);
  FaultPoint point("w1", "reserve-reached");
  const auto hooks = PutFaultHooks("reserve-reached", "w1", window, point);
  EXPECT_EQ(hooks.free_bytes("."), 0u);
  EXPECT_GT(hooks.free_bytes("."), 0u);
}

TEST(PutFaultHooks, OtherFaultsLeaveTheStoreAlone) {
  FaultWindow window(0, 1);
  FaultPoint point("w1", "crash-before-commit");
  const auto hooks = PutFaultHooks("crash-before-commit", "w1", window, point);
  EXPECT_FALSE(hooks.at_step);
  EXPECT_FALSE(hooks.write_error);
  EXPECT_FALSE(hooks.free_bytes);
}

TEST(CommitFaultHooks, OnlyCommitFaultsSetHooks) {
  FaultWindow window(0, 1);
  FaultPoint point("w1", "x");
  const auto before = MakeCommitFaultHooks("crash-before-commit", window, point);
  EXPECT_TRUE(before.before_commit);
  EXPECT_FALSE(before.after_commit);
  const auto pause = MakeCommitFaultHooks("pause-before-commit", window, point);
  EXPECT_TRUE(pause.before_commit);
  EXPECT_FALSE(pause.after_commit);
  const auto after = MakeCommitFaultHooks("crash-after-commit", window, point);
  EXPECT_FALSE(after.before_commit);
  EXPECT_TRUE(after.after_commit);
  const auto none = MakeCommitFaultHooks("disk-full", window, point);
  EXPECT_FALSE(none.before_commit);
  EXPECT_FALSE(none.after_commit);
}

TEST(CommitFaultHooksDeathTest, KillsAtTheCommitAfterSkip) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  EXPECT_EXIT(
      {
        FaultWindow window(1, 1);
        FaultPoint point("w1", "crash-before-commit");
        const auto hooks = MakeCommitFaultHooks("crash-before-commit", window, point);
        hooks.before_commit(JobId{1}, Generation{1});
        std::fputs("survived first\n", stderr);
        hooks.before_commit(JobId{1}, Generation{1});
      },
      testing::KilledBySignal(SIGKILL), "survived first\n.*fault=crash-before-commit firing job=1");
}

TEST(EffectFaultHooks, OnlyEffectFaultsSetHooks) {
  FaultPoint point("w1", "x");
  const auto before = EffectFaultHooks("pause-before-effect", point);
  EXPECT_TRUE(before.before_effect);
  EXPECT_FALSE(before.after_effect);
  const auto after = EffectFaultHooks("crash-after-effect", point);
  EXPECT_FALSE(after.before_effect);
  EXPECT_TRUE(after.after_effect);
  const auto none = EffectFaultHooks("external-timeout", point);
  EXPECT_FALSE(none.before_effect);
  EXPECT_FALSE(none.after_effect);
}

// Answers CommitCheckpoint with a set status, or throws, and records the order.
class RecordingSource final : public WorkSource {
 public:
  explicit RecordingSource(std::vector<std::string>& events) : events_(events) {}
  CheckpointStatus status = CheckpointStatus::kAccepted;
  bool fail = false;

  std::optional<Assignment> Acquire(const WorkerId&) override { return std::nullopt; }
  CommitStatus Renew(JobId, Generation) override { return CommitStatus::kStale; }
  CommitStatus Complete(JobId, Generation, const std::string&) override {
    return CommitStatus::kConflict;
  }
  CommitStatus Fail(JobId, Generation, const std::string&, bool) override {
    return CommitStatus::kNotFound;
  }
  CommitStatus MarkUnknown(JobId, Generation, const std::string&) override {
    return CommitStatus::kAccepted;
  }
  OperationOutcome ApplyLedger(JobId, Generation, const std::string&,
                               const LedgerEntry&) override {
    events_.push_back("ledger");
    return {};
  }
  ExternalBegin BeginExternal(JobId, Generation, const std::string&, const std::string&) override {
    events_.push_back("begin");
    return {};
  }
  CommitStatus ConfirmExternal(const std::string&, const std::string&,
                               const std::string&) override {
    return CommitStatus::kStale;
  }
  CheckpointStatus CommitCheckpoint(JobId, Generation, std::int64_t, const CheckpointDigest&,
                                    std::int64_t) override {
    events_.push_back("commit");
    if (fail) throw std::runtime_error("lost");
    return status;
  }

 private:
  std::vector<std::string>& events_;
};

class CommitFaultWorkSourceTest : public testing::Test {
 protected:
  CommitFaultHooks Hooks() {
    return {.before_commit = [this](JobId, Generation) { events.push_back("before"); },
            .after_commit = [this](JobId, Generation) { events.push_back("after"); }};
  }
  CheckpointStatus Commit(WorkSource& source) {
    return source.CommitCheckpoint(JobId{1}, Generation{2}, 10, CheckpointDigest{}, 5);
  }

  std::vector<std::string> events;
  RecordingSource inner{events};
};

TEST_F(CommitFaultWorkSourceTest, RunsHooksAroundAnAcceptedCommit) {
  CommitFaultWorkSource source(inner, Hooks());
  EXPECT_EQ(Commit(source), CheckpointStatus::kAccepted);
  EXPECT_EQ(events, (std::vector<std::string>{"before", "commit", "after"}));
}

TEST_F(CommitFaultWorkSourceTest, SkipsAfterHookUnlessAccepted) {
  CommitFaultWorkSource source(inner, Hooks());
  inner.status = CheckpointStatus::kStale;
  EXPECT_EQ(Commit(source), CheckpointStatus::kStale);
  inner.fail = true;
  EXPECT_THROW(Commit(source), std::runtime_error);
  EXPECT_EQ(events, (std::vector<std::string>{"before", "commit", "before", "commit"}));
}

TEST_F(CommitFaultWorkSourceTest, PassesOtherCallsThroughWithoutHooks) {
  CommitFaultWorkSource source(inner, Hooks());
  EXPECT_FALSE(source.Acquire("w1"));
  EXPECT_EQ(source.Renew(JobId{1}, Generation{1}), CommitStatus::kStale);
  EXPECT_EQ(source.Complete(JobId{1}, Generation{1}, ""), CommitStatus::kConflict);
  EXPECT_EQ(source.Fail(JobId{1}, Generation{1}, "", true), CommitStatus::kNotFound);
  EXPECT_EQ(source.MarkUnknown(JobId{1}, Generation{1}, ""), CommitStatus::kAccepted);
  source.ApplyLedger(JobId{1}, Generation{1}, "op", LedgerEntry{});
  source.BeginExternal(JobId{1}, Generation{1}, "op", "req");
  EXPECT_EQ(source.ConfirmExternal("op", "req", "c"), CommitStatus::kStale);
  EXPECT_EQ(events, (std::vector<std::string>{"ledger", "begin"}));
}

}  // namespace
}  // namespace epochflow
