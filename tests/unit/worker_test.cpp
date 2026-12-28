#include "worker/worker.h"
#include "store/in_memory_job_store.h"
#include "support/forwarding_work_source.h"
#include "support/manual_clock.h"
#include "support/wait.h"
#include "worker/work_source.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace epochflow::testing {
namespace {

using std::chrono::milliseconds;
using std::chrono::seconds;

// Delegates to a StoreWorkSource and injects transport failures on Complete.
class FlakySource final : public WorkSource {
 public:
  explicit FlakySource(JobStore& store) : inner_(store, seconds{10}) {}

  // Complete throws this many times before reaching the store.
  int fail_before_apply = 0;
  // Complete reaches the store, then throws this many times (lost ack).
  int fail_after_apply = 0;
  bool acquire_throws = false;
  std::atomic<int> complete_calls{0};

  std::optional<Assignment> Acquire(const WorkerId& w) override {
    if (acquire_throws) throw std::runtime_error("coordinator unreachable");
    return inner_.Acquire(w);
  }
  CommitStatus Renew(JobId id, Generation g) override { return inner_.Renew(id, g); }
  CommitStatus Complete(JobId id, Generation g, const std::string& r) override {
    ++complete_calls;
    if (fail_before_apply > 0) {
      --fail_before_apply;
      throw std::runtime_error("request lost");
    }
    const CommitStatus status = inner_.Complete(id, g, r);
    if (fail_after_apply > 0) {
      --fail_after_apply;
      throw std::runtime_error("acknowledgement lost");
    }
    return status;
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

 private:
  StoreWorkSource inner_;
};

HandlerResult Succeed(const Assignment& a, std::stop_token) {
  return JobSucceeded{"done:" + a.payload};
}

WorkerOptions FastOptions() {
  WorkerOptions options;
  options.idle_backoff = milliseconds{5};
  options.report_attempts = 3;
  options.report_backoff = milliseconds{1};
  return options;
}

class WorkerTest : public ::testing::Test {
 protected:
  ManualClock clock_;
  InMemoryJobStore store_{clock_};
  FlakySource source_{store_};
};

TEST_F(WorkerTest, RunOnceReturnsFalseWhenNoJobIsAvailable) {
  Worker worker(source_, Succeed, "w1", FastOptions());
  EXPECT_FALSE(worker.RunOnce());
}

TEST_F(WorkerTest, RunOnceExecutesAndCompletesOneJob) {
  const JobId id = store_.Submit({"a", 3});
  Worker worker(source_, Succeed, "w1", FastOptions());

  EXPECT_TRUE(worker.RunOnce());
  EXPECT_EQ(store_.Get(id)->state, JobState::kCompleted);
  EXPECT_EQ(store_.Get(id)->result, "done:a");
}

TEST_F(WorkerTest, RetriesReportWhenRequestIsLost) {
  const JobId id = store_.Submit({"a", 3});
  source_.fail_before_apply = 2;
  Worker worker(source_, Succeed, "w1", FastOptions());

  worker.RunOnce();
  EXPECT_EQ(source_.complete_calls.load(), 3);
  EXPECT_EQ(store_.Get(id)->state, JobState::kCompleted);
}

TEST_F(WorkerTest, RetriesReportWhenAcknowledgementIsLost) {
  const JobId id = store_.Submit({"a", 3});
  // The first Complete is applied but its response never arrives; the retry
  // must be recognized as a duplicate, not rejected as stale.
  source_.fail_after_apply = 1;
  Worker worker(source_, Succeed, "w1", FastOptions());

  worker.RunOnce();
  EXPECT_EQ(source_.complete_calls.load(), 2);
  const auto job = store_.Get(id);
  EXPECT_EQ(job->state, JobState::kCompleted);
  EXPECT_EQ(job->result, "done:a");
}

TEST_F(WorkerTest, GivesUpReportingAfterMaxAttemptsWithoutThrowing) {
  const JobId id = store_.Submit({"a", 3});
  source_.fail_before_apply = 100;
  Worker worker(source_, Succeed, "w1", FastOptions());

  EXPECT_NO_THROW(worker.RunOnce());
  EXPECT_EQ(source_.complete_calls.load(), 3);
  // Left RUNNING; lease expiry and reclaim will recover it.
  EXPECT_EQ(store_.Get(id)->state, JobState::kRunning);
}

TEST_F(WorkerTest, RunSurvivesAcquireErrorsAndStopsOnRequest) {
  source_.acquire_throws = true;
  Worker worker(source_, Succeed, "w1", FastOptions());

  std::jthread thread([&](std::stop_token stop) { worker.Run(stop); });
  std::this_thread::sleep_for(milliseconds{30});
  thread.request_stop();
  thread.join();
  SUCCEED();
}


TEST_F(WorkerTest, UnknownOutcomeParksTheJob) {
  const JobId id = store_.Submit({"a", 3});
  Worker worker(source_, [](const Assignment&, std::stop_token) -> HandlerResult {
    return JobUnknown{"provider timed out"};
  }, "w1", FastOptions());

  worker.RunOnce();
  const auto job = store_.Get(id);
  EXPECT_EQ(job->state, JobState::kUnknown);
  EXPECT_EQ(job->error, "provider timed out");
}

TEST_F(WorkerTest, HooksRunAfterAcquireAndBeforeReport) {
  const JobId id = store_.Submit({"a", 3});
  std::vector<std::string> events;
  WorkerOptions options = FastOptions();
  options.after_acquire = [&](const Assignment& a) {
    events.push_back("acquired " + std::to_string(a.job_id));
  };
  options.before_report = [&](const Assignment& a) {
    events.push_back("reporting " + std::to_string(a.job_id) + " state=" +
                     std::string(ToString(store_.Get(a.job_id)->state)));
  };
  Worker worker(source_, [&](const Assignment&, std::stop_token) -> HandlerResult {
    events.push_back("handler");
    return JobSucceeded{"ok"};
  }, "w1", options);

  worker.RunOnce();
  EXPECT_EQ(events, (std::vector<std::string>{"acquired " + std::to_string(id), "handler",
                                              "reporting " + std::to_string(id) + " state=RUNNING"}));
  EXPECT_EQ(store_.Get(id)->state, JobState::kCompleted);
}

using SteadyClock = std::chrono::steady_clock;

// Times the calls the backoff sits between.
class TimedSource final : public ForwardingWorkSource {
 public:
  using ForwardingWorkSource::ForwardingWorkSource;
  std::vector<SteadyClock::time_point> acquired, failed;
  std::atomic<int> acquires{0}, fails{0}, renewals{0};
  std::atomic<bool> reject_renewal{false};
  int renewals_at_fail = 0;
  CommitStatus fail_status = CommitStatus::kConflict;

  std::optional<Assignment> Acquire(const WorkerId& w) override {
    auto a = ForwardingWorkSource::Acquire(w);
    if (a) {
      acquired.push_back(SteadyClock::now());
      ++acquires;
    }
    return a;
  }
  CommitStatus Renew(JobId id, Generation g) override {
    ++renewals;
    return reject_renewal ? CommitStatus::kStale : ForwardingWorkSource::Renew(id, g);
  }
  CommitStatus Fail(JobId id, Generation g, const std::string& r, bool retry) override {
    failed.push_back(SteadyClock::now());
    renewals_at_fail = renewals;
    fail_status = ForwardingWorkSource::Fail(id, g, r, retry);
    ++fails;
    return fail_status;
  }
};

TEST(Worker, BacksOffBeforeReportAndNextAcquire) {
  ManualClock clock;
  InMemoryJobStore store{clock};
  StoreWorkSource inner{store, milliseconds{60}};
  TimedSource source{inner};
  store.Submit({"a", 2});
  constexpr milliseconds kBackoff{200};
  std::vector<SteadyClock::time_point> finished;
  Worker worker(source, [&](const Assignment&, std::stop_token) -> HandlerResult {
    finished.push_back(SteadyClock::now());
    return JobFailed{"cannot load", true, kBackoff};
  }, "w1", FastOptions());

  std::jthread thread([&](std::stop_token stop) { worker.Run(stop); });
  ASSERT_TRUE(WaitUntil([&] { return source.acquires == 2; }));
  thread.request_stop();
  thread.join();
  ASSERT_GE(source.failed.size(), 1u);
  EXPECT_GE(source.failed[0] - finished[0], kBackoff);
  EXPECT_GE(source.acquired[1] - source.failed[0], kBackoff);
  // The lease (60 ms, renewed every 20) outlived the wait.
  EXPECT_GE(source.renewals_at_fail, 3);
}

TEST(Worker, ZeroBackoffDoesNotWait) {
  ManualClock clock;
  InMemoryJobStore store{clock};
  StoreWorkSource source{store, seconds{10}};
  const JobId id = store.Submit({"a", 2});
  Worker worker(source, [](const Assignment&, std::stop_token) -> HandlerResult {
    return JobFailed{"boom", true};
  }, "w1", FastOptions());

  const auto start = SteadyClock::now();
  worker.RunOnce();
  worker.RunOnce();
  EXPECT_LT(SteadyClock::now() - start, seconds{1});
  EXPECT_EQ(store.Get(id)->state, JobState::kFailed);
}

TEST(Worker, BackoffEndsEarlyOnShutdownAndStillReports) {
  ManualClock clock;
  InMemoryJobStore store{clock};
  StoreWorkSource source{store, seconds{10}};
  const JobId id = store.Submit({"a", 2});
  std::atomic<bool> handled{false};
  Worker worker(source, [&](const Assignment&, std::stop_token) -> HandlerResult {
    handled = true;
    return JobFailed{"cannot load", true, seconds{60}};
  }, "w1", FastOptions());

  std::jthread thread([&](std::stop_token stop) { worker.Run(stop); });
  ASSERT_TRUE(WaitUntil([&] { return handled.load(); }));
  const auto start = SteadyClock::now();
  thread.request_stop();
  thread.join();
  EXPECT_LT(SteadyClock::now() - start, seconds{5});
  EXPECT_EQ(store.Get(id)->state, JobState::kPending);
  EXPECT_EQ(store.Get(id)->error, "cannot load");
}

TEST(Worker, BackoffEndsEarlyOnLostLease) {
  ManualClock clock;
  InMemoryJobStore store{clock};
  StoreWorkSource inner{store, milliseconds{60}};
  TimedSource source{inner};
  source.reject_renewal = true;
  store.Submit({"a", 2});
  Worker worker(source, [](const Assignment&, std::stop_token) -> HandlerResult {
    return JobFailed{"cannot load", true, seconds{60}};
  }, "w1", FastOptions());

  const auto start = SteadyClock::now();
  worker.RunOnce();
  EXPECT_LT(SteadyClock::now() - start, seconds{5});
  EXPECT_EQ(source.fails.load(), 0);
}

// A worker-local fault (ADR 0012): one report after the backoff, then no more
// jobs, whether or not the report got through.
TEST(Worker, StopsAfterWorkerFault) {
  enum class Case { kReported, kReportFails, kLeaseLost };
  class Source final : public ForwardingWorkSource {
   public:
    Source(WorkSource& inner, Case which) : ForwardingWorkSource(inner), which_(which) {}
    std::optional<Assignment> Acquire(const WorkerId& w) override {
      ++acquires;
      return ForwardingWorkSource::Acquire(w);
    }
    CommitStatus Renew(JobId id, Generation g) override {
      return which_ == Case::kLeaseLost ? CommitStatus::kStale
                                        : ForwardingWorkSource::Renew(id, g);
    }
    CommitStatus Fail(JobId id, Generation g, const std::string& r, bool retry) override {
      ++fails;
      retryable = retry;
      if (which_ == Case::kReportFails) throw std::runtime_error("unreachable");
      return ForwardingWorkSource::Fail(id, g, r, retry);
    }
    Case which_;
    std::atomic<int> acquires{0};
    int fails = 0;
    bool retryable = false;
  };

  for (const Case which : {Case::kReported, Case::kReportFails, Case::kLeaseLost}) {
    SCOPED_TRACE(static_cast<int>(which));
    ManualClock clock;
    InMemoryJobStore store(clock);
    StoreWorkSource inner{store, milliseconds{60}};
    Source source(inner, which);
    const JobId first = store.Submit({"a", 3});
    const JobId second = store.Submit({"b", 3});
    const milliseconds backoff{100};
    WorkerOptions options;
    options.report_backoff = milliseconds{1};
    Worker worker(
        source,
        [&](const Assignment&, std::stop_token) -> HandlerResult {
          return JobFailed{"broken", true, backoff, /*exit_worker=*/true};
        },
        "w", options);
    EXPECT_FALSE(worker.unusable());

    const auto start = std::chrono::steady_clock::now();
    std::atomic<bool> returned{false};
    std::jthread thread([&](std::stop_token stop) {
      worker.Run(stop);
      returned = true;
    });
    const bool done = WaitUntil([&] { return returned.load(); });
    thread.request_stop();
    thread.join();
    ASSERT_TRUE(done);
    EXPECT_TRUE(worker.unusable());
    EXPECT_EQ(source.acquires, 1);
    EXPECT_EQ(store.Get(second)->attempts, 0);
    if (which == Case::kLeaseLost) {
      EXPECT_EQ(source.fails, 0);
      continue;
    }
    EXPECT_GE(std::chrono::steady_clock::now() - start, backoff);
    EXPECT_EQ(source.fails, which == Case::kReported ? 1 : options.report_attempts);
    EXPECT_TRUE(source.retryable);
    if (which == Case::kReported) {
      EXPECT_EQ(store.Get(first)->state, JobState::kPending);
    }
    // Once unusable, it acquires nothing even if asked.
    EXPECT_FALSE(worker.RunOnce({}));
    EXPECT_EQ(source.acquires, 1);
  }
}

}  // namespace
}  // namespace epochflow::testing
