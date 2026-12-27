// Saving and resuming train checkpoints, run through the task handler against
// an in-memory store and a real artifact directory.

#include "worker/tasks.h"
#include "store/in_memory_job_store.h"
#include "support/manual_clock.h"
#include "support/temp_dir.h"
#include "worker/train.h"
#include "worker/work_source.h"

#include <gtest/gtest.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <new>
#include <stdexcept>
#include <string>
#include <vector>

namespace epochflow::testing {
namespace {

using std::chrono::milliseconds;
using std::chrono::seconds;

constexpr Duration kLease = seconds{10};

// Records every CommitCheckpoint; each call takes the next scripted step and,
// once the script is used up, goes to the store.
class CheckpointSource final : public WorkSource {
 public:
  enum class Step {
    kStore,
    kConflict,
    kUnsupported,
    kNotFound,
    kStale,
    kBlobMissing,
    kApplyThenThrow,
    kThrow
  };

  explicit CheckpointSource(JobStore& store) : inner_(store, kLease) {}

  std::vector<Step> script;
  std::vector<std::int64_t> commits;  // step of every call
  // Answers used for calls past the script.
  Step otherwise = Step::kStore;
  // Runs at the start of every CommitCheckpoint.
  std::function<void()> on_commit;
  // Runs before a scripted kBlobMissing answers.
  std::function<void(const CheckpointDigest&)> on_blob_missing;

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
    const std::size_t i = commits.size();
    commits.push_back(step);
    if (on_commit) on_commit();
    switch (i < script.size() ? script[i] : otherwise) {
      case Step::kStore:
        break;
      case Step::kConflict:
        return CheckpointStatus::kConflict;
      case Step::kUnsupported:
        return CheckpointStatus::kUnsupported;
      case Step::kNotFound:
        return CheckpointStatus::kNotFound;
      case Step::kStale:
        return CheckpointStatus::kStale;
      case Step::kBlobMissing:
        if (on_blob_missing) on_blob_missing(digest);
        return CheckpointStatus::kBlobMissing;
      case Step::kApplyThenThrow:
        inner_.CommitCheckpoint(id, g, step, digest, size);
        throw std::runtime_error("acknowledgement lost");
      case Step::kThrow:
        throw std::runtime_error("coordinator unreachable");
    }
    return inner_.CommitCheckpoint(id, g, step, digest, size);
  }

 private:
  StoreWorkSource inner_;
};

using Step = CheckpointSource::Step;

std::string Payload(int steps, int every) {
  return "task=train;steps=" + std::to_string(steps) +
         ";state_mib=1;seed=7;checkpoint_every=" + std::to_string(every);
}

TrainConfig Config(int steps, int every) {
  std::string error;
  return *ParseTrainConfig(ParsePayload(Payload(steps, every)), error);
}

// The result of an uninterrupted run.
std::string Reference(int steps) {
  return std::get<JobSucceeded>(RunTrain(InitTrainState(Config(steps, 0)), {})).result;
}

// One worker setup per test. Not a fixture: train_test.cpp also has `Train`
// tests, and a suite cannot mix TEST and TEST_F.
struct Rig {
  Rig() {
    EXPECT_TRUE(blob::FsBlobStore::Initialize(dir_.path(), "test").ok());
    options_.checkpoints.blob_dir = dir_.path();
    options_.checkpoints.store.reserve_bytes = 0;
    options_.checkpoints.commit_backoff = milliseconds{1};
    options_.checkpoints.log = [this](std::string_view line) { logs_.emplace_back(line); };
    options_.checkpoints.store.hooks.at_step = [this](blob::PutStep step) {
      if (step == blob::PutStep::kTempCreated) ++puts_;
    };
  }

  // Acquires the next job and runs the task handler for it.
  HandlerResult RunNext(std::stop_token lease_lost = {}) {
    const auto a = store_.Acquire("w", kLease);
    EXPECT_TRUE(a.has_value());
    last_ = *a;
    return MakeTaskHandler(source_, options_)(*a, lease_lost);
  }

  // The refs a later attempt of the current job would be given.
  std::vector<CheckpointRef> Refs() {
    clock_.Advance(kLease + seconds{1});
    EXPECT_EQ(store_.ReclaimExpired(), 1u);
    const auto a = store_.Acquire("reader", kLease);
    EXPECT_TRUE(a.has_value());
    return a->checkpoints;
  }

  // Submits a train job and leaves it PENDING with refs at `steps` (ascending),
  // saved by an earlier attempt. Returns the path of each blob.
  std::vector<std::filesystem::path> SeedRefs(int total, int every,
                                              const std::vector<int>& steps) {
    store_.Submit({Payload(total, every), 3});
    const auto a = store_.Acquire("earlier", kLease);
    auto opened = blob::FsBlobStore::Open(dir_.path(), std::nullopt, {.reserve_bytes = 0, .hooks = {}});
    std::vector<std::filesystem::path> paths;
    TrainState state = InitTrainState(Config(total, every));
    for (const int step : steps) {
      while (state.step < static_cast<std::uint64_t>(step)) TrainStep(state);
      const blob::PutResult put = opened.store->Put(EncodeTrainState(state));
      EXPECT_EQ(store_.CommitCheckpoint(a->job_id, a->generation, step, put.digest,
                                        static_cast<std::int64_t>(put.size)),
                CommitStatus::kAccepted);
      const std::string name = blob::ToHex(put.digest);
      paths.push_back(dir_.path() / "sha256" / name.substr(0, 2) / name);
    }
    clock_.Advance(kLease + seconds{1});
    EXPECT_EQ(store_.ReclaimExpired(), 1u);
    return paths;
  }

  std::size_t Blobs() const {
    std::size_t n = 0;
    for (const auto& e : std::filesystem::recursive_directory_iterator(dir_.path() / "sha256")) {
      if (e.is_regular_file()) ++n;
    }
    return n;
  }

  int Logged(std::string_view text) const {
    int n = 0;
    for (const auto& line : logs_) n += line.find(text) != std::string::npos;
    return n;
  }

  TempDir dir_;
  ManualClock clock_;
  InMemoryJobStore store_{clock_};
  CheckpointSource source_{store_};
  TaskOptions options_;
  std::vector<std::string> logs_;
  int puts_ = 0;
  Assignment last_;
};

std::string Result(const HandlerResult& r) {
  EXPECT_TRUE(std::holds_alternative<JobSucceeded>(r));
  return std::holds_alternative<JobSucceeded>(r) ? std::get<JobSucceeded>(r).result : "";
}

TEST(Train, NoCheckpointWhenDisabled) {
  Rig r;
  r.store_.Submit({Payload(10, 0), 3});
  r.store_.Submit({"task=train;steps=10;state_mib=1;seed=7", 3});
  EXPECT_EQ(Result(r.RunNext()), Reference(10));
  EXPECT_EQ(Result(r.RunNext()), Reference(10));
  EXPECT_TRUE(r.source_.commits.empty());
  EXPECT_EQ(r.puts_, 0);
  EXPECT_EQ(r.Blobs(), 0u);
}

// The benchmark harness parses these lines (docs/operations.md, "Logs").
TEST(Train, LogsStepsAndSaveTimings) {
  Rig r;
  r.options_.checkpoints.log_steps = true;
  r.store_.Submit({Payload(4, 2), 3});
  r.RunNext();
  EXPECT_EQ(r.Logged(" generation=1 step="), 4);
  EXPECT_EQ(r.Logged(" saved step=2 bytes="), 1);
  EXPECT_EQ(r.Logged(" serialize_ms="), 1);
  EXPECT_EQ(r.Logged(" hash_ms="), 1);
  EXPECT_EQ(r.Logged(" put_ms="), 1);
  EXPECT_EQ(r.Logged(" commit_ms="), 1);
}

TEST(Train, LogsStepsWithoutCheckpoints) {
  Rig r;
  r.options_.checkpoints.log_steps = true;
  r.store_.Submit({Payload(3, 0), 3});
  r.RunNext();
  EXPECT_EQ(r.Logged(" generation=1 step="), 3);
}

TEST(Train, CommitsAtInterval) {
  Rig r;
  r.store_.Submit({Payload(10, 3), 3});
  EXPECT_EQ(Result(r.RunNext()), Reference(10));
  EXPECT_EQ(r.source_.commits, (std::vector<std::int64_t>{3, 6, 9}));
  const auto refs = r.Refs();
  ASSERT_EQ(refs.size(), 2u);
  EXPECT_EQ(refs[0].step, 9);
  EXPECT_EQ(refs[1].step, 6);
}

TEST(Train, NoCheckpointAfterTheLastStep) {
  Rig r;
  r.store_.Submit({Payload(6, 3), 3});
  r.RunNext();
  EXPECT_EQ(r.source_.commits, (std::vector<std::int64_t>{3}));
}

TEST(Train, SaveFailureDoesNotFailJob) {
  Rig r;
  struct Case {
    Step answer;
    std::uint64_t reserve;
    const char* reason;
  };
  for (const Case& c : {Case{Step::kStore, ~0ULL, "reserve"},
                        Case{Step::kConflict, 0, "conflict"},
                        Case{Step::kUnsupported, 0, "no artifact store"},
                        Case{Step::kThrow, 0, "unreachable"}}) {
    SCOPED_TRACE(c.reason);
    r.logs_.clear();
    r.source_.otherwise = c.answer;
    r.options_.checkpoints.store.reserve_bytes = c.reserve;
    r.store_.Submit({Payload(10, 3), 3});
    EXPECT_EQ(Result(r.RunNext()), Reference(10));
    EXPECT_GE(r.Logged(c.reason), 3);
    EXPECT_EQ(r.Logged("skipped_checkpoints=3"), 1);
  }
}

TEST(Train, ReputsMissingBlobOnce) {
  Rig r;
  r.store_.Submit({Payload(4, 3), 3});
  r.source_.script = {Step::kBlobMissing};
  r.source_.on_blob_missing = [&r](const CheckpointDigest& digest) {
    const std::string name = blob::ToHex(digest);
    EXPECT_TRUE(std::filesystem::remove(r.dir_.path() / "sha256" / name.substr(0, 2) / name));
  };
  EXPECT_EQ(Result(r.RunNext()), Reference(4));
  EXPECT_EQ(r.source_.commits, (std::vector<std::int64_t>{3, 3}));
  EXPECT_EQ(r.puts_, 2);
  EXPECT_EQ(r.Blobs(), 1u);
  EXPECT_EQ(r.Refs().size(), 1u);
  EXPECT_EQ(r.Logged("skipped"), 0);

  // Still missing after the second write: skipped, not tried a third time.
  r.logs_.clear();
  r.source_.commits.clear();
  r.source_.script = {};
  r.source_.on_blob_missing = {};
  r.source_.otherwise = Step::kBlobMissing;
  r.store_.Submit({Payload(4, 3), 3});
  EXPECT_EQ(Result(r.RunNext()), Reference(4));
  EXPECT_EQ(r.source_.commits.size(), 2u);
  EXPECT_EQ(r.Logged("skipped_checkpoints=1"), 1);
}

TEST(Train, StaleCommitStopsTask) {
  Rig r;
  r.store_.Submit({Payload(10, 3), 3});
  r.source_.script = {Step::kStore, Step::kStale};
  const HandlerResult result = r.RunNext();
  EXPECT_TRUE(std::holds_alternative<JobFailed>(result));
  // Had the task gone on, it would have committed step 9.
  EXPECT_EQ(r.source_.commits, (std::vector<std::int64_t>{3, 6}));
}

TEST(Train, RetriesLostCommitAck) {
  Rig r;
  r.store_.Submit({Payload(4, 3), 3});
  r.source_.script = {Step::kApplyThenThrow};
  EXPECT_EQ(Result(r.RunNext()), Reference(4));
  EXPECT_EQ(r.source_.commits, (std::vector<std::int64_t>{3, 3}));
  EXPECT_EQ(r.Logged("skipped"), 0);
  EXPECT_EQ(r.Refs().size(), 1u);
}

TEST(Train, RunsWithoutBlobDirWhenNoRefs) {
  Rig r;
  r.options_.checkpoints.blob_dir.reset();
  r.store_.Submit({Payload(10, 3), 3});
  EXPECT_EQ(Result(r.RunNext()), Reference(10));
  EXPECT_TRUE(r.source_.commits.empty());
  EXPECT_EQ(r.Logged("without saving checkpoints"), 1);
  EXPECT_EQ(r.logs_.size(), 1u);
}

void Damage(const std::filesystem::path& blob) {
  std::fstream file(blob, std::ios::in | std::ios::out | std::ios::binary);
  file.seekp(100);
  file.put('\x5a');
  file.put('\x5a');
}

TEST(Train, ResumesFromNewest) {
  Rig r;
  r.SeedRefs(10, 1, {3, 6});
  EXPECT_EQ(Result(r.RunNext()), Reference(10));
  // With a save after every step, the first commit shows the first step run.
  EXPECT_EQ(r.source_.commits, (std::vector<std::int64_t>{7, 8, 9}));
  EXPECT_EQ(r.Logged("resumed from step=6 load_ms="), 1);
}

TEST(Train, CorruptNewestFallsBackToOlder) {
  for (const bool remove : {false, true}) {
    SCOPED_TRACE(remove ? "missing" : "corrupt");
    Rig r;
    const auto blobs = r.SeedRefs(10, 1, {3, 6});
    if (remove) {
      std::filesystem::remove(blobs[1]);
    } else {
      Damage(blobs[1]);
    }
    EXPECT_EQ(Result(r.RunNext()), Reference(10));
    ASSERT_FALSE(r.source_.commits.empty());
    EXPECT_EQ(r.source_.commits.front(), 4);
    EXPECT_EQ(r.Logged("checkpoint step=6 unusable"), 1);
    EXPECT_EQ(r.Logged("resumed from step=3"), 1);
  }
}

TEST(Train, AllCorruptStartsFromScratch) {
  Rig r;
  const auto blobs = r.SeedRefs(10, 1, {3, 6});
  Damage(blobs[0]);
  Damage(blobs[1]);
  EXPECT_EQ(Result(r.RunNext()), Reference(10));
  ASSERT_FALSE(r.source_.commits.empty());
  EXPECT_EQ(r.source_.commits.front(), 1);
  EXPECT_EQ(r.Logged("starting from step 0"), 1);
}

TEST(Train, BlobOfAnotherStepIsNotUsed) {
  Rig r;
  // A ref whose step disagrees with the header of its blob.
  r.store_.Submit({Payload(10, 1), 3});
  const auto a = r.store_.Acquire("earlier", kLease);
  auto opened = blob::FsBlobStore::Open(r.dir_.path(), std::nullopt, {.reserve_bytes = 0, .hooks = {}});
  const auto put = opened.store->Put(EncodeTrainState(InitTrainState(Config(10, 1))));
  r.store_.CommitCheckpoint(a->job_id, a->generation, 5, put.digest,
                            static_cast<std::int64_t>(put.size));
  r.clock_.Advance(kLease + seconds{1});
  r.store_.ReclaimExpired();
  EXPECT_EQ(Result(r.RunNext()), Reference(10));
  EXPECT_EQ(r.Logged("starting from step 0"), 1);
}

// Loading refs that may be fine must fail the attempt, not restart the job.
TEST(Train, UnusableStoreNeverStartsFromScratch) {
  const auto expect_load_failure = [](Rig& r) {
    r.options_.checkpoints.load_failure_backoff = milliseconds{1234};
    const HandlerResult result = r.RunNext();
    ASSERT_TRUE(std::holds_alternative<JobFailed>(result));
    EXPECT_TRUE(std::get<JobFailed>(result).retryable);
    EXPECT_EQ(std::get<JobFailed>(result).backoff, milliseconds{1234});
    // A save after every step: no commit means no step ran.
    EXPECT_TRUE(r.source_.commits.empty());
  };
  {
    SCOPED_TRACE("no --blob-dir");
    Rig r;
    r.SeedRefs(10, 1, {3, 6});
    r.options_.checkpoints.blob_dir.reset();
    expect_load_failure(r);
  }
  {
    SCOPED_TRACE("directory no longer opens");
    Rig r;
    r.SeedRefs(10, 1, {3, 6});
    std::filesystem::remove(r.dir_.path() / "epochflow-blobstore");
    expect_load_failure(r);
  }
  if (::geteuid() != 0) {  // root reads through the permissions
    SCOPED_TRACE("EACCES");
    Rig r;
    const auto blobs = r.SeedRefs(10, 1, {3, 6});
    std::filesystem::permissions(blobs[1], std::filesystem::perms::none);
    expect_load_failure(r);
  }
}

TEST(Train, LostLeaseSavesNothing) {
  Rig r;
  r.store_.Submit({Payload(10, 1), 3});
  std::stop_source lost;
  lost.request_stop();
  EXPECT_TRUE(std::holds_alternative<JobFailed>(r.RunNext(lost.get_token())));
  EXPECT_TRUE(r.source_.commits.empty());
  EXPECT_EQ(r.puts_, 0);
}

TEST(Train, CommitRetriesStopOnceTheLeaseIsLost) {
  Rig r;
  r.store_.Submit({Payload(10, 3), 3});
  std::stop_source lost;
  r.source_.otherwise = Step::kThrow;
  r.source_.on_commit = [&lost] { lost.request_stop(); };
  EXPECT_TRUE(std::holds_alternative<JobFailed>(r.RunNext(lost.get_token())));
  EXPECT_EQ(r.source_.commits, (std::vector<std::int64_t>{3}));
}

TEST(Train, UnknownJobCommitStopsTask) {
  Rig r;
  r.store_.Submit({Payload(10, 3), 3});
  r.source_.script = {Step::kNotFound};
  EXPECT_TRUE(std::holds_alternative<JobFailed>(r.RunNext()));
  EXPECT_EQ(r.source_.commits, (std::vector<std::int64_t>{3}));
}

TEST(Train, WriteErrorSkipsAndCountsTheCheckpoint) {
  Rig r;
  r.options_.checkpoints.store.hooks.write_error = [] { return EIO; };
  r.store_.Submit({Payload(10, 3), 3});
  EXPECT_EQ(Result(r.RunNext()), Reference(10));
  EXPECT_TRUE(r.source_.commits.empty());
  EXPECT_EQ(r.Logged("skipped checkpoint step="), 3);
  EXPECT_EQ(r.Logged("skipped_checkpoints=3"), 1);
}

// Neither a read error nor an exception while loading may restart the job, and
// both must back off.
TEST(Train, FailedLoadBacksOffWithoutRunningAStep) {
  const std::function<int()> cases[] = {
      [] { return EIO; },
      []() -> int { throw std::bad_alloc(); },
  };
  for (const auto& read_error : cases) {
    Rig r;
    r.SeedRefs(10, 1, {3, 6});
    r.options_.checkpoints.store.hooks.read_error = read_error;
    r.options_.checkpoints.load_failure_backoff = milliseconds{1234};
    HandlerResult result;
    ASSERT_NO_THROW(result = r.RunNext());
    ASSERT_TRUE(std::holds_alternative<JobFailed>(result));
    EXPECT_TRUE(std::get<JobFailed>(result).retryable);
    EXPECT_EQ(std::get<JobFailed>(result).backoff, milliseconds{1234});
    EXPECT_NE(std::get<JobFailed>(result).reason.find("cannot load checkpoints: "),
              std::string::npos);
    EXPECT_TRUE(r.source_.commits.empty());
    EXPECT_EQ(r.Logged("starting from step 0"), 0);
  }
}

}  // namespace
}  // namespace epochflow::testing
