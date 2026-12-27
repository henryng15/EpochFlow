// Blob garbage collection against commits over gRPC, with the in-memory store
// (I11). The artifact lock cases are in integration/blob_gc_pg_test.cpp.

#include "client/coordinator_client.h"
#include "coordinator/coordinator.h"
#include "store/in_memory_job_store.h"
#include "support/age_file.h"
#include "support/forwarding_job_store.h"
#include "support/temp_dir.h"

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <future>
#include <latch>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <shared_mutex>
#include <span>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

namespace epochflow::testing {
namespace {

namespace fs = std::filesystem;
using namespace std::chrono_literals;

// A coordinator over an in-memory store (optionally behind a pausing wrapper)
// and a new artifact directory.
class PausingStore : public ForwardingJobStore {
 public:
  using ForwardingJobStore::ForwardingJobStore;
  // Holds the first commit after its blob check, before the store call.
  CommitStatus CommitCheckpoint(JobId id, Generation g, std::int64_t step,
                                const CheckpointDigest& digest, std::int64_t size) override {
    if (pause.exchange(false)) {
      paused.count_down();
      resume.wait();
    }
    return ForwardingJobStore::CommitCheckpoint(id, g, step, digest, size);
  }
  std::set<CheckpointDigest> ReferencedDigests() const override {
    if (fail_references) throw std::runtime_error("reference query failed");
    return ForwardingJobStore::ReferencedDigests();
  }
  std::atomic<bool> fail_references{false};
  std::atomic<bool> pause{true};
  std::latch paused{1};
  std::latch resume{1};
};

class Rig {
 public:
  // With `hooks`, gc() is a second collector over the same parts that has them.
  explicit Rig(BlobGcOptions gc = {.interval = 1h}, bool pausing = false, BlobGcHooks hooks = {}) {
    if (!blob::FsBlobStore::Initialize(dir_.path(), "test").ok()) {
      throw std::runtime_error("cannot initialize");
    }
    auto opened = blob::FsBlobStore::Open(dir_.path(), "test");
    if (!opened.ok()) throw std::runtime_error(opened.error);
    blobs_ = std::move(opened.store);
    if (pausing) pausing_.emplace(memory_);

    CoordinatorOptions options;
    options.listen_address = "127.0.0.1:0";
    options.lease = 10min;
    options.artifacts.blobs = blobs_.get();
    options.gc = gc;
    options.log = [this](std::string_view line) {
      const std::lock_guard guard(log_mu_);
      (log_ += line) += '\n';
    };
    JobStore& store = pausing_ ? static_cast<JobStore&>(*pausing_) : memory_;
    coordinator_ = std::make_unique<Coordinator>(store, options);
    if (hooks.after_unlink) {
      hooked_ = std::make_unique<BlobGc>(store, options.artifacts, coordinator_->gc_gate(), gc,
                                         options.log, std::move(hooks));
    }
    client_ = std::make_unique<CoordinatorClient>("127.0.0.1:" +
                                                  std::to_string(coordinator_->port()));
  }

  blob::PutResult Put(const std::string& content) {
    blob::PutResult put = blobs_->Put(std::as_bytes(std::span(content)));
    if (!put.ok()) throw std::runtime_error(put.error);
    return put;
  }
  fs::path PathOf(const blob::Digest& digest) const {
    const std::string name = blob::ToHex(digest);
    return dir_.path() / "sha256" / name.substr(0, 2) / name;
  }
  bool Exists(const blob::Digest& digest) const { return fs::exists(PathOf(digest)); }
  bool Age(const blob::Digest& digest) const { return AgeFile(PathOf(digest)); }

  CheckpointStatus Commit(const Assignment& a, std::int64_t step, const blob::PutResult& put) {
    return client_->CommitCheckpoint(a.job_id, a.generation, step, put.digest,
                                     static_cast<std::int64_t>(put.size));
  }
  Assignment NewJob() {
    client_->Submit({"a", 3});
    const auto a = client_->Acquire("w1");
    if (!a) throw std::runtime_error("no job acquired");
    return *a;
  }

  BlobGc& gc() { return hooked_ ? *hooked_ : *coordinator_->blob_gc(); }
  Coordinator& coordinator() { return *coordinator_; }
  CoordinatorClient& client() { return *client_; }
  PausingStore& pausing() { return *pausing_; }
  InMemoryJobStore& store() { return memory_; }
  const fs::path& dir() const { return dir_.path(); }
  std::string LogText() {
    const std::lock_guard guard(log_mu_);
    return log_;
  }

 private:
  TempDir dir_;
  SystemClock clock_;
  InMemoryJobStore memory_{clock_};
  std::optional<PausingStore> pausing_;
  std::unique_ptr<blob::FsBlobStore> blobs_;
  std::mutex log_mu_;
  std::string log_;
  std::unique_ptr<Coordinator> coordinator_;
  std::unique_ptr<CoordinatorClient> client_;
  std::unique_ptr<BlobGc> hooked_;  // first gone: it uses the parts above
};

TEST(BlobGc, DeletesOnlyOldUnreferenced) {
  Rig rig;
  const Assignment job = rig.NewJob();
  const auto referenced = rig.Put("referenced");
  ASSERT_EQ(rig.Commit(job, 1, referenced), CheckpointStatus::kAccepted);
  const auto young = rig.Put("young");
  const auto old = rig.Put("old");
  ASSERT_TRUE(rig.Age(referenced.digest));
  ASSERT_TRUE(rig.Age(old.digest));
  // Not a blob name: left alone, however old.
  const fs::path foreign = rig.PathOf(old.digest).parent_path() / "notes.txt";
  std::ofstream(foreign) << "x";
  ASSERT_TRUE(AgeFile(foreign));

  const BlobGcStats stats = rig.gc().RunOnce();

  EXPECT_EQ(stats.abandoned, "");
  EXPECT_EQ(stats.deleted_blobs, 1u);
  EXPECT_EQ(stats.deleted_temps, 0u);
  EXPECT_EQ(stats.skipped, 0u);
  EXPECT_FALSE(rig.Exists(old.digest));
  EXPECT_TRUE(rig.Exists(young.digest));
  EXPECT_TRUE(rig.Exists(referenced.digest));
  EXPECT_TRUE(fs::exists(foreign));
  EXPECT_NE(rig.LogText().find("blob gc: pruned=0 deleted_blobs=1 deleted_temps=0 skipped=0"),
            std::string::npos)
      << rig.LogText();
}

TEST(BlobGc, PrunesTerminalRowsAndCollectsTheirBlobs) {
  Rig rig;
  const Assignment job = rig.NewJob();
  const auto put = rig.Put("state");
  ASSERT_EQ(rig.Commit(job, 1, put), CheckpointStatus::kAccepted);
  ASSERT_TRUE(rig.Age(put.digest));
  ASSERT_EQ(rig.client().Complete(job.job_id, job.generation, "done"), CommitStatus::kAccepted);

  const BlobGcStats stats = rig.gc().RunOnce();

  EXPECT_EQ(stats.pruned, 1u);
  EXPECT_EQ(stats.deleted_blobs, 1u);
  EXPECT_FALSE(rig.Exists(put.digest));
}

TEST(BlobGc, RacingCommitNeverLeavesDanglingRef) {
  {
    SCOPED_TRACE("a commit paused between its blob check and its transaction");
    Rig rig({.interval = 1h}, /*pausing=*/true);
    const Assignment job = rig.NewJob();
    const auto put = rig.Put("state");
    ASSERT_TRUE(rig.Age(put.digest));  // old and, so far, unreferenced
    auto commit = std::async(std::launch::async, [&] { return rig.Commit(job, 1, put); });
    rig.pausing().paused.wait();

    auto cycle = std::async(std::launch::async, [&] { return rig.gc().RunOnce(); });
    EXPECT_EQ(cycle.wait_for(300ms), std::future_status::timeout);  // GC waits
    EXPECT_TRUE(rig.Exists(put.digest));
    rig.pausing().resume.count_down();

    EXPECT_EQ(commit.get(), CheckpointStatus::kAccepted);
    EXPECT_EQ(cycle.get().deleted_blobs, 0u);
    EXPECT_TRUE(rig.Exists(put.digest));
  }
  {
    SCOPED_TRACE("randomized interleavings");
    constexpr int kWorkers = 4;
    constexpr int kSteps = 250;  // 1000 commits
    Rig rig;
    std::vector<Assignment> jobs;
    for (int w = 0; w < kWorkers; ++w) jobs.push_back(rig.NewJob());

    std::atomic<bool> done{false};
    std::atomic<std::size_t> deleted{0};
    std::thread collector([&] {
      while (!done) {
        deleted += rig.gc().RunOnce().deleted_blobs;
        std::this_thread::sleep_for(200us);
      }
    });
    std::atomic<int> dangling{0};
    std::atomic<int> committed{0};
    std::atomic<int> aborted{0};
    std::vector<std::thread> workers;
    for (int w = 0; w < kWorkers; ++w) {
      workers.emplace_back([&, w] {
        std::mt19937 random(w + 1);
        std::uniform_int_distribution<int> pause_us(0, 3000);
        std::bernoulli_distribution make_old(0.5);
        std::optional<blob::Digest> previous;
        for (int step = 1; step <= kSteps; ++step) {
          const std::string content = std::to_string(w) + "/" + std::to_string(step);
          blob::PutResult put;
          CheckpointStatus status = CheckpointStatus::kBlobMissing;
          while (status == CheckpointStatus::kBlobMissing) {
            put = rig.Put(content);
            // An old blob is deletable until its row exists: GC may take it
            // before the commit's check, at any point of the pause.
            if (make_old(random)) rig.Age(put.digest);
            std::this_thread::sleep_for(std::chrono::microseconds(pause_us(random)));
            status = rig.Commit(jobs[w], step, put);
            if (status == CheckpointStatus::kBlobMissing) ++aborted;
          }
          if (status != CheckpointStatus::kAccepted) {
            ADD_FAILURE() << "commit answered " << static_cast<int>(status);
            return;
          }
          ++committed;
          // The job keeps its two newest rows: both blobs must be there.
          if (!rig.Exists(put.digest)) ++dangling;
          if (previous && !rig.Exists(*previous)) ++dangling;
          previous = put.digest;
        }
      });
    }
    for (std::thread& worker : workers) worker.join();
    done = true;
    collector.join();

    EXPECT_EQ(committed.load(), kWorkers * kSteps);
    EXPECT_EQ(dangling.load(), 0);
    for (const CheckpointDigest& digest : rig.store().ReferencedDigests()) {
      EXPECT_TRUE(rig.Exists(digest));
    }
    // Otherwise the race was not exercised.
    EXPECT_GT(deleted.load(), 0u);
    EXPECT_GT(aborted.load(), 0);
  }
}

TEST(BlobGc, RePutAfterCollection) {
  Rig rig;
  const Assignment job = rig.NewJob();
  auto put = rig.Put("state");
  ASSERT_TRUE(rig.Age(put.digest));
  ASSERT_EQ(rig.gc().RunOnce().deleted_blobs, 1u);

  EXPECT_EQ(rig.Commit(job, 1, put), CheckpointStatus::kBlobMissing);
  put = rig.Put("state");
  EXPECT_EQ(rig.Commit(job, 1, put), CheckpointStatus::kAccepted);
  EXPECT_EQ(rig.gc().RunOnce().deleted_blobs, 0u);
  EXPECT_TRUE(rig.Exists(put.digest));
}

TEST(BlobGc, RemovesStaleTempFiles) {
  Rig rig;
  const fs::path stale = rig.dir() / "tmp" / "put-stale";
  const fs::path fresh = rig.dir() / "tmp" / "put-fresh";
  const fs::path foreign = rig.dir() / "tmp" / "operator-notes";  // not a Put's
  std::ofstream(foreign) << "x";
  ASSERT_TRUE(AgeFile(foreign));
  std::ofstream(stale) << "partial";
  std::ofstream(fresh) << "partial";
  ASSERT_TRUE(AgeFile(stale));

  const BlobGcStats stats = rig.gc().RunOnce();

  EXPECT_EQ(stats.deleted_temps, 1u);
  EXPECT_FALSE(fs::exists(stale));
  EXPECT_TRUE(fs::exists(fresh));
  EXPECT_TRUE(fs::exists(foreign));
}

TEST(BlobGc, GraceBelowFloorIsRejected) {
  EXPECT_EQ(BlobGcOptions{}.grace, 120000ms);
  EXPECT_EQ(BlobGcOptions{}.interval, 60000ms);
  EXPECT_THROW(Rig({.grace = 29999ms}), std::invalid_argument);
  EXPECT_THROW(Rig({.grace = -1ms, .allow_short_grace = true}), std::invalid_argument);
  EXPECT_THROW(Rig({.interval = 0ms}), std::invalid_argument);
  EXPECT_NO_THROW(Rig({.grace = 30000ms}));
  EXPECT_NO_THROW(Rig({.grace = 0ms, .allow_short_grace = true}));
}

TEST(BlobGc, DefersUnlinksBeyondTheTimeBudget) {
  Rig rig({.interval = 1h, .unlink_budget = 1ms},
          /*pausing=*/false,
          {.after_unlink = [] { std::this_thread::sleep_for(5ms); }});
  std::vector<blob::Digest> orphans;
  for (const char* content : {"a", "b", "c"}) {
    orphans.push_back(rig.Put(content).digest);
    ASSERT_TRUE(rig.Age(orphans.back()));
  }

  BlobGc& gc = rig.gc();
  const BlobGcStats first = gc.RunOnce();
  EXPECT_EQ(first.deleted_blobs, 1u);
  EXPECT_EQ(first.deferred, 2u);
  EXPECT_NE(rig.LogText().find("deferred=2"), std::string::npos) << rig.LogText();
  EXPECT_EQ(gc.RunOnce().deferred, 1u);
  EXPECT_EQ(gc.RunOnce().deferred, 0u);
  for (const blob::Digest& digest : orphans) EXPECT_FALSE(rig.Exists(digest));
}

TEST(BlobGc, LogsFilesDatedFarInTheFuture) {
  Rig rig;
  const auto put = rig.Put("from a fast clock");
  ASSERT_TRUE(AgeFile(rig.PathOf(put.digest), -1h));

  EXPECT_EQ(rig.gc().RunOnce().deleted_blobs, 0u);

  EXPECT_NE(rig.LogText().find("in the future"), std::string::npos) << rig.LogText();
  EXPECT_TRUE(rig.Exists(put.digest));
}

TEST(BlobGc, FailedReferenceQueryReleasesTheGate) {
  Rig rig({.interval = 1h}, /*pausing=*/true);
  rig.pausing().pause = false;
  const Assignment job = rig.NewJob();
  const auto orphan = rig.Put("orphan");
  ASSERT_TRUE(rig.Age(orphan.digest));
  rig.pausing().fail_references = true;

  EXPECT_THROW(rig.gc().RunOnce(), std::runtime_error);

  EXPECT_TRUE(rig.Exists(orphan.digest));
  EXPECT_EQ(rig.Commit(job, 1, rig.Put("state")), CheckpointStatus::kAccepted);
}

// A commit that queues behind a waiting collector must not wait for the commit
// the collector waits for.
TEST(BlobGc, QueuedCommitProceedsOnceGcGivesUp) {
  Rig rig({.interval = 1h, .gate_wait = 500ms}, /*pausing=*/true);
  const Assignment hung = rig.NewJob();
  const Assignment queued = rig.NewJob();
  const auto orphan = rig.Put("orphan");
  ASSERT_TRUE(rig.Age(orphan.digest));
  const auto first = rig.Put("first");
  const auto second = rig.Put("second");
  auto paused = std::async(std::launch::async, [&] { return rig.Commit(hung, 1, first); });
  rig.pausing().paused.wait();
  auto cycle = std::async(std::launch::async, [&] { return rig.gc().RunOnce(); });
  std::this_thread::sleep_for(100ms);

  auto commit = std::async(std::launch::async, [&] { return rig.Commit(queued, 1, second); });

  EXPECT_EQ(commit.wait_for(100ms), std::future_status::timeout);  // behind GC
  EXPECT_EQ(commit.wait_for(3s), std::future_status::ready);
  EXPECT_EQ(paused.wait_for(0s), std::future_status::timeout);  // still hung
  EXPECT_NE(cycle.get().abandoned, "");
  rig.pausing().resume.count_down();
  EXPECT_EQ(commit.get(), CheckpointStatus::kAccepted);
  EXPECT_EQ(paused.get(), CheckpointStatus::kAccepted);
}

TEST(BlobGc, RunsEveryInterval) {
  Rig rig({.interval = 10ms});
  const auto put = rig.Put("orphan");
  ASSERT_TRUE(rig.Age(put.digest));
  const auto deadline = std::chrono::steady_clock::now() + 10s;
  while (rig.Exists(put.digest) && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(5ms);
  }
  EXPECT_FALSE(rig.Exists(put.digest));
  rig.coordinator().Shutdown();  // stops the collector
}

// A commit that hangs must cost a cycle, not stop all commits behind GC.
TEST(BlobGc, GivesUpOnBlobsWhileACommitHangs) {
  Rig rig({.interval = 1h, .gate_wait = 100ms}, /*pausing=*/true);
  const Assignment job = rig.NewJob();
  const auto orphan = rig.Put("orphan");
  ASSERT_TRUE(rig.Age(orphan.digest));
  const fs::path stale = rig.dir() / "tmp" / "put-stale";
  std::ofstream(stale) << "partial";
  ASSERT_TRUE(AgeFile(stale));
  const auto put = rig.Put("state");
  auto commit = std::async(std::launch::async, [&] { return rig.Commit(job, 1, put); });
  rig.pausing().paused.wait();

  const BlobGcStats stats = rig.gc().RunOnce();

  EXPECT_NE(stats.abandoned, "");
  EXPECT_EQ(stats.deleted_blobs, 0u);
  EXPECT_EQ(stats.deleted_temps, 1u);  // temps need no gate
  EXPECT_TRUE(rig.Exists(orphan.digest));
  rig.pausing().resume.count_down();
  EXPECT_EQ(commit.get(), CheckpointStatus::kAccepted);
  EXPECT_EQ(rig.gc().RunOnce().deleted_blobs, 1u);
}

TEST(GcGate, OverlappingReadersDoNotStarveTheWriter) {
  GcGate gate;
  std::atomic<bool> done{false};
  std::vector<std::thread> readers;
  for (int i = 0; i < 4; ++i) {
    readers.emplace_back([&] {
      while (!done) {
        const std::shared_lock hold(gate);
        std::this_thread::sleep_for(2ms);
      }
    });
  }
  std::this_thread::sleep_for(20ms);
  for (int i = 0; i < 20; ++i) {
    const bool granted = gate.try_lock_for(5s);
    EXPECT_TRUE(granted);
    if (!granted) break;
    gate.unlock();
  }
  done = true;
  for (std::thread& reader : readers) reader.join();
}

}  // namespace
}  // namespace epochflow::testing
