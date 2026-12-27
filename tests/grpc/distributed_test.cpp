// Coordinator plus Worker instances talking over loopback gRPC with the system
// clock: the milestone-2 equivalent of separate processes, in one test binary.

#include "blob/fs_blob_store.h"
#include "client/coordinator_client.h"
#include "coordinator/coordinator.h"
#include "store/in_memory_job_store.h"
#include "support/temp_dir.h"
#include "support/wait.h"
#include "worker/tasks.h"
#include "worker/train.h"
#include "worker/worker.h"

#include <gtest/gtest.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <mutex>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace epochflow::testing {
namespace {

using std::chrono::milliseconds;

HandlerResult Echo(const Assignment& a, std::stop_token) {
  return JobSucceeded{"done:" + a.payload};
}

class DistributedTest : public ::testing::Test {
 protected:
  DistributedTest() {
    CoordinatorOptions options;
    options.listen_address = "127.0.0.1:0";
    options.lease = milliseconds{300};
    options.reclaim_interval = milliseconds{20};
    coordinator_ = std::make_unique<Coordinator>(store_, options);
  }

  std::string Target() const { return "127.0.0.1:" + std::to_string(coordinator_->port()); }

  bool AllTerminal(const std::vector<JobId>& ids) {
    for (JobId id : ids) {
      if (!IsTerminal(store_.Get(id)->state)) return false;
    }
    return true;
  }

  SystemClock clock_;
  InMemoryJobStore store_{clock_};
  std::unique_ptr<Coordinator> coordinator_;
};

WorkerOptions FastWorker() {
  WorkerOptions options;
  options.idle_backoff = milliseconds{5};
  options.report_backoff = milliseconds{5};
  return options;
}

TEST_F(DistributedTest, WorkersCompleteEveryJobThroughTheCoordinator) {
  CoordinatorClient submitter(Target());
  std::vector<JobId> ids;
  for (int i = 0; i < 30; ++i) ids.push_back(submitter.Submit({"p" + std::to_string(i), 3}));

  std::vector<std::unique_ptr<CoordinatorClient>> clients;
  std::vector<std::unique_ptr<Worker>> workers;
  std::vector<std::jthread> threads;
  for (int i = 0; i < 3; ++i) {
    clients.push_back(std::make_unique<CoordinatorClient>(Target()));
    workers.push_back(std::make_unique<Worker>(*clients.back(), Echo, "w" + std::to_string(i),
                                               FastWorker()));
    threads.emplace_back([w = workers.back().get()](std::stop_token s) { w->Run(s); });
  }

  ASSERT_TRUE(WaitUntil([&] { return AllTerminal(ids); }, std::chrono::seconds{10}));
  threads.clear();  // stop and join
  for (JobId id : ids) {
    const auto job = store_.Get(id);
    EXPECT_EQ(job->state, JobState::kCompleted);
    EXPECT_EQ(job->result, "done:" + job->payload);
    EXPECT_EQ(job->attempts, 1);
  }
}

TEST_F(DistributedTest, CrashedWorkersJobIsRecoveredByAnotherWorker) {
  CoordinatorClient crashed(Target());
  const JobId id = crashed.Submit({"a", 3});
  // Acquires, then never renews or reports: indistinguishable from a crash.
  const auto lost = crashed.Acquire("crashed");
  ASSERT_TRUE(lost.has_value());

  CoordinatorClient client(Target());
  Worker survivor(client, Echo, "survivor", FastWorker());
  std::jthread thread([&](std::stop_token s) { survivor.Run(s); });

  ASSERT_TRUE(WaitUntil([&] { return store_.Get(id)->state == JobState::kCompleted; }));
  thread = {};
  const auto job = store_.Get(id);
  EXPECT_EQ(job->attempts, 2);
  EXPECT_EQ(job->generation, 2);
  // The "crashed" worker comes back and tries to report: fenced.
  EXPECT_EQ(crashed.Complete(id, lost->generation, "late"), CommitStatus::kStale);
  EXPECT_EQ(store_.Get(id)->result, "done:a");
}

// Runs the real worker binary and returns its exit status; 124 if it was still
// running after 20 seconds.
int RunWorkerBinary(const std::string& coordinator, const std::filesystem::path& blob_dir) {
  const std::string command = std::string("timeout 20 ") + EPOCHFLOW_WORKER_BIN +
                              " --coordinator=" + coordinator +
                              " --blob-dir=" + blob_dir.string() + " >/dev/null 2>&1";
  const int status = std::system(command.c_str());
  return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
}

TEST(Worker, ExitsOnUnusableBlobDir) {
  SystemClock clock;
  InMemoryJobStore store{clock};
  CoordinatorOptions options;
  options.listen_address = "127.0.0.1:0";
  Coordinator coordinator(store, options);
  const std::string target = "127.0.0.1:" + std::to_string(coordinator.port());
  const JobId id = store.Submit({"a", 3});

  TempDir unmarked;
  EXPECT_EQ(RunWorkerBinary(target, unmarked.path()), 1);
  if (::geteuid() != 0) {  // root writes through the permissions
    TempDir readonly;
    ASSERT_TRUE(blob::FsBlobStore::Initialize(readonly.path(), "test").ok());
    ASSERT_EQ(::chmod((readonly.path() / "tmp").c_str(), 0500), 0);
    EXPECT_EQ(RunWorkerBinary(target, readonly.path()), 1);
    ::chmod((readonly.path() / "tmp").c_str(), 0700);
  }
  EXPECT_EQ(store.Get(id)->attempts, 0);
}

TEST(Distributed, HealthyWorkerTakesOverAfterLoadFailure) {
  TempDir dir;
  ASSERT_TRUE(blob::FsBlobStore::Initialize(dir.path(), "test").ok());
  blob::OpenResult blobs =
      blob::FsBlobStore::Open(dir.path(), "test", {.reserve_bytes = 0, .hooks = {}});
  ASSERT_TRUE(blobs.ok()) << blobs.error;

  SystemClock clock;
  InMemoryJobStore store{clock};
  CoordinatorOptions coordinator_options;
  coordinator_options.listen_address = "127.0.0.1:0";
  coordinator_options.lease = milliseconds{300};
  coordinator_options.reclaim_interval = milliseconds{20};
  coordinator_options.artifacts.blobs = blobs.store.get();
  Coordinator coordinator(store, coordinator_options);
  const std::string target = "127.0.0.1:" + std::to_string(coordinator.port());

  // A first attempt saves a checkpoint at step 3 and dies.
  const std::string payload = "task=train;steps=6;state_mib=1;seed=7;checkpoint_every=3";
  std::string error;
  const auto config = ParseTrainConfig(ParsePayload(payload), error);
  ASSERT_TRUE(config) << error;
  TrainState state = InitTrainState(*config);
  const std::string reference =
      std::get<JobSucceeded>(RunTrain(InitTrainState(*config), {})).result;
  for (int i = 0; i < 3; ++i) TrainStep(state);
  const blob::PutResult put = blobs.store->Put(EncodeTrainState(state));
  ASSERT_TRUE(put.ok()) << put.error;
  CoordinatorClient dead(target);
  const JobId id = dead.Submit({payload, 3});
  const auto lost = dead.Acquire("dead");
  ASSERT_TRUE(lost);
  ASSERT_EQ(dead.CommitCheckpoint(id, lost->generation, 3, put.digest,
                                  static_cast<std::int64_t>(put.size)),
            CheckpointStatus::kAccepted);
  ASSERT_TRUE(WaitUntil([&] { return store.Get(id)->state == JobState::kPending; }));

  std::mutex mu;
  std::vector<std::string> log;
  const auto record = [&](std::string_view line) {
    const std::lock_guard lock(mu);
    log.emplace_back(line);
  };

  // No --blob-dir: it cannot load the checkpoint.
  CoordinatorClient faulty_client(target);
  TaskOptions faulty_tasks;
  faulty_tasks.checkpoints.load_failure_backoff = milliseconds{500};
  WorkerOptions faulty_options = FastWorker();
  std::atomic<bool> taken{false};
  faulty_options.after_acquire = [&](const Assignment&) { taken = true; };
  Worker faulty(faulty_client, MakeTaskHandler(faulty_client, faulty_tasks), "faulty",
                faulty_options);

  CoordinatorClient healthy_client(target);
  TaskOptions healthy_tasks;
  healthy_tasks.checkpoints.blob_dir = dir.path();
  healthy_tasks.checkpoints.store.reserve_bytes = 0;
  healthy_tasks.checkpoints.log = record;
  Worker healthy(healthy_client, MakeTaskHandler(healthy_client, healthy_tasks), "healthy",
                 FastWorker());

  std::jthread faulty_thread([&](std::stop_token s) { faulty.Run(s); });
  ASSERT_TRUE(WaitUntil([&] { return taken.load(); }));
  std::jthread healthy_thread([&](std::stop_token s) { healthy.Run(s); });
  ASSERT_TRUE(WaitUntil([&] { return IsTerminal(store.Get(id)->state); }, std::chrono::seconds{20}));
  faulty_thread = {};
  healthy_thread = {};

  const auto job = store.Get(id);
  EXPECT_EQ(job->state, JobState::kCompleted);
  EXPECT_EQ(job->result, reference);
  EXPECT_EQ(job->attempts, 3);  // dead, faulty, healthy
  const std::lock_guard lock(mu);
  EXPECT_TRUE(std::ranges::any_of(log, [](const std::string& line) {
    return line.find("resumed from step=3") != std::string::npos;
  }));
}

}  // namespace
}  // namespace epochflow::testing
