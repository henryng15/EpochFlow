// Coordinator RPCs over a real loopback gRPC connection. The store uses a
// ManualClock, so lease expiry is driven by the test, not by sleeping.

#include "blob/fs_blob_store.h"
#include "client/coordinator_client.h"
#include "coordinator/coordinator.h"
#include "rpc/rpc_error.h"
#include "store/in_memory_job_store.h"
#include "support/manual_clock.h"
#include "support/temp_dir.h"

#include <grpcpp/create_channel.h>
#include <grpcpp/server_builder.h>
#include <gtest/gtest.h>

#include <chrono>
#include <cstddef>
#include <memory>
#include <string>

#include <unistd.h>

namespace epochflow::testing {
namespace {

using std::chrono::hours;
using std::chrono::milliseconds;
using std::chrono::seconds;

constexpr Duration kLease = seconds{10};

class CoordinatorGrpcTest : public ::testing::Test {
 protected:
  CoordinatorGrpcTest() {
    CoordinatorOptions options;
    options.listen_address = "127.0.0.1:0";
    options.lease = kLease;
    options.reclaim_interval = hours{1};  // tests reclaim explicitly
    coordinator_ = std::make_unique<Coordinator>(store_, options);
    client_ = std::make_unique<CoordinatorClient>(Target());
  }

  std::string Target() const { return "127.0.0.1:" + std::to_string(coordinator_->port()); }

  ManualClock clock_;
  InMemoryJobStore store_{clock_};
  std::unique_ptr<Coordinator> coordinator_;
  std::unique_ptr<CoordinatorClient> client_;
};

grpc::StatusCode CodeOf(const std::function<void()>& call) {
  try {
    call();
  } catch (const RpcError& e) {
    return e.code();
  }
  return grpc::StatusCode::OK;
}

TEST_F(CoordinatorGrpcTest, SubmitThenGetReturnsPendingJob) {
  const std::string payload("a\0b", 3);  // payload is bytes, not text
  const JobId id = client_->Submit({payload, 4});

  const auto job = client_->Get(id);
  ASSERT_TRUE(job.has_value());
  EXPECT_EQ(job->state, JobState::kPending);
  EXPECT_EQ(job->payload, payload);
  EXPECT_EQ(job->max_attempts, 4);
  EXPECT_EQ(job->generation, 0);
  EXPECT_FALSE(job->worker_id.has_value());
  EXPECT_FALSE(job->lease_until.has_value());
  EXPECT_FALSE(job->result.has_value());
}

TEST_F(CoordinatorGrpcTest, SubmitWithZeroMaxAttemptsUsesDefaultOfThree) {
  const JobId id = client_->Submit({"a", 0});
  EXPECT_EQ(client_->Get(id)->max_attempts, 3);
}

TEST_F(CoordinatorGrpcTest, SubmitRejectsNegativeMaxAttempts) {
  EXPECT_EQ(CodeOf([&] { client_->Submit({"a", -1}); }), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_F(CoordinatorGrpcTest, SubmitStallLimit) {
  EXPECT_EQ(client_->Get(client_->Submit({"a", 10, 3}))->stall_limit, 3);
  // 0 selects max_attempts, including the default one.
  EXPECT_EQ(client_->Get(client_->Submit({"a", 7, 0}))->stall_limit, 7);
  EXPECT_EQ(client_->Get(client_->Submit({"a", 0, 0}))->stall_limit, 3);
  EXPECT_EQ(CodeOf([&] { client_->Submit({"a", 3, -1}); }), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_F(CoordinatorGrpcTest, JobShowsProgressAndStalls) {
  const JobId id = client_->Submit({"a", 10, 3});
  EXPECT_FALSE(client_->Get(id)->progress_step.has_value());
  EXPECT_EQ(client_->Get(id)->stalled_attempts, 0);

  const auto first = client_->Acquire("w1");
  ASSERT_EQ(store_.CommitCheckpoint(id, first->generation, 40, CheckpointDigest{}, 1),
            CommitStatus::kAccepted);
  ASSERT_EQ(client_->Fail(id, first->generation, "boom", true), CommitStatus::kAccepted);
  const auto second = client_->Acquire("w1");
  ASSERT_EQ(client_->Fail(id, second->generation, "boom", true), CommitStatus::kAccepted);

  const auto job = client_->Get(id);
  EXPECT_EQ(job->stall_limit, 3);
  EXPECT_EQ(job->stalled_attempts, 1);
  EXPECT_EQ(job->progress_step, 40);
}

TEST_F(CoordinatorGrpcTest, GetUnknownJobReturnsNothing) {
  EXPECT_FALSE(client_->Get(424242).has_value());
}

TEST_F(CoordinatorGrpcTest, AcquireReturnsNothingWhenNoJobIsPending) {
  EXPECT_FALSE(client_->Acquire("w1").has_value());
}

TEST_F(CoordinatorGrpcTest, AcquireGrantsTheCoordinatorsLease) {
  const JobId id = client_->Submit({"work", 3});

  const auto a = client_->Acquire("w1");
  ASSERT_TRUE(a.has_value());
  EXPECT_EQ(a->job_id, id);
  EXPECT_EQ(a->generation, 1);
  EXPECT_EQ(a->attempt, 1);
  EXPECT_EQ(a->payload, "work");
  EXPECT_EQ(a->lease, kLease);
  EXPECT_EQ(a->lease_until, clock_.Now() + kLease);

  const auto job = client_->Get(id);
  EXPECT_EQ(job->state, JobState::kRunning);
  EXPECT_EQ(job->worker_id, "w1");
  EXPECT_EQ(job->lease_until, a->lease_until);
}

TEST_F(CoordinatorGrpcTest, AcquireRejectsEmptyWorkerId) {
  client_->Submit({"a", 3});
  EXPECT_EQ(CodeOf([&] { client_->Acquire(""); }), grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_F(CoordinatorGrpcTest, RenewAndCompleteWithCurrentGeneration) {
  const JobId id = client_->Submit({"a", 3});
  const auto a = client_->Acquire("w1");

  EXPECT_EQ(client_->Renew(id, a->generation), CommitStatus::kAccepted);
  EXPECT_EQ(client_->Complete(id, a->generation, "done"), CommitStatus::kAccepted);
  const auto job = client_->Get(id);
  EXPECT_EQ(job->state, JobState::kCompleted);
  EXPECT_EQ(job->result, "done");
}

TEST_F(CoordinatorGrpcTest, StatusesSurviveTheWire) {
  const JobId id = client_->Submit({"a", 3});
  const auto a = client_->Acquire("w1");

  EXPECT_EQ(client_->Renew(id, a->generation + 1), CommitStatus::kStale);
  EXPECT_EQ(client_->Complete(424242, 1, "x"), CommitStatus::kNotFound);
  EXPECT_EQ(client_->Complete(id, a->generation + 1, "x"), CommitStatus::kStale);
  ASSERT_EQ(client_->Complete(id, a->generation, "done"), CommitStatus::kAccepted);
  EXPECT_EQ(client_->Complete(id, a->generation, "done"), CommitStatus::kAccepted);
  EXPECT_EQ(client_->Complete(id, a->generation, "other"), CommitStatus::kConflict);
}

TEST_F(CoordinatorGrpcTest, FailRequeuesOrFailsJob) {
  const JobId retry = client_->Submit({"retry", 3});
  const JobId fatal = client_->Submit({"fatal", 3});
  const auto r = client_->Acquire("w1");
  const auto f = client_->Acquire("w1");

  EXPECT_EQ(client_->Fail(retry, r->generation, "transient", true), CommitStatus::kAccepted);
  EXPECT_EQ(client_->Fail(fatal, f->generation, "bad input", false), CommitStatus::kAccepted);
  EXPECT_EQ(client_->Get(retry)->state, JobState::kPending);
  EXPECT_EQ(client_->Get(retry)->error, "transient");
  EXPECT_EQ(client_->Get(fatal)->state, JobState::kFailed);
}

TEST_F(CoordinatorGrpcTest, StaleWorkerIsFencedAfterReassignment) {
  const JobId id = client_->Submit({"a", 3});
  CoordinatorClient slow(Target());
  CoordinatorClient fresh(Target());
  const auto old_assignment = slow.Acquire("slow");

  clock_.Advance(kLease + seconds{1});
  ASSERT_EQ(store_.ReclaimExpired(), 1u);
  const auto new_assignment = fresh.Acquire("fresh");
  ASSERT_EQ(new_assignment->generation, 2);

  EXPECT_EQ(slow.Renew(id, old_assignment->generation), CommitStatus::kStale);
  EXPECT_EQ(slow.Complete(id, old_assignment->generation, "stale"), CommitStatus::kStale);
  EXPECT_EQ(fresh.Complete(id, new_assignment->generation, "fresh"), CommitStatus::kAccepted);
  EXPECT_EQ(client_->Get(id)->result, "fresh");
}

TEST_F(CoordinatorGrpcTest, UnreachableCoordinatorThrowsRetryableError) {
  ClientOptions options;
  options.rpc_timeout = milliseconds{500};
  CoordinatorClient nowhere("127.0.0.1:1", options);

  const auto code = CodeOf([&] { nowhere.Acquire("w1"); });
  EXPECT_TRUE(code == grpc::StatusCode::UNAVAILABLE ||
              code == grpc::StatusCode::DEADLINE_EXCEEDED)
      << static_cast<int>(code);
}

TEST_F(CoordinatorGrpcTest, ShutdownStopsServing) {
  coordinator_->Shutdown();
  ClientOptions options;
  options.rpc_timeout = milliseconds{500};
  CoordinatorClient client(Target(), options);
  EXPECT_NE(CodeOf([&] { client.Acquire("w1"); }), grpc::StatusCode::OK);
}


TEST_F(CoordinatorGrpcTest, LedgerOperationsSurviveTheWire) {
  const JobId id = client_->Submit({"pay", 3});
  const auto a = client_->Acquire("w1");
  const LedgerEntry payment{"alice", 1250};

  const auto first = client_->ApplyLedger(id, a->generation, "order-7", payment);
  EXPECT_EQ(first.status, CommitStatus::kAccepted);
  EXPECT_FALSE(first.deduplicated);
  const auto again = client_->ApplyLedger(id, a->generation, "order-7", payment);
  EXPECT_TRUE(again.deduplicated);
  EXPECT_EQ(again.result, first.result);
  EXPECT_EQ(client_->ApplyLedger(id, a->generation, "order-7", LedgerEntry{"alice", 1}).status,
            CommitStatus::kConflict);
  EXPECT_EQ(client_->ApplyLedger(id, a->generation + 1, "order-8", payment).status,
            CommitStatus::kStale);
  EXPECT_EQ(CodeOf([&] { client_->ApplyLedger(id, a->generation, "", payment); }),
            grpc::StatusCode::INVALID_ARGUMENT);
}

TEST_F(CoordinatorGrpcTest, ExternalOperationsSurviveTheWire) {
  const JobId id = client_->Submit({"charge", 3});
  const auto first = client_->Acquire("w1");
  const auto begin = client_->BeginExternal(id, first->generation, "charge-1", "req");
  EXPECT_EQ(begin.status, CommitStatus::kAccepted);
  EXPECT_EQ(begin.state, ExternalState::kStart);

  clock_.Advance(kLease + seconds{1});
  ASSERT_EQ(store_.ReclaimExpired(), 1u);
  const auto second = client_->Acquire("w2");
  EXPECT_EQ(client_->BeginExternal(id, second->generation, "charge-1", "req").state,
            ExternalState::kInDoubt);

  EXPECT_EQ(client_->ConfirmExternal("charge-1", "req", "ch_1"), CommitStatus::kAccepted);
  const auto confirmed = client_->BeginExternal(id, second->generation, "charge-1", "req");
  EXPECT_EQ(confirmed.state, ExternalState::kConfirmed);
  EXPECT_EQ(confirmed.result, "ch_1");
  EXPECT_EQ(client_->ConfirmExternal("charge-1", "req", "ch_2"), CommitStatus::kConflict);
  EXPECT_EQ(client_->ConfirmExternal("nope", "req", "ch_1"), CommitStatus::kNotFound);
}

TEST_F(CoordinatorGrpcTest, UnknownAndReconcileSurviveTheWire) {
  const JobId id = client_->Submit({"charge", 3});
  const auto a = client_->Acquire("w1");
  EXPECT_EQ(client_->Reconcile(id, JobState::kCompleted, "x"), CommitStatus::kStale);

  EXPECT_EQ(client_->MarkUnknown(id, a->generation, "timeout"), CommitStatus::kAccepted);
  EXPECT_EQ(client_->Get(id)->state, JobState::kUnknown);
  EXPECT_EQ(CodeOf([&] { client_->Reconcile(id, JobState::kRunning, "x"); }),
            grpc::StatusCode::INVALID_ARGUMENT);
  EXPECT_EQ(client_->Reconcile(id, JobState::kCompleted, "ch_9"), CommitStatus::kAccepted);
  const auto job = client_->Get(id);
  EXPECT_EQ(job->state, JobState::kCompleted);
  EXPECT_EQ(job->result, "ch_9");
}

TEST_F(CoordinatorGrpcTest, OperationReconciliationSurvivesTheWire) {
  const JobId paid = client_->Submit({"charge", 3});
  const JobId unpaid = client_->Submit({"charge", 3});
  for (const auto& [id, op] : {std::pair{paid, "charge-1"}, std::pair{unpaid, "charge-2"}}) {
    const auto a = client_->Acquire("w1");
    ASSERT_EQ(a->job_id, id);
    client_->BeginExternal(id, a->generation, op, "req");
    client_->MarkUnknown(id, a->generation, "timeout");
  }

  EXPECT_EQ(client_->Reconcile(paid, JobState::kCompleted, "ch_9"),
            CommitStatus::kStale);  // job-only: the intent would stay unresolved
  EXPECT_EQ(client_->Reconcile(paid, JobState::kCompleted, "ch_9", "charge-2"),
            CommitStatus::kConflict);  // ALREADY_EXISTS: not this job's operation
  EXPECT_EQ(client_->Reconcile(paid, JobState::kCompleted, "ch_9", "missing"),
            CommitStatus::kNotFound);
  EXPECT_EQ(client_->Reconcile(paid, JobState::kCompleted, "ch_9", "charge-1"),
            CommitStatus::kAccepted);
  EXPECT_EQ(client_->Reconcile(paid, JobState::kCompleted, "ch_8", "charge-1"),
            CommitStatus::kStale);  // FAILED_PRECONDITION: already resolved otherwise
  EXPECT_EQ(client_->Get(paid)->result, "ch_9");

  ASSERT_EQ(client_->Reconcile(unpaid, JobState::kFailed, "no charge", "charge-2"),
            CommitStatus::kAccepted);
  const JobId retry = client_->Submit({"charge", 3});
  const auto r = client_->Acquire("w2");
  ASSERT_EQ(r->job_id, retry);
  const auto begin = client_->BeginExternal(retry, r->generation, "charge-2", "req");
  EXPECT_EQ(begin.state, ExternalState::kFailed);
  EXPECT_EQ(begin.result, "no charge");
}

// A coordinator with an artifact directory holding one blob.
class CheckpointGrpcTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_TRUE(blob::FsBlobStore::Initialize(dir_.path(), "test").ok());
    blob::OpenResult opened = blob::FsBlobStore::Open(dir_.path(), "test", {.reserve_bytes = 0, .hooks = {}});
    ASSERT_TRUE(opened.ok()) << opened.error;
    blobs_ = std::move(opened.store);
    const blob::PutResult put = blobs_->Put(std::as_bytes(std::span(kState)));
    ASSERT_TRUE(put.ok()) << put.error;
    digest_ = put.digest;
    size_ = static_cast<std::int64_t>(put.size);

    CoordinatorOptions options;
    options.listen_address = "127.0.0.1:0";
    options.lease = kLease;
    options.reclaim_interval = hours{1};
    options.artifacts.blobs = blobs_.get();
    coordinator_ = std::make_unique<Coordinator>(store_, options);
    target_ = "127.0.0.1:" + std::to_string(coordinator_->port());
    client_ = std::make_unique<CoordinatorClient>(target_);
  }

  // The status of a request the typed client cannot build.
  grpc::StatusCode RawCommit(const v1::CommitCheckpointRequest& req) {
    auto stub = v1::Coordinator::NewStub(
        grpc::CreateChannel(target_, grpc::InsecureChannelCredentials()));
    grpc::ClientContext ctx;
    v1::CommitCheckpointResponse resp;
    return stub->CommitCheckpoint(&ctx, req, &resp).error_code();
  }

  static constexpr std::string_view kState = "state after some steps";

  TempDir dir_;
  std::unique_ptr<blob::FsBlobStore> blobs_;
  blob::Digest digest_{};
  std::int64_t size_ = 0;
  ManualClock clock_;
  InMemoryJobStore store_{clock_};
  std::unique_ptr<Coordinator> coordinator_;
  std::string target_;
  std::unique_ptr<CoordinatorClient> client_;
};

TEST_F(CheckpointGrpcTest, CommitCheckpointStatusMapping) {
  const JobId id = client_->Submit({"a", 3});
  const auto a = client_->Acquire("w1");
  const Generation g = a->generation;

  v1::CommitCheckpointRequest req;
  req.set_job_id(id);
  req.set_generation(g);
  req.set_step(5);
  req.set_digest(digest_.data(), digest_.size());
  req.set_size_bytes(size_);
  EXPECT_EQ(RawCommit(req), grpc::StatusCode::OK);
  EXPECT_EQ(RawCommit(req), grpc::StatusCode::OK);  // identical duplicate
  req.set_step(4);
  EXPECT_EQ(RawCommit(req), grpc::StatusCode::ALREADY_EXISTS);
  req.set_generation(g + 1);
  EXPECT_EQ(RawCommit(req), grpc::StatusCode::FAILED_PRECONDITION);
  req.set_job_id(424242);
  EXPECT_EQ(RawCommit(req), grpc::StatusCode::NOT_FOUND);

  req.set_job_id(id);
  req.set_generation(g);
  req.set_step(0);
  EXPECT_EQ(RawCommit(req), grpc::StatusCode::INVALID_ARGUMENT);
  req.set_step(6);
  req.set_size_bytes(0);
  EXPECT_EQ(RawCommit(req), grpc::StatusCode::INVALID_ARGUMENT);
  req.set_size_bytes(size_);
  req.set_digest(digest_.data(), digest_.size() - 1);
  EXPECT_EQ(RawCommit(req), grpc::StatusCode::INVALID_ARGUMENT);

  // The client returns the same outcomes as values.
  EXPECT_EQ(client_->CommitCheckpoint(id, g, 6, digest_, size_), CheckpointStatus::kAccepted);
  EXPECT_EQ(client_->CommitCheckpoint(id, g, 4, digest_, size_), CheckpointStatus::kConflict);
  EXPECT_EQ(client_->CommitCheckpoint(id, g + 1, 7, digest_, size_), CheckpointStatus::kStale);
  EXPECT_EQ(client_->CommitCheckpoint(424242, 1, 7, digest_, size_), CheckpointStatus::kNotFound);
  EXPECT_EQ(CodeOf([&] { client_->CommitCheckpoint(id, g, 0, digest_, size_); }),
            grpc::StatusCode::INVALID_ARGUMENT);
  EXPECT_EQ(store_.Get(id)->progress_step, 6);
}

TEST_F(CheckpointGrpcTest, MissingBlobIsAborted) {
  const JobId id = client_->Submit({"a", 3});
  const auto a = client_->Acquire("w1");

  blob::Digest absent = digest_;
  absent[0] ^= 1;
  EXPECT_EQ(client_->CommitCheckpoint(id, a->generation, 1, absent, size_),
            CheckpointStatus::kBlobMissing);
  EXPECT_EQ(client_->CommitCheckpoint(id, a->generation, 1, digest_, size_ + 1),
            CheckpointStatus::kBlobMissing);
  EXPECT_FALSE(store_.Get(id)->progress_step.has_value());
}

TEST_F(CheckpointGrpcTest, StatIoErrorIsUnavailableNotAborted) {
  if (::geteuid() == 0) GTEST_SKIP() << "root ignores directory permissions";
  const JobId id = client_->Submit({"a", 3});
  const auto a = client_->Acquire("w1");
  const auto shard = dir_.path() / "sha256" / blob::ToHex(digest_).substr(0, 2);

  std::filesystem::permissions(shard, std::filesystem::perms::none);
  const auto code =
      CodeOf([&] { client_->CommitCheckpoint(id, a->generation, 1, digest_, size_); });
  std::filesystem::permissions(shard, std::filesystem::perms::owner_all);

  EXPECT_EQ(code, grpc::StatusCode::UNAVAILABLE);
  EXPECT_FALSE(store_.Get(id)->progress_step.has_value());
}

TEST_F(CoordinatorGrpcTest, NoBlobStoreIsUnimplemented) {
  const JobId id = client_->Submit({"a", 3});
  const auto a = client_->Acquire("w1");
  EXPECT_EQ(client_->CommitCheckpoint(id, a->generation, 1, CheckpointDigest{}, 1),
            CheckpointStatus::kUnsupported);
  EXPECT_FALSE(store_.Get(id)->progress_step.has_value());
}

TEST_F(CoordinatorGrpcTest, AssignmentRefsRoundTrip) {
  const JobId id = client_->Submit({"a", 3});
  const auto first = client_->Acquire("w1");
  EXPECT_TRUE(first->checkpoints.empty());
  CheckpointDigest one{};
  one.fill(0x11);
  CheckpointDigest two{};
  two.fill(0xfe);
  store_.CommitCheckpoint(id, first->generation, 10, one, 100);
  store_.CommitCheckpoint(id, first->generation, 20, two, 200);

  clock_.Advance(kLease + seconds{1});
  ASSERT_EQ(store_.ReclaimExpired(), 1u);
  const auto second = client_->Acquire("w2");
  const std::vector<CheckpointRef> expected{{20, first->generation, two, 200},
                                            {10, first->generation, one, 100}};
  EXPECT_EQ(second->checkpoints, expected);
}

// Grants a short lease and records how long each RenewLease was given.
class DeadlineRecorder final : public v1::Coordinator::Service {
 public:
  grpc::Status AcquireJob(grpc::ServerContext*, const v1::AcquireJobRequest*,
                          v1::AcquireJobResponse* response) override {
    response->mutable_assignment()->set_job_id(1);
    response->mutable_assignment()->set_generation(1);
    response->mutable_assignment()->set_lease_ms(lease_ms);
    return grpc::Status::OK;
  }
  grpc::Status RenewLease(grpc::ServerContext* context, const v1::RenewLeaseRequest*,
                          v1::RenewLeaseResponse*) override {
    allowed = std::chrono::duration_cast<milliseconds>(context->deadline() -
                                                       std::chrono::system_clock::now());
    return grpc::Status::OK;
  }
  milliseconds allowed{0};
  std::int64_t lease_ms = 300;
};

TEST(Client, RenewDeadlineIsClampedToThirdOfLease) {
  DeadlineRecorder service;
  grpc::ServerBuilder builder;
  int port = 0;
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  builder.RegisterService(&service);
  const auto server = builder.BuildAndStart();
  const std::string target = "127.0.0.1:" + std::to_string(port);

  // Thread mode: --rpc-timeout-ms. Process mode: a third of the last lease.
  for (const bool clamp : {false, true}) {
    SCOPED_TRACE(clamp ? "clamped" : "unclamped");
    ClientOptions options;
    options.rpc_timeout = seconds{5};
    options.clamp_renew_to_lease = clamp;
    CoordinatorClient client(target, options);
    ASSERT_TRUE(client.Acquire("w"));
    service.allowed = milliseconds{0};
    ASSERT_EQ(client.Renew(1, 1), CommitStatus::kAccepted);
    if (clamp) {
      EXPECT_LE(service.allowed, milliseconds{100});
      EXPECT_GT(service.allowed, milliseconds{0});
    } else {
      EXPECT_GT(service.allowed, seconds{4});
    }
  }
}

// Without a lease there is nothing to clamp to, which must not pass silently.
TEST(Client, AssignmentWithoutLeaseIsLoggedOnce) {
  DeadlineRecorder service;
  service.lease_ms = 0;
  grpc::ServerBuilder builder;
  int port = 0;
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
  builder.RegisterService(&service);
  const auto server = builder.BuildAndStart();
  ClientOptions options;
  options.clamp_renew_to_lease = true;
  CoordinatorClient client("127.0.0.1:" + std::to_string(port), options);
  ASSERT_TRUE(client.Acquire("w"));

  ::testing::internal::CaptureStderr();
  client.Renew(1, 1);
  client.Renew(1, 1);
  const std::string log = ::testing::internal::GetCapturedStderr();
  const auto first = log.find("renewal deadline not clamped");
  ASSERT_NE(first, std::string::npos) << log;
  EXPECT_EQ(log.find("renewal deadline not clamped", first + 1), std::string::npos) << log;
}

}  // namespace
}  // namespace epochflow::testing
