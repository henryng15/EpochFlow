// The artifact lock and store identity of a coordinator (I11), against a real
// PostgreSQL.

#include "client/coordinator_client.h"
#include "coordinator/artifact_store.h"
#include "coordinator/coordinator.h"
#include "rpc/rpc_error.h"
#include "store/migrations.h"
#include "store/pg_job_store.h"
#include "support/pg_test_schema.h"
#include "support/temp_dir.h"
#include "support/wait.h"

#include <gtest/gtest.h>
#include <pqxx/pqxx>

#include <array>
#include <atomic>
#include <cstddef>
#include <cstdio>
#include <future>
#include <latch>
#include <format>
#include <fstream>
#include <iterator>
#include <span>
#include <stdexcept>
#include <string>
#include <sys/wait.h>

namespace epochflow::testing {
namespace {

class CoordinatorArtifactsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    const auto base = TestDsn();
    if (!base) GTEST_SKIP() << "EPOCHFLOW_DSN is not set";
    schema_.emplace(*base);
    MigrateDatabase(schema_->dsn());
  }

  CoordinatorArtifacts Open() { return OpenCoordinatorArtifacts(schema_->dsn(), dir_.path()); }

  // A closed connection releases its lock only once the server has processed
  // the disconnect, so wait for that before taking it again.
  void WaitForLockRelease() {
    pqxx::connection admin{schema_->base_dsn()};
    ASSERT_TRUE(WaitUntil([&] {
      pqxx::nontransaction tx{admin};
      return tx
          .exec(
              "SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND classid::bigint = $1 "
              "AND objid = hashtext($2)::oid",
              pqxx::params{kArtifactLockClass, schema_->name()})
          .empty();
    }));
  }

  // Ends the session holding this schema's artifact lock, as a server restart
  // or a network failure would, and waits for it to be gone.
  void TerminateLockSession() {
    pqxx::connection admin{schema_->base_dsn()};
    pqxx::nontransaction tx{admin};
    const auto rows = tx.exec(
        "SELECT pg_terminate_backend(pid, 5000) FROM pg_locks WHERE locktype = 'advisory' "
        "AND granted AND classid::bigint = $1 AND objid = hashtext($2)::oid",
        pqxx::params{kArtifactLockClass, schema_->name()});
    ASSERT_EQ(rows.size(), 1);
    ASSERT_TRUE(rows[0][0].as<bool>());
  }

  std::optional<PgTestSchema> schema_;
  TempDir dir_;
};

// The message of the exception `call` throws, or "" if it does not.
template <typename Call>
std::string ErrorOf(Call&& call) {
  try {
    call();
  } catch (const std::exception& e) {
    return e.what();
  }
  return {};
}

TEST_F(CoordinatorArtifactsTest, SecondCoordinatorWithBlobDirRefusesToStart) {
  const CoordinatorArtifacts first = Open();

  // The real binary: it must exit non-zero and say why.
  const std::string command =
      std::format("timeout 20 \"{}\" --listen=127.0.0.1:0 --dsn=\"{}\" --blob-dir=\"{}\" 2>&1",
                  EPOCHFLOW_COORDINATOR_BIN, schema_->dsn(), dir_.path().string());
  FILE* pipe = ::popen(command.c_str(), "r");
  ASSERT_NE(pipe, nullptr);
  std::string output;
  std::array<char, 256> buffer{};
  while (std::fgets(buffer.data(), buffer.size(), pipe) != nullptr) output += buffer.data();
  const int status = ::pclose(pipe);

  ASSERT_TRUE(WIFEXITED(status));
  EXPECT_EQ(WEXITSTATUS(status), 1) << output;
  EXPECT_NE(output.find("artifact lock"), std::string::npos) << output;
  EXPECT_EQ(output.find("listening on"), std::string::npos) << output;
}

TEST_F(CoordinatorArtifactsTest, LockReleasedWhenSessionEnds) {
  {
    const CoordinatorArtifacts first = Open();
    EXPECT_NE(ErrorOf([&] { Open(); }).find("artifact lock"), std::string::npos);
  }
  ASSERT_NO_FATAL_FAILURE(WaitForLockRelease());
  CoordinatorArtifacts second = Open();  // the first coordinator ended

  ASSERT_NO_FATAL_FAILURE(TerminateLockSession());
  const CoordinatorArtifacts third = Open();  // its session was lost
  EXPECT_FALSE(second.lock->EnsureHeld());    // notices the loss
  EXPECT_FALSE(second.lock->EnsureHeld());    // the third one holds it
}

TEST_F(CoordinatorArtifactsTest, LostLockSessionSuspendsCommits) {
  const CoordinatorArtifacts artifacts = Open();
  const blob::PutResult put =
      artifacts.blobs->Put(std::as_bytes(std::span(std::string_view("state"))));
  ASSERT_TRUE(put.ok()) << put.error;
  const auto size = static_cast<std::int64_t>(put.size);

  PgJobStore store(schema_->dsn());
  CoordinatorOptions options;
  options.listen_address = "127.0.0.1:0";
  options.artifacts = artifacts.access();
  Coordinator coordinator(store, options);
  CoordinatorClient client("127.0.0.1:" + std::to_string(coordinator.port()));

  const JobId id = client.Submit({"a", 3});
  const auto a = client.Acquire("w1");
  ASSERT_TRUE(a.has_value());
  const auto commit = [&](std::int64_t step) {
    return client.CommitCheckpoint(id, a->generation, step, put.digest, size);
  };
  const auto code_of = [&](std::int64_t step) {
    try {
      commit(step);
    } catch (const RpcError& e) {
      return e.code();
    }
    return grpc::StatusCode::OK;
  };
  ASSERT_EQ(commit(1), CheckpointStatus::kAccepted);

  ASSERT_NO_FATAL_FAILURE(TerminateLockSession());
  EXPECT_EQ(code_of(2), grpc::StatusCode::UNAVAILABLE);
  {
    // While someone else has the lock, commits stay suspended.
    PgArtifactLock other(schema_->dsn());
    EXPECT_EQ(code_of(2), grpc::StatusCode::UNAVAILABLE);
    EXPECT_EQ(store.Get(id)->progress_step, 1);
  }
  // Free again: the next commit takes it back.
  ASSERT_NO_FATAL_FAILURE(WaitForLockRelease());
  EXPECT_EQ(commit(2), CheckpointStatus::kAccepted);
  EXPECT_NE(ErrorOf([&] { PgArtifactLock other(schema_->dsn()); }), "");
}

TEST_F(CoordinatorArtifactsTest, DirectoryOfAnotherSchemaIsRejected) {
  { const CoordinatorArtifacts first = Open(); }

  PgTestSchema other(schema_->base_dsn());
  MigrateDatabase(other.dsn());
  const std::string error =
      ErrorOf([&] { OpenCoordinatorArtifacts(other.dsn(), dir_.path()); });
  EXPECT_NE(error.find("belongs to"), std::string::npos) << error;
  EXPECT_NE(error.find(schema_->name()), std::string::npos) << error;
}

TEST_F(CoordinatorArtifactsTest, FirstStartWritesStoreIdentity) {
  { const CoordinatorArtifacts first = Open(); }

  pqxx::connection conn{schema_->dsn()};
  pqxx::nontransaction tx{conn};
  const auto row = tx.exec(
                         "SELECT system_identifier::text, current_database(), current_schema() "
                         "FROM pg_control_system()")
                       .one_row();
  std::ifstream marker(dir_.path() / "epochflow-blobstore", std::ios::binary);
  const std::string found{std::istreambuf_iterator<char>(marker), {}};
  EXPECT_EQ(found, std::format("system_identifier={} database={} schema={}",
                               row[0].as<std::string>(), row[1].as<std::string>(),
                               row[2].as<std::string>()));
  ASSERT_NO_FATAL_FAILURE(WaitForLockRelease());
  EXPECT_NO_THROW(Open());  // the same store on the next start
}

TEST_F(CoordinatorArtifactsTest, HungPingDoesNotStallOtherCommits) {
  std::latch pinging{1};
  std::latch release{1};
  std::atomic<bool> hang{true};
  PgArtifactLock lock(schema_->dsn(), {}, {.before_ping = [&] {
                        if (hang.exchange(false)) {
                          pinging.count_down();
                          release.wait();
                        }
                      }});
  auto hung = std::async(std::launch::async, [&] { return lock.EnsureHeld(); });
  pinging.wait();

  auto other = std::async(std::launch::async, [&] { return lock.EnsureHeld(); });
  const bool answered = other.wait_for(kLockWait * 3) == std::future_status::ready;
  release.count_down();
  EXPECT_TRUE(answered);
  EXPECT_EQ(other.get(), !answered);  // answered while hung: not held
  EXPECT_TRUE(hung.get());
  EXPECT_TRUE(lock.EnsureHeld());
}

TEST_F(CoordinatorArtifactsTest, ReacquireRefusesAChangedIdentity) {
  // The first existing schema of the search_path is the identity; dropping it
  // makes the same DSN mean another store.
  PgTestSchema fallback(schema_->base_dsn());
  PgArtifactLock lock(schema_->base_dsn() + " options='-csearch_path=" + schema_->name() + "," +
                      fallback.name() + "'");
  ASSERT_TRUE(lock.EnsureHeld());
  {
    pqxx::connection admin{schema_->base_dsn()};
    pqxx::work tx{admin};
    tx.exec("DROP SCHEMA " + tx.quote_name(schema_->name()) + " CASCADE");
    tx.commit();
  }
  ASSERT_NO_FATAL_FAILURE(TerminateLockSession());

  EXPECT_FALSE(lock.EnsureHeld());  // notices the loss
  EXPECT_FALSE(lock.EnsureHeld());  // gets another schema's lock: refused
}

TEST(LockConnectionString, AppendsLimitsToKeyValueAndUriForms) {
  const std::string key_value = LockConnectionString("host=db dbname=x");
  EXPECT_TRUE(key_value.starts_with("host=db dbname=x connect_timeout=")) << key_value;
  EXPECT_NE(key_value.find(" tcp_user_timeout="), std::string::npos) << key_value;

  const std::string uri = LockConnectionString("postgresql://u@db/x");
  EXPECT_TRUE(uri.starts_with("postgresql://u@db/x?connect_timeout=")) << uri;
  EXPECT_NE(uri.find("&keepalives=1&"), std::string::npos) << uri;
  EXPECT_EQ(uri.find(' '), std::string::npos) << uri;

  const std::string query = LockConnectionString("postgres://db/x?sslmode=disable");
  EXPECT_TRUE(query.starts_with("postgres://db/x?sslmode=disable&connect_timeout=")) << query;
}

}  // namespace
}  // namespace epochflow::testing
