// Blob garbage collection against the artifact lock (I11), with a real
// PostgreSQL, and the coordinator binary's GC flags.

#include "coordinator/artifact_store.h"
#include "coordinator/blob_gc.h"
#include "store/migrations.h"
#include "store/pg_job_store.h"
#include "support/age_file.h"
#include "support/pg_test_schema.h"
#include "support/temp_dir.h"

#include <gtest/gtest.h>
#include <pqxx/pqxx>

#include <array>
#include <cstdio>
#include <filesystem>
#include <format>
#include <fstream>
#include <future>
#include <span>
#include <string>
#include <string_view>
#include <sys/wait.h>
#include <utility>

namespace epochflow::testing {
namespace {

using namespace std::chrono_literals;

// Ends the session holding the schema's artifact lock and waits for it to be gone.
void TerminateLockSession(const PgTestSchema& schema) {
  pqxx::connection admin{schema.base_dsn()};
  pqxx::nontransaction tx{admin};
  const auto rows = tx.exec(
      "SELECT pg_terminate_backend(pid, 5000) FROM pg_locks WHERE locktype = 'advisory' "
      "AND granted AND classid::bigint = $1 AND objid = hashtext($2)::oid",
      pqxx::params{kArtifactLockClass, schema.name()});
  ASSERT_EQ(rows.size(), 1);
  ASSERT_TRUE(rows[0][0].as<bool>());
}

TEST(BlobGc, LostLockDeletesNothing) {
  const auto base = TestDsn();
  if (!base) GTEST_SKIP() << "EPOCHFLOW_DSN is not set";
  PgTestSchema schema(*base);
  MigrateDatabase(schema.dsn());
  TempDir dir;
  const CoordinatorArtifacts artifacts = OpenCoordinatorArtifacts(schema.dsn(), dir.path());
  PgJobStore store(schema.dsn());
  GcGate gate;
  bool terminate_after_query = false;
  BlobGc gc(store, artifacts.access(), gate, {.interval = 1h}, {},
            {.after_references = [&] {
              if (terminate_after_query) TerminateLockSession(schema);
            }});

  const auto put = artifacts.blobs->Put(std::as_bytes(std::span(std::string_view("orphan"))));
  ASSERT_TRUE(put.ok()) << put.error;
  const std::string name = blob::ToHex(put.digest);
  const auto path = dir.path() / "sha256" / name.substr(0, 2) / name;
  const auto temp = dir.path() / "tmp" / "put-stale";
  std::ofstream(temp) << "partial";
  ASSERT_TRUE(AgeFile(path));
  ASSERT_TRUE(AgeFile(temp));

  const auto nothing_deleted = [&](const BlobGcStats& stats) {
    EXPECT_NE(stats.abandoned, "");
    EXPECT_EQ(stats.deleted_blobs, 0u);
    EXPECT_EQ(stats.deleted_temps, 0u);
    EXPECT_TRUE(std::filesystem::exists(path));
    EXPECT_TRUE(std::filesystem::exists(temp));
  };
  {
    SCOPED_TRACE("lost before the cycle");
    ASSERT_NO_FATAL_FAILURE(TerminateLockSession(schema));
    nothing_deleted(gc.RunOnce());
  }
  {
    SCOPED_TRACE("lost between the reference query and the unlinks");
    terminate_after_query = true;  // this cycle first takes the lock again
    nothing_deleted(gc.RunOnce());
    terminate_after_query = false;
  }
  {
    SCOPED_TRACE("lost and taken again during the cycle: another session");
    ASSERT_TRUE(artifacts.lock->EnsureHeld());
    BlobGc retaken(store, artifacts.access(), gate, {.interval = 1h}, {},
                   {.after_references = [&] {
                     TerminateLockSession(schema);
                     EXPECT_FALSE(artifacts.lock->EnsureHeld());  // as a commit would
                     EXPECT_TRUE(artifacts.lock->EnsureHeld());
                   }});
    nothing_deleted(retaken.RunOnce());
  }
  const BlobGcStats stats = gc.RunOnce();  // held throughout: collects
  EXPECT_EQ(stats.deleted_blobs, 1u);
  EXPECT_EQ(stats.deleted_temps, 1u);
}

TEST(BlobGc, SessionLostMidwayStopsTheUnlinks) {
  const auto base = TestDsn();
  if (!base) GTEST_SKIP() << "EPOCHFLOW_DSN is not set";
  PgTestSchema schema(*base);
  MigrateDatabase(schema.dsn());
  TempDir dir;
  const CoordinatorArtifacts artifacts = OpenCoordinatorArtifacts(schema.dsn(), dir.path());
  PgJobStore store(schema.dsn());
  GcGate gate;
  int unlinks = 0;
  BlobGc gc(store, artifacts.access(), gate, {.interval = 1h, .session_check_every = 2}, {},
            {.after_unlink = [&] {
              if (++unlinks == 1) TerminateLockSession(schema);
            }});
  for (const std::string_view content : {"a", "b", "c", "d", "e"}) {
    const auto put = artifacts.blobs->Put(std::as_bytes(std::span(content)));
    ASSERT_TRUE(put.ok()) << put.error;
    const std::string name = blob::ToHex(put.digest);
    ASSERT_TRUE(AgeFile(dir.path() / "sha256" / name.substr(0, 2) / name));
  }
  const auto temp = dir.path() / "tmp" / "put-stale";
  std::ofstream(temp) << "partial";
  ASSERT_TRUE(AgeFile(temp));

  const BlobGcStats stats = gc.RunOnce();

  EXPECT_EQ(stats.deleted_blobs, 2u);  // up to the next check
  EXPECT_EQ(stats.deleted_temps, 0u);
  EXPECT_NE(stats.abandoned, "");
  EXPECT_EQ(artifacts.blobs->ListBlobs().files.size(), 3u);
}

// The collector holds the gate, and with it every commit, during this query.
TEST(BlobGc, ReferenceQueryGivesUpOnALockedTable) {
  const auto base = TestDsn();
  if (!base) GTEST_SKIP() << "EPOCHFLOW_DSN is not set";
  PgTestSchema schema(*base);
  MigrateDatabase(schema.dsn());
  PgJobStore store(schema.dsn());
  pqxx::connection blocker{schema.dsn()};
  pqxx::work lock{blocker};
  lock.exec("LOCK TABLE checkpoints IN ACCESS EXCLUSIVE MODE");

  auto query = std::async(std::launch::async, [&] { return store.ReferencedDigests(); });
  const bool gave_up = query.wait_for(15s) == std::future_status::ready;
  lock.abort();

  EXPECT_TRUE(gave_up);
  if (gave_up) {
    EXPECT_THROW(query.get(), pqxx::sql_error);
  }
  EXPECT_TRUE(store.ReferencedDigests().empty());  // the pool connection is fine
}

// The exit status and output of the real coordinator in in-memory mode, ended
// after five seconds if it serves: under a loaded `ctest -j` its start alone
// has taken almost two, which left no time for a 100 ms GC pass. `blob_dir` false leaves out --blob-dir.
std::pair<int, std::string> RunCoordinator(const std::string& flags, bool blob_dir = true) {
  TempDir dir;
  const std::string command = std::format(
      "timeout 5 \"{}\" --listen=127.0.0.1:0 {} {} 2>&1", EPOCHFLOW_COORDINATOR_BIN,
      blob_dir ? "--blob-dir=\"" + dir.path().string() + "\"" : std::string(), flags);
  FILE* pipe = ::popen(command.c_str(), "r");
  if (pipe == nullptr) return {-1, "popen failed"};
  std::string output;
  std::array<char, 256> buffer{};
  while (std::fgets(buffer.data(), buffer.size(), pipe) != nullptr) output += buffer.data();
  const int status = ::pclose(pipe);
  return {WIFEXITED(status) ? WEXITSTATUS(status) : -1, output};
}

TEST(BlobGc, CoordinatorFlagsEnforceTheGraceFloor) {
  // An unreachable database: the flags must be refused before it is tried.
  const auto [code, output] =
      RunCoordinator("--blob-gc-grace-ms=29999 --dsn=\"host=/nonexistent dbname=x\"");
  EXPECT_EQ(code, 2) << output;
  EXPECT_NE(output.find("--test-only-allow-short-gc-grace"), std::string::npos) << output;
  EXPECT_EQ(output.find("listening on 127.0.0.1:"), std::string::npos) << output;

  const auto [code2, output2] = RunCoordinator(
      "--blob-gc-grace-ms=10 --blob-gc-interval-ms=100 --test-only-allow-short-gc-grace");
  EXPECT_NE(output2.find("listening on 127.0.0.1:"), std::string::npos) << output2;
  EXPECT_NE(output2.find("blob gc: pruned=0"), std::string::npos) << output2;
}

TEST(BlobGc, CoordinatorRejectsGcFlagsWithoutABlobDir) {
  for (const char* flag : {"--blob-gc-interval-ms=1000", "--blob-gc-grace-ms=120000",
                           "--test-only-allow-short-gc-grace"}) {
    const auto [code, output] = RunCoordinator(flag, /*blob_dir=*/false);
    EXPECT_EQ(code, 2) << flag << ": " << output;
    EXPECT_NE(output.find("need --blob-dir"), std::string::npos) << output;
  }
}

}  // namespace
}  // namespace epochflow::testing
