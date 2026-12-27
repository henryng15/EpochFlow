// PgJobStore against the PostgreSQL named by EPOCHFLOW_DSN: the shared JobStore
// contract plus storage-specific behavior (migrations, durability, database
// clock, connection loss, schema constraints). Skipped without EPOCHFLOW_DSN.

#include "contract/job_store_contract.h"
#include "store/migrations.h"
#include "store/pg_job_store.h"
#include "support/forwarding_job_store.h"
#include "support/pg_test_schema.h"
#include "worker/tasks.h"
#include "worker/work_source.h"

#include <gtest/gtest.h>
#include <pqxx/pqxx>

#include <chrono>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <sstream>
#include <thread>
#include <vector>

namespace epochflow::testing {
namespace {

using std::chrono::milliseconds;
using std::chrono::seconds;

// Rows of scripts/check-invariants.sql as "invariant|subject|detail".
std::vector<std::string> InvariantViolations(const std::string& dsn) {
  std::ifstream file(EPOCHFLOW_SOURCE_DIR "/scripts/check-invariants.sql");
  std::stringstream sql;
  sql << file.rdbuf();
  pqxx::connection conn{dsn};
  pqxx::read_transaction tx{conn};
  std::vector<std::string> rows;
  for (const auto& [invariant, subject, detail] :
       tx.query<std::string, std::string, std::string>(sql.str())) {
    rows.push_back(invariant + "|" + subject + "|" + detail);
  }
  return rows;
}

// Moves "now" forward for the store by moving every lease deadline back by
// the same amount: lease expiry is the only time-dependent rule, so the store
// observes exactly what it would if the database clock jumped.
class PgHarness final : public StoreHarness {
 public:
  explicit PgHarness(const std::string& base_dsn) : schema_(base_dsn) {
    MigrateDatabase(schema_.dsn());
    store_ = std::make_unique<PgJobStore>(schema_.dsn());
  }

  JobStore& store() override { return *store_; }

  // Every contract scenario must leave a database that passes the invariant
  // checker. "recovery stalled" is a liveness check; tests that move time far
  // ahead without reclaiming trip it on purpose.
  void VerifyInvariants() override {
    for (const std::string& v : InvariantViolations(schema_.dsn())) {
      if (!v.starts_with("recovery stalled")) ADD_FAILURE() << "invariant violation: " << v;
    }
  }

  void AdvanceTime(Duration by) override {
    pqxx::connection conn{schema_.dsn()};
    pqxx::work tx{conn};
    tx.exec("UPDATE jobs SET lease_until = lease_until - $1::bigint * interval '1 millisecond' "
            "WHERE lease_until IS NOT NULL",
            pqxx::params{by.count()});
    tx.commit();
  }

 private:
  PgTestSchema schema_;
  std::unique_ptr<PgJobStore> store_;
};

std::unique_ptr<StoreHarness> MakePgHarness() {
  const auto dsn = TestDsn();
  if (!dsn) return nullptr;
  return std::make_unique<PgHarness>(*dsn);
}

INSTANTIATE_TEST_SUITE_P(Postgres, JobStoreContractTest,
                         ::testing::Values(StoreHarnessFactory{&MakePgHarness}));

class PgJobStoreTest : public ::testing::Test {
 protected:
  void SetUp() override {
    const auto dsn = TestDsn();
    if (!dsn) GTEST_SKIP() << "EPOCHFLOW_DSN is not set";
    schema_ = std::make_unique<PgTestSchema>(*dsn);
  }

  std::string Dsn() const { return schema_->dsn(); }

  std::unique_ptr<PgTestSchema> schema_;
};

TEST_F(PgJobStoreTest, MigrationIsIdempotent) {
  MigrateDatabase(Dsn());
  MigrateDatabase(Dsn());

  pqxx::connection conn{Dsn()};
  pqxx::work tx{conn};
  EXPECT_EQ(tx.query_value<int>("SELECT count(*) FROM schema_migrations"),
            static_cast<int>(EmbeddedMigrations().size()));
}

TEST_F(PgJobStoreTest, ConcurrentMigrationsDoNotConflict) {
  // Several coordinators starting at once must not race on DDL.
  std::vector<std::jthread> threads;
  std::atomic<int> failures{0};
  for (int i = 0; i < 4; ++i) {
    threads.emplace_back([&] {
      try {
        MigrateDatabase(Dsn());
      } catch (...) {
        ++failures;
      }
    });
  }
  threads.clear();
  EXPECT_EQ(failures.load(), 0);
}

TEST_F(PgJobStoreTest, StoreRejectsUnmigratedDatabase) {
  EXPECT_THROW(PgJobStore{Dsn()}, std::runtime_error);
}

TEST_F(PgJobStoreTest, ConstructionFailsFastWhenDatabaseIsUnreachable) {
  EXPECT_THROW(PgJobStore{"host=127.0.0.1 port=1 connect_timeout=2"}, pqxx::broken_connection);
}

TEST_F(PgJobStoreTest, StateSurvivesStoreRestart) {
  MigrateDatabase(Dsn());
  JobId id = 0;
  Assignment assignment;
  {
    PgJobStore store{Dsn()};
    id = store.Submit({"durable", 3});
    assignment = *store.Acquire("w1", seconds{30});
  }  // the coordinator process "exits"

  PgJobStore restarted{Dsn()};
  const auto job = restarted.Get(id);
  ASSERT_TRUE(job.has_value());
  EXPECT_EQ(job->state, JobState::kRunning);
  EXPECT_EQ(job->generation, assignment.generation);
  EXPECT_EQ(job->worker_id, "w1");
  EXPECT_EQ(job->lease_until, assignment.lease_until);
  // The worker that held the lease before the restart can still finish.
  EXPECT_EQ(restarted.Complete(id, assignment.generation, "ok"), CommitStatus::kAccepted);
}

TEST_F(PgJobStoreTest, LeaseExpiryFollowsTheDatabaseClock) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId id = store.Submit({"a", 3});
  store.Acquire("w1", milliseconds{100});

  EXPECT_EQ(store.ReclaimExpired(), 0u);
  std::this_thread::sleep_for(milliseconds{300});
  EXPECT_EQ(store.ReclaimExpired(), 1u);
  EXPECT_EQ(store.Get(id)->state, JobState::kPending);
}

TEST_F(PgJobStoreTest, RecoversAfterItsConnectionIsTerminated) {
  MigrateDatabase(Dsn());
  PgStoreOptions options;
  options.pool_size = 1;
  PgJobStore store{Dsn(), options};
  const JobId id = store.Submit({"a", 3});

  {
    pqxx::connection admin{schema_->base_dsn()};
    pqxx::work tx{admin};
    const auto killed = tx.query_value<int>(
        "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity "
        "WHERE application_name = $1",
        pqxx::params{schema_->application_name()});
    tx.commit();
    ASSERT_GE(killed, 1);
  }

  // The first call may fail on the dead connection (outcome reported as an
  // exception); the store must then reconnect rather than stay broken.
  std::optional<JobRecord> job;
  int failures = 0;
  for (int i = 0; i < 2 && !job; ++i) {
    try {
      job = store.Get(id);
    } catch (const pqxx::broken_connection&) {
      ++failures;
    }
  }
  ASSERT_TRUE(job.has_value());
  EXPECT_LE(failures, 1);
  EXPECT_EQ(job->payload, "a");
}

TEST_F(PgJobStoreTest, SchemaRejectsRowsNoTransitionCanProduce) {
  MigrateDatabase(Dsn());
  pqxx::connection conn{Dsn()};
  const auto insert_fails = [&](const std::string& sql) {
    pqxx::work tx{conn};
    try {
      tx.exec(sql);
    } catch (const pqxx::check_violation&) {
      return true;
    }
    return false;
  };
  // RUNNING without a lease.
  EXPECT_TRUE(insert_fails(
      "INSERT INTO jobs (state, generation, max_attempts, payload) "
      "VALUES ('RUNNING', 1, 3, 'x')"));
  // COMPLETED without a result.
  EXPECT_TRUE(insert_fails(
      "INSERT INTO jobs (state, generation, max_attempts, payload) "
      "VALUES ('COMPLETED', 1, 3, 'x')"));
  // More attempts than allowed.
  EXPECT_TRUE(insert_fails(
      "INSERT INTO jobs (attempts, max_attempts, payload) VALUES (4, 3, 'x')"));
  // Unknown state.
  EXPECT_TRUE(insert_fails("INSERT INTO jobs (state, max_attempts, payload) VALUES ('DONE', 3, 'x')"));
}


TEST_F(PgJobStoreTest, AttemptsTraceEveryAssignment) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId id = store.Submit({"a", 3});
  store.Acquire("crashes", milliseconds{50});
  std::this_thread::sleep_for(milliseconds{150});
  ASSERT_EQ(store.ReclaimExpired(), 1u);
  const auto second = store.Acquire("fails", seconds{30});
  store.Fail(id, second->generation, "transient", true);
  const auto third = store.Acquire("finishes", seconds{30});
  store.Complete(id, third->generation, "ok");

  pqxx::connection conn{Dsn()};
  pqxx::read_transaction tx{conn};
  std::vector<std::string> trace;
  for (const auto& [generation, worker, outcome] : tx.query<int, std::string, std::string>(
           "SELECT generation, worker_id, outcome FROM job_attempts WHERE job_id = $1 "
           "ORDER BY generation",
           pqxx::params{id})) {
    trace.push_back(std::to_string(generation) + ":" + worker + ":" + outcome);
  }
  EXPECT_EQ(trace, (std::vector<std::string>{"1:crashes:LEASE_EXPIRED", "2:fails:REQUEUED",
                                             "3:finishes:COMPLETED"}));
}

TEST_F(PgJobStoreTest, InvariantCheckerPassesAfterValidOperations) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  // A mix of every terminal path, a running job, and a deduplicated effect.
  const JobId done = store.Submit({"done", 3});
  const JobId failed = store.Submit({"failed", 1});
  const JobId unknown = store.Submit({"unknown", 3});
  const JobId reconciled = store.Submit({"reconciled", 3});
  const JobId running = store.Submit({"running", 3});
  const auto d = store.Acquire("w", seconds{30});
  store.ApplyLedger(done, d->generation, "op-1", LedgerEntry{"alice", 5});
  store.ApplyLedger(done, d->generation, "op-1", LedgerEntry{"alice", 5});
  store.Complete(done, d->generation, "ok");
  const auto f = store.Acquire("w", seconds{30});
  store.Fail(failed, f->generation, "fatal", true);  // last attempt
  const auto u = store.Acquire("w", seconds{30});
  store.BeginExternal(unknown, u->generation, "ext-1", "req");
  store.MarkUnknown(unknown, u->generation, "timeout");
  const auto r = store.Acquire("w", seconds{30});
  store.MarkUnknown(reconciled, r->generation, "timeout");
  store.Reconcile(reconciled, JobState::kCompleted, "evidence");
  ASSERT_EQ(store.Acquire("w", seconds{30})->job_id, running);

  EXPECT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
}

TEST_F(PgJobStoreTest, InvariantCheckerReportsInjectedViolations) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId id = store.Submit({"a", 3});
  const auto a = store.Acquire("w", seconds{30});
  store.Complete(id, a->generation, "ok");
  {
    // Forge what a broken store could produce: a second deciding attempt from
    // a stale generation, and a ledger operation without its entry.
    pqxx::connection conn{Dsn()};
    pqxx::work tx{conn};
    tx.exec("UPDATE jobs SET generation = 2, attempts = 2 WHERE job_id = $1", pqxx::params{id});
    tx.exec("INSERT INTO job_attempts (job_id, generation, worker_id, finished_at, outcome) "
            "VALUES ($1, 2, 'ghost', now(), 'COMPLETED')",
            pqxx::params{id});
    tx.exec("INSERT INTO operations (operation_id, kind, request, status, job_id, generation) "
            "VALUES ('orphan', 'LEDGER', 'x', 'APPLIED', $1, 1)",
            pqxx::params{id});
    tx.commit();
  }

  const auto violations = InvariantViolations(Dsn());
  const auto has = [&](const std::string& prefix) {
    return std::any_of(violations.begin(), violations.end(),
                       [&](const std::string& v) { return v.starts_with(prefix); });
  };
  EXPECT_TRUE(has("I3 one deciding attempt|job " + std::to_string(id)));
  EXPECT_TRUE(has("I3 outcome from current generation|job " + std::to_string(id)));
  EXPECT_TRUE(has("I4 ledger operation has entry|operation orphan"));
}

// The confirmation write never reaches PostgreSQL, as when every
// ConfirmExternalOperation RPC times out.
class UnreachableConfirmations final : public ForwardingJobStore {
 public:
  using ForwardingJobStore::ForwardingJobStore;
  CommitStatus ConfirmExternal(const std::string&, const std::string&,
                               const std::string&) override {
    throw std::runtime_error("UNAVAILABLE: coordinator unreachable");
  }
};

class OneChargeProvider final : public ExternalProvider {
 public:
  int charges = 0;
  std::string Charge(const std::string&, const std::string&) override {
    return "ch_" + std::to_string(++charges);
  }
};

TEST_F(PgJobStoreTest, UnrecordedConfirmationLeavesTheJobUnknownNotCompleted) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  UnreachableConfirmations lossy{store};
  StoreWorkSource source{lossy, seconds{30}};
  OneChargeProvider provider;
  TaskOptions options;
  options.provider = &provider;

  const JobId id = store.Submit({"task=external;op=charge-1;account=a;amount_cents=5", 3});
  const auto a = store.Acquire("w", seconds{30});
  const HandlerResult result = MakeTaskHandler(source, options)(*a, std::stop_token{});
  ASSERT_TRUE(std::holds_alternative<JobUnknown>(result));
  // What the worker does with that result.
  ASSERT_EQ(store.MarkUnknown(id, a->generation, std::get<JobUnknown>(result).reason),
            CommitStatus::kAccepted);

  EXPECT_EQ(provider.charges, 1);
  EXPECT_EQ(store.Get(id)->state, JobState::kUnknown);
  EXPECT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
}

TEST_F(PgJobStoreTest, InvariantCheckerReportsCompletionWithUnconfirmedExternalOperation) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  // What a worker that ignores its confirmation result (Version 1) produced.
  const JobId id = store.Submit({"a", 3});
  const auto a = store.Acquire("w", seconds{30});
  store.BeginExternal(id, a->generation, "charge-1", "req");
  store.Complete(id, a->generation, "charge=ch_1");

  EXPECT_EQ(InvariantViolations(Dsn()),
            std::vector<std::string>{"I8 completed job has unresolved external operation|job " +
                                     std::to_string(id) + "|operation charge-1 is STARTED"});
}

// An UNKNOWN job with an unresolved external intent, as the worker leaves it
// after a provider timeout.
JobId UnknownExternalJob(PgJobStore& store, const std::string& op) {
  const JobId id = store.Submit({"task=external;op=" + op, 3});
  const auto a = store.Acquire("w", seconds{30});
  store.BeginExternal(id, a->generation, op, "req");
  store.MarkUnknown(id, a->generation, "provider timed out");
  return id;
}

TEST_F(PgJobStoreTest, FailedReconciliationLeavesJobAndOperationUnchanged) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId id = UnknownExternalJob(store, "charge-1");
  pqxx::connection conn{Dsn()};
  {
    // The operation row is updated first; make the job update that follows fail.
    pqxx::work tx{conn};
    tx.exec("CREATE FUNCTION reject_job_update() RETURNS trigger LANGUAGE plpgsql AS "
            "$$ BEGIN RAISE EXCEPTION 'injected failure'; END $$");
    tx.exec("CREATE TRIGGER reject_job_update BEFORE UPDATE ON jobs FOR EACH ROW "
            "EXECUTE FUNCTION reject_job_update()");
    tx.commit();
  }
  EXPECT_THROW(store.ReconcileExternal(id, "charge-1", JobState::kCompleted, "ch_9"),
               std::exception);
  {
    pqxx::work tx{conn};
    tx.exec("DROP TRIGGER reject_job_update ON jobs");
    tx.commit();
  }
  pqxx::read_transaction tx{conn};
  EXPECT_EQ(tx.query_value<std::string>(
                "SELECT status || '|' || (reconciled_at IS NULL) FROM operations "
                "WHERE operation_id = 'charge-1'"),
            "STARTED|true");
  EXPECT_EQ(store.Get(id)->state, JobState::kUnknown);
}

TEST_F(PgJobStoreTest, ReconciliationIsRecordedOnTheOperation) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId paid = UnknownExternalJob(store, "charge-1");
  const JobId unpaid = UnknownExternalJob(store, "charge-2");
  ASSERT_EQ(store.ReconcileExternal(paid, "charge-1", JobState::kCompleted, "ch_9"),
            CommitStatus::kAccepted);
  ASSERT_EQ(store.ReconcileExternal(unpaid, "charge-2", JobState::kFailed, "no charge"),
            CommitStatus::kAccepted);

  pqxx::connection conn{Dsn()};
  pqxx::read_transaction tx{conn};
  std::vector<std::string> rows;
  for (const auto& [op, status, result] : tx.query<std::string, std::string, std::string>(
           "SELECT operation_id, status, result FROM operations "
           "WHERE reconciled_at IS NOT NULL ORDER BY operation_id")) {
    rows.push_back(op + ":" + status + ":" + result);
  }
  EXPECT_EQ(rows, (std::vector<std::string>{"charge-1:CONFIRMED:ch_9", "charge-2:FAILED:no charge"}));
  EXPECT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
}

TEST_F(PgJobStoreTest, InvariantCheckerReportsJobOperationDivergence) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId legacy = UnknownExternalJob(store, "charge-1");
  const JobId flipped = UnknownExternalJob(store, "charge-2");
  ASSERT_EQ(store.ReconcileExternal(flipped, "charge-2", JobState::kFailed, "no charge"),
            CommitStatus::kAccepted);
  {
    // Forge what Version 1 job-only reconciliation, or a broken store, could
    // produce: a completed job whose intent is unresolved, and a job whose
    // outcome contradicts the operator's decision on its operation.
    pqxx::connection conn{Dsn()};
    pqxx::work tx{conn};
    tx.exec("UPDATE jobs SET state = 'COMPLETED', result = 'x'::bytea WHERE job_id = $1",
            pqxx::params{legacy});
    tx.exec("UPDATE operations SET status = 'CONFIRMED', result = 'ch_1' "
            "WHERE operation_id = 'charge-2'");
    tx.commit();
  }
  const auto id = [](JobId j) { return std::to_string(j); };
  EXPECT_EQ(InvariantViolations(Dsn()),
            (std::vector<std::string>{
                "I8 completed job has unresolved external operation|job " + id(legacy) +
                    "|operation charge-1 is STARTED",
                "I8 reconciled operation disagrees with job|operation charge-2|operation is "
                "CONFIRMED, job " + id(flipped) + " is FAILED"}));
}

TEST_F(PgJobStoreTest, ParkedUnconfirmedFailureDecidesTheAttemptAsUnknown) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId failed = store.Submit({"failed", 1});
  const JobId expired = store.Submit({"expired", 1});
  const auto f = store.Acquire("w", seconds{30});
  store.BeginExternal(failed, f->generation, "charge-1", "req");
  ASSERT_EQ(store.Fail(failed, f->generation, "provider threw", false), CommitStatus::kAccepted);
  const auto e = store.Acquire("w", milliseconds{50});
  store.BeginExternal(expired, e->generation, "charge-2", "req");
  std::this_thread::sleep_for(milliseconds{150});
  ASSERT_EQ(store.ReclaimExpired(), 1u);

  pqxx::connection conn{Dsn()};
  pqxx::read_transaction tx{conn};
  std::vector<std::string> outcomes;
  for (const auto& [state, outcome] : tx.query<std::string, std::string>(
           "SELECT j.state, a.outcome FROM jobs j JOIN job_attempts a "
           "ON a.job_id = j.job_id AND a.generation = j.generation ORDER BY j.job_id")) {
    outcomes.push_back(state + ":" + outcome);
  }
  EXPECT_EQ(outcomes, (std::vector<std::string>{"UNKNOWN:UNKNOWN", "UNKNOWN:UNKNOWN"}));
  EXPECT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
}

// Fail waits behind a BeginExternal in flight; the intent commits while Fail
// waits for the job row. A single UPDATE with a NOT EXISTS subquery would keep
// its older snapshot after the wait, miss the operation, and mark the job FAILED.
TEST_F(PgJobStoreTest, FailWaitingBehindBeginExternalSeesItsCommittedIntent) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId id = store.Submit({"charge", 1});
  const auto a = store.Acquire("w", seconds{30});

  pqxx::connection conn{Dsn()};
  pqxx::work begin{conn};
  // What BeginExternal does, held open (see the reclaim test below).
  begin.exec(
      "SELECT 1 FROM jobs WHERE job_id = $1 AND generation = $2 AND state = 'RUNNING' FOR SHARE",
      pqxx::params{id, a->generation});
  begin.exec(
      "INSERT INTO operations (operation_id, kind, request, status, job_id, generation) "
      "VALUES ('charge-1', 'EXTERNAL', 'req', 'STARTED', $1, $2)",
      pqxx::params{id, a->generation});

  CommitStatus failed = CommitStatus::kNotFound;
  std::thread fail([&] { failed = store.Fail(id, a->generation, "boom", /*retryable=*/false); });

  // Commit only once Fail is blocked on the job row lock, so the interleaving
  // under test is the one that happens, not a sequential one.
  pqxx::connection probe{Dsn()};
  bool waiting = false;
  for (int i = 0; i < 500 && !waiting; ++i) {
    pqxx::nontransaction q{probe};
    waiting = q.query_value<std::int64_t>(
                  "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                  "AND wait_event_type = 'Lock'") > 0;
    if (!waiting) std::this_thread::sleep_for(std::chrono::milliseconds{10});
  }
  begin.commit();
  fail.join();
  ASSERT_TRUE(waiting) << "Fail never blocked on the job row";

  EXPECT_EQ(failed, CommitStatus::kAccepted);
  EXPECT_EQ(store.Get(id)->state, JobState::kUnknown);
  EXPECT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
}

// The intent is uncommitted when reclaim scans: reclaim skips the locked row
// instead of waiting, then sees the committed intent on its next pass. A single
// UPDATE would decide from a snapshot without the operation and mark the job
// FAILED.
TEST_F(PgJobStoreTest, ReclaimSkipsAJobRowInUseAndThenSeesItsCommittedIntent) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId id = store.Submit({"charge", 1});
  const auto a = store.Acquire("w", seconds{30});
  {
    pqxx::connection conn{Dsn()};
    pqxx::work tx{conn};
    tx.exec("UPDATE jobs SET lease_until = now() - interval '1 second' WHERE job_id = $1",
            pqxx::params{id});
    tx.commit();
  }

  pqxx::connection conn{Dsn()};
  pqxx::work begin{conn};
  // What BeginExternal does, held open: the job row locked FOR SHARE and the
  // intent inserted but not yet committed.
  begin.exec(
      "SELECT 1 FROM jobs WHERE job_id = $1 AND generation = $2 AND state = 'RUNNING' FOR SHARE",
      pqxx::params{id, a->generation});
  begin.exec(
      "INSERT INTO operations (operation_id, kind, request, status, job_id, generation) "
      "VALUES ('charge-1', 'EXTERNAL', 'req', 'STARTED', $1, $2)",
      pqxx::params{id, a->generation});

  // Reclaim neither waits for the row nor decides without seeing the intent.
  EXPECT_EQ(store.ReclaimExpired(), 0u);
  EXPECT_EQ(store.Get(id)->state, JobState::kRunning);

  begin.commit();
  EXPECT_EQ(store.ReclaimExpired(), 1u);
  EXPECT_EQ(store.Get(id)->state, JobState::kUnknown);
  EXPECT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
}

constexpr CheckpointDigest kDigest{1, 2, 3};

// What CommitCheckpoint does, left for the caller to commit: the job row locked
// FOR UPDATE, the checkpoint inserted, and the progress mark raised.
void HoldCheckpointCommit(pqxx::work& tx, JobId id, Generation generation) {
  tx.exec("SELECT 1 FROM jobs WHERE job_id = $1 AND generation = $2 AND state = 'RUNNING' "
          "FOR UPDATE",
          pqxx::params{id, generation});
  tx.exec("INSERT INTO checkpoints (job_id, step, generation, digest, size_bytes) "
          "VALUES ($1, 10, $2, $3, 100)",
          pqxx::params{id, generation, pqxx::binary_cast(kDigest)});
  tx.exec("UPDATE jobs SET progress_step = 10, progress_generation = $2 WHERE job_id = $1",
          pqxx::params{id, generation});
}

// Reclaim must count a checkpoint that is committing as it scans: it skips the
// locked row, then sees the progress (I12). With stall_limit 1, a missed
// checkpoint would end the job.
TEST_F(PgJobStoreTest, ReclaimSkipsACommittingCheckpointAndThenCountsItAsProgress) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId id = store.Submit({"train", 3, 1});
  const auto a = store.Acquire("w", seconds{30});
  {
    pqxx::connection conn{Dsn()};
    pqxx::work tx{conn};
    tx.exec("UPDATE jobs SET lease_until = now() - interval '1 second' WHERE job_id = $1",
            pqxx::params{id});
    tx.commit();
  }

  pqxx::connection conn{Dsn()};
  pqxx::work commit{conn};
  HoldCheckpointCommit(commit, id, a->generation);

  EXPECT_EQ(store.ReclaimExpired(), 0u);
  EXPECT_EQ(store.Get(id)->state, JobState::kRunning);

  commit.commit();
  EXPECT_EQ(store.ReclaimExpired(), 1u);
  EXPECT_EQ(store.Get(id)->state, JobState::kPending);
  EXPECT_EQ(store.Get(id)->stalled_attempts, 0);
  EXPECT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
}

// A Fail that waited behind a checkpoint commit must reset the counter.
TEST_F(PgJobStoreTest, FailWaitingBehindACheckpointCommitCountsItAsProgress) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId id = store.Submit({"train", 3, 2});
  const auto first = store.Acquire("w", seconds{30});
  ASSERT_EQ(store.Fail(id, first->generation, "boom", /*retryable=*/true),
            CommitStatus::kAccepted);
  ASSERT_EQ(store.Get(id)->stalled_attempts, 1);
  const auto a = store.Acquire("w", seconds{30});

  pqxx::connection conn{Dsn()};
  pqxx::work commit{conn};
  HoldCheckpointCommit(commit, id, a->generation);

  CommitStatus failed = CommitStatus::kNotFound;
  std::thread fail([&] { failed = store.Fail(id, a->generation, "boom", /*retryable=*/true); });

  pqxx::connection probe{Dsn()};
  bool waiting = false;
  for (int i = 0; i < 500 && !waiting; ++i) {
    pqxx::nontransaction q{probe};
    waiting = q.query_value<std::int64_t>(
                  "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                  "AND application_name = $1 AND wait_event_type = 'Lock'",
                  pqxx::params{schema_->application_name()}) > 0;
    if (!waiting) std::this_thread::sleep_for(std::chrono::milliseconds{10});
  }
  commit.commit();
  fail.join();
  ASSERT_TRUE(waiting) << "Fail never blocked on the job row";

  EXPECT_EQ(failed, CommitStatus::kAccepted);
  EXPECT_EQ(store.Get(id)->state, JobState::kPending);
  EXPECT_EQ(store.Get(id)->stalled_attempts, 0);
  EXPECT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
}

TEST_F(PgJobStoreTest, InvariantCheckerReportsFailedJobWithUnconfirmedExternalOperation) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId id = store.Submit({"a", 1});
  const auto a = store.Acquire("w", seconds{30});
  store.BeginExternal(id, a->generation, "charge-1", "req");
  {
    // Forge a terminal failure that ignored the intent.
    pqxx::connection conn{Dsn()};
    pqxx::work tx{conn};
    tx.exec("UPDATE jobs SET state = 'FAILED', error = 'x', worker_id = NULL, "
            "lease_until = NULL WHERE job_id = $1",
            pqxx::params{id});
    tx.exec("UPDATE job_attempts SET outcome = 'FAILED', finished_at = now() WHERE job_id = $1",
            pqxx::params{id});
    tx.commit();
  }

  EXPECT_EQ(InvariantViolations(Dsn()),
            std::vector<std::string>{"I5 failed job has unconfirmed external operation|job " +
                                     std::to_string(id) + "|operation charge-1 is STARTED"});
}

// A commit waits behind a BeginExternal in flight; the intent commits while the
// commit waits for the job row. It must be seen (I13).
TEST_F(PgJobStoreTest, CheckpointRacingBeginExternalIsOrdered) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId id = store.Submit({"charge", 1});
  const auto a = store.Acquire("w", seconds{30});

  pqxx::connection conn{Dsn()};
  pqxx::work begin{conn};
  // What BeginExternal does, held open.
  begin.exec(
      "SELECT 1 FROM jobs WHERE job_id = $1 AND generation = $2 AND state = 'RUNNING' FOR SHARE",
      pqxx::params{id, a->generation});
  begin.exec(
      "INSERT INTO operations (operation_id, kind, request, status, job_id, generation) "
      "VALUES ('charge-1', 'EXTERNAL', 'req', 'STARTED', $1, $2)",
      pqxx::params{id, a->generation});

  CommitStatus committed = CommitStatus::kNotFound;
  std::thread commit(
      [&] { committed = store.CommitCheckpoint(id, a->generation, 10, kDigest, 100); });

  pqxx::connection probe{Dsn()};
  bool waiting = false;
  for (int i = 0; i < 500 && !waiting; ++i) {
    pqxx::nontransaction q{probe};
    waiting = q.query_value<std::int64_t>(
                  "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                  "AND application_name = $1 AND wait_event_type = 'Lock'",
                  pqxx::params{schema_->application_name()}) > 0;
    if (!waiting) std::this_thread::sleep_for(std::chrono::milliseconds{10});
  }
  begin.commit();
  commit.join();
  ASSERT_TRUE(waiting) << "CommitCheckpoint never blocked on the job row";

  EXPECT_EQ(committed, CommitStatus::kConflict);
  EXPECT_FALSE(store.Get(id)->progress_step.has_value());
  EXPECT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
}

// The other order: BeginExternal starts, waits behind a commit, then records its
// intent. The checkpoint came first, so the checker must not report I13 even
// though BeginExternal's transaction is the older one.
TEST_F(PgJobStoreTest, BeginExternalWaitingBehindACommitIsOrderedAfterIt) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId id = store.Submit({"charge", 1});
  const auto a = store.Acquire("w", seconds{30});

  pqxx::connection conn{Dsn()};
  pqxx::work commit{conn};
  // What CommitCheckpoint does, held open before its insert.
  commit.exec(
      "SELECT 1 FROM jobs WHERE job_id = $1 AND generation = $2 AND state = 'RUNNING' FOR UPDATE",
      pqxx::params{id, a->generation});

  ExternalBegin begun;
  std::thread begin([&] { begun = store.BeginExternal(id, a->generation, "charge-1", "req"); });

  pqxx::connection probe{Dsn()};
  bool waiting = false;
  for (int i = 0; i < 500 && !waiting; ++i) {
    pqxx::nontransaction q{probe};
    waiting = q.query_value<std::int64_t>(
                  "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() "
                  "AND application_name = $1 AND wait_event_type = 'Lock'",
                  pqxx::params{schema_->application_name()}) > 0;
    if (!waiting) std::this_thread::sleep_for(std::chrono::milliseconds{10});
  }
  commit.exec(
      "INSERT INTO checkpoints (job_id, step, generation, digest, size_bytes) "
      "VALUES ($1, 10, $2, $3, 100)",
      pqxx::params{id, a->generation, pqxx::binary_cast(kDigest)});
  commit.exec("UPDATE jobs SET progress_step = 10, progress_generation = $2 WHERE job_id = $1",
              pqxx::params{id, a->generation});
  commit.commit();
  begin.join();
  ASSERT_TRUE(waiting) << "BeginExternal never blocked on the job row";

  EXPECT_EQ(begun.status, CommitStatus::kAccepted);
  EXPECT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
}

TEST_F(PgJobStoreTest, KeepsNewestTwo) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId id = store.Submit({"a", 3});
  const auto a = store.Acquire("w", seconds{30});
  for (const std::int64_t step : {10, 20, 30}) {
    ASSERT_EQ(store.CommitCheckpoint(id, a->generation, step, kDigest, 100),
              CommitStatus::kAccepted);
  }
  // A duplicate adds no row.
  ASSERT_EQ(store.CommitCheckpoint(id, a->generation, 30, kDigest, 100), CommitStatus::kAccepted);

  pqxx::connection conn{Dsn()};
  pqxx::read_transaction tx{conn};
  std::vector<std::int64_t> steps;
  for (const auto& [step] :
       tx.query<std::int64_t>("SELECT step FROM checkpoints ORDER BY step")) {
    steps.push_back(step);
  }
  EXPECT_EQ(steps, (std::vector<std::int64_t>{20, 30}));
}

// Jobs without progress pay no extra statement: acquiring one works even with
// no checkpoints table to read.
TEST_F(PgJobStoreTest, AcquireWithoutProgressDoesNotQueryCheckpoints) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  store.Submit({"a", 3});
  {
    pqxx::connection conn{Dsn()};
    pqxx::work tx{conn};
    tx.exec("DROP TABLE checkpoints");
    tx.commit();
  }
  EXPECT_TRUE(store.Acquire("w", seconds{30}).has_value());
}

TEST_F(PgJobStoreTest, MigrationFiveKeepsExistingRows) {
  {
    // A schema at version 4 holding a running job, as before the upgrade.
    pqxx::connection conn{Dsn()};
    pqxx::work tx{conn};
    tx.exec(
        "CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, "
        "applied_at TIMESTAMPTZ NOT NULL DEFAULT now())");
    for (const Migration& m : EmbeddedMigrations()) {
      if (m.version > 4) break;
      tx.exec(m.sql);
      tx.exec("INSERT INTO schema_migrations (version, name) VALUES ($1, $2)",
              pqxx::params{m.version, std::string(m.name)});
    }
    tx.exec(
        "INSERT INTO jobs (state, generation, attempts, max_attempts, payload, worker_id, "
        "lease_until) VALUES ('RUNNING', 1, 1, 3, 'old', 'w', now() + interval '1 minute')");
    tx.exec("INSERT INTO job_attempts (job_id, generation, worker_id) VALUES (1, 1, 'w')");
    tx.commit();
  }

  MigrateDatabase(Dsn());

  PgJobStore store{Dsn()};
  const auto job = store.Get(1);
  ASSERT_TRUE(job.has_value());
  EXPECT_EQ(job->payload, "old");
  EXPECT_EQ(job->state, JobState::kRunning);
  EXPECT_FALSE(job->progress_step.has_value());
  EXPECT_EQ(job->stall_limit, 3);
  EXPECT_EQ(job->stalled_attempts, 0);
  EXPECT_EQ(store.CommitCheckpoint(1, 1, 10, kDigest, 100), CommitStatus::kAccepted);
  EXPECT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
}

TEST_F(PgJobStoreTest, InvariantCheckerPassesAfterPruning) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId done = store.Submit({"done", 3});
  const JobId live = store.Submit({"live", 3});
  for (const JobId id : {done, live}) {
    const auto a = store.Acquire("w", seconds{30});
    ASSERT_EQ(a->job_id, id);
    ASSERT_EQ(store.CommitCheckpoint(id, a->generation, 10, kDigest, 100),
              CommitStatus::kAccepted);
  }
  ASSERT_EQ(store.Complete(done, 1, "ok"), CommitStatus::kAccepted);

  EXPECT_EQ(store.PruneTerminalCheckpoints(), 1u);

  EXPECT_EQ(store.ReferencedDigests(), (std::set<CheckpointDigest>{kDigest}));
  // The progress mark outlives the pruned rows.
  EXPECT_EQ(store.Get(done)->progress_step, 10);
  EXPECT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
}

TEST_F(PgJobStoreTest, InvariantCheckerReportsCheckpointViolations) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId future = store.Submit({"future-generation", 3});
  const JobId ahead = store.Submit({"step-above-mark", 3});
  const JobId crowded = store.Submit({"three-rows", 3});
  const JobId uncertain = store.Submit({"after-intent", 3});
  for (const JobId id : {future, ahead, crowded, uncertain}) {
    const auto a = store.Acquire("w", seconds{30});
    ASSERT_EQ(a->job_id, id);
    ASSERT_EQ(store.CommitCheckpoint(id, a->generation, 10, kDigest, 100),
              CommitStatus::kAccepted);
  }
  ASSERT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
  store.BeginExternal(uncertain, 1, "charge-1", "req");
  {
    // Forge what a broken store could produce.
    pqxx::connection conn{Dsn()};
    pqxx::work tx{conn};
    tx.exec("INSERT INTO job_attempts (job_id, generation, worker_id, finished_at, outcome) "
            "VALUES ($1, 2, 'ghost', now(), 'REQUEUED')",
            pqxx::params{future});
    tx.exec("UPDATE checkpoints SET generation = 2 WHERE job_id = $1", pqxx::params{future});
    tx.exec("UPDATE jobs SET progress_step = 9 WHERE job_id = $1", pqxx::params{ahead});
    tx.exec("INSERT INTO checkpoints (job_id, step, generation, digest, size_bytes) "
            "SELECT job_id, s, generation, digest, size_bytes FROM checkpoints, "
            "generate_series(8, 9) AS s WHERE job_id = $1",
            pqxx::params{crowded});
    tx.exec("INSERT INTO checkpoints (job_id, step, generation, digest, size_bytes) "
            "SELECT job_id, 5, generation, digest, size_bytes FROM checkpoints WHERE job_id = $1",
            pqxx::params{uncertain});
    tx.commit();
  }

  const auto violations = InvariantViolations(Dsn());
  const auto has = [&](const std::string& row) {
    return std::find(violations.begin(), violations.end(), row) != violations.end();
  };
  const auto job = [](JobId j) { return "|job " + std::to_string(j) + "|"; };
  EXPECT_TRUE(has("I9 checkpoint generation above job" + job(future) +
                  "step 10 has generation=2, job generation=1"));
  EXPECT_TRUE(has("I9 checkpoint step above progress" + job(ahead) + "step 10, progress_step=9"));
  EXPECT_TRUE(has("I9 more than two checkpoints" + job(crowded) + "3 rows"));
  EXPECT_TRUE(has("I13 checkpoint while external operation unresolved" + job(uncertain) +
                  "step 5 created after operation charge-1, still STARTED"));
}

TEST_F(PgJobStoreTest, InvariantCheckerReportsStallLimitViolations) {
  MigrateDatabase(Dsn());
  PgJobStore store{Dsn()};
  const JobId running = store.Submit({"running", 3, 1});
  const JobId pending = store.Submit({"pending", 3});
  ASSERT_EQ(store.Acquire("w", seconds{30})->job_id, running);
  const auto a = store.Acquire("w", seconds{30});
  ASSERT_EQ(a->job_id, pending);
  ASSERT_EQ(store.Fail(pending, a->generation, "boom", true), CommitStatus::kAccepted);
  ASSERT_EQ(InvariantViolations(Dsn()), std::vector<std::string>{});
  {
    // Forge what a store that re-queued past the limit would leave behind.
    pqxx::connection conn{Dsn()};
    pqxx::work tx{conn};
    tx.exec("UPDATE jobs SET stalled_attempts = 1 WHERE job_id = $1", pqxx::params{running});
    tx.exec("UPDATE jobs SET stall_limit = 1 WHERE job_id = $1", pqxx::params{pending});
    tx.commit();
  }

  EXPECT_EQ(InvariantViolations(Dsn()),
            (std::vector<std::string>{
                "I12 stall limit reached but job still runnable|job " + std::to_string(running) +
                    "|state=RUNNING stalled_attempts=1 limit=1",
                "I12 stall limit reached but job still runnable|job " + std::to_string(pending) +
                    "|state=PENDING stalled_attempts=1 limit=1"}));
}

}  // namespace
}  // namespace epochflow::testing
