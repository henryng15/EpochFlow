#include "store/pg_job_store.h"

#include "store/migrations.h"

#include <pqxx/pqxx>

#include <chrono>
#include <cstring>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace epochflow {
namespace {

// Timestamps cross the boundary as integer microseconds since the Unix epoch,
// computed by the database, so no time-zone or text parsing is involved.
constexpr std::string_view kJobColumns =
    "job_id, state, generation, worker_id, "
    "(extract(epoch FROM lease_until) * 1000000)::bigint AS lease_until_us, "
    "attempts, max_attempts, payload, result, error, progress_step, progress_generation, "
    "coalesce(stall_limit, max_attempts) AS stall_limit, stalled_attempts";

// Claims the oldest PENDING job. SKIP LOCKED makes concurrent claimers pick
// different rows instead of queueing on the same one; the outer UPDATE
// re-checks the state under the row lock.
constexpr std::string_view kAcquireSql = R"sql(
WITH next AS (
  SELECT job_id FROM jobs
  WHERE state = 'PENDING'
  ORDER BY job_id
  LIMIT 1
  FOR UPDATE SKIP LOCKED
)
UPDATE jobs AS j
SET state = 'RUNNING',
    generation = j.generation + 1,
    attempts = j.attempts + 1,
    worker_id = $1,
    lease_until = now() + $2::bigint * interval '1 millisecond',
    updated_at = now()
FROM next
WHERE j.job_id = next.job_id AND j.state = 'PENDING'
RETURNING j.job_id, j.generation, j.payload,
          (extract(epoch FROM j.lease_until) * 1000000)::bigint, j.attempts, j.progress_step
)sql";

// The job's kept checkpoints, newest first; run only for a job with progress.
constexpr std::string_view kCheckpointRefsSql =
    "SELECT step, generation, digest, size_bytes FROM checkpoints WHERE job_id = $1 "
    "ORDER BY step DESC LIMIT 2";

// Fencing predicate shared by renew, complete, and fail: $1 job, $2 generation.
#define EPOCHFLOW_CURRENT_ASSIGNMENT "job_id = $1 AND generation = $2 AND state = 'RUNNING'"

constexpr std::string_view kRenewSql =
    "UPDATE jobs SET lease_until = now() + $3::bigint * interval '1 millisecond', "
    "updated_at = now() WHERE " EPOCHFLOW_CURRENT_ASSIGNMENT
    " RETURNING (extract(epoch FROM lease_until) * 1000000)::bigint";

constexpr std::string_view kCompleteSql =
    "UPDATE jobs SET state = 'COMPLETED', result = $3, worker_id = NULL, lease_until = NULL, "
    "updated_at = now() WHERE " EPOCHFLOW_CURRENT_ASSIGNMENT;

// Terminal failure and invariant I5 (Fail and ReclaimExpired). A job that owns a
// STARTED external operation must end UNKNOWN, never FAILED. BeginExternal
// inserts that row while holding FOR SHARE on the job row, so a single UPDATE
// that tests for it is not enough: if it waits for that lock, READ COMMITTED
// re-reads only the job row, the operations subquery keeps the statement's older
// snapshot, and the just-committed intent is missed. Both paths therefore run two
// statements in one transaction:
//   1. lock the job rows FOR UPDATE (Fail waits out a BeginExternal in flight;
//      reclaim skips such a row until a later pass);
//   2. decide and update in a new statement, whose snapshot is taken with the
//      locks held: every racing intent is either committed and visible, or its
//      BeginExternal still waits for the lock and is then fenced off.

// Fail, step 1: $1 job, $2 generation.
constexpr std::string_view kLockAssignmentSql =
    "SELECT 1 FROM jobs WHERE " EPOCHFLOW_CURRENT_ASSIGNMENT " FOR UPDATE";

// Job-only reconciliation must not resolve a job whose external intent is
// still unresolved; that goes through ReconcileExternal (ADR 0006).
#define EPOCHFLOW_NO_UNRESOLVED_EXTERNAL                                   \
  "NOT EXISTS (SELECT 1 FROM operations WHERE operations.job_id = jobs.job_id " \
  "AND kind = 'EXTERNAL' AND status = 'STARTED')"

constexpr std::string_view kNoUnresolvedExternal = EPOCHFLOW_NO_UNRESOLVED_EXTERNAL;

// Appended to the error of a job parked because of such an intent.
constexpr std::string_view kUnconfirmedSuffix =
    "; external operation unconfirmed, outcome unknown: reconcile against the provider";

// Stall accounting (I12, ADR 0009), for Fail and ReclaimExpired: an attempt that
// ends resets the counter if its generation raised the progress mark, and
// otherwise (also with no checkpoint at all, NULL) adds one. In one UPDATE
// every SET expression sees the old row, so the state and error expressions
// repeat this instead of reading the new column.
#define EPOCHFLOW_NEW_STALLED                              \
  "(CASE WHEN progress_generation IS NOT DISTINCT FROM generation " \
  "THEN 0 ELSE stalled_attempts + 1 END)"

// Both limits still allow another attempt.
#define EPOCHFLOW_MAY_REQUEUE                \
  "(attempts < max_attempts AND " EPOCHFLOW_NEW_STALLED \
  " < coalesce(stall_limit, max_attempts))"

// Fail, step 2: RUNNING -> PENDING (retryable, both limits allow it), else
// UNKNOWN (unresolved intent) or FAILED. The error says when the stall limit,
// not max_attempts, ended a retryable failure. $1 job, $2 generation,
// $3 reason, $4 retryable, $5 suffix, $6 stall note.
constexpr std::string_view kFailSql =
    "UPDATE jobs SET state = CASE "
    "WHEN $4 AND " EPOCHFLOW_MAY_REQUEUE " THEN 'PENDING' "
    "WHEN " EPOCHFLOW_NO_UNRESOLVED_EXTERNAL " THEN 'FAILED' "
    "ELSE 'UNKNOWN' END, "
    "error = CASE "
    "WHEN $4 AND " EPOCHFLOW_MAY_REQUEUE " THEN $3::text "
    "ELSE $3::text "
    "|| CASE WHEN $4 AND attempts < max_attempts "
    "THEN $6::text || " EPOCHFLOW_NEW_STALLED "::text ELSE '' END "
    "|| CASE WHEN " EPOCHFLOW_NO_UNRESOLVED_EXTERNAL " THEN '' ELSE $5::text END END, "
    "stalled_attempts = " EPOCHFLOW_NEW_STALLED ", "
    "worker_id = NULL, lease_until = NULL, updated_at = now() "
    "WHERE " EPOCHFLOW_CURRENT_ASSIGNMENT " RETURNING state";

// Reclaim, step 1. Strictly past deadlines, matching the in-memory store (a
// lease is still valid at its exact deadline). SKIP LOCKED: a job whose row is
// in use (an effect, a report, or an intent being recorded) is left for the
// next reclaim pass instead of making this pass, and every other expired job,
// wait behind it.
constexpr std::string_view kLockExpiredSql =
    "SELECT job_id FROM jobs WHERE state = 'RUNNING' AND lease_until < now() "
    "FOR UPDATE SKIP LOCKED";

// Reclaim, step 2, on the rows locked above ($1 ids, $2 suffix, $3 stall note):
// RUNNING ->
// PENDING (both limits allow it), else UNKNOWN (unresolved intent) or FAILED; the open
// attempt closes as LEASE_EXPIRED, or UNKNOWN for a parked job.
constexpr std::string_view kReclaimSql =
    "WITH reclaimed AS ("
    "UPDATE jobs SET state = CASE "
    "WHEN " EPOCHFLOW_MAY_REQUEUE " THEN 'PENDING' "
    "WHEN " EPOCHFLOW_NO_UNRESOLVED_EXTERNAL " THEN 'FAILED' "
    "ELSE 'UNKNOWN' END, "
    "error = CASE "
    "WHEN " EPOCHFLOW_MAY_REQUEUE " THEN 'lease expired' "
    "ELSE 'lease expired' "
    "|| CASE WHEN attempts < max_attempts "
    "THEN $3::text || " EPOCHFLOW_NEW_STALLED "::text ELSE '; no attempts left' END "
    "|| CASE WHEN " EPOCHFLOW_NO_UNRESOLVED_EXTERNAL " THEN '' ELSE $2::text END END, "
    "stalled_attempts = " EPOCHFLOW_NEW_STALLED ", "
    "worker_id = NULL, lease_until = NULL, updated_at = now() "
    "WHERE job_id = ANY($1::bigint[]) AND state = 'RUNNING' "
    "RETURNING job_id, generation, state"
    "), closed AS ("
    "UPDATE job_attempts a SET "
    "outcome = CASE WHEN r.state = 'UNKNOWN' THEN 'UNKNOWN' ELSE 'LEASE_EXPIRED' END, "
    "finished_at = now() "
    "FROM reclaimed r WHERE a.job_id = r.job_id AND a.generation = r.generation"
    ") SELECT count(*) FROM reclaimed";

// CommitCheckpoint (I9, I13; ADR 0008). Like Fail, it locks the job row first
// (kLockAssignmentSql) and decides in later statements, so an intent committed
// by a BeginExternal it waited for is visible. All take $1 job.

// The exact checkpoint already stored: $2 step, $3 generation, $4 digest, $5 size.
constexpr std::string_view kSameCheckpointSql =
    "SELECT 1 FROM checkpoints WHERE job_id = $1 AND step = $2 AND generation = $3 "
    "AND digest = $4 AND size_bytes = $5";

constexpr std::string_view kUnconfirmedExternalSql =
    "SELECT 1 FROM operations WHERE job_id = $1 AND kind = 'EXTERNAL' AND status = 'STARTED'";

constexpr std::string_view kNewestCheckpointSql =
    "SELECT step, generation FROM checkpoints WHERE job_id = $1 ORDER BY step DESC LIMIT 1";

// Keeps the newest two rows.
constexpr std::string_view kPruneCheckpointsSql =
    "DELETE FROM checkpoints WHERE job_id = $1 AND step NOT IN "
    "(SELECT step FROM checkpoints WHERE job_id = $1 ORDER BY step DESC LIMIT 2)";

// The mark only rises: $2 step, $3 generation.
constexpr std::string_view kRaiseProgressSql =
    "UPDATE jobs SET progress_step = $2, progress_generation = $3, updated_at = now() "
    "WHERE job_id = $1 AND (progress_step IS NULL OR progress_step < $2)";

// One statement, no job lock: terminal states are final (I7), so a job seen as
// terminal can gain no row afterwards.
constexpr std::string_view kPruneTerminalSql =
    "DELETE FROM checkpoints c USING jobs j "
    "WHERE c.job_id = j.job_id AND j.state IN ('COMPLETED', 'FAILED')";

constexpr std::string_view kReferencedDigestsSql = "SELECT DISTINCT digest FROM checkpoints";

#undef EPOCHFLOW_MAY_REQUEUE
#undef EPOCHFLOW_NEW_STALLED
#undef EPOCHFLOW_NO_UNRESOLVED_EXTERNAL
#undef EPOCHFLOW_CURRENT_ASSIGNMENT

TimePoint FromMicros(std::int64_t us) { return TimePoint{std::chrono::microseconds{us}}; }

std::string ToString(const pqxx::bytes& b) {
  return std::string(reinterpret_cast<const char*>(b.data()), b.size());
}

CheckpointDigest ToDigest(const pqxx::field_ref& f) {
  CheckpointDigest digest{};
  const auto bytes = f.as<pqxx::bytes>();  // 32 bytes by CHECK
  std::memcpy(digest.data(), bytes.data(), digest.size());
  return digest;
}

JobState ParseState(std::string_view s) {
  if (s == "PENDING") return JobState::kPending;
  if (s == "RUNNING") return JobState::kRunning;
  if (s == "COMPLETED") return JobState::kCompleted;
  if (s == "FAILED") return JobState::kFailed;
  if (s == "UNKNOWN") return JobState::kUnknown;
  throw std::logic_error("unexpected job state in database: " + std::string(s));
}

JobRecord ToRecord(const pqxx::row_ref& r) {
  JobRecord job;
  job.id = r["job_id"].as<JobId>();
  job.state = ParseState(r["state"].view());
  job.generation = r["generation"].as<Generation>();
  if (!r["worker_id"].is_null()) job.worker_id = r["worker_id"].as<std::string>();
  if (!r["lease_until_us"].is_null()) job.lease_until = FromMicros(r["lease_until_us"].as<std::int64_t>());
  job.attempts = r["attempts"].as<int>();
  job.max_attempts = r["max_attempts"].as<int>();
  job.stall_limit = r["stall_limit"].as<int>();
  job.stalled_attempts = r["stalled_attempts"].as<int>();
  job.payload = ToString(r["payload"].as<pqxx::bytes>());
  if (!r["result"].is_null()) job.result = ToString(r["result"].as<pqxx::bytes>());
  if (!r["error"].is_null()) job.error = r["error"].as<std::string>();
  if (!r["progress_step"].is_null()) job.progress_step = r["progress_step"].as<std::int64_t>();
  if (!r["progress_generation"].is_null()) {
    job.progress_generation = r["progress_generation"].as<Generation>();
  }
  return job;
}

void ValidateLease(Duration lease) {
  if (lease <= Duration::zero()) throw std::invalid_argument("lease must be positive");
}

// Explains why a fenced UPDATE matched no row. A finished job is immutable, so
// this follow-up read cannot race with a change that would alter the answer.
// `outcome_column` is "result" (complete) or "error" (fail); `final_state` is
// the state that request would have produced.
CommitStatus ClassifyRejected(pqxx::work& tx, JobId id, Generation generation,
                              std::string_view final_state, std::string_view outcome_column,
                              const std::string& outcome,
                              const std::optional<std::string>& also = std::nullopt) {
  const pqxx::result rows = tx.exec(
      "SELECT state, generation, " + std::string(outcome_column) + " FROM jobs WHERE job_id = $1",
      pqxx::params{id});
  if (rows.empty()) return CommitStatus::kNotFound;
  const pqxx::row_ref r = rows[0];
  if (r[0].view() != final_state || r[1].as<Generation>() != generation) {
    return CommitStatus::kStale;
  }
  const std::string stored =
      outcome_column == "result" ? ToString(r[2].as<pqxx::bytes>()) : r[2].as<std::string>();
  const bool same = stored == outcome || stored == also;
  return same ? CommitStatus::kAccepted : CommitStatus::kConflict;
}

// What a job ended by the stall limit, with attempts left, added to its error;
// empty otherwise (the same rule as kFailSql). Stable once the job is terminal.
std::string StallNote(pqxx::work& tx, JobId id) {
  const pqxx::result rows = tx.exec(
      "SELECT stalled_attempts FROM jobs WHERE job_id = $1 AND attempts < max_attempts "
      "AND stalled_attempts >= coalesce(stall_limit, max_attempts)",
      pqxx::params{id});
  if (rows.empty()) return {};
  return std::string(kStallLimitNote) + rows[0][0].as<std::string>();
}

// Closes the attempt row of an assignment with `outcome`, in the caller's
// transaction (see sql/migrations/0003_job_attempts.sql).
void FinishAttempt(pqxx::work& tx, JobId id, Generation generation, std::string_view outcome) {
  tx.exec("UPDATE job_attempts SET outcome = $3, finished_at = now() "
          "WHERE job_id = $1 AND generation = $2",
          pqxx::params{id, generation, std::string(outcome)});
}

// Locks the job row in share mode if `id` is RUNNING with `generation`, which
// blocks Fail, reassignment, and completion of the job until the caller's
// transaction ends, and makes reclaim skip the row until a later pass. That
// makes "fencing check, then effect" atomic.
CommitStatus LockCurrentAssignment(pqxx::work& tx, JobId id, Generation generation) {
  const pqxx::result locked = tx.exec(
      "SELECT 1 FROM jobs WHERE job_id = $1 AND generation = $2 AND state = 'RUNNING' "
      "FOR SHARE",
      pqxx::params{id, generation});
  if (!locked.empty()) return CommitStatus::kAccepted;
  const bool exists = !tx.exec("SELECT 1 FROM jobs WHERE job_id = $1", pqxx::params{id}).empty();
  return exists ? CommitStatus::kStale : CommitStatus::kNotFound;
}

}  // namespace

PgJobStore::PgJobStore(const std::string& dsn, PgStoreOptions options)
    : pool_(dsn, options.pool_size) {
  auto conn = pool_.Acquire();  // throws pqxx::broken_connection if unreachable
  int version = 0;
  try {
    pqxx::work tx{*conn};
    version = tx.query_value<int>("SELECT coalesce(max(version), 0) FROM schema_migrations");
  } catch (const pqxx::sql_error&) {
    version = 0;  // schema_migrations missing
  }
  if (version != LatestMigrationVersion()) {
    throw std::runtime_error("database schema is at version " + std::to_string(version) +
                             ", expected " + std::to_string(LatestMigrationVersion()) +
                             "; run migrations first");
  }
}

JobId PgJobStore::Submit(const JobSpec& spec) {
  if (spec.max_attempts < 1) throw std::invalid_argument("max_attempts must be >= 1");
  if (spec.stall_limit < 0) throw std::invalid_argument("stall_limit must be >= 0");
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  const auto id = tx.query_value<JobId>(
      "INSERT INTO jobs (max_attempts, payload, stall_limit) "
      "VALUES ($1, $2, nullif($3::integer, 0)) RETURNING job_id",
      pqxx::params{spec.max_attempts, pqxx::binary_cast(spec.payload), spec.stall_limit});
  tx.commit();
  return id;
}

std::optional<JobRecord> PgJobStore::Get(JobId id) const {
  auto conn = pool_.Acquire();
  pqxx::read_transaction tx{*conn};
  const pqxx::result rows = tx.exec(
      "SELECT " + std::string(kJobColumns) + " FROM jobs WHERE job_id = $1", pqxx::params{id});
  if (rows.empty()) return std::nullopt;
  return ToRecord(rows[0]);
}

std::optional<Assignment> PgJobStore::Acquire(const WorkerId& worker, Duration lease) {
  ValidateLease(lease);
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  const pqxx::result rows = tx.exec(kAcquireSql, pqxx::params{worker, lease.count()});
  if (rows.empty()) return std::nullopt;
  const pqxx::row_ref r = rows[0];
  tx.exec("INSERT INTO job_attempts (job_id, generation, worker_id) VALUES ($1, $2, $3)",
          pqxx::params{r[0].as<JobId>(), r[1].as<Generation>(), worker});
  Assignment assignment{r[0].as<JobId>(), r[1].as<Generation>(), ToString(r[2].as<pqxx::bytes>()),
                        FromMicros(r[3].as<std::int64_t>()), lease, r[4].as<int>()};
  if (!r[5].is_null()) {
    // The claim still holds the job row, so no commit can interleave.
    for (const pqxx::row_ref c : tx.exec(kCheckpointRefsSql, pqxx::params{assignment.job_id})) {
      assignment.checkpoints.push_back(
          {c[0].as<std::int64_t>(), c[1].as<Generation>(), ToDigest(c[2]),
           c[3].as<std::int64_t>()});
    }
  }
  tx.commit();
  return assignment;
}

RenewResult PgJobStore::Renew(JobId id, Generation generation, Duration lease) {
  ValidateLease(lease);
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  const pqxx::result rows = tx.exec(kRenewSql, pqxx::params{id, generation, lease.count()});
  if (!rows.empty()) {
    tx.commit();
    return {CommitStatus::kAccepted, FromMicros(rows[0][0].as<std::int64_t>())};
  }
  const bool exists = !tx.exec("SELECT 1 FROM jobs WHERE job_id = $1", pqxx::params{id}).empty();
  tx.commit();
  return {exists ? CommitStatus::kStale : CommitStatus::kNotFound, {}};
}

CommitStatus PgJobStore::Complete(JobId id, Generation generation, const std::string& result) {
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  const pqxx::result updated =
      tx.exec(kCompleteSql, pqxx::params{id, generation, pqxx::binary_cast(result)});
  CommitStatus status = CommitStatus::kAccepted;
  if (updated.affected_rows() == 1) {
    FinishAttempt(tx, id, generation, "COMPLETED");
  } else {
    status = ClassifyRejected(tx, id, generation, "COMPLETED", "result", result);
  }
  tx.commit();
  return status;
}

CommitStatus PgJobStore::Fail(JobId id, Generation generation, const std::string& reason,
                              bool retryable) {
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  CommitStatus status = CommitStatus::kAccepted;
  // Two statements on purpose: see the comment above kLockAssignmentSql.
  if (!tx.exec(kLockAssignmentSql, pqxx::params{id, generation}).empty()) {
    const pqxx::result updated = tx.exec(
        kFailSql, pqxx::params{id, generation, reason, retryable, kUnconfirmedSuffix,
                               kStallLimitNote});
    const std::string_view state = updated[0][0].view();
    FinishAttempt(tx, id, generation, state == "PENDING" ? "REQUEUED" : state);
  } else {
    // A non-retryable failure never carries the note, so both forms match.
    const std::string noted = reason + StallNote(tx, id);
    status = ClassifyRejected(tx, id, generation, "FAILED", "error", reason, noted);
    if (status == CommitStatus::kStale) {
      // A duplicate of the failure that parked the job UNKNOWN.
      const std::string suffix{kUnconfirmedSuffix};
      status = ClassifyRejected(tx, id, generation, "UNKNOWN", "error", reason + suffix,
                                noted + suffix);
    }
  }
  tx.commit();
  return status;
}

OperationOutcome PgJobStore::ApplyLedger(JobId id, Generation generation,
                                         const std::string& operation_id,
                                         const LedgerEntry& entry) {
  if (operation_id.empty()) throw std::invalid_argument("operation_id is required");
  if (entry.account.empty()) throw std::invalid_argument("account is required");
  const std::string request = entry.account + "\n" + std::to_string(entry.amount_cents);

  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  if (const CommitStatus s = LockCurrentAssignment(tx, id, generation);
      s != CommitStatus::kAccepted) {
    return {s, {}, false};  // rolled back; nothing was written
  }
  // A concurrent insert of the same id makes this wait for the other
  // transaction; if it commits, this inserts nothing and the read below sees
  // its row.
  const bool created =
      !tx.exec(
             "INSERT INTO operations (operation_id, kind, request, status, job_id, generation) "
             "VALUES ($1, 'LEDGER', $2, 'APPLIED', $3, $4) "
             "ON CONFLICT (operation_id) DO NOTHING RETURNING 1",
             pqxx::params{operation_id, request, id, generation})
          .empty();
  if (created) {
    const auto entry_id = tx.query_value<std::int64_t>(
        "INSERT INTO ledger_entries (operation_id, account, amount_cents, job_id, generation) "
        "VALUES ($1, $2, $3, $4, $5) RETURNING entry_id",
        pqxx::params{operation_id, entry.account, entry.amount_cents, id, generation});
    tx.commit();
    return {CommitStatus::kAccepted, std::to_string(entry_id), false};
  }
  const pqxx::result existing = tx.exec(
      "SELECT o.kind, o.request, l.entry_id FROM operations o "
      "LEFT JOIN ledger_entries l USING (operation_id) WHERE o.operation_id = $1",
      pqxx::params{operation_id});
  tx.commit();
  const pqxx::row_ref r = existing[0];
  if (r[0].view() != "LEDGER" || r[1].view() != request) return {CommitStatus::kConflict, {}, false};
  return {CommitStatus::kAccepted, std::to_string(r[2].as<std::int64_t>()), true};
}

ExternalBegin PgJobStore::BeginExternal(JobId id, Generation generation,
                                        const std::string& operation_id,
                                        const std::string& request) {
  if (operation_id.empty()) throw std::invalid_argument("operation_id is required");
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  if (const CommitStatus s = LockCurrentAssignment(tx, id, generation);
      s != CommitStatus::kAccepted) {
    return {s, ExternalState::kStart, {}};
  }
  // Stamped with clock_timestamp(), under the job-row lock, not the column
  // default now(): a BeginExternal that waited behind a CommitCheckpoint began
  // its transaction before that checkpoint was written (checker, I13).
  const bool created =
      !tx.exec(
             "INSERT INTO operations (operation_id, kind, request, status, job_id, generation, "
             "created_at, updated_at) "
             "VALUES ($1, 'EXTERNAL', $2, 'STARTED', $3, $4, clock_timestamp(), clock_timestamp()) "
             "ON CONFLICT (operation_id) DO NOTHING RETURNING 1",
             pqxx::params{operation_id, request, id, generation})
          .empty();
  if (created) {
    tx.commit();
    return {CommitStatus::kAccepted, ExternalState::kStart, {}};
  }
  const pqxx::result existing = tx.exec(
      "SELECT kind, request, status, job_id, generation, result FROM operations "
      "WHERE operation_id = $1",
      pqxx::params{operation_id});
  tx.commit();
  const pqxx::row_ref r = existing[0];
  if (r[0].view() != "EXTERNAL" || r[1].view() != request) {
    return {CommitStatus::kConflict, ExternalState::kStart, {}};
  }
  if (r[2].view() == "CONFIRMED") {
    return {CommitStatus::kAccepted, ExternalState::kConfirmed, r[5].as<std::string>()};
  }
  if (r[2].view() == "FAILED") {
    return {CommitStatus::kAccepted, ExternalState::kFailed, r[5].as<std::string>()};
  }
  const bool same_attempt = r[3].as<JobId>() == id && r[4].as<Generation>() == generation;
  return {CommitStatus::kAccepted, same_attempt ? ExternalState::kStart : ExternalState::kInDoubt,
          {}};
}

CommitStatus PgJobStore::ConfirmExternal(const std::string& operation_id,
                                         const std::string& request,
                                         const std::string& confirmation) {
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  const pqxx::result updated = tx.exec(
      "UPDATE operations SET status = 'CONFIRMED', result = $3, updated_at = now() "
      "WHERE operation_id = $1 AND kind = 'EXTERNAL' AND request = $2 AND status = 'STARTED'",
      pqxx::params{operation_id, request, confirmation});
  CommitStatus status = CommitStatus::kAccepted;
  if (updated.affected_rows() == 0) {
    const pqxx::result existing = tx.exec(
        "SELECT kind, request, status, result FROM operations WHERE operation_id = $1",
        pqxx::params{operation_id});
    if (existing.empty()) {
      status = CommitStatus::kNotFound;
    } else {
      const pqxx::row_ref r = existing[0];
      const bool same = r[0].view() == "EXTERNAL" && r[1].view() == request &&
                        r[2].view() == "CONFIRMED" && r[3].view() == confirmation;
      status = same ? CommitStatus::kAccepted : CommitStatus::kConflict;
    }
  }
  tx.commit();
  return status;
}

CommitStatus PgJobStore::MarkUnknown(JobId id, Generation generation, const std::string& reason) {
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  const pqxx::result updated = tx.exec(
      "UPDATE jobs SET state = 'UNKNOWN', error = $3, worker_id = NULL, lease_until = NULL, "
      "updated_at = now() WHERE job_id = $1 AND generation = $2 AND state = 'RUNNING'",
      pqxx::params{id, generation, reason});
  CommitStatus status = CommitStatus::kAccepted;
  if (updated.affected_rows() == 1) {
    FinishAttempt(tx, id, generation, "UNKNOWN");
  } else {
    status = ClassifyRejected(tx, id, generation, "UNKNOWN", "error", reason);
  }
  tx.commit();
  return status;
}

CommitStatus PgJobStore::Reconcile(JobId id, JobState outcome, const std::string& detail) {
  if (outcome != JobState::kCompleted && outcome != JobState::kFailed) {
    throw std::invalid_argument("reconcile outcome must be COMPLETED or FAILED");
  }
  const bool completed = outcome == JobState::kCompleted;
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  const pqxx::result updated =
      completed ? tx.exec("UPDATE jobs SET state = 'COMPLETED', result = $2, updated_at = now() "
                          "WHERE job_id = $1 AND state = 'UNKNOWN' AND " +
                              std::string{kNoUnresolvedExternal},
                          pqxx::params{id, pqxx::binary_cast(detail)})
                : tx.exec("UPDATE jobs SET state = 'FAILED', error = $2, updated_at = now() "
                          "WHERE job_id = $1 AND state = 'UNKNOWN' AND " +
                              std::string{kNoUnresolvedExternal},
                          pqxx::params{id, detail});
  CommitStatus status = CommitStatus::kAccepted;
  if (updated.affected_rows() == 0) {
    const pqxx::result rows =
        tx.exec("SELECT state, result, error FROM jobs WHERE job_id = $1", pqxx::params{id});
    if (rows.empty()) {
      status = CommitStatus::kNotFound;
    } else {
      // Repeating the decision that resolved the job is idempotent.
      const pqxx::row_ref r = rows[0];
      const bool same =
          completed ? r[0].view() == "COMPLETED" && ToString(r[1].as<pqxx::bytes>()) == detail
                    : r[0].view() == "FAILED" && !r[2].is_null() && r[2].view() == detail;
      status = same ? CommitStatus::kAccepted : CommitStatus::kStale;
    }
  }
  tx.commit();
  return status;
}

CommitStatus PgJobStore::ReconcileExternal(JobId id, const std::string& operation_id,
                                           JobState outcome, const std::string& evidence) {
  if (operation_id.empty()) throw std::invalid_argument("operation_id is required");
  if (outcome != JobState::kCompleted && outcome != JobState::kFailed) {
    throw std::invalid_argument("reconcile outcome must be COMPLETED or FAILED");
  }
  const bool completed = outcome == JobState::kCompleted;
  const std::string_view resolved = completed ? "CONFIRMED" : "FAILED";
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  // Lock the job, then the operation (the only path that holds both, so the
  // order cannot deadlock). Both rows are decided and updated in this one
  // transaction: a failure anywhere rolls both back (ADR 0006).
  const pqxx::result job = tx.exec(
      "SELECT state, result, error FROM jobs WHERE job_id = $1 FOR UPDATE", pqxx::params{id});
  if (job.empty()) return CommitStatus::kNotFound;
  const pqxx::result op = tx.exec(
      "SELECT kind, job_id, status, result FROM operations WHERE operation_id = $1 FOR UPDATE",
      pqxx::params{operation_id});
  if (op.empty()) return CommitStatus::kNotFound;
  const pqxx::row_ref j = job[0];
  const pqxx::row_ref o = op[0];
  if (o[0].view() != "EXTERNAL" || o[1].as<JobId>() != id) return CommitStatus::kConflict;
  const bool op_has_evidence = o[2].view() == resolved && !o[3].is_null() && o[3].view() == evidence;

  if (j[0].view() != "UNKNOWN") {
    // Repeating the decision that resolved the pair is idempotent.
    const bool job_same =
        completed ? j[0].view() == "COMPLETED" && ToString(j[1].as<pqxx::bytes>()) == evidence
                  : j[0].view() == "FAILED" && !j[2].is_null() && j[2].view() == evidence;
    return job_same && op_has_evidence ? CommitStatus::kAccepted : CommitStatus::kStale;
  }
  if (o[2].view() == "STARTED") {
    tx.exec("UPDATE operations SET status = $2, result = $3, reconciled_at = now(), "
            "updated_at = now() WHERE operation_id = $1",
            pqxx::params{operation_id, resolved, evidence});
  } else if (completed && op_has_evidence) {
    // A confirmation landed after the job became UNKNOWN; the operator agrees.
    tx.exec("UPDATE operations SET reconciled_at = now(), updated_at = now() "
            "WHERE operation_id = $1",
            pqxx::params{operation_id});
  } else {
    return CommitStatus::kConflict;  // contradicts what is already recorded
  }
  if (completed) {
    tx.exec("UPDATE jobs SET state = 'COMPLETED', result = $2, updated_at = now() "
            "WHERE job_id = $1",
            pqxx::params{id, pqxx::binary_cast(evidence)});
  } else {
    tx.exec("UPDATE jobs SET state = 'FAILED', error = $2, updated_at = now() WHERE job_id = $1",
            pqxx::params{id, evidence});
  }
  tx.commit();
  return CommitStatus::kAccepted;
}

CommitStatus PgJobStore::CommitCheckpoint(JobId id, Generation generation, std::int64_t step,
                                          const CheckpointDigest& digest,
                                          std::int64_t size_bytes) {
  if (step < 1) throw std::invalid_argument("step must be >= 1");
  if (size_bytes < 1) throw std::invalid_argument("size_bytes must be >= 1");
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  // Early returns roll back: nothing has been written on those paths.
  if (tx.exec(kLockAssignmentSql, pqxx::params{id, generation}).empty()) {
    const bool exists = !tx.exec("SELECT 1 FROM jobs WHERE job_id = $1", pqxx::params{id}).empty();
    return exists ? CommitStatus::kStale : CommitStatus::kNotFound;
  }
  // Separate statements after the lock, in this order (see above).
  const auto bytes = pqxx::binary_cast(digest);
  if (!tx.exec(kSameCheckpointSql, pqxx::params{id, step, generation, bytes, size_bytes}).empty()) {
    return CommitStatus::kAccepted;
  }
  if (!tx.exec(kUnconfirmedExternalSql, pqxx::params{id}).empty()) return CommitStatus::kConflict;
  if (const pqxx::result newest = tx.exec(kNewestCheckpointSql, pqxx::params{id});
      !newest.empty() && newest[0][1].as<Generation>() == generation &&
      step <= newest[0][0].as<std::int64_t>()) {
    return CommitStatus::kConflict;
  }
  tx.exec("DELETE FROM checkpoints WHERE job_id = $1 AND step >= $2", pqxx::params{id, step});
  tx.exec("INSERT INTO checkpoints (job_id, step, generation, digest, size_bytes) "
          "VALUES ($1, $2, $3, $4, $5)",
          pqxx::params{id, step, generation, bytes, size_bytes});
  tx.exec(kPruneCheckpointsSql, pqxx::params{id});
  tx.exec(kRaiseProgressSql, pqxx::params{id, step, generation});
  tx.commit();
  return CommitStatus::kAccepted;
}

std::size_t PgJobStore::PruneTerminalCheckpoints() {
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  const auto removed = tx.exec(kPruneTerminalSql).affected_rows();
  tx.commit();
  return static_cast<std::size_t>(removed);
}

std::set<CheckpointDigest> PgJobStore::ReferencedDigests() const {
  auto conn = pool_.Acquire();
  pqxx::read_transaction tx{*conn};
  // The collector holds the gate meanwhile, and commits wait for it.
  tx.exec("SET LOCAL statement_timeout = '5s'");
  std::set<CheckpointDigest> digests;
  for (const pqxx::row_ref r : tx.exec(kReferencedDigestsSql)) {
    digests.insert(ToDigest(r[0]));
  }
  return digests;
}

std::size_t PgJobStore::ReclaimExpired() {
  auto conn = pool_.Acquire();
  pqxx::work tx{*conn};
  // Two statements on purpose: see the comment above kLockAssignmentSql.
  std::vector<JobId> expired;
  for (const auto& [id] : tx.query<JobId>(kLockExpiredSql)) expired.push_back(id);
  if (expired.empty()) return 0;
  const auto reclaimed = tx.query_value<std::int64_t>(
      kReclaimSql, pqxx::params{expired, kUnconfirmedSuffix, kStallLimitNote});
  tx.commit();
  return static_cast<std::size_t>(reclaimed);
}

}  // namespace epochflow
