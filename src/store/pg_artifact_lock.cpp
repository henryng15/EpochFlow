#include "store/pg_artifact_lock.h"

#include <format>
#include <stdexcept>
#include <thread>
#include <utility>

namespace epochflow {

namespace {

// Seconds, except tcp_user_timeout (milliseconds). Documented in
// docs/operations.md. Later settings win in libpq, so these override the DSN's.
constexpr const char* kLockConnectionLimits[] = {
    "connect_timeout=5",       "keepalives=1",       "keepalives_idle=5",
    "keepalives_interval=2",   "keepalives_count=3", "tcp_user_timeout=10000",
};

// Not std::timed_mutex: its try_lock_for is pthread_mutex_clocklock, which GCC
// 13's ThreadSanitizer does not see (docs/testing.md), and neither is the wait
// of std::condition_variable::wait_for.
std::unique_lock<std::mutex> LockWithin(std::mutex& mu, std::chrono::milliseconds wait) {
  const auto deadline = std::chrono::steady_clock::now() + wait;
  std::unique_lock lock(mu, std::try_to_lock);
  while (!lock && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds{1});
    (void)lock.try_lock();
  }
  return lock;
}

}  // namespace

std::string LockConnectionString(const std::string& dsn) {
  const bool uri = dsn.starts_with("postgresql://") || dsn.starts_with("postgres://");
  std::string out = dsn;
  char separator = !uri ? ' ' : dsn.find('?') == std::string::npos ? '?' : '&';
  for (const char* limit : kLockConnectionLimits) {
    out += separator;
    out += limit;
    if (uri) separator = '&';
  }
  return out;
}

PgArtifactLock::PgArtifactLock(std::string dsn, LogFn log, PgArtifactLockHooks hooks)
    : dsn_(std::move(dsn)), log_(std::move(log)), hooks_(std::move(hooks)) {
  Session session = TryLock();
  if (!session.conn) {
    throw std::runtime_error(std::format(
        "cannot take the artifact lock (PostgreSQL advisory lock class {}) for this schema: "
        "another coordinator with --blob-dir holds it",
        kArtifactLockClass));
  }
  conn_ = std::move(session.conn);
  identity_ = std::move(session.identity);
}

PgArtifactLock::Session PgArtifactLock::TryLock() const {
  auto conn = std::make_unique<pqxx::connection>(LockConnectionString(dsn_));
  pqxx::nontransaction tx{*conn};
  const bool granted = tx.exec("SELECT pg_try_advisory_lock($1, hashtext(current_schema()))",
                               pqxx::params{kArtifactLockClass})
                           .one_row()[0]
                           .as<bool>();
  if (!granted) return {};
  const auto row = tx.exec(
                         "SELECT system_identifier::text, current_database(), current_schema() "
                         "FROM pg_control_system()")
                       .one_row();
  std::string identity =
      std::format("system_identifier={} database={} schema={}", row[0].as<std::string>(),
                  row[1].as<std::string>(), row[2].as<std::string>());
  tx.commit();
  return {std::move(conn), std::move(identity)};
}

std::optional<std::uint64_t> PgArtifactLock::HeldSession() {
  // A round trip that hangs must not queue every later commit behind it.
  const std::unique_lock guard = LockWithin(mu_, kLockWait);
  if (!guard) return std::nullopt;
  try {
    if (conn_) {
      if (hooks_.before_ping) hooks_.before_ping();
      // The session, and so the lock, is alive if it still answers.
      pqxx::nontransaction tx{*conn_};
      tx.exec("SELECT 1");
      return session_;
    }
    Session session = TryLock();
    // Another identity means the DSN now reaches another database, whose
    // checkpoints are not the ones in this directory.
    if (!session.conn || session.identity != identity_) return std::nullopt;
    conn_ = std::move(session.conn);
    ++session_;
    if (log_) log_("artifact lock taken again");
    return session_;
  } catch (const std::exception& e) {
    if (conn_ && log_) {
      log_(std::format("artifact lock session lost; commits are suspended: {}", e.what()));
    }
    conn_.reset();
    return std::nullopt;
  }
}

}  // namespace epochflow
