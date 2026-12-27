#include "store/pg_artifact_lock.h"

#include <format>
#include <stdexcept>
#include <utility>

namespace epochflow {

PgArtifactLock::PgArtifactLock(std::string dsn, LogFn log)
    : dsn_(std::move(dsn)), log_(std::move(log)) {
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
  auto conn = std::make_unique<pqxx::connection>(dsn_);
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

bool PgArtifactLock::EnsureHeld() {
  const std::lock_guard guard(mu_);
  try {
    if (conn_) {
      // The session, and so the lock, is alive if it still answers.
      pqxx::nontransaction tx{*conn_};
      tx.exec("SELECT 1");
      return true;
    }
    Session session = TryLock();
    // Another identity means the DSN now reaches another database, whose
    // checkpoints are not the ones in this directory.
    if (!session.conn || session.identity != identity_) return false;
    conn_ = std::move(session.conn);
    if (log_) log_("artifact lock taken again");
    return true;
  } catch (const std::exception& e) {
    if (conn_ && log_) {
      log_(std::format("artifact lock session lost; commits are suspended: {}", e.what()));
    }
    conn_.reset();
    return false;
  }
}

}  // namespace epochflow
