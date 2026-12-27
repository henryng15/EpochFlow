#pragma once

#include "common/log.h"

#include <pqxx/pqxx>

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

namespace epochflow {

// First key of the advisory lock that makes one coordinator the owner of a
// schema's artifact directory; the second is hashtext(current_schema()). The
// migration lock uses another class.
inline constexpr int kArtifactLockClass = 0x45464C41;  // "EFLA"

// `dsn` (key=value or URI form) with the settings of the lock connection
// appended, which override any in `dsn`: a connect timeout and TCP keepalive
// and unacknowledged-data limits, so that a dead network ends a round trip.
std::string LockConnectionString(const std::string& dsn);

// How long EnsureHeld waits for another call's round trip before answering
// false. Below the workers' default RPC timeout.
inline constexpr std::chrono::seconds kLockWait{3};

// Fault-injection seam for tests; production leaves it empty.
struct PgArtifactLockHooks {
  // Called by EnsureHeld, holding its mutex, before it pings the session.
  std::function<void()> before_ping;
};

// The session advisory lock of the coordinator that owns the artifact directory
// (I11), and the identity of the store that directory belongs to. The lock
// lives on its own connection, outside the store's pool, and ends with it.
//
// A lost session is noticed by the next EnsureHeld, which reports it; the call
// after that reconnects and tries the lock again. There is no background
// thread.
//
// Thread-safe.
class PgArtifactLock {
 public:
  // Connects and takes the lock. Throws std::runtime_error if another session
  // holds it, and pqxx exceptions if the database is unreachable.
  explicit PgArtifactLock(std::string dsn, LogFn log = {}, PgArtifactLockHooks hooks = {});

  // What the marker of this schema's artifact directory holds: the database
  // cluster's system_identifier, the database name, and the schema name.
  const std::string& identity() const { return identity_; }

  // True if the lock is held now, checked with a round trip to the database, so
  // one call may wait for another, for at most kLockWait. False, without
  // throwing, if that wait ran out, the session was just found lost, the database is unreachable, another session holds the
  // lock, or the database now has a different identity.
  bool EnsureHeld() { return HeldSession().has_value(); }

  // EnsureHeld, but answers the number of the session that holds the lock. A
  // lock taken again has a new number.
  std::optional<std::uint64_t> HeldSession();

 private:
  struct Session {
    std::unique_ptr<pqxx::connection> conn;  // null unless the lock was granted
    std::string identity;
  };
  Session TryLock() const;

  const std::string dsn_;
  const LogFn log_;
  const PgArtifactLockHooks hooks_;
  std::string identity_;
  std::mutex mu_;
  std::uint64_t session_ = 0;  // guarded by mu_
  std::unique_ptr<pqxx::connection> conn_;  // guarded by mu_; null once lost
};

}  // namespace epochflow
