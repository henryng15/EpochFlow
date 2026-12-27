#pragma once

#include "blob/fs_blob_store.h"
#include "common/log.h"
#include "coordinator/artifact_access.h"
#include "store/pg_artifact_lock.h"

#include <filesystem>
#include <memory>
#include <optional>
#include <string>

namespace epochflow {

// The artifact directory a coordinator owns. Keep it alive for as long as the
// coordinator that uses access() serves.
struct CoordinatorArtifacts {
  std::unique_ptr<PgArtifactLock> lock;  // null without a database
  std::unique_ptr<blob::FsBlobStore> blobs;

  ArtifactAccess access() const;
};

// Startup of a coordinator with --blob-dir. With `dsn`, takes the artifact lock
// of its schema; without, the identity is random per call, so the directory
// must be new. Then initializes the directory `root` for that identity (it must
// exist) and opens it. Throws std::runtime_error if the lock is taken, the
// directory belongs to another store, or it cannot be used.
CoordinatorArtifacts OpenCoordinatorArtifacts(const std::optional<std::string>& dsn,
                                              const std::filesystem::path& root, LogFn log = {});

}  // namespace epochflow
