#pragma once

#include "blob/fs_blob_store.h"

#include <cstdint>
#include <functional>
#include <optional>

namespace epochflow {

// The coordinator's artifact directory, as CommitCheckpoint uses it.
struct ArtifactAccess {
  // Unset (the default): CommitCheckpoint answers UNIMPLEMENTED. Must outlive
  // the coordinator.
  const blob::FsBlobStore* blobs = nullptr;
  // Asked before every commit; false makes it UNAVAILABLE (the artifact lock is
  // not held). Called concurrently from RPC threads. Empty: always held.
  std::function<bool()> lock_held;
  // For garbage collection: the number of the lock session if the lock is held
  // now, else nullopt. Two equal answers mean the lock was held by one session
  // throughout. Empty: lock_held decides (and empty too: always held).
  std::function<std::optional<std::uint64_t>()> lock_session;
};

}  // namespace epochflow
