#pragma once

#include "blob/fs_blob_store.h"

#include <functional>

namespace epochflow {

// The coordinator's artifact directory, as CommitCheckpoint uses it.
struct ArtifactAccess {
  // Unset (the default): CommitCheckpoint answers UNIMPLEMENTED. Must outlive
  // the coordinator.
  const blob::FsBlobStore* blobs = nullptr;
  // Asked before every commit; false makes it UNAVAILABLE (the artifact lock is
  // not held). Called concurrently from RPC threads. Empty: always held.
  std::function<bool()> lock_held;
};

}  // namespace epochflow
