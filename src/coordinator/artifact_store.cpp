#include "coordinator/artifact_store.h"

#include <format>
#include <random>
#include <stdexcept>
#include <utility>

namespace epochflow {
namespace {

// Without a database nothing outlives the process, so no later or concurrent
// process may share the directory.
std::string ProcessIdentity() {
  std::random_device random;
  return std::format("memory={:08x}{:08x}{:08x}{:08x}", random(), random(), random(), random());
}

}  // namespace

ArtifactAccess CoordinatorArtifacts::access() const {
  ArtifactAccess access;
  access.blobs = blobs.get();
  if (lock) {
    access.lock_held = [held = lock.get()] { return held->EnsureHeld(); };
    access.lock_session = [held = lock.get()] { return held->HeldSession(); };
  }
  return access;
}

CoordinatorArtifacts OpenCoordinatorArtifacts(const std::optional<std::string>& dsn,
                                              const std::filesystem::path& root, LogFn log) {
  CoordinatorArtifacts artifacts;
  // The lock first: Initialize requires a single caller.
  if (dsn) artifacts.lock = std::make_unique<PgArtifactLock>(*dsn, std::move(log));
  const std::string identity = artifacts.lock ? artifacts.lock->identity() : ProcessIdentity();

  if (const blob::BlobResult r = blob::FsBlobStore::Initialize(root, identity); !r.ok()) {
    throw std::runtime_error("cannot initialize the artifact directory: " + r.error);
  }
  blob::OpenResult opened = blob::FsBlobStore::Open(root, identity);
  if (!opened.ok()) {
    throw std::runtime_error("cannot open the artifact directory: " + opened.error);
  }
  artifacts.blobs = std::move(opened.store);
  return artifacts;
}

}  // namespace epochflow
