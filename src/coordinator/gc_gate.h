#pragma once

#include <pthread.h>

#include <chrono>

namespace epochflow {

// The gate between checkpoint commits (shared) and blob garbage collection
// (exclusive), I11. A reader/writer lock that prefers the writer:
// std::shared_mutex on glibc prefers readers, so a steady stream of commits
// would keep the collector out for good. Here a waiting collector makes new
// commits wait, so it gets the gate once the commits in flight are done, and
// its wait is bounded so that one hung commit cannot stall all the others.
//
// Meets SharedLockable. Not recursive: a thread must not take it twice.
class GcGate {
 public:
  GcGate();
  ~GcGate();
  GcGate(const GcGate&) = delete;
  GcGate& operator=(const GcGate&) = delete;

  void lock_shared();
  void unlock_shared() { unlock(); }

  // Exclusive. False if it was not granted within `timeout`; readers that
  // queued behind this call then proceed. Measured on CLOCK_REALTIME, because
  // ThreadSanitizer does not see the monotonic variant, so a clock step shifts
  // the bound.
  bool try_lock_for(std::chrono::milliseconds timeout);
  void unlock();

 private:
  pthread_rwlock_t lock_;
};

}  // namespace epochflow
