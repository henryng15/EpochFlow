#include "coordinator/gc_gate.h"

#include <cerrno>
#include <ctime>
#include <system_error>

namespace epochflow {
namespace {

void Check(int error, const char* what) {
  if (error != 0) throw std::system_error(error, std::generic_category(), what);
}

}  // namespace

GcGate::GcGate() {
  pthread_rwlockattr_t attributes;
  Check(pthread_rwlockattr_init(&attributes), "pthread_rwlockattr_init");
  // The only glibc kind that really makes new readers wait for a waiting writer.
  int error = pthread_rwlockattr_setkind_np(&attributes,
                                            PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
  if (error == 0) error = pthread_rwlock_init(&lock_, &attributes);
  pthread_rwlockattr_destroy(&attributes);
  Check(error, "pthread_rwlock_init");
}

GcGate::~GcGate() { pthread_rwlock_destroy(&lock_); }

void GcGate::lock_shared() { Check(pthread_rwlock_rdlock(&lock_), "pthread_rwlock_rdlock"); }

bool GcGate::try_lock_for(std::chrono::milliseconds timeout) {
  timespec deadline{};
  clock_gettime(CLOCK_REALTIME, &deadline);
  const auto seconds = std::chrono::duration_cast<std::chrono::seconds>(timeout);
  deadline.tv_sec += seconds.count();
  deadline.tv_nsec += std::chrono::nanoseconds(timeout - seconds).count();
  if (deadline.tv_nsec >= 1'000'000'000) {
    ++deadline.tv_sec;
    deadline.tv_nsec -= 1'000'000'000;
  }
  const int error = pthread_rwlock_timedwrlock(&lock_, &deadline);
  if (error == ETIMEDOUT) return false;
  Check(error, "pthread_rwlock_timedwrlock");
  return true;
}

void GcGate::unlock() { pthread_rwlock_unlock(&lock_); }

}  // namespace epochflow
