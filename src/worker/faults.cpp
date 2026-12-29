#include "worker/faults.h"

#include "common/log.h"

#include <signal.h>

#include <cerrno>
#include <filesystem>
#include <format>
#include <memory>
#include <utility>

namespace epochflow {

FaultPoint::FaultPoint(std::string worker, std::string name, pid_t parent)
    : worker_(std::move(worker)), name_(std::move(name)), parent_(parent) {}

void FaultPoint::Fire(const Assignment& a, int signal) { Fire(a.job_id, a.generation, signal); }

void FaultPoint::Fire(JobId job, Generation generation, int signal) {
  Fire(std::format(" job={} generation={}", job, generation), signal);
}

void FaultPoint::Fire(const std::string& where, int signal) {
  if (fired_.exchange(true)) return;
  LogToStderr(std::format("worker={} fault={} firing{}", worker_, name_, where));
  if (parent_ > 0 && (signal == SIGSTOP || name_ == "worker-crash-after-effect")) {
    ::kill(parent_, signal);
  }
  ::raise(signal);
}

FaultWindow::FaultWindow(std::int64_t skip, std::int64_t count) : skip_(skip), count_(count) {}

bool FaultWindow::Next() {
  const std::int64_t n = seen_++;
  return n >= skip_ && n - skip_ < count_;
}

TaskHooks EffectFaultHooks(const std::string& fault, FaultPoint& point) {
  const auto at = [&](const char* name, int signal) -> std::function<void(const Assignment&)> {
    if (fault != name) return {};
    return [&point, signal](const Assignment& a) { point.Fire(a, signal); };
  };
  return {.before_effect = at("pause-before-effect", SIGSTOP),
          .after_effect = fault == "worker-crash-after-effect"
                              ? at("worker-crash-after-effect", SIGKILL)
                              : at("crash-after-effect", SIGKILL)};
}

blob::BlobStoreHooks PutFaultHooks(const std::string& fault, const std::string& worker,
                                   FaultWindow& window, FaultPoint& point) {
  using blob::PutStep;
  blob::BlobStoreHooks hooks;
  // Whether the save in progress is in the window.
  const auto hit = std::make_shared<std::atomic<bool>>(false);
  const auto count = [&window, hit, fault, worker] {
    *hit = window.Next();
    if (*hit) {
      LogToStderr(std::format("worker={} fault={} firing", worker, fault));
    }
    return hit->load();
  };
  if (fault == "crash-mid-put") {
    hooks.at_step = [&window, &point, hit](PutStep step) {
      if (step == PutStep::kTempCreated) *hit = window.Next();
      if (step == PutStep::kMidWrite && *hit) point.Fire(std::string(), SIGKILL);
    };
  } else if (fault == "disk-full") {
    hooks.at_step = [count](PutStep step) {
      if (step == PutStep::kTempCreated) count();
    };
    hooks.write_error = [hit] { return *hit ? ENOSPC : 0; };
  } else if (fault == "reserve-reached") {
    // Asked once per save, before anything is written.
    hooks.free_bytes = [count](const std::filesystem::path& dir) -> std::uint64_t {
      return count() ? 0 : std::filesystem::space(dir).available;
    };
  }
  return hooks;
}

CommitFaultHooks MakeCommitFaultHooks(const std::string& fault, FaultWindow& window,
                                      FaultPoint& point) {
  const auto at = [&](const char* name, int signal) -> CommitHook {
    if (fault != name) return {};
    return [&window, &point, signal](JobId job, Generation generation) {
      if (window.Next()) point.Fire(job, generation, signal);
    };
  };
  return {.before_commit = fault == "pause-before-commit" ? at("pause-before-commit", SIGSTOP)
                                                          : at("crash-before-commit", SIGKILL),
          .after_commit = at("crash-after-commit", SIGKILL)};
}

CommitFaultWorkSource::CommitFaultWorkSource(WorkSource& inner, CommitFaultHooks hooks)
    : inner_(inner), hooks_(std::move(hooks)) {}

std::optional<Assignment> CommitFaultWorkSource::Acquire(const WorkerId& worker) {
  return inner_.Acquire(worker);
}

CommitStatus CommitFaultWorkSource::Renew(JobId id, Generation generation) {
  return inner_.Renew(id, generation);
}

CommitStatus CommitFaultWorkSource::Complete(JobId id, Generation generation,
                                             const std::string& result) {
  return inner_.Complete(id, generation, result);
}

CommitStatus CommitFaultWorkSource::Fail(JobId id, Generation generation, const std::string& reason,
                                         bool retryable) {
  return inner_.Fail(id, generation, reason, retryable);
}

CommitStatus CommitFaultWorkSource::MarkUnknown(JobId id, Generation generation,
                                                const std::string& reason) {
  return inner_.MarkUnknown(id, generation, reason);
}

OperationOutcome CommitFaultWorkSource::ApplyLedger(JobId id, Generation generation,
                                                    const std::string& operation_id,
                                                    const LedgerEntry& entry) {
  return inner_.ApplyLedger(id, generation, operation_id, entry);
}

ExternalBegin CommitFaultWorkSource::BeginExternal(JobId id, Generation generation,
                                                   const std::string& operation_id,
                                                   const std::string& request) {
  return inner_.BeginExternal(id, generation, operation_id, request);
}

CommitStatus CommitFaultWorkSource::ConfirmExternal(const std::string& operation_id,
                                                    const std::string& request,
                                                    const std::string& confirmation) {
  return inner_.ConfirmExternal(operation_id, request, confirmation);
}

CheckpointStatus CommitFaultWorkSource::CommitCheckpoint(JobId id, Generation generation,
                                                         std::int64_t step,
                                                         const CheckpointDigest& digest,
                                                         std::int64_t size_bytes) {
  if (hooks_.before_commit) hooks_.before_commit(id, generation);
  const auto status = inner_.CommitCheckpoint(id, generation, step, digest, size_bytes);
  if (hooks_.after_commit && status == CheckpointStatus::kAccepted) {
    hooks_.after_commit(id, generation);
  }
  return status;
}

}  // namespace epochflow
