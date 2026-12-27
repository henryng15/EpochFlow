// epochflow-worker: acquires jobs from a coordinator and runs the demonstration
// tasks (src/worker/tasks.h): payment (idempotent ledger entry), external
// (charge through a provider without idempotency keys), train (checkpointed),
// or echo. --fault injects one failure at a chosen point, for the
// fault-injection tests and the benchmark.

#include "client/coordinator_client.h"
#include "common/flags.h"
#include "common/log.h"
#include "common/signals.h"
#include "worker/external_provider.h"
#include "worker/tasks.h"
#include "worker/worker.h"

#include <signal.h>
#include <stdlib.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <exception>
#include <filesystem>
#include <format>
#include <functional>
#include <iostream>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>

namespace {

constexpr const char* kUsage = R"(usage: epochflow-worker [flags]

  --coordinator=HOST:PORT     coordinator address (default 127.0.0.1:50051)
  --worker-id=ID              identity shown in job records (default HOST-PID)
  --work-ms=N                 simulated processing time per job, spent before
                              its side effect (default 0)
  --work-after-effect-ms=N    simulated processing after a side effect, before
                              reporting (default 0)
  --provider-log=PATH         file used as the simulated external provider
                              (required for task=external jobs)
  --fault=NAME                inject one failure, once per process:
                                crash-before-work    SIGKILL right after acquire
                                crash-after-effect   SIGKILL right after the side
                                                     effect, before recording or
                                                     reporting anything else
                                pause-before-effect  SIGSTOP before the side effect
                                pause-before-report  SIGSTOP before reporting
                                                     (resume with SIGCONT)
                                drop-report-ack      lose the first report's
                                                     acknowledgement
                                external-timeout     provider charges, then times out
                                lose-confirm         provider charges, but no
                                                     confirmation reaches the
                                                     coordinator
                              Checkpoint faults (require --blob-dir; the first
                              --fault-skip saves or commits are untouched):
                                crash-mid-put        SIGKILL with a blob partly
                                                     written (over 1 MiB only)
                                crash-before-commit  SIGKILL with the blob
                                                     durable, commit not sent
                                crash-after-commit   SIGKILL right after a commit
                                                     is accepted
                                pause-before-commit  SIGSTOP before sending a
                                                     commit (resume with SIGCONT)
                                disk-full            --fault-count saves fail
                                                     with ENOSPC
                                reserve-reached      --fault-count saves find no
                                                     free space
                                checkpoint-over-charge
                                                     lose-confirm, and try to
                                                     commit a checkpoint while
                                                     the charge is unresolved
  --fault-skip=N              saves (commits, for the *-commit faults) that
                              succeed before a checkpoint fault (default 0)
  --fault-count=N             length of the disk-full and reserve-reached
                              window, in saves (default 1)
  --blob-dir=PATH             artifact directory shared with the coordinator,
                              where task=train saves and loads checkpoints
                              (default none: nothing is saved, and a job that
                              has checkpoints fails). Checked at startup
  --blob-reserve-bytes=N      free space a checkpoint write must leave there
                              (default 1073741824)
  --log-steps                 log a line after every task=train step (used by the
                              benchmark harness)
  --artifact-failure-backoff-ms=N
                              pause after checkpoints could not be loaded,
                              before reporting it and again before the next
                              job (default 5000)
  --rpc-timeout-ms=N          deadline per RPC (default 5000)
  --idle-backoff-ms=N         wait when no job is available (default 200)
  --help

Stops on SIGINT or SIGTERM after the job in progress finishes and is reported.
Logs events to stderr.
)";

constexpr const char* kFaults[] = {"crash-before-work",   "crash-after-effect", "pause-before-effect",
                                   "pause-before-report", "drop-report-ack",    "external-timeout",
                                   "lose-confirm",        "checkpoint-over-charge"};
// Faults counted in saves or commits, see --fault-skip.
constexpr const char* kCheckpointFaults[] = {"crash-mid-put",      "crash-before-commit",
                                             "crash-after-commit", "pause-before-commit",
                                             "disk-full",          "reserve-reached"};

// Raises `signal` the first time Fire is called, after logging where, so tests
// can see the process reach the fault point. Later calls do nothing: each
// process injects its fault once.
//
// raise() targets the calling thread, so it stops (or dies) before raise()
// returns. kill(getpid(), ...) would not do: the kernel may deliver a
// process-directed signal to another thread, and this thread could run on
// into the side effect before the whole process stops.
class FaultPoint {
 public:
  FaultPoint(std::string worker, std::string name) : worker_(std::move(worker)), name_(std::move(name)) {}

  void Fire(const epochflow::Assignment& a, int signal) { Fire(a.job_id, a.generation, signal); }

  void Fire(epochflow::JobId job, epochflow::Generation generation, int signal) {
    Fire(std::format(" job={} generation={}", job, generation), signal);
  }

  void Fire(const std::string& where, int signal) {
    if (fired_.exchange(true)) return;
    epochflow::LogToStderr(std::format("worker={} fault={} firing{}", worker_, name_, where));
    ::raise(signal);
  }

 private:
  std::string worker_;
  std::string name_;
  std::atomic<bool> fired_{false};
};

// The calls of one kind that a checkpoint fault applies to: after `skip`
// calls, the next `count`. Thread-safe.
class FaultWindow {
 public:
  FaultWindow(std::int64_t skip, std::int64_t count) : skip_(skip), count_(count) {}

  // Counts one call; true if it is inside the window.
  bool Next() {
    const std::int64_t n = seen_++;
    return n >= skip_ && n - skip_ < count_;
  }

 private:
  std::int64_t skip_;
  std::int64_t count_;
  std::atomic<std::int64_t> seen_{0};
};

// Injects message loss between the worker and the coordinator:
//   kFirstReportAck: the coordinator applies the first successful Complete,
//                    but its acknowledgement is lost; the worker retries.
//   kEveryConfirm:   no ConfirmExternalOperation ever reaches the coordinator,
//                    as if each one timed out.
class LossyWorkSource final : public epochflow::WorkSource {
 public:
  enum class Loss { kNone, kFirstReportAck, kEveryConfirm };
  using CommitHook = std::function<void(epochflow::JobId, epochflow::Generation)>;

  LossyWorkSource(epochflow::WorkSource& inner, Loss loss) : inner_(inner), loss_(loss) {}

  // Fault points around CommitCheckpoint; after_commit runs only when accepted.
  CommitHook before_commit;
  CommitHook after_commit;
  // Runs at the first lost confirmation, with the assignment whose intent it
  // was. Single-threaded, like the handler that calls Begin and Confirm.
  CommitHook on_lost_confirm;
  std::optional<epochflow::Assignment> Acquire(const epochflow::WorkerId& w) override {
    return inner_.Acquire(w);
  }
  epochflow::CommitStatus Renew(epochflow::JobId id, epochflow::Generation g) override {
    return inner_.Renew(id, g);
  }
  epochflow::CommitStatus Complete(epochflow::JobId id, epochflow::Generation g,
                                   const std::string& r) override {
    const auto status = inner_.Complete(id, g, r);
    if (loss_ == Loss::kFirstReportAck && status == epochflow::CommitStatus::kAccepted &&
        !dropped_.exchange(true)) {
      epochflow::LogToStderr(std::format("fault=drop-report-ack firing job={} generation={}", id, g));
      throw std::runtime_error("acknowledgement lost (injected)");
    }
    return status;
  }
  epochflow::CommitStatus Fail(epochflow::JobId id, epochflow::Generation g, const std::string& r,
                               bool retry) override {
    return inner_.Fail(id, g, r, retry);
  }
  epochflow::CommitStatus MarkUnknown(epochflow::JobId id, epochflow::Generation g,
                                      const std::string& r) override {
    return inner_.MarkUnknown(id, g, r);
  }
  epochflow::OperationOutcome ApplyLedger(epochflow::JobId id, epochflow::Generation g,
                                          const std::string& op,
                                          const epochflow::LedgerEntry& e) override {
    return inner_.ApplyLedger(id, g, op, e);
  }
  epochflow::ExternalBegin BeginExternal(epochflow::JobId id, epochflow::Generation g,
                                         const std::string& op, const std::string& req) override {
    external_job_ = id;
    external_generation_ = g;
    return inner_.BeginExternal(id, g, op, req);
  }
  epochflow::CommitStatus ConfirmExternal(const std::string& op, const std::string& req,
                                          const std::string& conf) override {
    if (loss_ == Loss::kEveryConfirm) {
      if (!dropped_.exchange(true)) {
        epochflow::LogToStderr(std::format("fault=lose-confirm firing operation={}", op));
        if (on_lost_confirm) on_lost_confirm(external_job_, external_generation_);
      }
      throw std::runtime_error("confirmation lost (injected)");
    }
    return inner_.ConfirmExternal(op, req, conf);
  }
  epochflow::CheckpointStatus CommitCheckpoint(epochflow::JobId id, epochflow::Generation g,
                                               std::int64_t step,
                                               const epochflow::CheckpointDigest& digest,
                                               std::int64_t size) override {
    if (before_commit) before_commit(id, g);
    const auto status = inner_.CommitCheckpoint(id, g, step, digest, size);
    if (after_commit && status == epochflow::CheckpointStatus::kAccepted) after_commit(id, g);
    return status;
  }

 private:
  epochflow::WorkSource& inner_;
  Loss loss_;
  std::atomic<bool> dropped_{false};
  epochflow::JobId external_job_{};
  epochflow::Generation external_generation_{};
};

// Fails or interrupts Put according to `fault`, through the store's test seam.
// `window` counts saves; it and `point` must outlive the store.
epochflow::blob::BlobStoreHooks PutFaultHooks(const std::string& fault, const std::string& worker,
                                              FaultWindow& window, FaultPoint& point) {
  using epochflow::blob::PutStep;
  epochflow::blob::BlobStoreHooks hooks;
  // Whether the save in progress is in the window.
  const auto hit = std::make_shared<std::atomic<bool>>(false);
  const auto count = [&window, hit, fault, worker] {
    *hit = window.Next();
    if (*hit) {
      epochflow::LogToStderr(std::format("worker={} fault={} firing", worker, fault));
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

// Throws unless `dir` is an initialized artifact directory in whose tmp/ a file
// can be created and removed. The store identity is not checked.
void CheckBlobDir(const std::filesystem::path& dir,
                  const epochflow::blob::BlobStoreOptions& options) {
  const auto opened = epochflow::blob::FsBlobStore::Open(dir, std::nullopt, options);
  if (!opened.ok()) throw std::runtime_error("--blob-dir: " + opened.error);
  std::string probe = (dir / "tmp" / "check-XXXXXX").string();
  const int fd = ::mkstemp(probe.data());
  if (fd < 0 || ::close(fd) != 0 || ::unlink(probe.c_str()) != 0) {
    throw std::runtime_error(std::format("--blob-dir: cannot create and remove {}: {}", probe,
                                         std::generic_category().message(errno)));
  }
}

std::string DefaultWorkerId() {
  char host[256] = {};
  if (gethostname(host, sizeof(host) - 1) != 0) return std::format("worker-{}", getpid());
  return std::format("{}-{}", host, getpid());
}

}  // namespace

int main(int argc, char** argv) {
  using namespace epochflow;
  BlockTerminationSignals();
  try {
    const Flags flags(argc, argv,
                      {"coordinator", "worker-id", "work-ms", "rpc-timeout-ms", "idle-backoff-ms",
                       "provider-log", "fault", "work-after-effect-ms", "blob-dir",
                       "blob-reserve-bytes", "artifact-failure-backoff-ms", "fault-skip", "fault-count",
                       "log-steps", "help"});
    if (flags.Has("help") || !flags.positional().empty()) {
      std::cout << kUsage;
      return flags.Has("help") ? 0 : 2;
    }
    const auto work = std::chrono::milliseconds{flags.GetInt("work-ms", 0)};
    if (work.count() < 0) throw std::invalid_argument("--work-ms must be >= 0");

    const std::string fault = flags.GetString("fault", "");
    const bool checkpoint_fault =
        std::ranges::find(kCheckpointFaults, fault) != std::end(kCheckpointFaults);
    if (!fault.empty() && !checkpoint_fault &&
        std::ranges::find(kFaults, fault) == std::end(kFaults)) {
      throw std::invalid_argument("unknown --fault " + fault);
    }
    // These would otherwise never fire.
    if ((checkpoint_fault || fault == "checkpoint-over-charge") && !flags.Has("blob-dir")) {
      throw std::invalid_argument("--fault=" + fault + " needs --blob-dir");
    }
    const std::int64_t fault_skip = flags.GetInt("fault-skip", 0);
    const std::int64_t fault_count = flags.GetInt("fault-count", 1);
    if (fault_skip < 0 || fault_count < 1) {
      throw std::invalid_argument("--fault-skip must be >= 0 and --fault-count >= 1");
    }
    const std::string worker_id = flags.GetString("worker-id", DefaultWorkerId());

    ClientOptions client_options;
    client_options.rpc_timeout = Duration{flags.GetInt("rpc-timeout-ms", 5000)};
    CoordinatorClient client(flags.GetString("coordinator", "127.0.0.1:50051"), client_options);
    using Loss = LossyWorkSource::Loss;
    LossyWorkSource lossy(client, fault == "drop-report-ack" ? Loss::kFirstReportAck
                                  : fault == "lose-confirm" || fault == "checkpoint-over-charge"
                                      ? Loss::kEveryConfirm
                                      : Loss::kNone);
    WorkSource& source = lossy;

    std::unique_ptr<FileProvider> provider;
    if (flags.Has("provider-log")) {
      provider = std::make_unique<FileProvider>(flags.GetString("provider-log", ""),
                                                fault == "external-timeout");
    }

    FaultPoint fault_point(worker_id, fault);
    const auto at = [&](const char* name, int signal) -> std::function<void(const Assignment&)> {
      if (fault != name) return {};
      return [&fault_point, signal](const Assignment& a) { fault_point.Fire(a, signal); };
    };

    TaskOptions task_options;
    task_options.work = work;
    task_options.work_after_effect =
        std::chrono::milliseconds{flags.GetInt("work-after-effect-ms", 0)};
    if (task_options.work_after_effect.count() < 0) {
      throw std::invalid_argument("--work-after-effect-ms must be >= 0");
    }
    task_options.provider = provider.get();
    if (flags.Has("blob-dir")) {
      task_options.checkpoints.blob_dir = flags.GetString("blob-dir", "");
    }
    const std::int64_t reserve = flags.GetInt(
        "blob-reserve-bytes", static_cast<std::int64_t>(blob::kDefaultReserveBytes));
    if (reserve < 0) throw std::invalid_argument("--blob-reserve-bytes must be >= 0");
    task_options.checkpoints.store.reserve_bytes = static_cast<std::uint64_t>(reserve);
    const auto backoff =
        std::chrono::milliseconds{flags.GetInt("artifact-failure-backoff-ms", 5000)};
    if (backoff.count() < 0) {
      throw std::invalid_argument("--artifact-failure-backoff-ms must be >= 0");
    }
    task_options.checkpoints.load_failure_backoff = backoff;
    if (const auto& dir = task_options.checkpoints.blob_dir) {
      if (dir->empty()) throw std::invalid_argument("--blob-dir must not be empty");
      CheckBlobDir(*dir, task_options.checkpoints.store);
    }
    task_options.checkpoints.log_steps = flags.Has("log-steps");
    task_options.checkpoints.log = [&worker_id](std::string_view line) {
      LogToStderr(std::format("worker={} {}", worker_id, line));
    };
    FaultWindow window(fault_skip, fault_count);
    // Not for CheckBlobDir above, which saves nothing.
    task_options.checkpoints.store.hooks = PutFaultHooks(fault, worker_id, window, fault_point);
    const auto at_commit = [&](const char* name, int signal) -> LossyWorkSource::CommitHook {
      if (fault != name) return {};
      return [&window, &fault_point, signal](JobId job, Generation generation) {
        if (window.Next()) fault_point.Fire(job, generation, signal);
      };
    };
    lossy.before_commit = fault == "pause-before-commit"
                              ? at_commit("pause-before-commit", SIGSTOP)
                              : at_commit("crash-before-commit", SIGKILL);
    lossy.after_commit = at_commit("crash-after-commit", SIGKILL);
    if (fault == "checkpoint-over-charge") {
      // A charge task saves no checkpoint of its own, so make the attempt here.
      lossy.on_lost_confirm = [&](JobId job, Generation generation) {
        const auto opened = blob::FsBlobStore::Open(*task_options.checkpoints.blob_dir,
                                                    std::nullopt, task_options.checkpoints.store);
        if (!opened.ok()) throw std::runtime_error(opened.error);
        const std::string_view text = "checkpoint over an unresolved charge";
        const blob::PutResult put =
            opened.store->Put(std::as_bytes(std::span(text.data(), text.size())));
        if (!put.ok()) throw std::runtime_error(put.error);
        const CheckpointStatus status = client.CommitCheckpoint(
            job, generation, 1, put.digest, static_cast<std::int64_t>(put.size));
        LogToStderr(std::format(
            "worker={} fault={} firing job={} generation={} checkpoint={}", worker_id, fault, job,
            generation,
            status == CheckpointStatus::kConflict   ? "conflict"
            : status == CheckpointStatus::kAccepted ? "accepted"
                                                    : "not-accepted"));
      };
    }
    task_options.hooks.before_effect = at("pause-before-effect", SIGSTOP);
    task_options.hooks.after_effect = at("crash-after-effect", SIGKILL);

    WorkerOptions options;
    options.idle_backoff = Duration{flags.GetInt("idle-backoff-ms", 200)};
    options.log = LogToStderr;
    options.after_acquire = at("crash-before-work", SIGKILL);
    options.before_report = at("pause-before-report", SIGSTOP);
    // A checkpoint commit is retried like a result report.
    task_options.checkpoints.commit_attempts = options.report_attempts;
    task_options.checkpoints.commit_backoff = options.report_backoff;
    Worker worker(source, MakeTaskHandler(source, task_options), worker_id, options);

    std::jthread thread([&](std::stop_token stop) { worker.Run(stop); });
    LogToStderr(std::format("worker={} started{}", worker.id(),
                            fault.empty() ? "" : " fault=" + fault));
    const int signal = WaitForTerminationSignal();
    LogToStderr(std::format("worker={} signal {} received; finishing current job", worker.id(),
                            signal));
    thread.request_stop();
    thread.join();
    return 0;
  } catch (const std::invalid_argument& e) {
    std::cerr << "error: " << e.what() << "\n\n" << kUsage;
    return 2;
  } catch (const std::exception& e) {
    std::cerr << "error: " << e.what() << '\n';
    return 1;
  }
}
