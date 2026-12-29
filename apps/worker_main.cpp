// epochflow-worker: acquires jobs from a coordinator and runs the demonstration
// tasks (src/worker/tasks.h): payment (idempotent ledger entry), external
// (charge through a provider without idempotency keys), train (checkpointed),
// or echo, in this process or, with --isolation=process, one epochflow-task
// process per job (src/worker/supervisor.h). --fault injects one failure at a chosen point, for the
// fault-injection tests and the benchmark.

#include "client/coordinator_client.h"
#include "common/flags.h"
#include "common/log.h"
#include "common/signals.h"
#include "worker/external_provider.h"
#include "worker/faults.h"
#include "worker/supervisor.h"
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
#include <limits>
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
  --isolation=thread|process  where tasks run: in this process (default), or one
                              epochflow-task process per job
  --task-binary=PATH          task executable (default: epochflow-task next to
                              this binary)
  --task-kill-grace-ms=N      SIGTERM (or a result) to SIGKILL of a task
                              (default 1000)
  --task-reap-timeout-ms=N    exit if a killed task is not reaped in N ms
                              (default 60000)
  --task-timeout-ms=N         cancel a task still running N ms after it was
                              given its job (default 0: no timeout)
  --task-memory-mb=N          address-space limit of a task in MiB (RLIMIT_AS),
                              at least 256 (default 0: no limit)
                              The --task-* flags need --isolation=process
  --work-ms=N                 simulated processing time per job, spent before
                              its side effect (default 0)
  --work-after-effect-ms=N    simulated processing after a side effect, before
                              reporting (default 0)
  --provider-log=PATH         file used as the simulated external provider
                              (required for task=external jobs)
  --fault=NAME                inject one failure, once per process. With
                              --isolation=process a fault around a task's side
                              effect, save or commit acts in the first task:
                                crash-before-work    SIGKILL right after acquire
                                crash-after-effect   SIGKILL right after the side
                                                     effect, before recording or
                                                     reporting anything else
                                worker-crash-after-effect
                                                     the task SIGKILLs its worker
                                                     there (needs
                                                     --isolation=process)
                                lose-lease           a renewal answers stale
                                drop-renewals        a renewal fails and never
                                                     reaches the coordinator
                                                     (both after --fault-skip
                                                     renewals)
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
                              succeed before a checkpoint fault, or renewals
                              before lose-lease or drop-renewals (default 0)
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
                              job (default 5000). With --isolation=process also
                              the wait before reporting a worker-local fault,
                              after which the worker exits
  --rpc-timeout-ms=N          deadline per RPC (default 5000)
  --idle-backoff-ms=N         wait when no job is available (default 200)
  --help

Stops on SIGINT or SIGTERM after the job in progress finishes and is reported.
With --isolation=process a second signal cancels that job, and one during its
grace kills the task at once.
Logs events to stderr.
)";

constexpr const char* kFaults[] = {"crash-before-work",   "crash-after-effect", "pause-before-effect",
                                   "pause-before-report", "drop-report-ack",    "external-timeout",
                                   "lose-confirm",        "checkpoint-over-charge",
                                   "lose-lease",          "drop-renewals",
                                   "worker-crash-after-effect"};
// Faults counted in saves or commits, see --fault-skip.
constexpr const char* kCheckpointFaults[] = {"crash-mid-put",      "crash-before-commit",
                                             "crash-after-commit", "pause-before-commit",
                                             "disk-full",          "reserve-reached"};

// Injects message loss between the worker and the coordinator:
//   kFirstReportAck: the coordinator applies the first successful Complete,
//                    but its acknowledgement is lost; the worker retries.
//   kEveryConfirm:   no ConfirmExternalOperation ever reaches the coordinator,
//                    as if each one timed out.
//   kStaleRenewal:   one Renew answers stale without reaching the coordinator.
//   kDroppedRenewal: one Renew fails without reaching the coordinator. The
//                    worker renews no further after either, so the coordinator
//                    reclaims the job when the lease expires.
class LossyWorkSource final : public epochflow::WorkSource {
 public:
  enum class Loss { kNone, kFirstReportAck, kEveryConfirm, kStaleRenewal, kDroppedRenewal };
  // `renewals` is the number of renewals that succeed before a renewal loss.
  LossyWorkSource(epochflow::WorkSource& inner, Loss loss, std::int64_t renewals)
      : inner_(inner), loss_(loss), lost_renewal_(renewals, 1) {}

  // Runs at the first lost confirmation, with the assignment whose intent it
  // was. Single-threaded, like the handler that calls Begin and Confirm.
  epochflow::CommitHook on_lost_confirm;
  std::optional<epochflow::Assignment> Acquire(const epochflow::WorkerId& w) override {
    return inner_.Acquire(w);
  }
  epochflow::CommitStatus Renew(epochflow::JobId id, epochflow::Generation g) override {
    const bool stale = loss_ == Loss::kStaleRenewal;
    if ((stale || loss_ == Loss::kDroppedRenewal) && lost_renewal_.Next()) {
      epochflow::LogToStderr(std::format("fault={} firing job={} generation={}",
                                         stale ? "lose-lease" : "drop-renewals", id, g));
      if (stale) return epochflow::CommitStatus::kStale;
      throw std::runtime_error("renewal lost (injected)");
    }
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
    return inner_.CommitCheckpoint(id, g, step, digest, size);
  }

 private:
  epochflow::WorkSource& inner_;
  Loss loss_;
  epochflow::FaultWindow lost_renewal_;
  std::atomic<bool> dropped_{false};
  epochflow::JobId external_job_{};
  epochflow::Generation external_generation_{};
};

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

constexpr const char* kTaskFlags[] = {"task-binary", "task-kill-grace-ms",
                                      "task-reap-timeout-ms", "task-timeout-ms",
                                      "task-memory-mb"};

// Below this a task cannot be relied on to start.
constexpr std::int64_t kMinTaskMemoryMb = 256;

// A duration flag in [minimum, INT_MAX] ms, so that it fits a poll timeout.
std::chrono::milliseconds Milliseconds(const epochflow::Flags& flags, const std::string& name,
                                       std::int64_t fallback, std::int64_t minimum) {
  const std::int64_t value = flags.GetInt(name, fallback);
  constexpr int kMaximum = std::numeric_limits<int>::max();
  if (value < minimum || value > kMaximum) {
    throw std::invalid_argument(
        std::format("--{} must be between {} and {}", name, minimum, kMaximum));
  }
  return std::chrono::milliseconds{value};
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
                       "log-steps", "isolation", "task-binary", "task-kill-grace-ms",
                       "task-reap-timeout-ms", "task-timeout-ms", "task-memory-mb", "help"});
    if (flags.Has("help") || !flags.positional().empty()) {
      std::cout << kUsage;
      return flags.Has("help") ? 0 : 2;
    }
    const auto work = std::chrono::milliseconds{flags.GetInt("work-ms", 0)};
    if (work.count() < 0) throw std::invalid_argument("--work-ms must be >= 0");

    const std::string isolation = flags.GetString("isolation", "thread");
    if (isolation != "thread" && isolation != "process") {
      throw std::invalid_argument("--isolation must be thread or process");
    }
    const bool process = isolation == "process";
    for (const char* name : kTaskFlags) {
      if (!process && flags.Has(name)) {
        throw std::invalid_argument(std::format("--{} needs --isolation=process", name));
      }
    }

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
    if (fault == "worker-crash-after-effect" && !process) {
      throw std::invalid_argument("--fault=" + fault + " needs --isolation=process");
    }
    const std::int64_t fault_skip = flags.GetInt("fault-skip", 0);
    const std::int64_t fault_count = flags.GetInt("fault-count", 1);
    if (fault_skip < 0 || fault_count < 1) {
      throw std::invalid_argument("--fault-skip must be >= 0 and --fault-count >= 1");
    }
    const std::string worker_id = flags.GetString("worker-id", DefaultWorkerId());

    ClientOptions client_options;
    client_options.rpc_timeout = Duration{flags.GetInt("rpc-timeout-ms", 5000)};
    client_options.clamp_renew_to_lease = process;
    CoordinatorClient client(flags.GetString("coordinator", "127.0.0.1:50051"), client_options);
    using Loss = LossyWorkSource::Loss;
    LossyWorkSource lossy(client,
                          fault == "drop-report-ack"  ? Loss::kFirstReportAck
                          : fault == "lose-lease"     ? Loss::kStaleRenewal
                          : fault == "drop-renewals"  ? Loss::kDroppedRenewal
                          : fault == "lose-confirm" || fault == "checkpoint-over-charge"
                              ? Loss::kEveryConfirm
                              : Loss::kNone,
                          fault_skip);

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
    CommitFaultWorkSource source(lossy, MakeCommitFaultHooks(fault, window, fault_point));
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
    task_options.hooks = EffectFaultHooks(fault, fault_point);

    WorkerOptions options;
    options.idle_backoff = Duration{flags.GetInt("idle-backoff-ms", 200)};
    options.log = LogToStderr;
    options.after_acquire = at("crash-before-work", SIGKILL);
    options.before_report = at("pause-before-report", SIGSTOP);
    // A checkpoint commit is retried like a result report.
    task_options.checkpoints.commit_attempts = options.report_attempts;
    task_options.checkpoints.commit_backoff = options.report_backoff;

    // Process isolation: the worker reports to, and the supervisor proxies the
    // task's calls to, `lossy`. The commit faults run in the task.
    std::optional<Supervisor> supervisor;
    if (process) {
      SupervisorOptions task;
      task.task_binary = flags.Has("task-binary")
                             ? std::filesystem::path(flags.GetString("task-binary", ""))
                             : std::filesystem::read_symlink("/proc/self/exe").parent_path() /
                                   "epochflow-task";
      task.kill_grace = Milliseconds(flags, "task-kill-grace-ms", 1000, 0);
      task.reap_timeout = Milliseconds(flags, "task-reap-timeout-ms", 60000, 1);
      task.task_timeout = Milliseconds(flags, "task-timeout-ms", 0, 0);
      task.memory_mb = flags.GetInt("task-memory-mb", 0);
      constexpr std::int64_t kMaximumMb = std::numeric_limits<int>::max();
      if (task.memory_mb != 0 &&
          (task.memory_mb < kMinTaskMemoryMb || task.memory_mb > kMaximumMb)) {
        throw std::invalid_argument(std::format(
            "--task-memory-mb must be 0 (no limit) or between {} and {}", kMinTaskMemoryMb,
            kMaximumMb));
      }
      task.artifact_failure_backoff = backoff;
      task.work = task_options.work;
      task.work_after_effect = task_options.work_after_effect;
      task.provider_log = flags.GetString("provider-log", "");
      task.blob_dir = flags.GetString("blob-dir", "");
      task.blob_reserve_bytes = reserve;
      task.worker_id = worker_id;
      task.log_steps = task_options.checkpoints.log_steps;
      task.commit_attempts = options.report_attempts;
      task.commit_backoff = options.report_backoff;
      if (std::ranges::find(kTaskFaults, fault) != std::end(kTaskFaults)) {
        task.fault = fault;
        task.fault_skip = fault_skip;
        task.fault_count = fault_count;
      }
      task.log = LogToStderr;
      supervisor.emplace(std::move(task), lossy);
      supervisor->SelfCheck();  // before the first acquire
    }
    Worker worker(process ? static_cast<WorkSource&>(lossy) : source,
                  process ? MakeProcessHandler(*supervisor)
                          : MakeTaskHandler(source, task_options),
                  worker_id, options);

    std::atomic<bool> done{false};
    std::jthread thread([&](std::stop_token stop) {
      worker.Run(stop);
      done = true;
    });
    LogToStderr(std::format("worker={} started{}{}", worker.id(),
                            process ? " isolation=process" : "",
                            fault.empty() ? "" : " fault=" + fault));
    if (!process) {
      const int signal = WaitForTerminationSignal();
      LogToStderr(std::format("worker={} signal {} received; finishing current job", worker.id(),
                              signal));
      thread.request_stop();
      thread.join();
      return 0;
    }
    // The first signal lets the job finish, a later one cancels its task. The
    // worker thread also ends on its own after a worker-local fault.
    bool stopping = false;
    while (!done) {
      const auto signal = WaitForTerminationSignal(std::chrono::milliseconds{100});
      if (!signal) continue;
      LogToStderr(std::format("worker={} signal {} received; {} current job", worker.id(), *signal,
                              stopping ? "cancelling" : "finishing"));
      if (stopping) {
        supervisor->ForceShutdown();
      } else {
        thread.request_stop();  // before any cancel, so nothing more is acquired
        stopping = true;
      }
    }
    thread.join();
    return worker.unusable() ? 1 : 0;
  } catch (const std::invalid_argument& e) {
    std::cerr << "error: " << e.what() << "\n\n" << kUsage;
    return 2;
  } catch (const std::exception& e) {
    std::cerr << "error: " << e.what() << '\n';
    return 1;
  }
}
