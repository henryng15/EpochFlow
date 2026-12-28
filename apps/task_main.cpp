// epochflow-task: runs one attempt for an epochflow-worker, which spawns it
// with the task channel on fd 3 (ADR 0010, docs/protocol.md "Task protocol").
// It opens no coordinator connection. SIGTERM asks the task to stop.

#include "common/flags.h"
#include "common/log.h"
#include "ipc/channel.h"
#include "ipc/ipc_work_source.h"
#include "ipc/task_process.h"
#include "worker/external_provider.h"
#include "worker/faults.h"
#include "worker/tasks.h"

#include <pthread.h>
#include <signal.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <exception>
#include <format>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <thread>

namespace {

namespace v1 = epochflow::task::v1;
using std::chrono::milliseconds;

constexpr int kChannelFd = 3;

// The --fault names that act inside a task; the others are the worker's.
constexpr const char* kTaskFaults[] = {
    "external-timeout",    "crash-after-effect", "pause-before-effect", "crash-mid-put",
    "crash-before-commit", "crash-after-commit", "pause-before-commit", "disk-full",
    "reserve-reached"};

// Turns SIGTERM into a stop request. Construct before any other thread starts,
// so that every thread inherits the blocked signal.
class SigtermStop {
 public:
  SigtermStop() {
    sigemptyset(&set_);
    sigaddset(&set_, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &set_, nullptr);
    waiter_ = std::thread([this] {
      int signal = 0;
      sigwait(&set_, &signal);
      if (!done_) source_.request_stop();
    });
  }
  ~SigtermStop() {
    done_ = true;
    pthread_kill(waiter_.native_handle(), SIGTERM);  // wakes sigwait
    waiter_.join();
  }
  SigtermStop(const SigtermStop&) = delete;

  std::stop_token token() const { return source_.get_token(); }

 private:
  sigset_t set_{};
  std::stop_source source_;
  std::atomic<bool> done_{false};
  std::thread waiter_;
};

epochflow::Assignment ToAssignment(const v1::TaskStart& start) {
  epochflow::Assignment a;
  a.job_id = start.job_id();
  a.generation = start.generation();
  a.attempt = start.attempt();
  a.lease = milliseconds{start.lease_ms()};
  a.payload = start.payload();
  for (const auto& ref : start.checkpoints()) {
    epochflow::CheckpointRef out;
    out.step = ref.step();
    out.generation = ref.generation();
    out.size_bytes = ref.size_bytes();
    if (ref.digest().size() != out.digest.size()) {
      throw std::runtime_error("TaskStart: a checkpoint digest is not 32 bytes");
    }
    std::ranges::copy(ref.digest(), out.digest.begin());
    a.checkpoints.push_back(out);
  }
  return a;
}

v1::ChildMessage ToResult(const epochflow::HandlerResult& outcome) {
  v1::ChildMessage message;
  auto& result = *message.mutable_result();
  if (const auto* ok = std::get_if<epochflow::JobSucceeded>(&outcome)) {
    result.set_succeeded(ok->result);
  } else if (const auto* failed = std::get_if<epochflow::JobFailed>(&outcome)) {
    result.mutable_failed()->set_reason(failed->reason);
    result.mutable_failed()->set_retryable(failed->retryable);
    result.mutable_failed()->set_backoff_ms(failed->backoff.count());
  } else {
    result.set_unknown(std::get<epochflow::JobUnknown>(outcome).reason);
  }
  return message;
}

// Handshake, one attempt, result. Returns the exit status. A pause fault stops
// `worker` too.
int RunTask(epochflow::ipc::Channel& channel, std::stop_token stop, pid_t worker) {
  using namespace epochflow;
  v1::ChildMessage hello;
  hello.mutable_hello()->set_protocol_version(ipc::kTaskProtocolVersion);
  channel.Send(hello);

  v1::SupervisorMessage message;
  try {
    channel.Receive(message);
  } catch (const ipc::ChannelClosed&) {
    return 0;  // the supervisor only wanted the version
  }
  if (!message.has_start()) throw std::runtime_error("expected TaskStart");
  if (!channel.Quiet()) throw std::runtime_error("unsolicited frame after TaskStart");
  const v1::TaskStart& start = message.start();
  const v1::TaskConfig& config = start.config();
  const Assignment assignment = ToAssignment(start);
  // Refuse, never ignore, a fault that cannot be injected here.
  if ((!config.fault().empty() &&
       std::ranges::find(kTaskFaults, config.fault()) == std::end(kTaskFaults)) ||
      config.fault_skip() < 0 || config.fault_count() < 0) {
    throw std::runtime_error(std::format("unsupported fault settings: fault={} skip={} count={}",
                                         config.fault(), config.fault_skip(),
                                         config.fault_count()));
  }

  if (config.blob_reserve_bytes() < 0 || config.load_failure_backoff_ms() < 0 ||
      config.commit_backoff_ms() < 0) {
    throw std::runtime_error("protocol violation: a negative reserve or backoff in TaskConfig");
  }

  FaultPoint fault_point(config.worker_id(), config.fault(), worker);
  FaultWindow window(config.fault_skip(), config.fault_count());
  std::unique_ptr<FileProvider> provider;
  if (!config.provider_log().empty()) {
    provider = std::make_unique<FileProvider>(config.provider_log(),
                                              config.fault() == "external-timeout");
  }
  TaskOptions options;
  options.work = milliseconds{config.work_ms()};
  options.work_after_effect = milliseconds{config.work_after_effect_ms()};
  options.provider = provider.get();
  options.hooks = EffectFaultHooks(config.fault(), fault_point);
  CheckpointOptions& checkpoints = options.checkpoints;
  if (!config.blob_dir().empty()) checkpoints.blob_dir = config.blob_dir();
  checkpoints.store.reserve_bytes = static_cast<std::uint64_t>(config.blob_reserve_bytes());
  checkpoints.store.hooks =
      PutFaultHooks(config.fault(), config.worker_id(), window, fault_point);
  checkpoints.load_failure_backoff = milliseconds{config.load_failure_backoff_ms()};
  checkpoints.log_steps = config.log_steps();
  checkpoints.commit_attempts = config.commit_attempts();
  checkpoints.commit_backoff = milliseconds{config.commit_backoff_ms()};
  checkpoints.log = [worker = config.worker_id()](std::string_view line) {
    LogToStderr(std::format("worker={} {}", worker, line));
  };

  // The stream cannot be trusted: end now, with no result. A handler that
  // catches the call's exception (a skipped checkpoint) would keep running.
  ipc::IpcWorkSource proxy(channel, [](const std::string& why) {
    LogToStderr(std::format("epochflow-task: task channel broken: {}", why));
    ::_exit(1);
  });
  CommitFaultWorkSource source(proxy,
                               MakeCommitFaultHooks(config.fault(), window, fault_point));
  const HandlerResult outcome =
      InvokeHandler(MakeTaskHandler(source, options), assignment, stop);
  channel.Send(ToResult(outcome));
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  using namespace epochflow;
  try {
    const Flags flags(argc, argv, {"parent-pid"});
    if (!flags.Has("parent-pid") || !flags.positional().empty()) {
      std::cerr << "usage: epochflow-task --parent-pid=PID (started by epochflow-worker)\n";
      return 2;
    }
    const auto parent = static_cast<pid_t>(flags.GetInt("parent-pid", 0));
    if (!ipc::HardenTaskProcess(parent, kChannelFd)) return 1;
    const SigtermStop sigterm;
    ipc::Channel channel(kChannelFd);
    return RunTask(channel, sigterm.token(), parent);
  } catch (const std::exception& e) {
    LogToStderr(std::format("epochflow-task: {}", e.what()));
    return 1;
  }
}
