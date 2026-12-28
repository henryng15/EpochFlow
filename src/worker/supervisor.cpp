#include "worker/supervisor.h"

#include "ipc/frame.h"

#include "epochflow/task/v1/task.pb.h"

#include <poll.h>
#include <signal.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <format>
#include <optional>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <utility>

namespace epochflow {

namespace {

namespace v1 = epochflow::task::v1;
using Steady = std::chrono::steady_clock;
using std::chrono::milliseconds;

std::string Errno(const char* what) {
  return std::format("{}: {}", what, std::generic_category().message(errno));
}

// Milliseconds until `deadline` for poll, never negative.
int Remaining(Steady::time_point deadline) {
  const auto left = std::chrono::ceil<milliseconds>(deadline - Steady::now());
  return static_cast<int>(std::max(milliseconds{0}, left).count());
}

}  // namespace

// One spawned task, from the spawn until its process is reaped.
class Supervisor::Session {
 public:
  explicit Session(Supervisor& owner)
      : options_(owner.options_), api_(owner.api_) {}
  // Kills and reaps whatever is left, on every path out (I14).
  ~Session() { Reap(); }
  Session(const Session&) = delete;

  // Empty, or why no task could be started.
  std::string Spawn() {
    const SpawnedTask task = SpawnTask(api_, options_.task_binary);
    if (!task.error.empty()) return task.error;
    pid_ = task.pid;
    fd_ = task.channel;
    pidfd_ = api_.PidfdOpen(pid_);
    if (pidfd_ < 0) return Errno("pidfd_open");
    return {};
  }

  // Waits for a valid Hello and applies the task's limits. Empty, or why the
  // task must not be given work.
  std::string Handshake() {
    const auto deadline = Steady::now() + options_.handshake_timeout;
    std::array<char, 4096> chunk;
    try {
      while (true) {
        if (const auto body = decoder_.Next()) {
          v1::ChildMessage message;
          ipc::ParseFrame(*body, message);
          if (!message.has_hello()) return "the task's first message is not Hello";
          const auto version = message.hello().protocol_version();
          if (version != ipc::kTaskProtocolVersion) {
            return std::format("the task speaks protocol version {}, not {}", version,
                               ipc::kTaskProtocolVersion);
          }
          break;
        }
        pollfd ready{fd_, POLLIN, 0};
        const int events = ::poll(&ready, 1, Remaining(deadline));
        if (events < 0 && errno != EINTR) return Errno("poll");
        if (events == 0) return "the task sent no Hello in time";
        const ssize_t n = ::recv(fd_, chunk.data(), chunk.size(), 0);
        if (n > 0) {
          decoder_.Feed({chunk.data(), static_cast<std::size_t>(n)});
        } else if (n == 0 || (errno != EINTR && errno != EAGAIN)) {
          return "the task closed the channel before Hello";
        }
      }
    } catch (const ipc::FrameError& e) {
      return e.what();
    }
    const rlimit no_core{0, 0};
    if (api_.Prlimit(pid_, RLIMIT_CORE, &no_core) != 0) return Errno("prlimit");
    return {};
  }

  // Closes the channel, which a task that has no TaskStart takes as its end.
  void Dismiss() {
    Close(fd_);
    pollfd exited{pidfd_, POLLIN, 0};
    ::poll(&exited, 1, static_cast<int>(options_.kill_grace.count()));
  }

 private:
  static void Close(int& fd) {
    if (fd >= 0) ::close(fd);
    fd = -1;
  }

  void Reap() noexcept {
    if (pid_ <= 0) return;
    api_.Kill(-pid_, SIGKILL);
    int status = 0;
    while (api_.Wait4(pid_, &status, 0) < 0 && errno == EINTR) {
    }
    pid_ = -1;
    Close(pidfd_);
    Close(fd_);
  }

  const SupervisorOptions& options_;
  ProcessApi& api_;
  pid_t pid_ = -1;  // and process group; -1 once reaped
  int pidfd_ = -1;
  int fd_ = -1;
  ipc::FrameDecoder decoder_;
};

Supervisor::Supervisor(SupervisorOptions options, ProcessApi& api)
    : options_(std::move(options)), api_(api), wake_(::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK)) {
  if (wake_ < 0) throw std::system_error(errno, std::generic_category(), "eventfd");
}

Supervisor::~Supervisor() { ::close(wake_); }

void Supervisor::SelfCheck() {
  // An inherited SIG_IGN would reap tasks behind the supervisor's back.
  ::signal(SIGCHLD, SIG_DFL);
  if (api_.SetSubreaper() != 0) throw std::runtime_error(Errno("PR_SET_CHILD_SUBREAPER"));
  Session session(*this);
  std::string error = session.Spawn();
  if (error.empty()) error = session.Handshake();
  if (!error.empty()) throw std::runtime_error("task self-check: " + error);
  session.Dismiss();
}

HandlerResult Supervisor::Run(const Assignment&, std::stop_token) {
  return JobFailed{"not implemented"};
}

void Supervisor::ForceShutdown() {}

JobHandler MakeProcessHandler(Supervisor& supervisor) {
  return [&supervisor](const Assignment& a, std::stop_token lost) {
    return supervisor.Run(a, lost);
  };
}

}  // namespace epochflow
