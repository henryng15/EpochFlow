#include "worker/task_spawn.h"

#include <fcntl.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <cerrno>
#include <format>
#include <system_error>

namespace epochflow {

int ProcessApi::SocketPair(int fds[2]) {
  return ::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, fds);
}
int ProcessApi::Spawn(pid_t* pid, const char* path, const posix_spawn_file_actions_t* actions,
                      const posix_spawnattr_t* attributes, char* const argv[]) {
  return ::posix_spawn(pid, path, actions, attributes, argv, environ);
}
int ProcessApi::PidfdOpen(pid_t pid) {
  return static_cast<int>(::syscall(SYS_pidfd_open, pid, 0));
}
int ProcessApi::SetSubreaper() { return ::prctl(PR_SET_CHILD_SUBREAPER, 1); }
int ProcessApi::Prlimit(pid_t pid, __rlimit_resource resource, const rlimit* limit) {
  return ::prlimit(pid, resource, limit, nullptr);
}
int ProcessApi::Kill(pid_t pid, int signal) { return ::kill(pid, signal); }
pid_t ProcessApi::Wait4(pid_t pid, int* status, int options, rusage* usage) {
  return ::wait4(pid, status, options, usage);
}
int ProcessApi::WaitId(idtype_t type, id_t id, siginfo_t* info, int options) {
  return ::waitid(type, id, info, options);
}
void ProcessApi::ExitWorker() { ::_exit(1); }

ProcessApi& SystemProcessApi() {
  static ProcessApi api;
  return api;
}

SpawnedTask SpawnTask(ProcessApi& api, const std::filesystem::path& binary) {
  const auto failed = [&binary](const char* what, int error) {
    return SpawnedTask{.error = std::format("{} for {}: {}", what, binary.string(),
                                            std::generic_category().message(error))};
  };
  int fds[2];
  if (api.SocketPair(fds) != 0) return failed("socketpair", errno);
  // The supervisor's end only: the task needs its end blocking.
  const int flags = ::fcntl(fds[0], F_GETFL);
  if (flags < 0 || ::fcntl(fds[0], F_SETFL, flags | O_NONBLOCK) != 0) {
    const int error = errno;
    ::close(fds[0]);
    ::close(fds[1]);
    return failed("fcntl", error);
  }

  posix_spawn_file_actions_t actions;
  posix_spawnattr_t attributes;
  posix_spawn_file_actions_init(&actions);
  posix_spawnattr_init(&attributes);
  // The channel first: the next actions may overwrite the number it has now.
  int error = posix_spawn_file_actions_adddup2(&actions, fds[1], 3);
  if (error == 0) {
    error = posix_spawn_file_actions_addopen(&actions, 0, "/dev/null", O_RDONLY, 0);
  }
  // The task's output goes to the worker's log stream.
  if (error == 0) error = posix_spawn_file_actions_adddup2(&actions, 2, 1);
  if (error == 0) error = posix_spawn_file_actions_addclosefrom_np(&actions, 4);
  sigset_t none;
  sigset_t all;
  sigemptyset(&none);
  sigfillset(&all);
  // Both survive exec otherwise: the worker blocks SIGTERM in every thread.
  posix_spawnattr_setsigmask(&attributes, &none);
  posix_spawnattr_setsigdefault(&attributes, &all);
  posix_spawnattr_setpgroup(&attributes, 0);
  posix_spawnattr_setflags(&attributes, POSIX_SPAWN_SETPGROUP | POSIX_SPAWN_SETSIGMASK |
                                            POSIX_SPAWN_SETSIGDEF);

  std::string path = binary.string();
  std::string parent = std::format("--parent-pid={}", ::getpid());
  char* argv[] = {path.data(), parent.data(), nullptr};
  pid_t pid = -1;
  if (error == 0) error = api.Spawn(&pid, path.c_str(), &actions, &attributes, argv);
  posix_spawnattr_destroy(&attributes);
  posix_spawn_file_actions_destroy(&actions);
  ::close(fds[1]);
  if (error != 0) {
    ::close(fds[0]);
    return failed("posix_spawn", error);
  }
  return {.pid = pid, .channel = fds[0], .error = {}};
}

}  // namespace epochflow
