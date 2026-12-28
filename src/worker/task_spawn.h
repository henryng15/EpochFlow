#pragma once

// Starting an epochflow-task process with a clean state (ADR 0010), and the
// system calls of a task's life, behind a seam so that tests can fail them.

#include <signal.h>
#include <spawn.h>
#include <sys/resource.h>
#include <sys/types.h>
#include <sys/wait.h>

#include <filesystem>
#include <string>

namespace epochflow {

// Each call is the system call of the same name, returning what it returns
// (errno set), except where noted. Overridden by tests only.
class ProcessApi {
 public:
  virtual ~ProcessApi() = default;
  virtual int SocketPair(int fds[2]);  // AF_UNIX stream, close-on-exec
  // posix_spawn: returns 0 or the error number.
  virtual int Spawn(pid_t* pid, const char* path, const posix_spawn_file_actions_t* actions,
                    const posix_spawnattr_t* attributes, char* const argv[]);
  virtual int PidfdOpen(pid_t pid);
  virtual int SetSubreaper();  // prctl(PR_SET_CHILD_SUBREAPER, 1)
  virtual int Prlimit(pid_t pid, __rlimit_resource resource, const rlimit* limit);
  virtual int Kill(pid_t pid, int signal);
  virtual pid_t Wait4(pid_t pid, int* status, int options, rusage* usage);
  virtual int WaitId(idtype_t type, id_t id, siginfo_t* info, int options);
  // Ends the worker: a task could not be reaped in time (I14).
  [[noreturn]] virtual void ExitWorker();
};

// The real system calls.
ProcessApi& SystemProcessApi();

// The parent's side of a spawned task. The caller owns both descriptors and
// must kill the process group and reap the child.
struct SpawnedTask {
  pid_t pid = -1;  // also the process group id
  int channel = -1;  // non-blocking; the task's end is blocking
  std::string error;  // why nothing was spawned; empty on success
};

// Spawns `binary --parent-pid=<this pid>` with the task socket on fd 3, its own
// process group, an empty signal mask, default dispositions, /dev/null on
// stdin, stderr on stdout, and no other descriptor. The task is killed when the
// calling thread exits (it arms PR_SET_PDEATHSIG itself).
SpawnedTask SpawnTask(ProcessApi& api, const std::filesystem::path& binary);

}  // namespace epochflow
