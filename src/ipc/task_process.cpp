#include "ipc/task_process.h"

#include <fcntl.h>
#include <signal.h>
#include <sys/prctl.h>
#include <unistd.h>

#include <cerrno>
#include <system_error>

namespace epochflow::ipc {
namespace {

void Check(int result, const char* what) {
  if (result < 0) throw std::system_error(errno, std::generic_category(), what);
}

}  // namespace

bool HardenTaskProcess(pid_t parent, int channel_fd) {
  Check(::prctl(PR_SET_PDEATHSIG, SIGKILL), "PR_SET_PDEATHSIG");
  // After the death signal is armed: a parent that died earlier sent none.
  if (::getppid() != parent) return false;
  // Set here, after exec, which resets it.
  Check(::prctl(PR_SET_DUMPABLE, 0), "PR_SET_DUMPABLE");
  Check(::fcntl(channel_fd, F_SETFD, FD_CLOEXEC), "cannot set the task channel close-on-exec");
  return true;
}

}  // namespace epochflow::ipc
