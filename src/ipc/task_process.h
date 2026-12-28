#pragma once

#include <sys/types.h>

namespace epochflow::ipc {

// The task process's first step, before it sends anything (I18, I19):
// - it is SIGKILLed when the worker thread that spawned it exits;
// - it is not dumpable, so no core dump is written (RLIMIT_CORE does not stop a
//   piped core_pattern);
// - `channel_fd`, which must be a socket, is close-on-exec, so a program run by
//   a task cannot speak on it, and blocking.
// Returns false if `parent` is no longer the parent: the worker died before the
// death signal was armed, and the caller must exit. Throws std::system_error.
bool HardenTaskProcess(pid_t parent, int channel_fd);

}  // namespace epochflow::ipc
