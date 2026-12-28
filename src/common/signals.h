#pragma once

#include <chrono>
#include <optional>

namespace epochflow {

// Blocks SIGINT and SIGTERM in the calling thread. Call first in main(),
// before any thread starts, so every thread inherits the mask and the signals
// are only ever received by WaitForTerminationSignal.
void BlockTerminationSignals();

// Blocks until SIGINT or SIGTERM arrives; returns the signal number.
int WaitForTerminationSignal();

// The same, giving up after `timeout`: nullopt then, or when the wait was
// interrupted (for example by SIGSTOP and SIGCONT).
std::optional<int> WaitForTerminationSignal(std::chrono::milliseconds timeout);

}  // namespace epochflow
