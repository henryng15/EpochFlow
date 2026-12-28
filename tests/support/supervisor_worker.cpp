// A worker that runs its tasks through the supervisor, for end-to-end tests
// until epochflow-worker offers --isolation (story 3.4). Exits non-zero when
// its self-check fails or a worker-local fault made it unusable.

#include "client/coordinator_client.h"
#include "common/flags.h"
#include "common/log.h"
#include "worker/supervisor.h"
#include "worker/worker.h"

#include <chrono>
#include <exception>
#include <format>
#include <stop_token>

int main(int argc, char** argv) {
  using namespace epochflow;
  try {
    const Flags flags(argc, argv,
                      {"coordinator", "worker-id", "task-binary", "artifact-failure-backoff-ms"});
    SupervisorOptions options;
    options.task_binary = flags.GetString("task-binary", "");
    options.worker_id = flags.GetString("worker-id", "supervisor-worker");
    options.artifact_failure_backoff =
        std::chrono::milliseconds{flags.GetInt("artifact-failure-backoff-ms", 5000)};
    options.log = LogToStderr;
    CoordinatorClient client(flags.GetString("coordinator", ""), {});
    Supervisor supervisor(options, client);
    supervisor.SelfCheck();

    WorkerOptions worker_options;
    worker_options.idle_backoff = std::chrono::milliseconds{20};
    worker_options.log = LogToStderr;
    Worker worker(client, MakeProcessHandler(supervisor), options.worker_id, worker_options);
    worker.Run(std::stop_token{});
    return worker.unusable() ? 1 : 0;
  } catch (const std::exception& e) {
    LogToStderr(std::format("error: {}", e.what()));
    return 1;
  }
}
