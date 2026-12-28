// The supervisor against the real epochflow-task binary, and against the
// fixture binary where the task has to misbehave.

#include "ipc/channel.h"
#include "store/in_memory_job_store.h"
#include "support/manual_clock.h"
#include "support/temp_dir.h"
#include "support/wait.h"
#include "worker/supervisor.h"
#include "worker/tasks.h"

#include "epochflow/task/v1/task.pb.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <signal.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <filesystem>
#include <format>
#include <fstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>

namespace epochflow::testing {
namespace {

namespace v1 = epochflow::task::v1;
using std::chrono::milliseconds;

// The fixture binary under the name that selects its behaviour.
class Fixture {
 public:
  std::filesystem::path Mode(const std::string& mode) {
    const auto link = dir_.path() / mode;
    if (!std::filesystem::exists(link)) {
      std::filesystem::create_symlink(EPOCHFLOW_FIXTURE_TASK_BIN, link);
    }
    return link;
  }

 private:
  TempDir dir_;
};

SupervisorOptions Options(const std::filesystem::path& binary = EPOCHFLOW_TASK_BIN) {
  SupervisorOptions options;
  options.task_binary = binary;
  options.worker_id = "w";
  return options;
}

// Kills and reaps a task spawned directly by a test.
struct Reaper {
  SpawnedTask task;
  ~Reaper() {
    if (task.pid <= 0) return;
    ::kill(-task.pid, SIGKILL);
    ::waitpid(task.pid, nullptr, 0);
    ::close(task.channel);
  }
};

v1::ChildMessage Receive(int fd, ipc::Channel& channel) {
  v1::ChildMessage message;
  ::fcntl(fd, F_SETFL, ::fcntl(fd, F_GETFL) & ~O_NONBLOCK);
  channel.Receive(message);
  return message;
}

TEST(Supervisor, ChildStartsWithCleanSignalsAndFds) {
  Fixture fixture;
  sigset_t block;
  sigemptyset(&block);
  sigaddset(&block, SIGTERM);
  sigset_t old;
  pthread_sigmask(SIG_BLOCK, &block, &old);
  const auto pipe_handler = ::signal(SIGPIPE, SIG_IGN);
  const int extra = ::open("/dev/null", O_RDONLY);       // inheritable
  const int high = ::fcntl(extra, F_DUPFD, 100);         // inheritable
  Reaper spawned{SpawnTask(SystemProcessApi(), fixture.Mode("report-state"))};
  ::close(extra);
  ::close(high);
  ::signal(SIGPIPE, pipe_handler);
  pthread_sigmask(SIG_SETMASK, &old, nullptr);
  ASSERT_EQ(spawned.task.error, "");
  EXPECT_NE(::fcntl(spawned.task.channel, F_GETFL) & O_NONBLOCK, 0);

  ipc::Channel channel(spawned.task.channel);
  ASSERT_TRUE(Receive(spawned.task.channel, channel).has_hello());
  v1::SupervisorMessage start;
  start.mutable_start()->set_job_id(1);
  channel.Send(start);
  EXPECT_EQ(Receive(spawned.task.channel, channel).result().succeeded(),
            "blocked=0000000000000000 ignored=0000000000000000 fds=0,1,2,3, group_leader=true");
}

// The pid of a child of `parent`, or 0.
pid_t ChildOf(pid_t parent) {
  std::ifstream children(std::format("/proc/{0}/task/{0}/children", parent));
  pid_t pid = 0;
  children >> pid;
  return pid;
}

int Threads(pid_t pid) {
  std::ifstream status(std::format("/proc/{}/status", pid));
  std::string key;
  while (status >> key) {
    if (key == "Threads:") {
      int count = 0;
      status >> count;
      return count;
    }
  }
  return 0;
}

TEST(Supervisor, WorkerSigkillKillsTask) {
  // So the orphaned task comes to this process and its end can be seen.
  ASSERT_EQ(::prctl(PR_SET_CHILD_SUBREAPER, 1), 0);
  const pid_t worker = ::fork();
  ASSERT_GE(worker, 0);
  if (worker == 0) {
    const SpawnedTask task = SpawnTask(SystemProcessApi(), EPOCHFLOW_TASK_BIN);
    if (!task.error.empty()) ::_exit(1);
    while (true) ::pause();
  }
  pid_t task = 0;
  // A second thread means the task is past its hardening, waiting for TaskStart.
  EXPECT_TRUE(WaitUntil([&] {
    task = ChildOf(worker);
    return task > 0 && Threads(task) >= 2;
  }));
  ::kill(worker, SIGKILL);
  ::waitpid(worker, nullptr, 0);
  ASSERT_GT(task, 0);
  int status = 0;
  const bool reaped = WaitUntil([&] { return ::waitpid(task, &status, WNOHANG) == task; });
  if (!reaped) ::kill(task, SIGKILL);
  ASSERT_TRUE(reaped);
  EXPECT_TRUE(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
}

// Fails one system call.
struct FailingApi : ProcessApi {
  std::string fail;
  int error = EPERM;
  int Fail() {
    errno = error;
    return -1;
  }
  int SocketPair(int fds[2]) override {
    return fail == "socketpair" ? Fail() : ProcessApi::SocketPair(fds);
  }
  int Spawn(pid_t* pid, const char* path, const posix_spawn_file_actions_t* actions,
            const posix_spawnattr_t* attributes, char* const argv[]) override {
    return fail == "spawn" ? error : ProcessApi::Spawn(pid, path, actions, attributes, argv);
  }
  int PidfdOpen(pid_t pid) override {
    return fail == "pidfd_open" ? Fail() : ProcessApi::PidfdOpen(pid);
  }
  int SetSubreaper() override { return fail == "subreaper" ? Fail() : ProcessApi::SetSubreaper(); }
  int Prlimit(pid_t pid, __rlimit_resource resource, const rlimit* limit) override {
    return fail == "prlimit" ? Fail() : ProcessApi::Prlimit(pid, resource, limit);
  }
};

void ExpectNoChildren() {
  EXPECT_EQ(::waitpid(-1, nullptr, WNOHANG), -1);
  EXPECT_EQ(errno, ECHILD);
}

TEST(Supervisor, SelfCheckRejectsMismatch) {
  Fixture fixture;
  Supervisor(Options()).SelfCheck();
  ExpectNoChildren();

  for (const auto& binary :
       {std::filesystem::path("/nonexistent/epochflow-task"), fixture.Mode("wrong-version")}) {
    SCOPED_TRACE(binary.string());
    EXPECT_THROW(Supervisor(Options(binary)).SelfCheck(), std::runtime_error);
    ExpectNoChildren();
  }
  for (const char* call : {"pidfd_open", "prlimit", "subreaper"}) {
    SCOPED_TRACE(call);
    FailingApi api;
    api.fail = call;
    EXPECT_THROW(Supervisor(Options(), api).SelfCheck(), std::runtime_error);
    ExpectNoChildren();
  }
}

Assignment Job(std::string payload) {
  Assignment a;
  a.job_id = 1;
  a.generation = 1;
  a.attempt = 1;
  a.lease = std::chrono::seconds{10};
  a.payload = std::move(payload);
  return a;
}

HandlerResult RunOnce(const std::filesystem::path& binary, const Assignment& a) {
  Supervisor supervisor(Options(binary));
  return supervisor.Run(a, std::stop_token{});
}

std::string Succeeded(const HandlerResult& result) {
  if (const auto* ok = std::get_if<JobSucceeded>(&result)) return ok->result;
  if (const auto* failed = std::get_if<JobFailed>(&result)) return "failed: " + failed->reason;
  return "unknown: " + std::get<JobUnknown>(result).reason;
}

TEST(Supervisor, EchoMatchesThreadHandler) {
  const std::string payload("hello \xff\x80 world");
  ManualClock clock;
  InMemoryJobStore store(clock);
  StoreWorkSource source(store, std::chrono::seconds{10});
  store.Submit({payload, 3});
  const auto assignment = source.Acquire("w");
  ASSERT_TRUE(assignment);
  const HandlerResult thread = MakeTaskHandler(source, {})(*assignment, std::stop_token{});

  EXPECT_EQ(Succeeded(RunOnce(EPOCHFLOW_TASK_BIN, *assignment)), Succeeded(thread));
  ExpectNoChildren();
}

// Refused until the supervisor proxies them (E3); the task must not hang.
TEST(Supervisor, FencedRequestsAreRefusedForNow) {
  const HandlerResult result =
      RunOnce(EPOCHFLOW_TASK_BIN, Job("task=payment;account=a;amount_cents=1"));
  const auto* failed = std::get_if<JobFailed>(&result);
  ASSERT_NE(failed, nullptr);
  EXPECT_EQ(failed->reason,
            "handler threw: proxied call failed: the supervisor does not proxy this call yet");
  EXPECT_TRUE(failed->retryable);
  EXPECT_FALSE(failed->exit_worker);
}

TEST(Supervisor, EndWithoutResultIsRetryableFailure) {
  Fixture fixture;
  const HandlerResult result = RunOnce(fixture.Mode("exit-without-result"), Job("x"));
  EXPECT_EQ(Succeeded(result), "failed: task exited with status 3 without a result");
  EXPECT_TRUE(std::get<JobFailed>(result).retryable);
  ExpectNoChildren();
}

TEST(Supervisor, LargeAssignmentDoesNotBlockLoop) {
  const Assignment large = Job(std::string(4 * 1024 * 1024, 'x'));
  Fixture fixture;
  EXPECT_EQ(Succeeded(RunOnce(fixture.Mode("slow-reader"), large)),
            std::to_string(large.payload.size()));
  EXPECT_EQ(Succeeded(RunOnce(EPOCHFLOW_TASK_BIN, large)), "processed:" + large.payload);

  // A task that never reads it must not keep a cancel from being seen.
  Supervisor supervisor(Options(fixture.Mode("never-read")));
  std::jthread cancel([&supervisor] {
    std::this_thread::sleep_for(milliseconds{200});
    supervisor.ForceShutdown();
  });
  const auto start = std::chrono::steady_clock::now();
  const HandlerResult result = supervisor.Run(large, std::stop_token{});
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds{5});
  EXPECT_EQ(Succeeded(result), "failed: task cancelled: worker shutdown");
  ExpectNoChildren();
}

TEST(Supervisor, HangAfterResultIsKilled) {
  Fixture fixture;
  SupervisorOptions options = Options(fixture.Mode("hang-after-result"));
  options.kill_grace = milliseconds{200};
  Supervisor supervisor(options);
  const auto start = std::chrono::steady_clock::now();
  const HandlerResult result = supervisor.Run(Job("x"), std::stop_token{});
  EXPECT_GE(std::chrono::steady_clock::now() - start, options.kill_grace);
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds{5});
  EXPECT_TRUE(std::holds_alternative<JobSucceeded>(result)) << Succeeded(result);
  ExpectNoChildren();
}

}  // namespace
}  // namespace epochflow::testing
