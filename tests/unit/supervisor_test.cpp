// The supervisor against the real epochflow-task binary, and against the
// fixture binary where the task has to misbehave.

#include "ipc/channel.h"
#include "store/in_memory_job_store.h"
#include "support/manual_clock.h"
#include "support/temp_dir.h"
#include "support/wait.h"
#include "blob/fs_blob_store.h"
#include "worker/external_provider.h"
#include "worker/supervisor.h"
#include "worker/tasks.h"
#include "worker/train.h"

#include "epochflow/task/v1/task.pb.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <signal.h>
#include <sys/prctl.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <format>
#include <fstream>
#include <mutex>
#include <regex>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>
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
  // The same path, first answering as a real task so that a self-check passes;
  // Mode() after it would not replace it.
  std::filesystem::path Good(const std::string& mode) {
    const auto link = dir_.path() / mode;
    std::filesystem::remove(link);
    std::filesystem::create_symlink(EPOCHFLOW_TASK_BIN, link);
    return link;
  }
  // Replaces it with the misbehaving fixture, as a bad upgrade would.
  void Replace(const std::string& mode) {
    std::filesystem::remove(dir_.path() / mode);
    Mode(mode);
  }

 private:
  TempDir dir_;
};

// For the tests whose tasks make no fenced call.
WorkSource& Source() {
  static ManualClock clock;
  static InMemoryJobStore store(clock);
  static StoreWorkSource source(store, std::chrono::seconds{10});
  return source;
}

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
  Supervisor(Options(), Source()).SelfCheck();
  ExpectNoChildren();

  for (const auto& binary :
       {std::filesystem::path("/nonexistent/epochflow-task"), fixture.Mode("wrong-version")}) {
    SCOPED_TRACE(binary.string());
    EXPECT_THROW(Supervisor(Options(binary), Source()).SelfCheck(), std::runtime_error);
    ExpectNoChildren();
  }
  for (const char* call : {"pidfd_open", "prlimit", "subreaper"}) {
    SCOPED_TRACE(call);
    FailingApi api;
    api.fail = call;
    EXPECT_THROW(Supervisor(Options(), Source(), api).SelfCheck(), std::runtime_error);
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
  Supervisor supervisor(Options(binary), Source());
  supervisor.SelfCheck();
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

// A store-backed source that records the proxied calls and can fail them.
struct Proxied : WorkSource {
  ManualClock clock;
  InMemoryJobStore store{clock};
  StoreWorkSource inner{store, std::chrono::seconds{10}};
  std::vector<std::string> calls;
  bool ledger_throws = false;
  int confirm_failures = 0;  // confirmations that throw, from now on
  bool confirm_throws_int = false;  // not a std::exception
  std::optional<CheckpointStatus> commit_status;  // else the store's answer
  std::vector<std::int64_t> commits;              // step of every commit
  std::vector<CheckpointRef> refs;                // added to each acquired job
  std::optional<std::chrono::steady_clock::time_point> failed_at;

  Assignment Submit(const std::string& payload) {
    store.Submit({payload, 3});
    return Take();
  }
  Assignment Take() {
    auto a = inner.Acquire("w");
    if (!a) throw std::logic_error("no job to acquire");
    return *a;
  }

  std::optional<Assignment> Acquire(const WorkerId& w) override {
    auto a = inner.Acquire(w);
    if (a && !refs.empty()) a->checkpoints = refs;
    return a;
  }
  CommitStatus Renew(JobId id, Generation g) override { return inner.Renew(id, g); }
  CommitStatus Complete(JobId id, Generation g, const std::string& r) override {
    return inner.Complete(id, g, r);
  }
  CommitStatus Fail(JobId id, Generation g, const std::string& r, bool retry) override {
    failed_at = std::chrono::steady_clock::now();
    return inner.Fail(id, g, r, retry);
  }
  CommitStatus MarkUnknown(JobId id, Generation g, const std::string& r) override {
    return inner.MarkUnknown(id, g, r);
  }
  OperationOutcome ApplyLedger(JobId id, Generation g, const std::string& op,
                               const LedgerEntry& e) override {
    calls.push_back(std::format("apply job={} generation={} op={}", id, g, op));
    if (ledger_throws) throw std::runtime_error("ledger unreachable");
    return inner.ApplyLedger(id, g, op, e);
  }
  ExternalBegin BeginExternal(JobId id, Generation g, const std::string& op,
                              const std::string& request) override {
    calls.push_back(std::format("begin job={} generation={} op={}", id, g, op));
    return inner.BeginExternal(id, g, op, request);
  }
  CommitStatus ConfirmExternal(const std::string& op, const std::string& request,
                               const std::string& confirmation) override {
    calls.push_back("confirm op=" + op);
    if (confirm_throws_int) throw 1;
    if (confirm_failures > 0) {
      --confirm_failures;
      throw std::runtime_error("confirmation lost");
    }
    return inner.ConfirmExternal(op, request, confirmation);
  }
  CheckpointStatus CommitCheckpoint(JobId id, Generation g, std::int64_t step,
                                    const CheckpointDigest& digest, std::int64_t size) override {
    calls.push_back(std::format("commit job={} generation={} step={}", id, g, step));
    commits.push_back(step);
    if (commit_status) return *commit_status;
    return inner.CommitCheckpoint(id, g, step, digest, size);
  }
};

HandlerResult RunWith(Proxied& source, const Assignment& a,
                      const SupervisorOptions& options = Options()) {
  Supervisor supervisor(options, source);
  supervisor.SelfCheck();
  return supervisor.Run(a, std::stop_token{});
}

// What the thread-mode handler answers for `payload` on a fresh store.
std::string ThreadResult(const std::string& payload, bool ledger_throws = false) {
  Proxied source;
  source.ledger_throws = ledger_throws;
  const Assignment a = source.Submit(payload);
  return Succeeded(InvokeHandler(MakeTaskHandler(source, {}), a, std::stop_token{}));
}

constexpr const char* kPayment = "task=payment;account=a;amount_cents=5";

TEST(Supervisor, ChildRequestCarriesAssignmentGeneration) {
  Proxied source;
  source.store.Submit({kPayment, 3});
  const Assignment first = source.Take();
  ASSERT_EQ(source.Fail(first.job_id, first.generation, "again", true), CommitStatus::kAccepted);
  const Assignment second = source.Take();
  ASSERT_EQ(second.generation, 2);

  const HandlerResult result = RunWith(source, second);
  EXPECT_EQ(Succeeded(result), ThreadResult(kPayment));
  EXPECT_EQ(source.calls, (std::vector<std::string>{std::format(
                              "apply job={} generation=2 op=job-{}", second.job_id,
                              second.job_id)}));
}

TEST(Supervisor, StaleGenerationThroughProxyIsRejected) {
  Proxied source;
  const Assignment old = source.Submit(kPayment);
  source.clock.Advance(std::chrono::seconds{11});
  ASSERT_EQ(source.store.ReclaimExpired(), 1u);
  const Assignment current = source.Take();  // reassigned

  Supervisor supervisor(Options(), source);
  supervisor.SelfCheck();
  EXPECT_EQ(Succeeded(supervisor.Run(old, std::stop_token{})),
            "failed: assignment no longer current (STALE)");
  EXPECT_EQ(source.calls.size(), 1u);
  // The first entry, and not a duplicate: the stale attempt added none.
  EXPECT_EQ(Succeeded(supervisor.Run(current, std::stop_token{})), "ledger_entry=1");
}

TEST(Supervisor, SameOperationFromTwoAttemptsMakesOneEntry) {
  Proxied source;
  const Assignment first = source.Submit(kPayment);
  Supervisor supervisor(Options(), source);
  supervisor.SelfCheck();
  const std::string applied = Succeeded(supervisor.Run(first, std::stop_token{}));
  ASSERT_EQ(source.Fail(first.job_id, first.generation, "lost", true), CommitStatus::kAccepted);
  const Assignment second = source.Take();
  EXPECT_EQ(applied, "ledger_entry=1");
  EXPECT_EQ(Succeeded(supervisor.Run(second, std::stop_token{})), applied + ";deduplicated=true");
}

TEST(Supervisor, SecondOutstandingRequestIsViolation) {
  Fixture fixture;
  Proxied source;
  const Assignment a = source.Submit("x");
  const HandlerResult result = RunWith(source, a, Options(fixture.Mode("pipelined-requests")));
  EXPECT_EQ(Succeeded(result),
            "failed: task protocol violation: bytes sent before the previous request was answered");
  EXPECT_LE(source.calls.size(), 1u);  // the duplicate is never forwarded
  ExpectNoChildren();
}

TEST(Supervisor, ThrowingCallReachesTheTaskAsCallFailed) {
  Proxied source;
  source.ledger_throws = true;
  const Assignment a = source.Submit(kPayment);
  const HandlerResult result = RunWith(source, a);
  EXPECT_EQ(Succeeded(result),
            "failed: handler threw: proxied call failed: ledger unreachable");
  EXPECT_TRUE(std::get<JobFailed>(result).retryable);
  EXPECT_EQ(ThreadResult(kPayment, true), "failed: handler threw: ledger unreachable");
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
  Supervisor supervisor(Options(fixture.Mode("never-read")), Source());
  supervisor.SelfCheck();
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
  Supervisor supervisor(options, Source());
  supervisor.SelfCheck();
  const auto start = std::chrono::steady_clock::now();
  const HandlerResult result = supervisor.Run(Job("x"), std::stop_token{});
  EXPECT_GE(std::chrono::steady_clock::now() - start, options.kill_grace);
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds{5});
  EXPECT_TRUE(std::holds_alternative<JobSucceeded>(result)) << Succeeded(result);
  ExpectNoChildren();
}

bool Gone(pid_t pid) { return ::kill(pid, 0) == -1 && errno == ESRCH; }

TEST(Supervisor, GrandchildIsKilledAndReaped) {
  Fixture fixture;
  Supervisor supervisor(Options(fixture.Mode("grandchild")), Source());
  supervisor.SelfCheck();
  const HandlerResult result = supervisor.Run(Job("x"), std::stop_token{});
  ASSERT_TRUE(std::holds_alternative<JobSucceeded>(result)) << Succeeded(result);
  EXPECT_TRUE(Gone(std::stoi(Succeeded(result))));
  ExpectNoChildren();
}

// Records group signals and reaps in order.
struct RecordingApi : ProcessApi {
  std::vector<std::string> calls;
  std::vector<std::chrono::steady_clock::time_point> killed;  // one per Kill
  int Kill(pid_t pid, int signal) override {
    killed.push_back(std::chrono::steady_clock::now());
    calls.push_back(std::format("kill {} {}", pid, signal));
    return ProcessApi::Kill(pid, signal);
  }
  pid_t Wait4(pid_t pid, int* status, int options, rusage* usage) override {
    const pid_t reaped = ProcessApi::Wait4(pid, status, options, usage);
    if (reaped == pid) calls.push_back(std::format("reaped {}", pid));
    return reaped;
  }
};

// An unreaped leader keeps its pid, so its group id cannot be another's.
TEST(Supervisor, SignalsGroupBeforeReapingLeader) {
  Fixture fixture;
  for (const char* mode : {"grandchild", "exit-without-result", "hang-after-result"}) {
    SCOPED_TRACE(mode);
    RecordingApi api;
    SupervisorOptions options = Options(fixture.Mode(mode));
    options.kill_grace = milliseconds{100};
    Supervisor supervisor(options, Source(), api);
    supervisor.SelfCheck();
    api.calls.clear();
    supervisor.Run(Job("x"), std::stop_token{});
    ASSERT_GE(api.calls.size(), 2u);
    // Every signal to the group first, then the one reap, then nothing.
    const std::string& last = api.calls.back();
    ASSERT_TRUE(last.starts_with("reaped ")) << last;
    const std::string group = "kill -" + last.substr(7) + " 9";
    for (std::size_t i = 0; i + 1 < api.calls.size(); ++i) EXPECT_EQ(api.calls[i], group);
  }
}

TEST(Supervisor, LogsEscapedDescendant) {
  Fixture fixture;
  std::vector<std::string> lines;
  const auto logged = [&lines](const char* text) {
    for (const auto& line : lines) {
      if (line.find(text) != std::string::npos) return true;
    }
    return false;
  };
  SupervisorOptions options = Options(fixture.Mode("setsid"));
  options.log = [&lines](std::string_view line) { lines.emplace_back(line); };
  HandlerResult result;
  {
    Supervisor supervisor(options, Source());
    supervisor.SelfCheck();
    result = supervisor.Run(Job("x"), std::stop_token{});
  }
  ASSERT_TRUE(std::holds_alternative<JobSucceeded>(result)) << Succeeded(result);
  const pid_t escaped = std::stoi(Succeeded(result));
  EXPECT_FALSE(Gone(escaped));  // detected, not contained
  EXPECT_TRUE(logged("a leftover process still running")) << lines.size();

  // Once it has exited, a later task's reaping takes it: no zombie stays.
  ASSERT_EQ(::kill(escaped, SIGKILL), 0);
  siginfo_t info{};
  ASSERT_EQ(::waitid(P_PID, static_cast<id_t>(escaped), &info, WEXITED | WNOWAIT), 0);
  lines.clear();
  options.task_binary = EPOCHFLOW_TASK_BIN;
  {
    Supervisor supervisor(options, Source());
    supervisor.SelfCheck();
    supervisor.Run(Job("x"), std::stop_token{});
  }
  EXPECT_TRUE(logged(std::format("reaped leftover process pid={}", escaped).c_str()));
  EXPECT_TRUE(Gone(escaped));
  ExpectNoChildren();
}

// Never lets the leader, or a group member, be reaped.
struct StuckApi : ProcessApi {
  bool member = false;  // else the leader
  int waits = 0;
  bool blocking = false;
  bool armed = false;  // after the self-check
  void Count(int options) {
    ++waits;
    blocking = blocking || (options & WNOHANG) == 0;
  }
  pid_t Wait4(pid_t pid, int* status, int options, rusage* usage) override {
    if (!armed) return ProcessApi::Wait4(pid, status, options, usage);
    Count(options);
    return member ? ProcessApi::Wait4(pid, status, options, usage) : 0;
  }
  int WaitId(idtype_t type, id_t id, siginfo_t* info, int options) override {
    if (!armed) return ProcessApi::WaitId(type, id, info, options);
    Count(options);
    if (!member || type != P_PGID) return ProcessApi::WaitId(type, id, info, options);
    info->si_pid = 0;
    return 0;
  }
  [[noreturn]] void ExitWorker() override {
    // 42: no wait call blocked and the loop did not spin.
    ::_exit(!blocking && waits > 0 && waits < 1000 ? 42 : 43);
  }
};

TEST(Supervisor, ReapDeadlineExitsWorker) {
  GTEST_FLAG_SET(death_test_style, "threadsafe");
  for (const bool member : {false, true}) {
    SCOPED_TRACE(member ? "member" : "leader");
    EXPECT_EXIT(
        {
          StuckApi api;
          api.member = member;
          SupervisorOptions options = Options();
          options.reap_timeout = milliseconds{200};
          Supervisor supervisor(options, Source(), api);
          supervisor.SelfCheck();
          api.armed = true;
          supervisor.Run(Job("x"), std::stop_token{});
        },
        ::testing::ExitedWithCode(42), "");
  }
}

std::size_t OpenDescriptors() {
  return static_cast<std::size_t>(std::distance(std::filesystem::directory_iterator("/proc/self/fd"),
                                                std::filesystem::directory_iterator{}));
}

TEST(Supervisor, NoLeakOver1000Tasks) {
  Supervisor supervisor(Options(), Source());
  supervisor.SelfCheck();
  const std::size_t before = OpenDescriptors();
  for (int i = 0; i < 1000; ++i) {
    const HandlerResult result = supervisor.Run(Job("x"), std::stop_token{});
    ASSERT_EQ(Succeeded(result), "processed:x") << "task " << i;
  }
  EXPECT_EQ(OpenDescriptors(), before);
  ExpectNoChildren();
}

TEST(Supervisor, ExceptionInSupervisorStillReapsBeforeReturn) {
  Fixture fixture;
  pid_t task = 0;
  SupervisorOptions options = Options(fixture.Mode("hang"));
  // Thrown once the task is running.
  options.log = [&task](std::string_view line) {
    const auto at = line.find("task pid=");
    if (at == std::string_view::npos) return;
    task = std::stoi(std::string(line.substr(at + 9)));
    throw std::runtime_error("injected");
  };
  Supervisor supervisor(options, Source());
  supervisor.SelfCheck();
  EXPECT_THROW(supervisor.Run(Job("x"), std::stop_token{}), std::runtime_error);
  ASSERT_GT(task, 0);
  EXPECT_TRUE(Gone(task));
  ExpectNoChildren();
}

TEST(Supervisor, WorkerFaultsAreOneRetryableFailure) {
  Fixture fixture;
  struct Case {
    const char* name;
    const char* cause;      // expected in the reason
    const char* mode = "";  // fixture behaviour after the self-check
    const char* call = "";  // system call that fails after it
    int error = EPERM;
  };
  const std::vector<Case> cases = {
      {"missing binary", "posix_spawn"},
      {"EMFILE", "socketpair", "", "socketpair", EMFILE},
      {"EAGAIN", "posix_spawn", "", "spawn", EAGAIN},
      {"pidfd_open", "pidfd_open", "", "pidfd_open"},
      {"exit before Hello", "before Hello", "no-hello-exit"},
      {"no Hello in time", "no Hello in time", "no-hello-hang"},
      {"bad Hello", "first message is not Hello", "bad-hello"},
      {"wrong version", "protocol version 2", "wrong-version"},
      {"prlimit", "prlimit", "", "prlimit"},
  };
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    FailingApi api;
    api.error = c.error;
    const std::string mode = c.mode;
    SupervisorOptions options = Options(fixture.Good(mode.empty() ? c.name : mode));
    options.handshake_timeout = milliseconds{500};
    options.artifact_failure_backoff = milliseconds{1234};
    Supervisor supervisor(options, Source(), api);
    supervisor.SelfCheck();
    // Only now does it break.
    api.fail = c.call;
    if (!mode.empty()) fixture.Replace(mode);
    if (std::string(c.name) == "missing binary") std::filesystem::remove(options.task_binary);
    const HandlerResult result = supervisor.Run(Job("x"), std::stop_token{});
    const auto* failed = std::get_if<JobFailed>(&result);
    ASSERT_NE(failed, nullptr) << Succeeded(result);
    EXPECT_TRUE(failed->reason.starts_with("worker-local fault: ")) << failed->reason;
    EXPECT_NE(failed->reason.find(c.cause), std::string::npos) << failed->reason;
    EXPECT_TRUE(failed->retryable);
    EXPECT_TRUE(failed->exit_worker);
    EXPECT_EQ(failed->backoff, milliseconds{1234});
    ExpectNoChildren();
  }
}

// A cancel during startup is not the worker's fault (ADR 0012).
TEST(Supervisor, CancelDuringHandshakeIsNotAFault) {
  Fixture fixture;
  for (const bool shutdown : {false, true}) {
    SCOPED_TRACE(shutdown ? "shutdown" : "lease lost");
    Supervisor supervisor(Options(fixture.Good("no-hello-hang")), Source());
    supervisor.SelfCheck();
    fixture.Replace("no-hello-hang");
    std::stop_source lease;
    std::jthread cancel([&] {
      std::this_thread::sleep_for(milliseconds{100});
      if (shutdown) {
        supervisor.ForceShutdown();
      } else {
        lease.request_stop();
      }
    });
    const auto start = std::chrono::steady_clock::now();
    const HandlerResult result = supervisor.Run(Job("x"), lease.get_token());
    EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds{3});
    EXPECT_EQ(Succeeded(result), shutdown ? "failed: task cancelled: worker shutdown"
                                          : "failed: task cancelled: lease lost");
    EXPECT_FALSE(std::get<JobFailed>(result).exit_worker);
    ExpectNoChildren();
  }
}

struct CountingApi : ProcessApi {
  int spawns = 0;
  int Spawn(pid_t* pid, const char* path, const posix_spawn_file_actions_t* actions,
            const posix_spawnattr_t* attributes, char* const argv[]) override {
    ++spawns;
    return ProcessApi::Spawn(pid, path, actions, attributes, argv);
  }
};

// Without it this process is not the subreaper, and reaping could not keep I14.
TEST(Supervisor, RunRequiresSelfCheck) {
  CountingApi api;
  const auto refused = [&] {
    Supervisor supervisor(Options(), Source(), api);
    const HandlerResult result = supervisor.Run(Job("x"), std::stop_token{});
    const auto* failed = std::get_if<JobFailed>(&result);
    return failed != nullptr && failed->exit_worker &&
           failed->reason == "worker-local fault: the self-check has not succeeded";
  };
  EXPECT_TRUE(refused());
  EXPECT_EQ(api.spawns, 0);
  // A failed self-check does not count.
  FailingApi broken;
  broken.fail = "prlimit";
  {
    Supervisor failing(Options(), Source(), broken);
    EXPECT_THROW(failing.SelfCheck(), std::runtime_error);
    const HandlerResult result = failing.Run(Job("x"), std::stop_token{});
    EXPECT_TRUE(std::get<JobFailed>(result).exit_worker);
  }
}

// Reaping leftovers waits for any child of the process.
TEST(Supervisor, SecondSupervisorInProcessIsRefused) {
  {
    const Supervisor first(Options(), Source());
    EXPECT_THROW(Supervisor(Options(), Source()), std::logic_error);
    EXPECT_THROW(Supervisor(Options(), Source()), std::logic_error);  // the refusal holds
  }
  Supervisor(Options(), Source()).SelfCheck();  // the first one is gone
}

TEST(Supervisor, PipelinedRequestIsViolation) {
  Fixture fixture;
  EXPECT_EQ(Succeeded(RunOnce(fixture.Mode("sequential-requests"), Job("x"))), "answered twice");
  const HandlerResult result = RunOnce(fixture.Mode("pipelined-requests"), Job("x"));
  EXPECT_EQ(Succeeded(result),
            "failed: task protocol violation: bytes sent before the previous request was answered");
  EXPECT_TRUE(std::get<JobFailed>(result).retryable);
  EXPECT_FALSE(std::get<JobFailed>(result).exit_worker);
  ExpectNoChildren();
}

TEST(Supervisor, ForcedShutdownSpawnsNoMoreTasks) {
  CountingApi api;
  Supervisor supervisor(Options(), Source(), api);
  supervisor.SelfCheck();
  supervisor.ForceShutdown();
  api.spawns = 0;
  for (int i = 0; i < 2; ++i) {
    const HandlerResult result = supervisor.Run(Job("x"), std::stop_token{});
    EXPECT_EQ(Succeeded(result), "failed: task cancelled: worker shutdown");
    EXPECT_FALSE(std::get<JobFailed>(result).exit_worker);
  }
  EXPECT_EQ(api.spawns, 0);
}

TEST(Supervisor, SigtermIgnoringTaskIsKilledAfterGrace) {
  Fixture fixture;
  TempDir dir;
  const std::filesystem::path pids = dir.path() / "grandchildren";
  RecordingApi api;
  SupervisorOptions options = Options(fixture.Mode("ignore-sigterm-grandchildren"));
  options.kill_grace = milliseconds{300};
  std::stop_source lease;
  pid_t task = 0;
  // Logged once TaskStart is queued: the cancel comes after it.
  options.log = [&](std::string_view line) {
    const auto at = line.find("task pid=");
    if (at == std::string_view::npos || line.find(" started ") == std::string_view::npos) return;
    task = std::stoi(std::string(line.substr(at + 9)));
  };
  Supervisor supervisor(options, Source(), api);
  supervisor.SelfCheck();
  api.calls.clear();
  api.killed.clear();

  // The lease is lost once both grandchildren are running.
  pid_t first = 0;
  pid_t second = 0;
  std::jthread lose([&] {
    WaitUntil([&] {
      std::ifstream in(pids);
      return static_cast<bool>(in >> first >> second);
    });
    lease.request_stop();
  });
  const auto start = std::chrono::steady_clock::now();
  const HandlerResult result = supervisor.Run(Job(pids.string()), lease.get_token());
  lose.join();
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds{5});
  EXPECT_EQ(Succeeded(result), "failed: task cancelled: lease lost");

  ASSERT_GT(task, 0);
  ASSERT_GE(api.calls.size(), 3u);
  EXPECT_EQ(api.calls.front(), std::format("kill -{} {}", task, SIGTERM));
  EXPECT_EQ(api.calls[1], std::format("kill -{} {}", task, SIGKILL));
  EXPECT_GE(api.killed[1] - api.killed[0], options.kill_grace);
  EXPECT_EQ(api.calls.back(), std::format("reaped {}", task));
  EXPECT_TRUE(Gone(task));
  ASSERT_GT(first, 0);
  ASSERT_GT(second, 0);
  EXPECT_TRUE(Gone(first));
  EXPECT_TRUE(Gone(second));
  ExpectNoChildren();
}

struct Artifacts {
  TempDir dir;
  Artifacts() {
    const auto result = blob::FsBlobStore::Initialize(dir.path(), "test");
    if (!result.ok()) throw std::runtime_error(result.error);
  }
};

SupervisorOptions TrainOptions(const Artifacts& artifacts) {
  SupervisorOptions options = Options();
  options.blob_dir = artifacts.dir.path();
  options.blob_reserve_bytes = 0;
  return options;
}

// --- external operations -----------------------------------------------------

std::size_t Lines(const std::filesystem::path& file) {
  std::ifstream in(file);
  std::size_t count = 0;
  for (std::string line; std::getline(in, line);) ++count;
  return count;
}

constexpr const char* kExternal = "task=external;account=a;amount_cents=5";

// The kind of outcome, and for success its text without the confirmation.
std::string Kind(const HandlerResult& result) {
  if (const auto* ok = std::get_if<JobSucceeded>(&result)) {
    return ok->result.ends_with(";reused=true") ? "success reused" : "success";
  }
  if (const auto* failed = std::get_if<JobFailed>(&result)) {
    return std::string("failed: ") + failed->reason + (failed->retryable ? " (retry)" : "");
  }
  return "unknown";
}

TEST(Supervisor, ExternalMatchesThreadHandler) {
  TempDir dir;
  struct Case {
    const char* name;
    std::function<void(Proxied&, Assignment&)> setup;
    std::size_t charges;
  };
  // Leaves an intent of an earlier attempt, and takes the next one.
  const auto begin = [](Proxied& source, Assignment& a) {
    ASSERT_EQ(source.inner
                  .BeginExternal(a.job_id, a.generation, "job-1", "account=a;amount_cents=5")
                  .state,
              ExternalState::kStart);
    source.Fail(a.job_id, a.generation, "died", true);
    a = source.Take();
  };
  const std::vector<Case> cases = {
      {"confirmed", [](Proxied&, Assignment&) {}, 1},
      {"reused",
       [&](Proxied& source, Assignment& a) {
         begin(source, a);
         source.inner.ConfirmExternal("job-1", "account=a;amount_cents=5", "earlier");
       },
       0},
      {"in doubt", begin, 0},
      {"reconciled as failed",
       [](Proxied& source, Assignment& a) {
         source.inner.BeginExternal(a.job_id, a.generation, "job-1", "account=a;amount_cents=5");
         source.MarkUnknown(a.job_id, a.generation, "?");
         ASSERT_EQ(source.store.ReconcileExternal(a.job_id, "job-1", JobState::kFailed, "none"),
                   CommitStatus::kAccepted);
         source.store.Submit({kExternal + std::string(";op=job-1"), 3});
         a = source.Take();
       },
       0},
      {"lost confirmation", [](Proxied& source, Assignment&) { source.confirm_failures = 1000; },
       1},
  };
  int n = 0;
  for (const Case& c : cases) {
    SCOPED_TRACE(c.name);
    const auto thread_log = dir.path() / std::format("thread-{}", ++n);
    const auto process_log = dir.path() / std::format("process-{}", n);

    Proxied thread_source;
    Assignment thread_job = thread_source.Submit(kExternal);
    c.setup(thread_source, thread_job);
    FileProvider provider(thread_log);
    TaskOptions task_options;
    task_options.provider = &provider;
    const HandlerResult thread = InvokeHandler(MakeTaskHandler(thread_source, task_options),
                                               thread_job, std::stop_token{});

    Proxied source;
    Assignment job = source.Submit(kExternal);
    c.setup(source, job);
    SupervisorOptions options = Options();
    options.provider_log = process_log;
    const HandlerResult process = RunWith(source, job, options);

    // A lost confirmation's text names the transport error, which differs.
    if (std::string(c.name) == "lost confirmation") {
      EXPECT_EQ(Kind(thread), "unknown");
    }
    EXPECT_EQ(Kind(process), Kind(thread)) << Succeeded(process);
    EXPECT_EQ(Lines(thread_log), c.charges);
    EXPECT_EQ(Lines(process_log), c.charges);
    ExpectNoChildren();
  }
}

// The fixture ends right after START: whether it charged cannot be known.
TEST(Supervisor, CrashWithOpenIntentIsUnknown) {
  Fixture fixture;
  Proxied source;
  const Assignment a = source.Submit("x");
  const HandlerResult result = RunWith(source, a, Options(fixture.Mode("begin-then-die")));
  EXPECT_EQ(Succeeded(result),
            "unknown: external operation started and not confirmed: task exited with status 3 "
            "without a result");
  ExpectNoChildren();
}

TEST(Supervisor, FailedResultWithOpenIntentIsUnknown) {
  Fixture fixture;
  for (const char* mode : {"begin-failed-result", "begin-success-result"}) {
    SCOPED_TRACE(mode);
    Proxied source;
    const Assignment a = source.Submit("x");
    const HandlerResult result = RunWith(source, a, Options(fixture.Mode(mode)));
    EXPECT_TRUE(std::holds_alternative<JobUnknown>(result)) << Succeeded(result);
  }
}

// Records the group signals among the source's calls, in order.
struct OrderedApi : ProcessApi {
  std::vector<std::string>* calls = nullptr;
  int Kill(pid_t pid, int signal) override {
    calls->push_back(std::format("kill {}", signal));
    return ProcessApi::Kill(pid, signal);
  }
};

// Holds the supervisor once it answered START until the task has exited, so
// that its next frames are all read after its death. The zombie is left for the
// supervisor to reap.
void HoldUntilTaskExits(SupervisorOptions& options) {
  options.log = [](std::string_view line) {
    if (line.find("operation started") == std::string_view::npos) return;
    const auto pid = std::stoi(std::string(line.substr(line.find("task pid=") + 9)));
    siginfo_t info{};
    while (::waitid(P_PID, static_cast<id_t>(pid), &info, WEXITED | WNOWAIT) != 0 &&
           errno == EINTR) {
    }
  };
}

TEST(Supervisor, BufferedConfirmClosesIntent) {
  Fixture fixture;
  Proxied source;
  const Assignment a = source.Submit("x");
  OrderedApi api;
  api.calls = &source.calls;
  SupervisorOptions options = Options(fixture.Mode("begin-confirm-die"));
  HoldUntilTaskExits(options);
  Supervisor supervisor(options, source, api);
  supervisor.SelfCheck();
  source.calls.clear();
  const HandlerResult result = supervisor.Run(a, std::stop_token{});

  EXPECT_EQ(Succeeded(result), "failed: task exited with status 3 without a result");
  EXPECT_TRUE(std::get<JobFailed>(result).retryable);
  ASSERT_GE(source.calls.size(), 3u);
  EXPECT_EQ(source.calls[0], "begin job=1 generation=1 op=op");
  EXPECT_EQ(source.calls[1], std::format("kill {}", SIGKILL));  // the group first
  EXPECT_EQ(source.calls[2], "confirm op=op");
  ASSERT_EQ(source.Fail(a.job_id, a.generation, "x", true), CommitStatus::kAccepted);
  const Assignment next = source.Take();
  const ExternalBegin begin =
      source.inner.BeginExternal(next.job_id, next.generation, "op", "request");
  EXPECT_EQ(begin.state, ExternalState::kConfirmed);
  EXPECT_EQ(begin.result, "confirmation");
}

TEST(Supervisor, RetriesFailedBufferedConfirm) {
  Fixture fixture;
  Proxied source;
  source.confirm_failures = 1;
  const Assignment a = source.Submit("x");
  SupervisorOptions options = Options(fixture.Mode("begin-confirm-die"));
  HoldUntilTaskExits(options);
  OrderedApi api;
  api.calls = &source.calls;
  Supervisor supervisor(options, source, api);
  supervisor.SelfCheck();
  source.calls.clear();
  const HandlerResult result = supervisor.Run(a, std::stop_token{});
  EXPECT_EQ(Succeeded(result), "failed: task exited with status 3 without a result");
  ASSERT_GE(source.calls.size(), 4u);
  EXPECT_EQ(source.calls[1], std::format("kill {}", SIGKILL));  // the group first
  EXPECT_EQ(source.calls[2], "confirm op=op");                 // forwarded, lost
  EXPECT_EQ(source.calls.back(), "confirm op=op");             // and retried
  EXPECT_EQ(std::ranges::count(source.calls, "confirm op=op"), 2);
}

// A correct task leaves at most one request unanswered: what follows it was
// sent without waiting for the reply.
TEST(Supervisor, OnlyOneBufferedRequestIsForwardedFromADeadTask) {
  Fixture fixture;
  for (const auto& [mode, call] :
       {std::pair<std::string, std::string>{"begin-confirm-confirm-die", "confirm op=op"},
        {"begin-commit-commit-die", "commit job=1 generation=1 step=1"}}) {
    SCOPED_TRACE(mode);
    Proxied source;
    const Assignment a = source.Submit("x");
    SupervisorOptions options = Options(fixture.Mode(mode));
    HoldUntilTaskExits(options);
    const HandlerResult result = RunWith(source, a, options);
    EXPECT_EQ(source.calls,
              (std::vector<std::string>{"begin job=1 generation=1 op=op", call}))
        << Succeeded(result);
    ExpectNoChildren();
  }
}

TEST(Supervisor, BufferedBeginIsNotForwarded) {
  Fixture fixture;
  Proxied source;
  const Assignment a = source.Submit("x");
  SupervisorOptions options = Options(fixture.Mode("begin-then-begin"));
  HoldUntilTaskExits(options);
  const HandlerResult result = RunWith(source, a, options);
  EXPECT_TRUE(std::holds_alternative<JobUnknown>(result)) << Succeeded(result);
  EXPECT_EQ(source.calls, (std::vector<std::string>{"begin job=1 generation=1 op=op"}));
}

// Delivers the SIGKILL to the group late, as a task slow to be scheduled away
// would see it: it can still write after the supervisor asked for its death.
struct SlowKillApi : ProcessApi {
  bool armed = false;  // after the self-check
  std::jthread killer;
  int Kill(pid_t pid, int signal) override {
    if (!armed || signal != SIGKILL) return ProcessApi::Kill(pid, signal);
    if (!killer.joinable()) {
      killer = std::jthread([this, pid] {
        std::this_thread::sleep_for(milliseconds{400});
        ProcessApi::Kill(pid, SIGKILL);
      });
    }
    return 0;
  }
};

TEST(Supervisor, ConfirmWrittenBeforeTheKillTakesEffectIsForwarded) {
  Fixture fixture;
  Proxied source;
  const Assignment a = source.Submit("x");
  std::stop_source lease;
  SupervisorOptions options = Options(fixture.Mode("begin-late-confirm"));
  options.kill_grace = milliseconds{10};
  options.log = [&lease](std::string_view line) {
    if (line.find("operation started") != std::string_view::npos) lease.request_stop();
  };
  SlowKillApi api;
  Supervisor supervisor(options, source, api);
  supervisor.SelfCheck();
  api.armed = true;
  supervisor.Run(a, lease.get_token());
  EXPECT_EQ(std::ranges::count(source.calls, "confirm op=op"), 1);
  ExpectNoChildren();
}

TEST(Supervisor, HalfWrittenConfirmIsUnknown) {
  Fixture fixture;
  Proxied source;
  const Assignment a = source.Submit("x");
  const HandlerResult result = RunWith(source, a, Options(fixture.Mode("begin-half-confirm")));
  EXPECT_TRUE(std::holds_alternative<JobUnknown>(result)) << Succeeded(result);
  EXPECT_EQ(std::ranges::count(source.calls, "confirm op=op"), 0);
}

TEST(Supervisor, ConfirmWithoutStartIsViolation) {
  Fixture fixture;
  Proxied source;
  const Assignment a = source.Submit("x");
  const HandlerResult result = RunWith(source, a, Options(fixture.Mode("confirm-without-start")));
  EXPECT_EQ(Succeeded(result),
            "failed: task protocol violation: a confirmation of an operation that was not "
            "started");
  EXPECT_TRUE(source.calls.empty());
  ExpectNoChildren();
}

TEST(Supervisor, NonStandardExceptionWithOpenIntentIsUnknown) {
  Fixture fixture;
  for (const bool from_source : {false, true}) {
    SCOPED_TRACE(from_source ? "the confirmation throws" : "the log throws");
    Proxied source;
    source.confirm_throws_int = from_source;
    const Assignment a = source.Submit("x");
    SupervisorOptions options =
        Options(fixture.Mode(from_source ? "begin-confirm-die" : "begin-then-die"));
    if (from_source) {
      HoldUntilTaskExits(options);
    } else {
      options.log = [](std::string_view line) {
        if (line.find("operation started") != std::string_view::npos) throw 1;
      };
    }
    HandlerResult result;
    ASSERT_NO_THROW(result = RunWith(source, a, options));
    EXPECT_TRUE(std::holds_alternative<JobUnknown>(result)) << Succeeded(result);
    ExpectNoChildren();
  }
}

TEST(Supervisor, ExceptionWithOpenIntentIsUnknown) {
  Fixture fixture;
  Proxied source;
  const Assignment a = source.Submit("x");
  SupervisorOptions options = Options(fixture.Mode("begin-then-die"));
  options.log = [](std::string_view line) {
    if (line.find("operation started") != std::string_view::npos) {
      throw std::runtime_error("injected");
    }
  };
  HandlerResult result;
  ASSERT_NO_THROW(result = RunWith(source, a, options));
  EXPECT_TRUE(std::holds_alternative<JobUnknown>(result)) << Succeeded(result);
  ExpectNoChildren();
}

// --- checkpoints, settings and faults ------------------------------------------

TEST(Supervisor, CommitStatusesReachTheTask) {
  Fixture fixture;
  const std::vector<std::pair<CheckpointStatus, v1::Status>> cases = {
      {CheckpointStatus::kAccepted, v1::STATUS_ACCEPTED},
      {CheckpointStatus::kNotFound, v1::STATUS_NOT_FOUND},
      {CheckpointStatus::kStale, v1::STATUS_STALE},
      {CheckpointStatus::kConflict, v1::STATUS_CONFLICT},
      {CheckpointStatus::kBlobMissing, v1::STATUS_BLOB_MISSING},
      {CheckpointStatus::kUnsupported, v1::STATUS_UNSUPPORTED},
  };
  for (const auto& [status, wire] : cases) {
    SCOPED_TRACE(static_cast<int>(wire));
    Proxied source;
    source.commit_status = status;
    const Assignment a = source.Submit("x");
    const HandlerResult result = RunWith(source, a, Options(fixture.Mode("commit")));
    EXPECT_EQ(Succeeded(result), std::to_string(wire));
    EXPECT_EQ(source.calls,
              (std::vector<std::string>{"commit job=1 generation=1 step=7"}));
  }
}

TEST(Supervisor, StaleCheckpointThroughProxyIsRejected) {
  Fixture fixture;
  Proxied source;
  const Assignment old = source.Submit("x");
  source.clock.Advance(std::chrono::seconds{11});
  ASSERT_EQ(source.store.ReclaimExpired(), 1u);
  const Assignment current = source.Take();  // reassigned

  const HandlerResult result = RunWith(source, old, Options(fixture.Mode("commit")));
  EXPECT_EQ(Succeeded(result), std::to_string(v1::STATUS_STALE));
  EXPECT_EQ(source.calls, (std::vector<std::string>{"commit job=1 generation=1 step=7"}));
  // No row of the old generation: the next attempt is handed no checkpoint.
  ASSERT_EQ(source.Fail(current.job_id, current.generation, "x", true), CommitStatus::kAccepted);
  EXPECT_TRUE(source.Take().checkpoints.empty());
}

TEST(Supervisor, ShortCheckpointDigestIsViolation) {
  Fixture fixture;
  Proxied source;
  const Assignment a = source.Submit("x");
  const HandlerResult result = RunWith(source, a, Options(fixture.Mode("commit-short-digest")));
  EXPECT_EQ(Succeeded(result),
            "failed: task protocol violation: a checkpoint digest that is not 32 bytes");
  EXPECT_TRUE(source.calls.empty());
}

TEST(Supervisor, NoNewEffectAfterLeaseLost) {
  Fixture fixture;
  for (const bool shutdown : {false, true}) {
    SCOPED_TRACE(shutdown ? "shutdown" : "lease lost");
    Proxied source;
    const Assignment a = source.Submit("x");
    std::stop_source lease;
    Supervisor* running = nullptr;
    SupervisorOptions options = Options(fixture.Mode("after-cancel"));
    options.log = [&](std::string_view line) {
      if (line.find(" started job=") == std::string_view::npos) return;
      if (shutdown) {
        running->ForceShutdown();
      } else {
        lease.request_stop();
      }
    };
    Supervisor supervisor(options, source);
    running = &supervisor;
    supervisor.SelfCheck();
    const HandlerResult result = supervisor.Run(a, lease.get_token());
    // A lease still held: the checkpoint is progress worth keeping.
    const int commit = shutdown ? v1::STATUS_ACCEPTED : v1::STATUS_STALE;
    const int stale = v1::STATUS_STALE;
    EXPECT_EQ(Succeeded(result), std::format("{} {} {}", stale, stale, commit));
    EXPECT_EQ(source.calls, shutdown ? std::vector<std::string>{"commit job=1 generation=1 step=1"}
                                     : std::vector<std::string>{});
    ExpectNoChildren();
  }
}

// A provider call that returns within the grace is still recorded.
TEST(Supervisor, ConfirmIsForwardedAfterLeaseLost) {
  Fixture fixture;
  Proxied source;
  const Assignment a = source.Submit("x");
  std::stop_source lease;
  SupervisorOptions options = Options(fixture.Mode("begin-late-confirm"));
  options.log = [&lease](std::string_view line) {
    if (line.find("operation started") != std::string_view::npos) lease.request_stop();
  };
  Supervisor supervisor(options, source);
  supervisor.SelfCheck();
  source.calls.clear();
  supervisor.Run(a, lease.get_token());

  EXPECT_EQ(source.calls, (std::vector<std::string>{"begin job=1 generation=1 op=op",
                                                    "confirm op=op"}));
  ASSERT_EQ(source.Fail(a.job_id, a.generation, "x", true), CommitStatus::kAccepted);
  const Assignment next = source.Take();
  EXPECT_EQ(source.inner.BeginExternal(next.job_id, next.generation, "op", "request").state,
            ExternalState::kConfirmed);
  ExpectNoChildren();
}

// A provider call that outlasts the grace dies with its task: the intent stays
// STARTED, and neither the next attempt nor the last one's reclaim charges again.
TEST(Supervisor, CallBeyondTheGraceIsNeverRepeated) {
  Fixture fixture;
  for (const int max_attempts : {1, 3}) {
    SCOPED_TRACE(max_attempts);
    TempDir dir;
    Proxied source;
    source.store.Submit({kExternal, max_attempts});
    const Assignment a = source.Take();
    SupervisorOptions options = Options(fixture.Mode("begin-charge-hang"));
    options.provider_log = (dir.path() / "provider.log").string();
    options.kill_grace = milliseconds{200};
    std::stop_source lease;
    {
      Supervisor supervisor(options, source);
      supervisor.SelfCheck();
      std::jthread lose([&] {
        WaitUntil([&] { return Lines(options.provider_log) == 1; });
        lease.request_stop();
      });
      supervisor.Run(a, lease.get_token());
    }
    EXPECT_EQ(std::ranges::count(source.calls, "confirm op=job-1"), 0);

    source.clock.Advance(std::chrono::seconds{11});
    ASSERT_EQ(source.store.ReclaimExpired(), 1u);
    if (max_attempts == 1) {
      EXPECT_EQ(source.store.Get(a.job_id)->state, JobState::kUnknown);
    } else {
      // The next attempt, by the real task with the same provider.
      options.task_binary = EPOCHFLOW_TASK_BIN;
      const HandlerResult next = RunWith(source, source.Take(), options);
      EXPECT_TRUE(std::holds_alternative<JobUnknown>(next)) << Succeeded(next);
    }
    EXPECT_EQ(Lines(options.provider_log), 1u);
    ExpectNoChildren();
  }
}

// The cancel is acted on when the call in flight returns; the store, not the
// supervisor, decides that call.
TEST(Supervisor, LeaseLostMidRequestCancelsAfterReply) {
  struct LosingDuringCall : Proxied {
    std::stop_source lease;
    bool reclaimed = false;
    OperationOutcome ApplyLedger(JobId id, Generation g, const std::string& op,
                                 const LedgerEntry& e) override {
      lease.request_stop();
      if (reclaimed) {
        clock.Advance(std::chrono::seconds{11});
        store.ReclaimExpired();
      }
      std::this_thread::sleep_for(milliseconds{50});
      const OperationOutcome outcome = Proxied::ApplyLedger(id, g, op, e);
      calls.push_back("apply returned");
      return outcome;
    }
  };
  Fixture fixture;
  for (const bool reclaimed : {false, true}) {
    SCOPED_TRACE(reclaimed ? "reclaimed" : "still held");
    LosingDuringCall source;
    source.reclaimed = reclaimed;
    const Assignment a = source.Submit("x");
    OrderedApi api;
    api.calls = &source.calls;
    Supervisor supervisor(Options(fixture.Mode("apply-then-await-cancel")), source, api);
    supervisor.SelfCheck();
    source.calls.clear();
    const HandlerResult result = supervisor.Run(a, source.lease.get_token());
    EXPECT_EQ(Succeeded(result),
              std::to_string(reclaimed ? v1::STATUS_STALE : v1::STATUS_ACCEPTED));
    ASSERT_GE(source.calls.size(), 3u);
    EXPECT_EQ(source.calls[1], "apply returned");
    EXPECT_EQ(source.calls[2], std::format("kill {}", SIGTERM));
    ExpectNoChildren();
  }
}

TEST(Supervisor, ChildBackoffIsClamped) {
  Fixture fixture;
  SupervisorOptions options = Options(fixture.Mode("backoff-huge"));
  options.artifact_failure_backoff = milliseconds{250};
  Proxied source;
  const HandlerResult clamped = RunWith(source, Job("x"), options);
  ASSERT_TRUE(std::holds_alternative<JobFailed>(clamped)) << Succeeded(clamped);
  EXPECT_EQ(std::get<JobFailed>(clamped).backoff, milliseconds{250});

  const HandlerResult negative = RunWith(source, Job("x"), Options(fixture.Mode("backoff-negative")));
  EXPECT_EQ(Succeeded(negative), "failed: task protocol violation: a negative failure backoff");
  EXPECT_EQ(std::get<JobFailed>(negative).backoff, milliseconds{0});
}

TEST(Supervisor, LoadFailureBacksOffInWorker) {
  Proxied source;
  source.refs = {{1, 1, {}, 8}};
  source.store.Submit({"task=train;steps=2;state_mib=1;seed=1", 3});
  SupervisorOptions options = Options();
  options.blob_dir = "/nonexistent/artifacts";
  options.artifact_failure_backoff = milliseconds{400};
  Supervisor supervisor(options, source);
  supervisor.SelfCheck();
  std::vector<std::string> lines;
  WorkerOptions worker_options;
  worker_options.log = [&lines](std::string_view line) { lines.emplace_back(line); };
  Worker worker(source, MakeProcessHandler(supervisor), "w", worker_options);
  const auto start = std::chrono::steady_clock::now();
  ASSERT_TRUE(worker.RunOnce());
  ASSERT_TRUE(source.failed_at);
  EXPECT_GE(*source.failed_at - start, milliseconds{400});
  EXPECT_FALSE(worker.unusable());
}

// An initialized artifact directory.
// The lines of the task's log that scripts/bench_phase_a.py reads, with its own
// pattern.
TEST(Supervisor, TrainLogLinesParse) {
  std::ifstream script(std::filesystem::path(EPOCHFLOW_SOURCE_DIR) / "scripts/bench_phase_a.py");
  std::string pattern;
  constexpr std::string_view kStart = "TRAIN_LINE = re.compile(r\"";
  for (std::string line; std::getline(script, line);) {
    if (line.starts_with(kStart)) {
      pattern = line.substr(kStart.size(), line.size() - kStart.size() - 2);
    }
  }
  ASSERT_FALSE(pattern.empty());
  const std::regex train_line(pattern);

  Artifacts artifacts;
  SupervisorOptions options = TrainOptions(artifacts);
  options.log_steps = true;
  Proxied source;
  const Assignment first = source.Submit("task=train;steps=4;state_mib=1;seed=1;checkpoint_every=2");
  Supervisor supervisor(options, source);
  supervisor.SelfCheck();
  ::testing::internal::CaptureStderr();
  const HandlerResult uninterrupted = supervisor.Run(first, std::stop_token{});
  source.Fail(first.job_id, first.generation, "again", true);
  const HandlerResult resumed = supervisor.Run(source.Take(), std::stop_token{});
  const std::string log = ::testing::internal::GetCapturedStderr();
  EXPECT_EQ(Succeeded(resumed), Succeeded(uninterrupted));
  EXPECT_EQ(source.commits, (std::vector<std::int64_t>{2}));

  std::vector<std::string> events;  // "generation: text" of every train line
  std::istringstream lines(log);
  for (std::string line; std::getline(lines, line);) {
    std::smatch match;
    if (!std::regex_match(line, match, train_line)) continue;
    EXPECT_EQ(match[2], "w");
    events.push_back(match[4].str() + ": " + match[5].str());
  }
  const auto has = [&events](std::string_view prefix) {
    return std::ranges::any_of(events, [&](const auto& e) { return e.starts_with(prefix); });
  };
  EXPECT_TRUE(has("1: step=1")) << log;
  EXPECT_TRUE(has("1: saved step=2 ")) << log;
  EXPECT_TRUE(has("2: resumed from step=2 ")) << log;
  EXPECT_TRUE(has("2: step=3")) << log;
}

TEST(Supervisor, FaultIsArmedOnce) {
  {
    Artifacts artifacts;
    SupervisorOptions options = TrainOptions(artifacts);
    options.fault = "disk-full";
    options.fault_skip = 1;
    options.fault_count = 1;
    Proxied source;
    const std::string payload = "task=train;steps=4;state_mib=1;seed=1;checkpoint_every=1";
    Supervisor supervisor(options, source);
    supervisor.SelfCheck();
    const HandlerResult faulted = supervisor.Run(source.Submit(payload), std::stop_token{});
    ASSERT_TRUE(std::holds_alternative<JobSucceeded>(faulted)) << Succeeded(faulted);
    EXPECT_EQ(source.commits, (std::vector<std::int64_t>{1, 3}));  // the second save fails
    source.commits.clear();
    supervisor.Run(source.Submit(payload), std::stop_token{});
    EXPECT_EQ(source.commits, (std::vector<std::int64_t>{1, 2, 3}));
  }
  TempDir dir;
  SupervisorOptions options = Options();
  options.provider_log = dir.path() / "charges";
  options.fault = "crash-after-effect";
  Proxied source;
  Supervisor supervisor(options, source);
  supervisor.SelfCheck();
  const HandlerResult crashed = supervisor.Run(source.Submit(kExternal), std::stop_token{});
  EXPECT_EQ(Succeeded(crashed),
            "unknown: external operation started and not confirmed: task killed by signal 9 "
            "(SIGKILL)");
  EXPECT_EQ(Lines(options.provider_log), 1u);
  const HandlerResult next = supervisor.Run(
      source.Submit(kExternal + std::string(";op=other")), std::stop_token{});
  EXPECT_TRUE(std::holds_alternative<JobSucceeded>(next)) << Succeeded(next);
}

// The task's own provider times out, as thread mode's does with this fault.
TEST(Supervisor, ExternalTimeoutMatchesThreadHandler) {
  TempDir dir;
  Proxied thread_source;
  FileProvider provider(dir.path() / "thread", true);
  TaskOptions task_options;
  task_options.provider = &provider;
  const HandlerResult thread =
      InvokeHandler(MakeTaskHandler(thread_source, task_options), thread_source.Submit(kExternal),
                    std::stop_token{});

  SupervisorOptions options = Options();
  options.provider_log = dir.path() / "process";
  options.fault = "external-timeout";
  Proxied source;
  const HandlerResult process = RunWith(source, source.Submit(kExternal), options);
  EXPECT_EQ(Succeeded(process), Succeeded(thread));
  EXPECT_EQ(Lines(options.provider_log), 1u);
}

// The child stops the worker first, then itself; the charge has not happened.
TEST(Supervisor, PauseFaultStopsWorkerAndTask) {
  TempDir dir;
  const std::string charges = dir.path() / "charges";
  const pid_t worker = ::fork();
  ASSERT_GE(worker, 0);
  if (worker == 0) {
    Proxied source;
    SupervisorOptions options = Options();
    options.provider_log = charges;
    options.fault = "pause-before-effect";
    RunWith(source, source.Submit(kExternal), options);
    ::_exit(1);
  }
  int status = 0;
  ASSERT_EQ(::waitpid(worker, &status, WUNTRACED), worker);
  ASSERT_TRUE(WIFSTOPPED(status)) << status;
  const pid_t task = ChildOf(worker);
  ASSERT_GT(task, 0);
  const auto stopped = [task] {
    std::ifstream stat(std::format("/proc/{}/stat", task));
    std::string pid, name;
    char state = 0;
    stat >> pid >> name >> state;
    return state == 'T';
  };
  EXPECT_TRUE(WaitUntil(stopped));
  EXPECT_EQ(Lines(charges), 0u);
  ::kill(worker, SIGKILL);  // the task dies with it
  ::waitpid(worker, &status, 0);
}

TEST(Supervisor, ShutdownWithOpenIntentIsUnknown) {
  Fixture fixture;
  Proxied source;
  const Assignment a = source.Submit("x");
  SupervisorOptions options = Options(fixture.Mode("begin-hang"));
  Supervisor* running = nullptr;
  options.log = [&running](std::string_view line) {
    if (line.find("operation started") != std::string_view::npos) running->ForceShutdown();
  };
  Supervisor supervisor(options, source);
  running = &supervisor;
  supervisor.SelfCheck();
  const HandlerResult result = supervisor.Run(a, std::stop_token{});
  ASSERT_TRUE(std::holds_alternative<JobUnknown>(result)) << Succeeded(result);
  ExpectNoChildren();
}

// A forced shutdown while a grace is running, whatever started it, ends the
// group at once.
TEST(Supervisor, ShutdownDuringAGraceKillsAtOnce) {
  Fixture fixture;
  struct Case {
    const char* name;
    const char* mode;
    int shutdowns;  // the last one comes during the grace
    bool lose_lease;
  };
  for (const Case& c : {Case{"lease lost", "ignore-sigterm", 1, true},
                        Case{"shutdown", "ignore-sigterm", 2, false},
                        Case{"after the result", "hang-after-result", 1, false}}) {
    SCOPED_TRACE(c.name);
    SupervisorOptions options = Options(fixture.Mode(c.mode));
    options.kill_grace = std::chrono::seconds{30};
    std::atomic<bool> started = false;
    options.log = [&started](std::string_view line) {
      if (line.find(" started job=") != std::string_view::npos) started = true;
    };
    Supervisor supervisor(options, Source());
    supervisor.SelfCheck();
    std::stop_source lease;
    std::jthread signals([&] {
      WaitUntil([&] { return started.load(); });
      std::this_thread::sleep_for(milliseconds{100});
      if (c.lose_lease) lease.request_stop();
      for (int i = 0; i < c.shutdowns; ++i) {
        std::this_thread::sleep_for(milliseconds{200});
        supervisor.ForceShutdown();
      }
    });
    const auto start = std::chrono::steady_clock::now();
    supervisor.Run(Job("x"), lease.get_token());
    EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds{5});
    ExpectNoChildren();
  }
}

// The classification table (ADR 0012): every end without a result is a
// retryable failure naming it, and UNKNOWN with an open intent.
TEST(Supervisor, ClassifiesEachEnding) {
  Fixture fixture;
  struct Case {
    const char* kind;
    const char* reason;
  };
  const std::vector<Case> cases = {
      {"segv", "task killed by signal 11 (SIGSEGV)"},
      {"abrt", "task killed by signal 6 (SIGABRT)"},
      {"kill", "task killed by signal 9 (SIGKILL)"},
      {"exit0", "task exited with status 0 without a result"},
      {"exit3", "task exited with status 3 without a result"},
      {"garbage", "task protocol violation: "},
  };
  for (const Case& c : cases) {
    for (const bool intent : {false, true}) {
      SCOPED_TRACE(std::string(c.kind) + (intent ? " with an open intent" : ""));
      Proxied source;
      SupervisorOptions options =
          Options(fixture.Mode(std::string(intent ? "begin-end-" : "end-") + c.kind));
      std::string log;
      options.log = [&](std::string_view line) { log += std::string(line) + "\n"; };
      const HandlerResult result = RunWith(source, source.Submit("x"), options);
      if (intent) {
        ASSERT_TRUE(std::holds_alternative<JobUnknown>(result)) << Succeeded(result);
        EXPECT_TRUE(Succeeded(result).starts_with(std::format(
            "unknown: external operation started and not confirmed: {}", c.reason)))
            << Succeeded(result);
      } else {
        const auto* failed = std::get_if<JobFailed>(&result);
        ASSERT_NE(failed, nullptr) << Succeeded(result);
        EXPECT_TRUE(failed->reason.starts_with(c.reason)) << failed->reason;
        EXPECT_TRUE(failed->retryable);
        EXPECT_FALSE(failed->exit_worker);
        EXPECT_EQ(failed->backoff, milliseconds{0});  // reported at once
      }
      // How it ended, and what it used.
      EXPECT_NE(log.find(std::format("job=1 generation=1: {}", c.reason)), std::string::npos)
          << log;
      EXPECT_NE(log.find("(peak RSS "), std::string::npos) << log;
      EXPECT_EQ(log.find("(reported UNKNOWN: open external intent)") != std::string::npos, intent)
          << log;
      ExpectNoChildren();
    }
  }
}

// After a forced shutdown a failed result takes the cause as its reason and
// keeps its flag and backoff; one that came before the shutdown is kept whole.
TEST(Supervisor, CancelKeepsNonRetryable) {
  Fixture fixture;
  {
    SupervisorOptions options = Options(fixture.Mode("fail-after-term-final"));
    options.task_timeout = milliseconds{100};
    Supervisor supervisor(options, Source());
    supervisor.SelfCheck();
    const HandlerResult result = supervisor.Run(Job("x"), std::stop_token{});
    const auto* failed = std::get_if<JobFailed>(&result);
    ASSERT_NE(failed, nullptr) << Succeeded(result);
    EXPECT_EQ(failed->reason, "task cancelled: timeout");
    EXPECT_FALSE(failed->retryable);
  }
  for (const bool before : {false, true}) {
    SCOPED_TRACE(before ? "result first" : "cancel first");
    SupervisorOptions options =
        Options(fixture.Mode(before ? "fail-and-hang" : "fail-after-term-final"));
    // Far longer than the test: only the second shutdown can end a hang.
    options.kill_grace = std::chrono::seconds{30};
    Supervisor* running = nullptr;
    std::jthread later;  // joined below, while the supervisor lives
    options.log = [&](std::string_view line) {
      if (line.find(" started job=") == std::string_view::npos) return;
      if (!before) return running->ForceShutdown();
      later = std::jthread([&running] {
        std::this_thread::sleep_for(milliseconds{300});
        running->ForceShutdown();
      });
    };
    Supervisor supervisor(options, Source());
    running = &supervisor;
    supervisor.SelfCheck();
    const auto start = std::chrono::steady_clock::now();
    const HandlerResult result = supervisor.Run(Job("x"), std::stop_token{});
    const auto took = std::chrono::steady_clock::now() - start;
    if (later.joinable()) later.join();
    EXPECT_LT(took, std::chrono::seconds{10});
    const auto* failed = std::get_if<JobFailed>(&result);
    ASSERT_NE(failed, nullptr) << Succeeded(result);
    EXPECT_EQ(failed->reason, before ? "gave up" : "task cancelled: worker shutdown");
    EXPECT_FALSE(failed->retryable);
    EXPECT_EQ(failed->backoff, milliseconds{100});
    ExpectNoChildren();
  }
}

// --- timeout and memory limit (story 5.2) ------------------------------------

// The handler answers a cancel with "lease lost"; the report says what happened.
TEST(Supervisor, TimeoutOverridesHandlerText) {
  Fixture fixture;
  for (const bool ignores : {false, true}) {
    SCOPED_TRACE(ignores ? "ignores SIGTERM" : "cooperates");
    SupervisorOptions options =
        ignores ? Options(fixture.Mode("ignore-sigterm")) : Options();
    options.work = std::chrono::seconds{60};
    options.task_timeout = milliseconds{200};
    options.kill_grace = milliseconds{300};
    // The task's start: spawn and Hello are not part of its timeout.
    std::chrono::steady_clock::time_point started;
    options.log = [&started](std::string_view line) {
      if (line.find(" started job=") != std::string_view::npos) {
        started = std::chrono::steady_clock::now();
      }
    };
    Supervisor supervisor(options, Source());
    supervisor.SelfCheck();
    const auto before = std::chrono::steady_clock::now();
    const HandlerResult result = supervisor.Run(Job("x"), std::stop_token{});
    const auto end = std::chrono::steady_clock::now();
    EXPECT_EQ(Succeeded(result), "failed: task cancelled: timeout");
    EXPECT_TRUE(std::get<JobFailed>(result).retryable);
    EXPECT_GE(end - before, options.task_timeout);
    // Overshoot within the grace plus 200 ms (NFR-B6).
    EXPECT_LE(end - started, options.task_timeout + options.kill_grace + milliseconds{200});
    ExpectNoChildren();
  }
}

TEST(Supervisor, SuccessWithinTheGraceAfterTimeoutCounts) {
  Fixture fixture;
  SupervisorOptions options = Options(fixture.Mode("succeed-after-term"));
  options.task_timeout = milliseconds{100};
  Supervisor supervisor(options, Source());
  supervisor.SelfCheck();
  EXPECT_EQ(Succeeded(supervisor.Run(Job("x"), std::stop_token{})), "finished");
  ExpectNoChildren();
}

// A task that closes its channel gets one grace; a cancel during it does not
// start another.
TEST(Supervisor, CancelDuringTheClosedChannelGraceAddsNoTime) {
  Fixture fixture;
  for (const bool timeout : {false, true}) {
    SCOPED_TRACE(timeout ? "timeout" : "lease lost");
    SupervisorOptions options = Options(fixture.Mode("ignore-sigterm-close-channel"));
    options.kill_grace = milliseconds{1000};
    if (timeout) options.task_timeout = milliseconds{700};
    std::stop_source lease;
    std::jthread lose;
    std::chrono::steady_clock::time_point started;
    options.log = [&](std::string_view line) {
      if (line.find(" started job=") == std::string_view::npos) return;
      started = std::chrono::steady_clock::now();
      if (timeout) return;
      lose = std::jthread([&lease] {
        std::this_thread::sleep_for(milliseconds{700});
        lease.request_stop();
      });
    };
    Supervisor supervisor(options, Source());
    supervisor.SelfCheck();
    supervisor.Run(Job("x"), lease.get_token());
    const auto took = std::chrono::steady_clock::now() - started;
    if (lose.joinable()) lose.join();
    EXPECT_LT(took, milliseconds{1400});  // a second grace would end at 1700
    ExpectNoChildren();
  }
}

// The log must not call an attempt succeeded that is reported UNKNOWN.
TEST(Supervisor, LogsAnOpenIntentOverride) {
  Fixture fixture;
  Proxied source;
  SupervisorOptions options = Options(fixture.Mode("begin-success"));
  std::string log;
  options.log = [&](std::string_view line) { log += std::string(line) + "\n"; };
  const HandlerResult result = RunWith(source, source.Submit("x"), options);
  EXPECT_TRUE(std::holds_alternative<JobUnknown>(result)) << Succeeded(result);
  EXPECT_NE(log.find("succeeded (reported UNKNOWN: open external intent)"), std::string::npos)
      << log;
  ExpectNoChildren();
}

TEST(Supervisor, TimeoutWithOpenIntentIsUnknown) {
  Fixture fixture;
  Proxied source;
  SupervisorOptions options = Options(fixture.Mode("begin-hang"));
  options.task_timeout = milliseconds{200};
  const HandlerResult result = RunWith(source, source.Submit("x"), options);
  EXPECT_EQ(Succeeded(result),
            "unknown: external operation started and not confirmed: task cancelled: timeout");
  ExpectNoChildren();
}

// The lease is still held: new effects are refused, a written checkpoint is not.
TEST(Supervisor, CommitIsForwardedAfterTimeout) {
  Fixture fixture;
  Proxied source;
  const Assignment a = source.Submit("x");
  SupervisorOptions options = Options(fixture.Mode("after-cancel"));
  options.task_timeout = milliseconds{100};
  const HandlerResult result = RunWith(source, a, options);
  const int stale = v1::STATUS_STALE;
  EXPECT_EQ(Succeeded(result),
            std::format("{} {} {}", stale, stale, static_cast<int>(v1::STATUS_ACCEPTED)));
  EXPECT_EQ(source.calls, std::vector<std::string>{"commit job=1 generation=1 step=1"});
  ExpectNoChildren();
}

// A sanitizer's shadow memory does not fit under an address-space limit.
#if defined(__SANITIZE_THREAD__) || defined(__SANITIZE_ADDRESS__)
constexpr bool kSanitized = true;
#else
constexpr bool kSanitized = false;
#endif
#define SKIP_UNDER_SANITIZER() \
  if (kSanitized) GTEST_SKIP() << "RLIMIT_AS and sanitizers do not mix"

TEST(Supervisor, LimitsAreSetBeforeTaskStart) {
  Fixture fixture;
  SupervisorOptions options = Options(fixture.Mode("report-limits"));
  // A sanitizer build runs out of memory under an address-space limit, so
  // only the core limit is checked there.
  if (!kSanitized) options.memory_mb = 300;
  Supervisor supervisor(options, Source());
  supervisor.SelfCheck();
  const std::string limits = Succeeded(supervisor.Run(Job("x"), std::stop_token{}));
  if (kSanitized) {
    EXPECT_TRUE(limits.starts_with("core=0 ")) << limits;
  } else {
    EXPECT_EQ(limits, std::format("core=0 address={}", 300ULL << 20));
  }
  ExpectNoChildren();
}

TEST(Supervisor, MemoryLimitFailsAllocation) {
  SKIP_UNDER_SANITIZER();
  Fixture fixture;
  // The fixture that allocates, and a real task whose state does not fit.
  for (const auto& [binary, payload] :
       {std::pair<std::filesystem::path, std::string>{fixture.Mode("allocate"), "x"},
        {EPOCHFLOW_TASK_BIN, "task=train;steps=1;state_mib=512;seed=1"}}) {
    SCOPED_TRACE(binary.string());
    SupervisorOptions options = Options(binary);
    options.memory_mb = 300;
    std::string log;
    options.log = [&](std::string_view line) { log += std::string(line) + "\n"; };
    Supervisor supervisor(options, Source());
    supervisor.SelfCheck();
    const HandlerResult result = supervisor.Run(Job(payload), std::stop_token{});
    ASSERT_TRUE(std::holds_alternative<JobFailed>(result)) << Succeeded(result);
    EXPECT_TRUE(std::get<JobFailed>(result).retryable);
    EXPECT_NE(log.find("memory limit 300 MiB"), std::string::npos) << log;
    EXPECT_NE(log.find("peak RSS "), std::string::npos) << log;
    ExpectNoChildren();
  }
}

// Not enough room to read and decode a checkpoint: a retryable failure that
// backs off, never a restart from step 0.
TEST(Supervisor, MemoryLimitWhileLoadingBacksOff) {
  SKIP_UNDER_SANITIZER();
  Artifacts artifacts;
  const std::string payload = "task=train;steps=2;state_mib=160;seed=1";
  Proxied source;
  {
    std::string error;
    TrainState state = InitTrainState(*ParseTrainConfig(ParsePayload(payload), error));
    state.step = 1;
    blob::BlobStoreOptions store;
    store.reserve_bytes = 0;
    const auto opened = blob::FsBlobStore::Open(artifacts.dir.path(), std::nullopt, store);
    ASSERT_TRUE(opened.ok()) << opened.error;
    const blob::PutResult put = opened.store->Put(EncodeTrainState(state));
    ASSERT_TRUE(put.ok()) << put.error;
    source.refs = {{1, 1, put.digest, static_cast<std::int64_t>(put.size)}};
  }
  SupervisorOptions options = TrainOptions(artifacts);
  options.memory_mb = 300;
  options.artifact_failure_backoff = milliseconds{400};
  source.store.Submit({payload, 3});
  const auto assignment = source.Acquire("w");  // carries the ref
  ASSERT_TRUE(assignment);
  const HandlerResult result = RunWith(source, *assignment, options);
  const auto* failed = std::get_if<JobFailed>(&result);
  ASSERT_NE(failed, nullptr) << Succeeded(result);
  EXPECT_TRUE(failed->reason.starts_with("cannot load checkpoints: ")) << failed->reason;
  EXPECT_TRUE(failed->retryable);
  EXPECT_EQ(failed->backoff, milliseconds{400});
  ExpectNoChildren();
}

// Room for the state but not for its encoded copy: the save is skipped.
TEST(Supervisor, MemoryLimitWhileSavingSkipsTheCheckpoint) {
  SKIP_UNDER_SANITIZER();
  Artifacts artifacts;
  SupervisorOptions options = TrainOptions(artifacts);
  options.memory_mb = 300;
  Proxied source;
  const Assignment a =
      source.Submit("task=train;steps=2;state_mib=160;seed=1;checkpoint_every=1");
  Supervisor supervisor(options, source);
  supervisor.SelfCheck();
  ::testing::internal::CaptureStderr();
  const HandlerResult result = supervisor.Run(a, std::stop_token{});
  const std::string log = ::testing::internal::GetCapturedStderr();
  EXPECT_TRUE(Succeeded(result).starts_with("train_digest=")) << Succeeded(result);
  EXPECT_NE(log.find("skipped checkpoint step=1: "), std::string::npos) << log;
  EXPECT_TRUE(source.commits.empty());
  ExpectNoChildren();
}

// The same digest and the same commits as in thread mode (FR-B11).
TEST(Supervisor, TrainMatchesThreadDigest) {
  const std::string payload = "task=train;steps=6;state_mib=1;seed=3;checkpoint_every=2";
  Artifacts thread_artifacts;
  Proxied thread_source;
  TaskOptions task_options;
  task_options.checkpoints.blob_dir = thread_artifacts.dir.path();
  task_options.checkpoints.store.reserve_bytes = 0;
  const HandlerResult thread =
      InvokeHandler(MakeTaskHandler(thread_source, task_options), thread_source.Submit(payload),
                    std::stop_token{});

  Artifacts artifacts;
  Proxied source;
  const HandlerResult process = RunWith(source, source.Submit(payload), TrainOptions(artifacts));
  ASSERT_TRUE(Succeeded(process).starts_with("train_digest=")) << Succeeded(process);
  EXPECT_EQ(Succeeded(process), Succeeded(thread));
  EXPECT_EQ(source.commits, thread_source.commits);
  EXPECT_EQ(source.commits, (std::vector<std::int64_t>{2, 4}));
  ExpectNoChildren();
}

// The job was reassigned and no renewal has noticed: the commit is refused, no
// row is written and the task runs no further step (I9).
TEST(Supervisor, StaleCheckpointStopsTheTask) {
  Artifacts artifacts;
  Proxied source;
  const Assignment old =
      source.Submit("task=train;steps=6;state_mib=1;seed=3;checkpoint_every=1");
  source.clock.Advance(std::chrono::seconds{11});
  ASSERT_EQ(source.store.ReclaimExpired(), 1u);
  const Assignment current = source.Take();  // reassigned

  const HandlerResult result = RunWith(source, old, TrainOptions(artifacts));
  EXPECT_EQ(Succeeded(result), "failed: assignment no longer current");
  EXPECT_EQ(source.commits, (std::vector<std::int64_t>{1}));
  ASSERT_EQ(source.Fail(current.job_id, current.generation, "x", true), CommitStatus::kAccepted);
  EXPECT_TRUE(source.Take().checkpoints.empty());
  ExpectNoChildren();
}

// --- lease loss (story 3.3) --------------------------------------------------

// A store on the real clock whose renewals stop reaching it, or are refused.
struct LosingSource : WorkSource {
  SystemClock clock;
  InMemoryJobStore store{clock};
  milliseconds lease{900};
  StoreWorkSource inner{store, lease};
  std::atomic<bool> refuse{false};  // Renew answers stale from now on
  // After one slow renewal, every Renew waits out its deadline and throws.
  bool drop_renewals = false;
  std::atomic<int> renewals{0};
  std::atomic<int> reports{0};

  std::optional<Assignment> Acquire(const WorkerId& w) override { return inner.Acquire(w); }
  CommitStatus Renew(JobId id, Generation g) override {
    if (drop_renewals) {
      if (renewals++ == 0) {
        // Recorded now, answered as late as the clamped deadline allows.
        const CommitStatus status = inner.Renew(id, g);
        std::this_thread::sleep_for(lease / 3 - milliseconds{20});
        return status;
      }
      std::this_thread::sleep_for(lease / 3);  // the clamped deadline
      throw std::runtime_error("renewal dropped");
    }
    return refuse ? CommitStatus::kStale : inner.Renew(id, g);
  }
  CommitStatus Complete(JobId id, Generation g, const std::string& r) override {
    ++reports;
    return inner.Complete(id, g, r);
  }
  CommitStatus Fail(JobId id, Generation g, const std::string& r, bool retry) override {
    ++reports;
    return inner.Fail(id, g, r, retry);
  }
  CommitStatus MarkUnknown(JobId id, Generation g, const std::string& r) override {
    ++reports;
    return inner.MarkUnknown(id, g, r);
  }
  OperationOutcome ApplyLedger(JobId id, Generation g, const std::string& op,
                               const LedgerEntry& e) override {
    const auto outcome = inner.ApplyLedger(id, g, op, e);
    refuse = true;  // lost right after the effect
    return outcome;
  }
  ExternalBegin BeginExternal(JobId id, Generation g, const std::string& op,
                              const std::string& request) override {
    return inner.BeginExternal(id, g, op, request);
  }
  CommitStatus ConfirmExternal(const std::string& op, const std::string& request,
                               const std::string& confirmation) override {
    return inner.ConfirmExternal(op, request, confirmation);
  }
  CheckpointStatus CommitCheckpoint(JobId id, Generation g, std::int64_t step,
                                    const CheckpointDigest& digest, std::int64_t size) override {
    return inner.CommitCheckpoint(id, g, step, digest, size);
  }
};

// Lost mid-effect: the ledger entry is in, the task is still working.
TEST(Supervisor, CooperativeTaskStopsOnLeaseLossAndNothingIsReported) {
  LosingSource source;
  source.store.Submit({kPayment, 3});
  SupervisorOptions options = Options();
  options.work_after_effect = std::chrono::seconds{60};
  options.kill_grace = std::chrono::seconds{30};  // only SIGTERM can end it in time
  std::string log;
  std::mutex mu;
  options.log = [&](std::string_view line) {
    const std::lock_guard lock(mu);
    log += std::string(line) + "\n";
  };
  Supervisor supervisor(options, source);
  supervisor.SelfCheck();
  WorkerOptions worker_options;
  worker_options.log = options.log;
  Worker worker(source, MakeProcessHandler(supervisor), "w", worker_options);

  const auto start = std::chrono::steady_clock::now();
  EXPECT_TRUE(worker.RunOnce());
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds{10});
  EXPECT_EQ(source.reports, 0);
  EXPECT_NE(log.find("result discarded"), std::string::npos) << log;
  ExpectNoChildren();
}

TEST(Supervisor, LostLeaseDuringStartupCancels) {
  Fixture fixture;
  RecordingApi api;
  SupervisorOptions options = Options(fixture.Good("startup"));
  bool started = false;
  options.log = [&](std::string_view line) {
    if (line.find(" started job=") != std::string_view::npos) started = true;
  };
  Supervisor supervisor(options, Source(), api);
  supervisor.SelfCheck();
  fixture.Replace("startup");  // behaves as a task that is slow to say Hello
  api.calls.clear();
  std::stop_source lease;
  std::jthread lose([&] {
    std::this_thread::sleep_for(milliseconds{100});
    lease.request_stop();
  });
  const HandlerResult result = supervisor.Run(Job("x"), lease.get_token());
  EXPECT_EQ(Succeeded(result), "failed: task cancelled: lease lost");
  EXPECT_FALSE(started);  // no TaskStart, so no work
  ASSERT_FALSE(api.calls.empty());
  EXPECT_TRUE(api.calls.front().ends_with(std::format(" {}", SIGKILL))) << api.calls.front();
  ExpectNoChildren();
}

// Loses the lease while the Hello is being handled.
struct LoseOnPrlimit : RecordingApi {
  std::stop_source* lease = nullptr;
  int Prlimit(pid_t pid, __rlimit_resource resource, const rlimit* limit) override {
    if (lease != nullptr) lease->request_stop();
    return RecordingApi::Prlimit(pid, resource, limit);
  }
};

TEST(Supervisor, LeaseLostWhileHandlingHelloSendsNoTaskStart) {
  LoseOnPrlimit api;
  SupervisorOptions options = Options();
  bool started = false;
  options.log = [&](std::string_view line) {
    if (line.find(" started job=") != std::string_view::npos) started = true;
  };
  Supervisor supervisor(options, Source(), api);
  supervisor.SelfCheck();
  std::stop_source lease;
  api.lease = &lease;
  api.calls.clear();
  const HandlerResult result = supervisor.Run(Job("x"), lease.get_token());
  EXPECT_EQ(Succeeded(result), "failed: task cancelled: lease lost");
  EXPECT_FALSE(started);
  ASSERT_FALSE(api.calls.empty());
  EXPECT_TRUE(api.calls.front().ends_with(std::format(" {}", SIGKILL))) << api.calls.front();
  ExpectNoChildren();
}

TEST(Supervisor, LogsHowATaskEndedWithoutAResult) {
  Fixture fixture;
  for (const bool killed : {false, true}) {
    SCOPED_TRACE(killed ? "signal" : "exit");
    Proxied source;
    SupervisorOptions options =
        Options(killed ? std::filesystem::path(EPOCHFLOW_TASK_BIN)
                       : fixture.Mode("exit-without-result"));
    if (killed) options.fault = "crash-after-effect";
    std::string log;
    options.log = [&](std::string_view line) { log += std::string(line) + "\n"; };
    RunWith(source, source.Submit(kPayment), options);
    const char* how = killed ? "task killed by signal 9 (SIGKILL)"
                             : "task exited with status 3 without a result";
    EXPECT_NE(log.find(std::format("job=1 generation=1: {}", how)), std::string::npos) << log;
    ExpectNoChildren();
  }
}

// The worst case of the cancellation bound: the last successful renewal is
// answered late and the next one is dropped, so the loss is seen only about when
// the coordinator reclaims the job. The old group, which ignores SIGTERM, is
// gone within the grace of that (I16).
TEST(Supervisor, GroupDeadBeforeReassignmentPlusGrace) {
  Fixture fixture;
  LosingSource source;
  source.drop_renewals = true;
  source.store.Submit({"x", 3});
  SupervisorOptions options = Options(fixture.Mode("ignore-sigterm"));
  options.kill_grace = milliseconds{300};
  Supervisor supervisor(options, source);
  supervisor.SelfCheck();
  std::chrono::steady_clock::time_point dead;
  Worker worker(source,
                [&](const Assignment& a, std::stop_token lost) {
                  HandlerResult result = supervisor.Run(a, lost);
                  dead = std::chrono::steady_clock::now();
                  return result;
                },
                "w", {});
  std::chrono::steady_clock::time_point reassigned;
  std::jthread coordinator([&](std::stop_token stop) {
    bool taken = false;  // by the worker under test
    while (!stop.stop_requested()) {
      const auto job = source.store.Get(1);
      taken = taken || job->state == JobState::kRunning;
      if (taken && source.store.ReclaimExpired() > 0) {
        reassigned = std::chrono::steady_clock::now();
        return;
      }
      std::this_thread::sleep_for(milliseconds{5});
    }
  });
  EXPECT_TRUE(worker.RunOnce());
  ASSERT_TRUE(WaitUntil([&] { return source.store.Get(1)->state == JobState::kPending; }));
  coordinator.join();
  EXPECT_EQ(source.renewals, 2);
  EXPECT_LE(dead - reassigned, options.kill_grace + milliseconds{100});
  // The loss was seen late: nearly the whole grace ran after the reclaim.
  EXPECT_GE(dead - reassigned, options.kill_grace - milliseconds{100});
  EXPECT_EQ(source.reports, 0);
  ExpectNoChildren();
}

}  // namespace
}  // namespace epochflow::testing
