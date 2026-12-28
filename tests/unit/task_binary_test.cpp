// The real epochflow-task binary, driven by a scripted supervisor over the
// socket it inherits as fd 3.

#include "blob/fs_blob_store.h"
#include "ipc/channel.h"
#include "ipc/task_process.h"
#include "store/in_memory_job_store.h"
#include "support/manual_clock.h"
#include "worker/tasks.h"

#include "epochflow/task/v1/task.pb.h"

#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <sys/prctl.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <format>
#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

namespace epochflow::testing {
namespace {

namespace v1 = epochflow::task::v1;
using std::chrono::milliseconds;

// A spawned task, killed and reaped when it goes out of scope.
class Task {
 public:
  explicit Task(pid_t claimed_parent = ::getpid(), const char* preload = nullptr) {
    int fds[2];
    EXPECT_EQ(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, fds), 0);
    fd_ = fds[0];
    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_adddup2(&actions, fds[1], 3);
    std::string binary = EPOCHFLOW_TASK_BIN;
    std::string parent = std::format("--parent-pid={}", claimed_parent);
    char* argv[] = {binary.data(), parent.data(), nullptr};
    std::vector<char*> env;
    for (char** var = environ; *var != nullptr; ++var) env.push_back(*var);
    std::string load = preload == nullptr ? "" : std::format("LD_PRELOAD={}", preload);
    if (preload != nullptr) env.push_back(load.data());
    env.push_back(nullptr);
    EXPECT_EQ(::posix_spawn(&pid_, binary.c_str(), &actions, nullptr, argv, env.data()), 0);
    posix_spawn_file_actions_destroy(&actions);
    ::close(fds[1]);
    channel_ = std::make_unique<ipc::Channel>(fd_);
  }
  ~Task() {
    if (pid_ > 0) {
      ::kill(pid_, SIGKILL);
      ::waitpid(pid_, nullptr, 0);
    }
    Close();
  }
  Task(const Task&) = delete;

  pid_t pid() const { return pid_; }
  void Close() {
    if (fd_ >= 0) ::close(fd_);
    fd_ = -1;
  }
  bool Readable(milliseconds timeout) {
    pollfd p{fd_, POLLIN, 0};
    return ::poll(&p, 1, static_cast<int>(timeout.count())) == 1;
  }
  // The next message; a test failure and an empty message if none arrives.
  v1::ChildMessage Receive() {
    v1::ChildMessage message;
    if (!Readable(std::chrono::seconds{10})) {
      ADD_FAILURE() << "the task sent nothing";
      return message;
    }
    try {
      channel_->Receive(message);
    } catch (const std::exception& e) {
      ADD_FAILURE() << e.what();
    }
    return message;
  }
  // True if the task closed the socket without sending anything more.
  bool ClosedSilently() {
    char byte = 0;
    return Readable(std::chrono::seconds{10}) && ::recv(fd_, &byte, 1, 0) == 0;
  }
  void Send(const v1::SupervisorMessage& message) { channel_->Send(message); }
  void SendRaw(const std::string& bytes) {
    EXPECT_EQ(::send(fd_, bytes.data(), bytes.size(), MSG_NOSIGNAL),
              static_cast<ssize_t>(bytes.size()));
  }
  // Exit status, or -1 for a signal or a task still running after 10 s.
  int Wait() {
    for (int i = 0; i < 1000; ++i) {
      int status = 0;
      if (::waitpid(pid_, &status, WNOHANG) == pid_) {
        pid_ = -1;
        return WIFEXITED(status) ? WEXITSTATUS(status) : -1;
      }
      std::this_thread::sleep_for(milliseconds{10});
    }
    return -1;
  }

 private:
  int fd_ = -1;
  pid_t pid_ = -1;
  std::unique_ptr<ipc::Channel> channel_;
};

v1::SupervisorMessage Start(const std::string& payload, std::int64_t work_ms = 0) {
  v1::SupervisorMessage m;
  auto& start = *m.mutable_start();
  start.set_job_id(1);
  start.set_generation(1);
  start.set_attempt(1);
  start.set_lease_ms(10000);
  start.set_payload(payload);
  start.mutable_config()->set_work_ms(work_ms);
  start.mutable_config()->set_worker_id("w");
  start.mutable_config()->set_commit_attempts(3);
  return m;
}

TEST(TaskBinary, ExitsIfParentIsWrong) {
  Task task(::getpid() + 1);
  EXPECT_TRUE(task.ClosedSilently());
  EXPECT_GT(task.Wait(), 0);
}

TEST(TaskBinary, SendsNothingBeforeTaskStart) {
  Task task;
  const v1::ChildMessage hello = task.Receive();
  ASSERT_TRUE(hello.has_hello());
  EXPECT_EQ(hello.hello().protocol_version(), ipc::kTaskProtocolVersion);
  EXPECT_FALSE(task.Readable(milliseconds{200}));
  if (::geteuid() != 0) {  // not dumpable: its /proc files are root's
    EXPECT_LT(::open(std::format("/proc/{}/environ", task.pid()).c_str(), O_RDONLY), 0);
    EXPECT_EQ(errno, EACCES);
  } else {
    std::cout << "skipping the non-dumpable check: running as root, which can read any /proc\n";
  }
  // A supervisor that only wanted the version check just closes the socket.
  task.Close();
  EXPECT_EQ(task.Wait(), 0);
}

TEST(TaskBinary, ChannelIsCloseOnExecWhileRunning) {
  // The shim keeps the task dumpable, so its /proc files stay readable.
  Task task(::getpid(), EPOCHFLOW_KEEP_DUMPABLE_LIB);
  ASSERT_TRUE(task.Receive().has_hello());
  std::ifstream info(std::format("/proc/{}/fdinfo/3", task.pid()));
  std::string key;
  std::string value;
  while (info >> key >> value && key != "flags:") {
  }
  ASSERT_EQ(key, "flags:");
  EXPECT_NE(std::stoul(value, nullptr, 8) & O_CLOEXEC, 0u);
}

TEST(TaskBinary, EchoMatchesThreadMode) {
  const std::string payload("hello \xff\x80 world");
  ManualClock clock;
  InMemoryJobStore store(clock);
  StoreWorkSource source(store, std::chrono::seconds{10});
  store.Submit({payload, 3});
  const auto assignment = source.Acquire("w");
  ASSERT_TRUE(assignment);
  const HandlerResult thread = MakeTaskHandler(source, {})(*assignment, std::stop_token{});

  Task task;
  ASSERT_TRUE(task.Receive().has_hello());
  task.Send(Start(payload));
  const v1::ChildMessage result = task.Receive();
  ASSERT_TRUE(result.result().has_succeeded());
  EXPECT_EQ(result.result().succeeded(), std::get<JobSucceeded>(thread).result);
  EXPECT_TRUE(task.ClosedSilently());
  EXPECT_EQ(task.Wait(), 0);
}

TEST(TaskBinary, SigtermRequestsStop) {
  Task task;
  ASSERT_TRUE(task.Receive().has_hello());
  task.Send(Start("x", /*work_ms=*/60000));
  EXPECT_FALSE(task.Readable(milliseconds{100}));
  ASSERT_EQ(::kill(task.pid(), SIGTERM), 0);
  const v1::ChildMessage result = task.Receive();
  ASSERT_TRUE(result.result().has_failed());
  EXPECT_EQ(result.result().failed().reason(), "lease lost");
  EXPECT_TRUE(result.result().failed().retryable());
  EXPECT_EQ(task.Wait(), 0);
}

TEST(TaskBinary, ThrowingHandlerIsRetryableFailure) {
  Task task;
  ASSERT_TRUE(task.Receive().has_hello());
  task.Send(Start("task=payment;account=a;amount_cents=1"));
  ASSERT_EQ(task.Receive().apply_ledger().operation_id(), "job-1");
  v1::SupervisorMessage failed;
  failed.set_call_failed("boom");
  task.Send(failed);
  const v1::ChildMessage result = task.Receive();
  ASSERT_TRUE(result.result().has_failed());
  EXPECT_EQ(result.result().failed().reason(), "handler threw: proxied call failed: boom");
  EXPECT_TRUE(result.result().failed().retryable());
  EXPECT_EQ(task.Wait(), 0);
}

TEST(TaskBinary, WrongReplyExitsWithoutResult) {
  Task task;
  ASSERT_TRUE(task.Receive().has_hello());
  task.Send(Start("task=payment;account=a;amount_cents=1"));
  ASSERT_TRUE(task.Receive().has_apply_ledger());
  v1::SupervisorMessage wrong;
  wrong.mutable_confirm_external()->set_status(v1::STATUS_ACCEPTED);
  task.Send(wrong);
  EXPECT_TRUE(task.ClosedSilently());
  EXPECT_GT(task.Wait(), 0);
}

TEST(TaskBinary, WrongReplyDuringTrainExitsPromptly) {
  char dir[] = "/tmp/epochflow-task-XXXXXX";
  ASSERT_NE(::mkdtemp(dir), nullptr);
  ASSERT_TRUE(blob::FsBlobStore::Initialize(dir, "test").ok());
  {
    Task task;
    ASSERT_TRUE(task.Receive().has_hello());
    // Far more steps than could run before the deadline below.
    v1::SupervisorMessage start =
        Start("task=train;steps=1000000000;state_mib=1;seed=1;checkpoint_every=1");
    start.mutable_start()->mutable_config()->set_blob_dir(dir);
    task.Send(start);
    ASSERT_TRUE(task.Receive().has_commit_checkpoint());
    v1::SupervisorMessage wrong;
    wrong.mutable_confirm_external()->set_status(v1::STATUS_ACCEPTED);
    const auto sent = std::chrono::steady_clock::now();
    task.Send(wrong);
    EXPECT_TRUE(task.ClosedSilently());  // no Result, no further commit
    EXPECT_EQ(task.Wait(), 1);
    // ThreadSanitizer sleeps a second in _exit while other threads exist.
    EXPECT_LT(std::chrono::steady_clock::now() - sent, std::chrono::seconds{3});
  }
  std::filesystem::remove_all(dir);
}

TEST(TaskBinary, FrameRightAfterTaskStartIsFatal) {
  Task task;
  ASSERT_TRUE(task.Receive().has_hello());
  v1::SupervisorMessage extra;
  extra.mutable_confirm_external()->set_status(v1::STATUS_ACCEPTED);
  // One write, so both frames are there when TaskStart is read.
  task.SendRaw(ipc::EncodeFrame(Start("x")) + ipc::EncodeFrame(extra));
  EXPECT_TRUE(task.ClosedSilently());
  EXPECT_EQ(task.Wait(), 1);
}

// True if the task exits 1 on this TaskStart without sending anything.
bool Refuses(const v1::SupervisorMessage& start) {
  Task task;
  EXPECT_TRUE(task.Receive().has_hello());
  task.Send(start);
  return task.ClosedSilently() && task.Wait() == 1;
}

// The faults that belong to the worker, and unknown names, are refused.
TEST(TaskBinary, RejectsFaultSettingsItCannotInject) {
  std::vector<v1::SupervisorMessage> starts(4, Start("x"));
  starts[0].mutable_start()->mutable_config()->set_fault("lose-confirm");
  starts[1].mutable_start()->mutable_config()->set_fault("no-such-fault");
  starts[2].mutable_start()->mutable_config()->set_fault_skip(-1);
  starts[3].mutable_start()->mutable_config()->set_fault_count(-1);
  for (const auto& start : starts) {
    SCOPED_TRACE(start.start().config().DebugString());
    EXPECT_TRUE(Refuses(start));
  }
}

TEST(TaskBinary, RejectsNegativeSettings) {
  std::vector<v1::SupervisorMessage> starts(3, Start("x"));
  starts[0].mutable_start()->mutable_config()->set_blob_reserve_bytes(-1);
  starts[1].mutable_start()->mutable_config()->set_load_failure_backoff_ms(-1);
  starts[2].mutable_start()->mutable_config()->set_commit_backoff_ms(-1);
  for (const auto& start : starts) {
    SCOPED_TRACE(start.start().config().DebugString());
    EXPECT_TRUE(Refuses(start));
  }
}

// The flags an exec or a fault would reveal are checked in a forked child.
TEST(TaskProcess, HardeningIsApplied) {
  const pid_t parent = ::getpid();
  const pid_t child = ::fork();
  ASSERT_GE(child, 0);
  if (child == 0) {
    int fds[2];
    if (::socketpair(AF_UNIX, SOCK_STREAM, 0, fds) != 0) ::_exit(2);
    const int fd = fds[0];
    int signal = 0;
    const bool ok = ipc::HardenTaskProcess(parent, fd) && ::prctl(PR_GET_DUMPABLE) == 0 &&
                    ::prctl(PR_GET_PDEATHSIG, &signal) == 0 && signal == SIGKILL &&
                    (::fcntl(fd, F_GETFD) & FD_CLOEXEC) != 0 &&
                    !ipc::HardenTaskProcess(parent + 1, fd);
    ::_exit(ok ? 0 : 1);
  }
  int status = 0;
  ASSERT_EQ(::waitpid(child, &status, 0), child);
  EXPECT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

TEST(TaskProcess, ChannelIsMadeBlocking) {
  const pid_t parent = ::getpid();
  const pid_t child = ::fork();
  ASSERT_GE(child, 0);
  if (child == 0) {
    int fds[2];
    if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fds) != 0) ::_exit(2);
    const bool ok = ipc::HardenTaskProcess(parent, fds[0]) &&
                    (::fcntl(fds[0], F_GETFL) & O_NONBLOCK) == 0;
    ::_exit(ok ? 0 : 1);
  }
  int status = 0;
  ASSERT_EQ(::waitpid(child, &status, 0), child);
  EXPECT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

TEST(TaskProcess, RejectsANonSocketChannel) {
  const pid_t parent = ::getpid();
  const pid_t child = ::fork();
  ASSERT_GE(child, 0);
  if (child == 0) {
    try {
      ipc::HardenTaskProcess(parent, ::open("/dev/null", O_RDONLY));
    } catch (const std::system_error&) {
      ::_exit(0);
    }
    ::_exit(1);
  }
  int status = 0;
  ASSERT_EQ(::waitpid(child, &status, 0), child);
  EXPECT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0);
}

}  // namespace
}  // namespace epochflow::testing
