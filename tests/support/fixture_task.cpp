// A stand-in for epochflow-task that misbehaves on purpose, for supervisor
// tests. The behaviour is the name it was started as (tests make symlinks).

#include "ipc/channel.h"
#include "ipc/frame.h"
#include "ipc/task_process.h"

#include "epochflow/task/v1/task.pb.h"

#include <dirent.h>
#include <signal.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <format>
#include <fstream>
#include <memory>
#include <new>
#include <set>
#include <string>
#include <thread>
#include <vector>

namespace {

namespace v1 = epochflow::task::v1;
using std::chrono::milliseconds;

// Signal mask, ignored signals, open descriptors and process group.
std::string State() {
  std::ifstream status("/proc/self/status");
  std::string key;
  std::string value;
  std::string blocked;
  std::string ignored;
  while (status >> key) {
    if (key == "SigBlk:") status >> blocked;
    if (key == "SigIgn:") status >> ignored;
  }
  status.close();  // its descriptor is not an inherited one
  std::set<int> fds;
  DIR* dir = ::opendir("/proc/self/fd");
  while (const dirent* entry = ::readdir(dir)) {
    const int fd = std::atoi(entry->d_name);
    if (entry->d_name[0] != '.' && fd != ::dirfd(dir)) fds.insert(fd);
  }
  ::closedir(dir);
  std::string list;
  for (const int fd : fds) list += std::format("{},", fd);
  return std::format("blocked={} ignored={} fds={} group_leader={}", blocked, ignored, list,
                     ::getpgrp() == ::getpid());
}

[[noreturn]] void Sleep() {
  while (true) ::pause();
}

v1::ChildMessage Begin(const std::string& operation) {
  v1::ChildMessage message;
  message.mutable_begin_external()->set_operation_id(operation);
  message.mutable_begin_external()->set_request("request");
  return message;
}

v1::ChildMessage Confirm(const std::string& operation) {
  v1::ChildMessage message;
  auto& body = *message.mutable_confirm_external();
  body.set_operation_id(operation);
  body.set_request("request");
  body.set_confirmation("confirmation");
  return message;
}

// Ends the process badly, without a result, by `kind`.
[[noreturn]] void End(const std::string& kind) {
  const auto die = [](int signal) {
    ::signal(signal, SIG_DFL);  // a sanitizer may have its own handler
    ::raise(signal);
  };
  if (kind == "segv") die(SIGSEGV);
  if (kind == "abrt") die(SIGABRT);
  if (kind == "kill") die(SIGKILL);
  if (kind == "exit0") ::_exit(0);
  if (kind == "exit3") ::_exit(3);
  if (kind == "oversize") {
    // A header claiming more than the largest frame.
    const char header[] = {0x7f, '\xff', '\xff', '\xff'};
    if (::send(3, header, sizeof(header), MSG_NOSIGNAL) < 0) ::_exit(1);
    Sleep();
  }
  // A frame whose body is not a message.
  const char garbage[] = {0, 0, 0, 4, '\xff', '\xff', '\xff', '\xff'};
  if (::send(3, garbage, sizeof(garbage), MSG_NOSIGNAL) < 0) ::_exit(1);
  Sleep();
}

// Starts "job-1", records the provider charge in `charges` and never confirms.
int ChargeAndHang(epochflow::ipc::Channel& channel, const std::string& charges) {
  v1::ChildMessage request = Begin("job-1");
  request.mutable_begin_external()->set_request("account=a;amount_cents=5");
  channel.Send(request);
  v1::SupervisorMessage answer;
  channel.Receive(answer);
  std::ofstream(charges, std::ios::app) << "job-1 charged" << std::endl;
  Sleep();
}

// Applies one ledger entry, waits for the SIGTERM of a cancel, and reports the
// reply's status.
int ApplyThenAwaitCancel(epochflow::ipc::Channel& channel, const sigset_t& sigterm) {
  v1::ChildMessage request;
  request.mutable_apply_ledger()->set_operation_id("op");
  request.mutable_apply_ledger()->set_account("a");
  channel.Send(request);
  v1::SupervisorMessage answer;
  channel.Receive(answer);
  int signal = 0;
  ::sigwait(&sigterm, &signal);
  v1::ChildMessage reply;
  reply.mutable_result()->set_succeeded(
      std::to_string(answer.apply_ledger().status()));
  channel.Send(reply);
  return 0;
}

// A task that starts an external operation and then ends badly, by `mode`.
int External(epochflow::ipc::Channel& channel, const std::string& mode, const sigset_t& sigterm) {
  v1::SupervisorMessage answer;
  if (mode == "confirm-without-start") {
    channel.Send(Confirm("op"));
    channel.Receive(answer);
    Sleep();
  }
  channel.Send(Begin("op"));
  channel.Receive(answer);
  if (mode.starts_with("begin-end-")) End(mode.substr(10));
  if (mode == "begin-then-die") return 3;
  if (mode == "begin-hang") Sleep();
  if (mode == "begin-late-confirm") {
    // The confirmation is written after the SIGTERM and then the task hangs.
    int signal = 0;
    ::sigwait(&sigterm, &signal);
    std::this_thread::sleep_for(milliseconds{100});
    channel.Send(Confirm("op"));
    Sleep();
  }
  if (mode == "begin-confirm-die") {
    channel.Send(Confirm("op"));
    return 3;
  }
  if (mode == "begin-confirm-confirm-die") {
    channel.Send(Confirm("op"));
    channel.Send(Confirm("op"));
    return 3;
  }
  if (mode == "begin-commit-commit-die") {
    v1::ChildMessage request;
    request.mutable_commit_checkpoint()->set_step(1);
    request.mutable_commit_checkpoint()->set_digest(std::string(32, 'd'));
    request.mutable_commit_checkpoint()->set_size_bytes(9);
    channel.Send(request);
    channel.Send(request);
    return 3;
  }
  if (mode == "begin-half-confirm") {
    const std::string frame = epochflow::ipc::EncodeFrame(Confirm("op"));
    if (::send(3, frame.data(), frame.size() / 2, MSG_NOSIGNAL) < 0) return 1;
    return 3;
  }
  if (mode == "begin-then-begin") {
    channel.Send(Begin("second"));
    return 3;
  }
  v1::ChildMessage reply;
  if (mode == "begin-failed-result") {
    reply.mutable_result()->mutable_failed()->set_reason("gave up");
  } else {
    reply.mutable_result()->set_succeeded("done");
  }
  channel.Send(reply);
  return 0;
}

// One checkpoint commit; the result is the reply's status.
int Commit(epochflow::ipc::Channel& channel, const std::string& mode) {
  v1::ChildMessage request;
  auto& commit = *request.mutable_commit_checkpoint();
  commit.set_step(7);
  commit.set_digest(std::string(mode == "commit-short-digest" ? 31 : 32, 'd'));
  commit.set_size_bytes(9);
  channel.Send(request);
  v1::SupervisorMessage answer;
  channel.Receive(answer);
  v1::ChildMessage reply;
  reply.mutable_result()->set_succeeded(
      std::to_string(answer.commit_checkpoint().status()));
  channel.Send(reply);
  return 0;
}

// Waits for the SIGTERM of a cancel, then asks for one of each new operation;
// the result is the statuses of the replies.
int AfterCancel(epochflow::ipc::Channel& channel, const sigset_t& sigterm) {
  int signal = 0;
  ::sigwait(&sigterm, &signal);
  v1::SupervisorMessage apply, begin, commit;
  v1::ChildMessage request;
  request.mutable_apply_ledger()->set_operation_id("op");
  channel.Send(request);
  channel.Receive(apply);
  channel.Send(Begin("op"));
  channel.Receive(begin);
  request.mutable_commit_checkpoint()->set_step(1);
  request.mutable_commit_checkpoint()->set_digest(std::string(32, 'd'));
  request.mutable_commit_checkpoint()->set_size_bytes(9);
  channel.Send(request);
  channel.Receive(commit);
  v1::ChildMessage reply;
  reply.mutable_result()->set_succeeded(
      std::format("{} {} {}", static_cast<int>(apply.apply_ledger().status()),
                  static_cast<int>(begin.begin_external().status()),
                  static_cast<int>(commit.commit_checkpoint().status())));
  channel.Send(reply);
  return 0;
}

}  // namespace

int main(int argc, char** argv) {
  const std::string mode = std::filesystem::path(argv[0]).filename();
  const std::string state = State();  // before anything changes it
  if (argc != 2) return 2;
  const auto parent = static_cast<pid_t>(std::atoi(argv[1] + std::string("--parent-pid=").size()));
  if (!epochflow::ipc::HardenTaskProcess(parent, 3)) return 1;
  epochflow::ipc::Channel channel(3);

  if (mode == "no-hello-exit") return 3;
  if (mode == "no-hello-hang" || mode == "startup") Sleep();
  v1::ChildMessage hello;
  hello.mutable_hello()->set_protocol_version(epochflow::ipc::kTaskProtocolVersion +
                                              (mode == "wrong-version" ? 1 : 0));
  if (mode == "bad-hello") hello.mutable_result()->set_succeeded("early");
  // Before TaskStart can arrive, so that no SIGTERM races it.
  if (mode.starts_with("ignore-sigterm") || mode == "begin-charge-hang") {
    ::signal(SIGTERM, SIG_IGN);
  }
  sigset_t sigterm;
  sigemptyset(&sigterm);
  sigaddset(&sigterm, SIGTERM);
  if (mode == "after-cancel" || mode == "begin-late-confirm" || mode == "apply-then-await-cancel" ||
      mode == "fail-after-term-final" || mode == "succeed-after-term") {
    ::sigprocmask(SIG_BLOCK, &sigterm, nullptr);
  }
  channel.Send(hello);

  if (mode == "never-read") Sleep();
  if (mode == "slow-reader") std::this_thread::sleep_for(milliseconds{300});
  v1::SupervisorMessage message;
  try {
    channel.Receive(message);
  } catch (const epochflow::ipc::ChannelClosed&) {
    return 0;
  }

  if (mode == "begin-charge-hang") {
    return ChargeAndHang(channel, message.start().config().provider_log());
  }
  if (mode.starts_with("begin-") || mode == "confirm-without-start") return External(channel, mode, sigterm);
  if (mode == "apply-then-await-cancel") return ApplyThenAwaitCancel(channel, sigterm);
  if (mode.starts_with("end-")) End(mode.substr(4));
  if (mode == "succeed-after-term") {
    int signal = 0;
    ::sigwait(&sigterm, &signal);
    v1::ChildMessage last;
    last.mutable_result()->set_succeeded("finished");
    channel.Send(last);
    return 0;
  }
  if (mode == "report-limits" || mode == "allocate") {
    v1::ChildMessage last;
    if (mode == "report-limits") {
      rlimit core{}, address{};
      if (::getrlimit(RLIMIT_CORE, &core) != 0 || ::getrlimit(RLIMIT_AS, &address) != 0) return 1;
      last.mutable_result()->set_succeeded(std::format(
          "core={} address={}", static_cast<std::uint64_t>(core.rlim_cur),
          static_cast<std::uint64_t>(address.rlim_cur)));
    } else {
      // Up to 1 GiB, written so that it is resident.
      constexpr std::size_t kChunk = 16 << 20;
      std::vector<std::unique_ptr<char[]>> held;
      try {
        for (int i = 0; i < 64; ++i) {
          held.push_back(std::make_unique_for_overwrite<char[]>(kChunk));
          std::memset(held.back().get(), 1, kChunk);
        }
        last.mutable_result()->set_succeeded("allocated 1 GiB");
      } catch (const std::bad_alloc&) {
        held.clear();
        auto& failed = *last.mutable_result()->mutable_failed();
        failed.set_reason("allocation failed");
        failed.set_retryable(true);
      }
    }
    channel.Send(last);
    return 0;
  }
  // A failed result that must not be retried: after the SIGTERM of a cancel, or
  // at once and then a hang.
  if (mode == "fail-after-term-final" || mode == "fail-and-hang") {
    if (mode == "fail-after-term-final") {
      int signal = 0;
      ::sigwait(&sigterm, &signal);
    }
    v1::ChildMessage last;
    auto& failed = *last.mutable_result()->mutable_failed();
    failed.set_reason("gave up");
    failed.set_backoff_ms(100);
    channel.Send(last);
    if (mode == "fail-and-hang") Sleep();
    return 0;
  }

  if (mode.starts_with("commit")) return Commit(channel, mode);
  if (mode == "after-cancel") return AfterCancel(channel, sigterm);

  v1::ChildMessage reply;
  std::string result = state;
  if (mode == "sequential-requests" || mode == "pipelined-requests") {
    v1::ChildMessage request;
    request.mutable_apply_ledger()->set_operation_id("op");
    const std::string frame = epochflow::ipc::EncodeFrame(request);
    v1::SupervisorMessage answer;
    if (mode == "pipelined-requests") {
      const std::string both = frame + frame;  // one write, no wait
      if (::send(3, both.data(), both.size(), MSG_NOSIGNAL) < 0) return 1;
      channel.Receive(answer);
    } else {
      channel.Send(request);
      channel.Receive(answer);
      channel.Send(request);
    }
    channel.Receive(answer);
    result = "answered twice";
  }
  if (mode == "slow-reader") result = std::to_string(message.start().payload().size());
  // Two (or three) grandchildren that inherit the ignored SIGTERM; the payload
  // names the file that gets their pids.
  if (mode == "ignore-sigterm-grandchildren" || mode == "ignore-sigterm-3-grandchildren") {
    std::vector<pid_t> grandchildren(mode.find("-3-") != std::string::npos ? 3 : 2);
    for (pid_t& child : grandchildren) {
      child = ::fork();
      if (child == 0) Sleep();
    }
    std::ofstream pids(message.start().payload());
    for (const pid_t child : grandchildren) pids << child << ' ';
    pids << std::endl;
    Sleep();
  }
  if (mode == "ignore-sigterm-close-channel") ::close(3);
  // Uses a whole core until killed.
  if (mode == "spin") {
    std::atomic<std::uint64_t> turns{0};
    while (true) {
      turns.fetch_add(1, std::memory_order_relaxed);
    }
  }
  if (mode == "hang" || mode == "ignore-sigterm" || mode == "ignore-sigterm-close-channel") Sleep();
  if (mode == "exit-without-result") return 3;
  if (mode == "grandchild" || mode == "setsid") {
    ::signal(SIGTERM, SIG_IGN);
    int ready[2];
    if (::pipe(ready) != 0) return 1;
    const pid_t grandchild = ::fork();
    if (grandchild == 0) {
      if (mode == "setsid") ::setsid();
      if (::write(ready[1], "x", 1) != 1) ::_exit(1);
      Sleep();
    }
    char byte = 0;
    if (::read(ready[0], &byte, 1) != 1) return 1;
    result = std::to_string(grandchild);
  }
  reply.mutable_result()->set_succeeded(result);
  if (mode.starts_with("backoff-")) {
    auto& failed = *reply.mutable_result()->mutable_failed();
    failed.set_reason("x");
    failed.set_retryable(true);
    failed.set_backoff_ms(mode == "backoff-negative" ? -1 : 3'600'000);
  }
  channel.Send(reply);
  if (mode == "hang-after-result") Sleep();
  return 0;
}
