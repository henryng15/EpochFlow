// A stand-in for epochflow-task that misbehaves on purpose, for supervisor
// tests. The behaviour is the name it was started as (tests make symlinks).

#include "ipc/channel.h"
#include "ipc/frame.h"
#include "ipc/task_process.h"

#include "epochflow/task/v1/task.pb.h"

#include <dirent.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <format>
#include <fstream>
#include <set>
#include <string>
#include <thread>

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

void Sleep() {
  while (true) ::pause();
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
  if (mode == "no-hello-hang") Sleep();
  v1::ChildMessage hello;
  hello.mutable_hello()->set_protocol_version(epochflow::ipc::kTaskProtocolVersion +
                                              (mode == "wrong-version" ? 1 : 0));
  if (mode == "bad-hello") hello.mutable_result()->set_succeeded("early");
  // Before TaskStart can arrive, so that no SIGTERM races it.
  if (mode == "ignore-sigterm") ::signal(SIGTERM, SIG_IGN);
  channel.Send(hello);

  if (mode == "never-read") Sleep();
  if (mode == "slow-reader") std::this_thread::sleep_for(milliseconds{300});
  v1::SupervisorMessage message;
  try {
    channel.Receive(message);
  } catch (const epochflow::ipc::ChannelClosed&) {
    return 0;
  }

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
  if (mode == "hang" || mode == "ignore-sigterm") Sleep();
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
  channel.Send(reply);
  if (mode == "hang-after-result") Sleep();
  return 0;
}
