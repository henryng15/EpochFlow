#include "worker/supervisor.h"

#include "ipc/frame.h"

#include "epochflow/task/v1/task.pb.h"

#include <poll.h>
#include <signal.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <string.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <format>
#include <map>
#include <optional>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <utility>

namespace epochflow {

namespace {

namespace v1 = epochflow::task::v1;
using Steady = std::chrono::steady_clock;
using std::chrono::milliseconds;

std::string Errno(const char* what) {
  return std::format("{}: {}", what, std::generic_category().message(errno));
}

// Milliseconds until `deadline` for poll, never negative.
int Remaining(Steady::time_point deadline) {
  const auto left = std::chrono::ceil<milliseconds>(deadline - Steady::now());
  return static_cast<int>(std::max(milliseconds{0}, left).count());
}

// The settings of one assignment, every field set: proto3 zeros are used as
// given.
v1::SupervisorMessage TaskStartFor(const Assignment& a, const SupervisorOptions& options,
                                   bool with_fault) {
  v1::SupervisorMessage message;
  auto& start = *message.mutable_start();
  start.set_job_id(a.job_id);
  start.set_generation(a.generation);
  start.set_attempt(a.attempt);
  start.set_lease_ms(a.lease.count());
  start.set_payload(a.payload);
  for (const CheckpointRef& ref : a.checkpoints) {
    auto& out = *start.add_checkpoints();
    out.set_step(ref.step);
    out.set_generation(ref.generation);
    out.set_digest(std::string(ref.digest.begin(), ref.digest.end()));
    out.set_size_bytes(ref.size_bytes);
  }
  auto& config = *start.mutable_config();
  config.set_work_ms(options.work.count());
  config.set_work_after_effect_ms(options.work_after_effect.count());
  config.set_provider_log(options.provider_log);
  config.set_blob_dir(options.blob_dir);
  config.set_blob_reserve_bytes(options.blob_reserve_bytes);
  config.set_worker_id(options.worker_id);
  config.set_load_failure_backoff_ms(options.artifact_failure_backoff.count());
  config.set_log_steps(options.log_steps);
  config.set_commit_attempts(options.commit_attempts);
  config.set_commit_backoff_ms(options.commit_backoff.count());
  if (with_fault) {
    config.set_fault(options.fault);
    config.set_fault_skip(options.fault_skip);
    config.set_fault_count(options.fault_count);
  }
  return message;
}

v1::ExternalState ToProto(ExternalState state) {
  switch (state) {
    case ExternalState::kStart:
      return v1::EXTERNAL_STATE_START;
    case ExternalState::kInDoubt:
      return v1::EXTERNAL_STATE_IN_DOUBT;
    case ExternalState::kConfirmed:
      return v1::EXTERNAL_STATE_CONFIRMED;
    case ExternalState::kFailed:
      return v1::EXTERNAL_STATE_FAILED;
  }
  return v1::EXTERNAL_STATE_UNSPECIFIED;
}

v1::Status ToProto(CheckpointStatus status) {
  switch (status) {
    case CheckpointStatus::kAccepted:
      return v1::STATUS_ACCEPTED;
    case CheckpointStatus::kNotFound:
      return v1::STATUS_NOT_FOUND;
    case CheckpointStatus::kStale:
      return v1::STATUS_STALE;
    case CheckpointStatus::kConflict:
      return v1::STATUS_CONFLICT;
    case CheckpointStatus::kBlobMissing:
      return v1::STATUS_BLOB_MISSING;
    case CheckpointStatus::kUnsupported:
      return v1::STATUS_UNSUPPORTED;
  }
  return v1::STATUS_UNSPECIFIED;
}

v1::Status ToProto(CommitStatus status) {
  switch (status) {
    case CommitStatus::kAccepted:
      return v1::STATUS_ACCEPTED;
    case CommitStatus::kNotFound:
      return v1::STATUS_NOT_FOUND;
    case CommitStatus::kStale:
      return v1::STATUS_STALE;
    case CommitStatus::kConflict:
      return v1::STATUS_CONFLICT;
  }
  return v1::STATUS_UNSPECIFIED;
}

HandlerResult ToHandlerResult(const v1::TaskResult& result) {
  switch (result.outcome_case()) {
    case v1::TaskResult::kSucceeded:
      return JobSucceeded{result.succeeded()};
    case v1::TaskResult::kFailed:
      return JobFailed{result.failed().reason(), result.failed().retryable(),
                       milliseconds{result.failed().backoff_ms()}};
    default:
      return JobUnknown{result.unknown()};
  }
}

std::string DescribeExit(int status) {
  if (WIFSIGNALED(status)) {
    const int signal = WTERMSIG(status);
    const char* name = ::sigabbrev_np(signal);
    return std::format("task killed by signal {} (SIG{})", signal, name ? name : "?");
  }
  return std::format("task exited with status {} without a result", WEXITSTATUS(status));
}

// Retryable after a delay, so that a restart loop spends at most one attempt per
// backoff, and the worker takes no further job (ADR 0012).
JobFailed WorkerFault(const SupervisorOptions& options, const std::string& why) {
  return {"worker-local fault: " + why, true, options.artifact_failure_backoff,
          /*exit_worker=*/true};
}

}  // namespace

// One spawned task, from the spawn until its process group is gone. Used by one
// thread.
class Supervisor::Session {
 public:
  explicit Session(Supervisor& owner)
      : options_(owner.options_), source_(owner.source_), api_(owner.api_),
        shutdowns_(owner.shutdowns_), fault_armed_(owner.fault_armed_), wake_(owner.wake_) {}
  // Kills and reaps whatever is left, on every path out (I14).
  ~Session() { Reap(); }
  Session(const Session&) = delete;

  // Empty, or why no task could be started.
  std::string Spawn() {
    const SpawnedTask task = SpawnTask(api_, options_.task_binary);
    if (!task.error.empty()) return task.error;
    pid_ = logged_pid_ = task.pid;
    fd_ = task.channel;
    pidfd_ = api_.PidfdOpen(pid_);
    if (pidfd_ < 0) return Errno("pidfd_open");
    return {};
  }

  // The self-check: a valid Hello and the limits applied, then the channel is
  // closed, which a task without TaskStart takes as its end. Empty, or why the
  // task must not be given work.
  std::string Check() {
    Watch();
    if (fault_.empty() && !limited_) fault_ = "the task ended before Hello";
    if (fault_.empty()) {
      Close(fd_);
      pollfd exited{pidfd_, POLLIN, 0};
      ::poll(&exited, 1, static_cast<int>(options_.kill_grace.count()));
    }
    return fault_;
  }

  HandlerResult Attempt(const Assignment& assignment, std::stop_token lease_lost) {
    assignment_ = &assignment;
    lease_lost_ = lease_lost;
    const std::stop_callback wake(lease_lost, [this] {
      const std::uint64_t one = 1;
      [[maybe_unused]] const ssize_t n = ::write(wake_, &one, sizeof(one));
    });
    try {
      Watch();
      KillAndDrain();
      Reap();
      RetryConfirms();
      return Classify();
    } catch (...) {
      // An open intent must not become the retryable failure that InvokeHandler
      // would make of this (I17). The group goes first (I14).
      Reap();
      RetryConfirms();
      if (!IntentOpen() || lease_lost_.stop_requested()) throw;
      SafeLog("task pid={}: the supervisor failed with an external intent open", logged_pid_);
      // Built beforehand: nothing here may throw, or the attempt would be
      // retried.
      return JobUnknown{std::move(failed_with_intent_)};
    }
  }

 private:
  enum class State { kStarting, kRunning, kCancelling, kFinishing };

  static void Close(int& fd) {
    if (fd >= 0) ::close(fd);
    fd = -1;
  }

  void Log(const std::string& line) const {
    if (options_.log) options_.log(std::format("worker={} {}", options_.worker_id, line));
  }

  bool CancelRequested() const {
    return assignment_ != nullptr &&
           (shutdowns_ > 0 || lease_lost_.stop_requested() || TimedOut());
  }

  bool TimedOut() const { return timeout_at_ && Steady::now() >= *timeout_at_; }

  // Until the next thing that is due: the armed deadline, or the task timeout
  // while it has not caused a cancel yet.
  int PollTimeout() const {
    std::optional<Steady::time_point> due = deadline_;
    if (state_ == State::kRunning && !cancelled_ && timeout_at_) {
      due = due ? std::min(*due, *timeout_at_) : *timeout_at_;
    }
    return due ? Remaining(*due) : -1;
  }

  // Runs the protocol until the task has exited or has to be killed.
  void Watch() {
    deadline_ = Steady::now() + options_.handshake_timeout;
    while (fault_.empty() && violation_.empty()) {
      // A further shutdown request while a grace is running ends it (FR-B10).
      // One snapshot: a request arriving now must not count as both the cause
      // and the further one.
      const int shutdowns = shutdowns_;
      if (assignment_ != nullptr && state_ != State::kStarting && deadline_ &&
          shutdowns > grace_shutdowns_) {
        Log(std::format("task pid={}: shutdown requested again; SIGKILL", pid_));
        return;
      }
      if (!cancelled_ && assignment_ != nullptr &&
          (shutdowns > 0 || lease_lost_.stop_requested() || TimedOut())) {
        cancelled_ = true;
        // No work has started: there is nothing to wind down.
        if (state_ == State::kStarting) return;
        if (state_ == State::kRunning) {
          state_ = State::kCancelling;
          // The first cause is the one named; a lost lease overrides it.
          if (shutdowns == 0) cause_ = "timeout";
          Log(std::format("task pid={}: cancelling ({}); SIGTERM", pid_, Cause()));
          api_.Kill(-pid_, SIGTERM);
          // A grace already running (the task closed its channel) is not
          // extended.
          const auto armed = deadline_;
          StartGrace(shutdowns);
          if (armed) deadline_ = std::min(*armed, *deadline_);
        }
      }
      const short events = static_cast<short>((eof_ ? 0 : POLLIN) | (outbox_.empty() ? 0 : POLLOUT));
      std::array<pollfd, 3> fds{pollfd{events == 0 ? -1 : fd_, events, 0},
                                pollfd{pidfd_, POLLIN, 0}, pollfd{wake_, POLLIN, 0}};
      if (::poll(fds.data(), fds.size(), PollTimeout()) < 0) {
        if (errno == EINTR) continue;
        throw std::system_error(errno, std::generic_category(), "poll");
      }
      if (fds[2].revents != 0) {
        std::uint64_t count = 0;
        [[maybe_unused]] const ssize_t n = ::read(wake_, &count, sizeof(count));
        continue;  // the cause first
      }
      // Exited: what it left is read after the group is killed, so that no
      // descendant can add to it, and as the last words of a dead task.
      if (fds[1].revents != 0 && state_ != State::kStarting) return;
      if ((fds[0].revents & POLLOUT) != 0) Flush();
      if (!eof_ && (fds[0].revents & (POLLIN | POLLHUP | POLLERR)) != 0) Read(shutdowns);
      // A self-check ends here.
      if (assignment_ == nullptr && limited_) return;
      if (fds[1].revents != 0) return;  // exited
      if (deadline_ && Steady::now() >= *deadline_) {
        if (state_ == State::kStarting) {
          fault_ = "the task sent no Hello in time";
        } else {
          Log(std::format("task pid={}: still running after the grace; SIGKILL", pid_));
        }
        return;
      }
    }
  }

  // The task has until the grace is over to exit. `shutdowns` are the requests
  // already acted on or older than the grace; a further one ends it at once.
  void StartGrace(int shutdowns) {
    deadline_ = Steady::now() + options_.kill_grace;
    grace_shutdowns_ = shutdowns;
  }

  // Reads once; false when nothing more can be read now. A grace started by
  // what is read counts `shutdowns`, the loop turn's snapshot, as older: a later
  // request ends it.
  bool Read(int shutdowns) {
    std::array<char, 64 * 1024> chunk;
    const ssize_t n = ::recv(fd_, chunk.data(), chunk.size(), 0);
    if (n < 0 && errno == EINTR) return true;
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) return false;
    if (n <= 0) {
      OnEof(shutdowns);
      return false;
    }
    decoder_.Feed({chunk.data(), static_cast<std::size_t>(n)});
    try {
      while (fault_.empty() && violation_.empty()) {
        const auto body = decoder_.Next();
        if (!body) break;
        v1::ChildMessage message;
        ipc::ParseFrame(*body, message);
        OnMessage(message, shutdowns);
      }
    } catch (const ipc::FrameError& e) {
      (state_ == State::kStarting ? fault_ : violation_) = e.what();
    }
    return true;
  }

  // Normal during the task's exit; a task that stays is killed after the grace.
  void OnEof(int shutdowns) {
    eof_ = true;
    outbox_.clear();
    if (draining_) return;
    if (state_ == State::kStarting) {
      fault_ = "the task closed the channel before Hello";
    } else if (state_ == State::kRunning) {
      StartGrace(shutdowns);
    }
  }

  void OnMessage(const v1::ChildMessage& message, int shutdowns) {
    if (state_ == State::kStarting) {
      OnHello(message);
      return;
    }
    if (state_ == State::kFinishing) {
      Log(std::format("task pid={} sent a frame after its result; ignored", pid_));
      return;
    }
    switch (message.body_case()) {
      case v1::ChildMessage::kResult:
        if (message.result().outcome_case() == v1::TaskResult::OUTCOME_NOT_SET) {
          violation_ = "a result without an outcome";
          return;
        }
        result_ = message.result();
        if (result_->has_failed() && !BoundBackoff(*result_->mutable_failed())) return;
        if (state_ == State::kRunning) {
          state_ = State::kFinishing;
          StartGrace(shutdowns);
        }
        return;
      case v1::ChildMessage::kApplyLedger:
      case v1::ChildMessage::kBeginExternal:
      case v1::ChildMessage::kConfirmExternal:
      case v1::ChildMessage::kCommitCheckpoint:
        OnRequest(message);
        return;
      case v1::ChildMessage::kHello:
        violation_ = "a second Hello";
        return;
      case v1::ChildMessage::BODY_NOT_SET:
        violation_ = "a message without a body";
        return;
    }
  }

  void OnHello(const v1::ChildMessage& message) {
    if (!message.has_hello()) {
      fault_ = "the task's first message is not Hello";
      return;
    }
    const auto version = message.hello().protocol_version();
    if (version != ipc::kTaskProtocolVersion) {
      fault_ = std::format("the task speaks protocol version {}, not {}", version,
                           ipc::kTaskProtocolVersion);
      return;
    }
    if (draining_) return;  // already gone: nothing to limit or to start
    // Both in force before TaskStart, so before any task work (I19).
    const rlimit no_core{0, 0};
    const auto bytes = static_cast<rlim_t>(options_.memory_mb) << 20;
    const rlimit address_space{bytes, bytes};
    if (api_.Prlimit(pid_, RLIMIT_CORE, &no_core) != 0 ||
        (options_.memory_mb > 0 && api_.Prlimit(pid_, RLIMIT_AS, &address_space) != 0)) {
      fault_ = Errno("prlimit");
      return;
    }
    limited_ = true;
    deadline_.reset();
    if (assignment_ == nullptr) return;
    // Looked at again: a cancel may have come since the loop did. Still
    // kStarting, so the loop kills the group and no TaskStart is sent.
    if (CancelRequested()) return;
    outbox_ = ipc::EncodeFrame(
        TaskStartFor(*assignment_, options_, std::exchange(fault_armed_, false)));
    state_ = State::kRunning;
    if (options_.task_timeout.count() > 0) timeout_at_ = Steady::now() + options_.task_timeout;
    Log(std::format("task pid={} started job={} generation={}", pid_, assignment_->job_id,
                    assignment_->generation));
    Flush();
  }

  // The worker waits the backoff with the lease renewed, so a task must not
  // set it freely. False, with a violation, if negative.
  bool BoundBackoff(v1::Failed& failed) {
    if (failed.backoff_ms() < 0) {
      violation_ = "a negative failure backoff";
      result_.reset();
      return false;
    }
    const auto limit = options_.artifact_failure_backoff.count();
    if (failed.backoff_ms() > limit) {
      Log(std::format("task pid={}: failure backoff of {} ms clamped to {} ms", pid_,
                      failed.backoff_ms(), limit));
      failed.set_backoff_ms(limit);
    }
    return true;
  }

  // Forwards one fenced request under the assignment's job id and generation
  // (I15) and queues the reply. After cancellation the request is refused as
  // stale instead. From a task that has exited nothing of this kind is
  // forwarded (I16).
  void OnRequest(const v1::ChildMessage& message) {
    // A dead task gets no reply, so at most one request of its can be
    // unanswered: a second one was sent without waiting.
    if (!outbox_.empty() || (draining_ && std::exchange(drained_request_, true))) {
      violation_ = "bytes sent before the previous request was answered";
      return;
    }
    v1::SupervisorMessage reply;
    try {
      switch (message.body_case()) {
        case v1::ChildMessage::kApplyLedger:
          if (draining_) return;
          ApplyLedger(message.apply_ledger(), *reply.mutable_apply_ledger());
          break;
        case v1::ChildMessage::kBeginExternal:
          // From a dead task it would record an intent for a call that never
          // happened.
          if (draining_) return;
          BeginExternal(message.begin_external(), *reply.mutable_begin_external());
          break;
        case v1::ChildMessage::kConfirmExternal:
          if (!ConfirmExternal(message.confirm_external(), reply)) {
            assert(!violation_.empty());
            return;
          }
          break;
        case v1::ChildMessage::kCommitCheckpoint:
          if (!CommitCheckpoint(message.commit_checkpoint(), reply)) {
            assert(!violation_.empty());
            return;
          }
          break;
        default:
          // OnMessage passes only the four requests; never leave one unanswered.
          violation_ = "an unexpected request";
          return;
      }
    } catch (const std::exception& e) {
      reply.set_call_failed(e.what());  // the outcome is unknown, as in thread mode
    }
    if (draining_) return;  // nobody to answer
    // Every request of a live task gets a reply or is a violation.
    assert(reply.body_case() != v1::SupervisorMessage::BODY_NOT_SET);
    outbox_ = ipc::EncodeFrame(reply);
    replying_ = true;
    Flush();
    // Logged once the reply is on its way: from here the provider may be called.
    if (reply.has_begin_external() && reply.begin_external().state() == v1::EXTERNAL_STATE_START) {
      Log(std::format("task pid={}: external operation started", pid_));
    }
  }

  // True, and logged, if a new operation must not be forwarded any more. The
  // cause is read live: it may have appeared during the previous call.
  bool Refused(const char* call) const {
    if (!cancelled_ && !CancelRequested()) return false;
    Log(std::format("task pid={}: {} not forwarded after cancellation", pid_, call));
    return true;
  }

  void ApplyLedger(const v1::ApplyLedger& request, v1::OperationReply& reply) {
    if (Refused("ApplyLedger")) {
      reply.set_status(v1::STATUS_STALE);
      return;
    }
    const OperationOutcome outcome = source_.ApplyLedger(
        assignment_->job_id, assignment_->generation, request.operation_id(),
        LedgerEntry{request.account(), request.amount_cents()});
    reply.set_status(ToProto(outcome.status));
    reply.set_entry_id(outcome.result);
    reply.set_deduplicated(outcome.deduplicated);
  }

  void BeginExternal(const v1::BeginExternal& request, v1::ExternalReply& reply) {
    if (Refused("BeginExternal")) {
      reply.set_status(v1::STATUS_STALE);
      return;
    }
    // A call that throws leaves no intent here: the task got no START and
    // cannot call the provider.
    const ExternalBegin begin =
        source_.BeginExternal(assignment_->job_id, assignment_->generation,
                              request.operation_id(), request.request());
    reply.set_status(ToProto(begin.status));
    reply.set_result(begin.result);
    if (begin.status != CommitStatus::kAccepted) return;
    reply.set_state(ToProto(begin.state));
    if (begin.state == ExternalState::kStart) {
      intents_.try_emplace({request.operation_id(), request.request()});
    }
  }

  // False, with a violation, for a digest that is not one. Forwarded after a
  // timeout or shutdown, also from a dead task, because the lease is still held
  // and this is progress; not after lease loss (I16). The store fences it (I9).
  bool CommitCheckpoint(const v1::CommitCheckpoint& request, v1::SupervisorMessage& reply) {
    CheckpointDigest digest;
    if (request.digest().size() != digest.size()) {
      violation_ = "a checkpoint digest that is not 32 bytes";
      return false;
    }
    std::ranges::copy(request.digest(), digest.begin());
    if (lease_lost_.stop_requested()) {
      Log(std::format("task pid={}: CommitCheckpoint not forwarded after lease loss", pid_));
      reply.mutable_commit_checkpoint()->set_status(v1::STATUS_STALE);
      return true;
    }
    reply.mutable_commit_checkpoint()->set_status(ToProto(
        source_.CommitCheckpoint(assignment_->job_id, assignment_->generation, request.step(),
                                 digest, request.size_bytes())));
    return true;
  }

  // False, with a violation, if this attempt never got START for the operation.
  // Forwarded even after cancellation: it records what already happened.
  bool ConfirmExternal(const v1::ConfirmExternal& request, v1::SupervisorMessage& reply) {
    const auto found = intents_.find({request.operation_id(), request.request()});
    if (found == intents_.end()) {
      violation_ = "a confirmation of an operation that was not started";
      return false;
    }
    Intent& intent = found->second;
    // Kept until the store answers: a call that throws is retried after the
    // task is gone.
    intent.confirmation = request.confirmation();
    const CommitStatus status = source_.ConfirmExternal(
        request.operation_id(), request.request(), request.confirmation());
    intent.confirmation.reset();
    if (status == CommitStatus::kAccepted) intent.open = false;
    reply.mutable_confirm_external()->set_status(ToProto(status));
    return true;
  }

  bool IntentOpen() const {
    return std::ranges::any_of(intents_, [](const auto& entry) { return entry.second.open; });
  }

  // For an open intent whose confirmation the store never answered: the call
  // is idempotent and unfenced, so it is tried again before classifying.
  void RetryConfirms() noexcept {
    constexpr int kTries = 3;
    for (auto& [key, intent] : intents_) {
      for (int attempt = 0; attempt < kTries && intent.open && intent.confirmation; ++attempt) {
        if (attempt > 0) std::this_thread::sleep_for(milliseconds{50});
        try {
          if (source_.ConfirmExternal(key.first, key.second, *intent.confirmation) ==
              CommitStatus::kAccepted) {
            intent.open = false;
          } else {
            intent.confirmation.reset();  // rejected: asking again changes nothing
          }
        } catch (const std::exception& e) {
          SafeLog("task pid={}: confirmation retry failed: {}", logged_pid_, e.what());
        } catch (...) {
          SafeLog("task pid={}: confirmation retry failed", logged_pid_);
        }
      }
    }
  }

  static JobUnknown OpenIntentUnknown(const std::string& how) {
    return {"external operation started and not confirmed: " + how};
  }

  // The task sends nothing between a request and its whole reply: anything it
  // sent is here if a byte was read and not yet decoded, or waits on the socket.
  bool SentEarly() const {
    char byte = 0;
    return decoder_.buffered() > 0 || ::recv(fd_, &byte, 1, MSG_PEEK | MSG_DONTWAIT) > 0;
  }

  void Flush() {
    while (!outbox_.empty()) {
      // Looked at before each send: after the last one the task may answer.
      if (replying_ && SentEarly()) {
        violation_ = "bytes sent before the previous request was answered";
        outbox_.clear();
        break;
      }
      const ssize_t n = ::send(fd_, outbox_.data(), outbox_.size(), MSG_NOSIGNAL);
      if (n >= 0) {
        outbox_.erase(0, static_cast<std::size_t>(n));
      } else if (errno == EAGAIN || errno == EWOULDBLOCK) {
        return;
      } else if (errno != EINTR) {
        outbox_.clear();  // the task is gone; its exit says how
      }
    }
    if (outbox_.empty()) replying_ = false;
  }

  // Kills the group first, so that no descendant can add to what is read.
  void KillAndDrain() {
    api_.Kill(-pid_, SIGKILL);
    // The signal is asynchronous: until the leader has exited it may still
    // finish writing, and a complete confirmation must be seen.
    pollfd exited{pidfd_, POLLIN, 0};
    while (::poll(&exited, 1, Remaining(ReapDeadline())) < 0 && errno == EINTR) {
    }
    draining_ = true;
    // Bounded: a descendant that left the group may still hold the channel.
    for (std::size_t reads = 0; reads < 256 && !eof_ && Read(shutdowns_); ++reads) {
    }
  }

  // One deadline for the wait after the kill and for reaping.
  Steady::time_point ReapDeadline() noexcept {
    if (!reap_deadline_) reap_deadline_ = Steady::now() + options_.reap_timeout;
    return *reap_deadline_;
  }

  // Kills the group and reaps every member (I14), under one deadline after
  // which the worker exits. No wait call here blocks. The signal comes first:
  // an unreaped leader keeps its pid, so the group id cannot be another's.
  void Reap() noexcept {
    if (pid_ <= 0) return;
    api_.Kill(-pid_, SIGKILL);
    const auto deadline = ReapDeadline();
    milliseconds pause{1};
    const auto wait = [&](const char* what) {
      if (Steady::now() >= deadline) {
        SafeLog("task pid={}: {} not reaped in {} ms; exiting", pid_, what,
                options_.reap_timeout.count());
        api_.ExitWorker();
      }
      std::this_thread::sleep_for(pause);
      pause = std::min(pause * 2, milliseconds{20});
    };
    while (true) {
      // Readable once the leader has exited; without a pidfd, only poll the
      // status.
      pollfd exited{pidfd_, POLLIN, 0};
      if (pidfd_ >= 0) ::poll(&exited, 1, Remaining(deadline));
      const pid_t reaped = api_.Wait4(pid_, &status_, WNOHANG, &usage_);
      if (reaped == pid_ || (reaped < 0 && errno != EINTR)) break;
      wait("leader");
    }
    // As the subreaper this process is now the parent of every member left.
    while (true) {
      siginfo_t info{};
      const int result =
          api_.WaitId(P_PGID, static_cast<id_t>(pid_), &info, WEXITED | WNOHANG);
      if (result < 0 && errno != EINTR) break;  // ECHILD: the group is empty
      if (result == 0 && info.si_pid != 0) continue;
      wait("group member");
    }
    ReapLeftovers();
    pid_ = -1;
    Close(pidfd_);
    Close(fd_);
  }

  // Descendants that left the group are detected, not contained. No task is
  // running, so any exited child may be reaped.
  void ReapLeftovers() noexcept {
    while (true) {
      siginfo_t info{};  // si_pid stays 0 if no child has exited
      if (api_.WaitId(P_ALL, 0, &info, WEXITED | WNOHANG | WNOWAIT) != 0) return;
      if (info.si_pid == 0) {
        SafeLog("task pid={}: a leftover process still running outside its group", pid_);
        return;
      }
      const pid_t leftover = info.si_pid;
      if (api_.WaitId(P_PID, static_cast<id_t>(leftover), &info, WEXITED | WNOHANG) != 0) return;
      SafeLog("reaped leftover process pid={}", leftover);
    }
  }

  // For the paths that must not throw: formatting allocates, so it is inside.
  template <typename... Args>
  void SafeLog(std::format_string<Args...> format, Args&&... args) const noexcept {
    try {
      Log(std::format(format, std::forward<Args>(args)...));
    } catch (...) {
    }
  }

  // With an open intent, every end other than lease loss is UNKNOWN (I17): a
  // failure would re-run or fail the job, a success would claim an unrecorded
  // charge (I8).
  HandlerResult Classify() const {
    HandlerResult ended = Ended();
    const bool overridden = IntentOpen() && !lease_lost_.stop_requested() &&
                            !std::holds_alternative<JobUnknown>(ended);
    LogEnd(ended, overridden);
    if (!overridden) return ended;
    if (const auto* failed = std::get_if<JobFailed>(&ended)) {
      return OpenIntentUnknown(failed->reason);
    }
    return OpenIntentUnknown("the task reported success");
  }

  // The report carries no reason into any log, so say here how the task ended
  // and what it used (FR-B13). The peak includes what the leader shared with the
  // worker before exec.
  void LogEnd(const HandlerResult& ended, bool overridden) const {
    const auto* failed = std::get_if<JobFailed>(&ended);
    const std::string_view how = failed != nullptr ? std::string_view(failed->reason)
                                 : std::holds_alternative<JobUnknown>(ended) ? "outcome unknown"
                                                                             : "succeeded";
    const auto ms = [](const timeval& t) { return t.tv_sec * 1000 + t.tv_usec / 1000; };
    // The limit is named beside the outcome, never as its cause (ADR 0012).
    const std::string limit = options_.memory_mb > 0
                                  ? std::format(", memory limit {} MiB", options_.memory_mb)
                                  : std::string();
    const char* report = overridden ? " (reported UNKNOWN: open external intent)" : "";
    Log(std::format("task pid={} job={} generation={}: {}{} (peak RSS {} MiB, CPU {} ms{})",
                    logged_pid_, assignment_->job_id, assignment_->generation, how, report,
                    usage_.ru_maxrss / 1024, ms(usage_.ru_utime) + ms(usage_.ru_stime), limit));
  }

  // Why the attempt was cancelled.
  const char* Cause() const { return lease_lost_.stop_requested() ? "lease lost" : cause_; }

  // How the task ended, open intents aside.
  HandlerResult Ended() const {
    const std::string cancelled = std::format("task cancelled: {}", Cause());
    if (result_) {
      HandlerResult ended = ToHandlerResult(*result_);
      // A task stopped while running fails for that cause, whatever its handler
      // says; its retryable flag and backoff stay (ADR 0012).
      if (auto* failed = std::get_if<JobFailed>(&ended);
          failed != nullptr && state_ == State::kCancelling) {
        failed->reason = cancelled;
      }
      return ended;
    }
    if (cancelled_) return JobFailed{cancelled};
    if (!fault_.empty()) return WorkerFault(options_, fault_);
    if (!violation_.empty()) return JobFailed{"task protocol violation: " + violation_};
    if (!limited_) return WorkerFault(options_, "the task ended before TaskStart");
    return JobFailed{DescribeExit(status_)};
  }

  const SupervisorOptions& options_;
  WorkSource& source_;
  ProcessApi& api_;
  const std::atomic<int>& shutdowns_;
  bool& fault_armed_;
  const int wake_;

  pid_t pid_ = -1;  // and process group; -1 once reaped
  pid_t logged_pid_ = -1;  // the same, kept after reaping
  int pidfd_ = -1;
  int fd_ = -1;
  int status_ = 0;
  rusage usage_{};  // of the leader, once reaped

  const Assignment* assignment_ = nullptr;  // null in a self-check
  std::stop_token lease_lost_;
  State state_ = State::kStarting;
  std::optional<Steady::time_point> deadline_;
  std::optional<Steady::time_point> reap_deadline_;
  int grace_shutdowns_ = 0;
  ipc::FrameDecoder decoder_;
  std::string outbox_;
  bool replying_ = false;  // outbox_ answers a request
  bool eof_ = false;
  bool draining_ = false;
  bool drained_request_ = false;  // a request was read from the dead task
  bool limited_ = false;  // Hello accepted and limits applied
  bool cancelled_ = false;
  const char* cause_ = "worker shutdown";  // of the cancel; see Cause
  std::optional<Steady::time_point> timeout_at_;  // set with TaskStart
  // Operations answered START in this attempt, by (operation id, request).
  struct Intent {
    bool open = true;
    std::optional<std::string> confirmation;  // sent, and not yet answered
  };
  std::map<std::pair<std::string, std::string>, Intent> intents_;
  std::string failed_with_intent_ =
      "external operation started and not confirmed: the supervisor failed";
  std::optional<v1::TaskResult> result_;
  std::string fault_;      // worker-local: the task never got to run
  std::string violation_;  // the task broke the protocol
};

namespace {
std::atomic<bool> supervisor_exists{false};
}  // namespace

Supervisor::Claim::Claim() {
  if (supervisor_exists.exchange(true)) {
    throw std::logic_error("only one Supervisor per process");
  }
}

Supervisor::Claim::~Claim() { supervisor_exists = false; }

Supervisor::Supervisor(SupervisorOptions options, WorkSource& source, ProcessApi& api)
    : options_(std::move(options)), source_(source), api_(api), wake_(::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK)) {
  if (wake_ < 0) throw std::system_error(errno, std::generic_category(), "eventfd");
}

Supervisor::~Supervisor() { ::close(wake_); }

void Supervisor::SelfCheck() {
  // An inherited SIG_IGN would reap tasks behind the supervisor's back.
  ::signal(SIGCHLD, SIG_DFL);
  if (api_.SetSubreaper() != 0) throw std::runtime_error(Errno("PR_SET_CHILD_SUBREAPER"));
  Session session(*this);
  std::string error = session.Spawn();
  if (error.empty()) error = session.Check();
  if (!error.empty()) throw std::runtime_error("task self-check: " + error);
  ready_ = true;
}

HandlerResult Supervisor::Run(const Assignment& assignment, std::stop_token lease_lost) {
  // Without the subreaper and a default SIGCHLD, reaping could not keep I14.
  if (!ready_) return WorkerFault(options_, "the self-check has not succeeded");
  if (shutdowns_ > 0) return JobFailed{"task cancelled: worker shutdown"};
  Session session(*this);
  const std::string error = session.Spawn();
  if (!error.empty()) return WorkerFault(options_, error);
  return session.Attempt(assignment, lease_lost);
}

void Supervisor::ForceShutdown() {
  ++shutdowns_;
  const std::uint64_t one = 1;
  [[maybe_unused]] const ssize_t n = ::write(wake_, &one, sizeof(one));
}

JobHandler MakeProcessHandler(Supervisor& supervisor) {
  return [&supervisor](const Assignment& a, std::stop_token lost) {
    return supervisor.Run(a, lost);
  };
}

}  // namespace epochflow
