#pragma once

// Framing of the task IPC channel (ADR 0011, docs/protocol.md "Task
// protocol"): a 4-byte big-endian length, then one serialized
// epochflow.task.v1 message. Both ends come from one build.

#include <google/protobuf/message_lite.h>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>

namespace epochflow::ipc {

// Sent in Hello. A supervisor and a task of different versions refuse to run.
inline constexpr std::uint32_t kTaskProtocolVersion = 1;

// Largest frame body either side sends or accepts. gRPC's default 4 MiB message
// limit already bounds payloads and results, so a larger frame is a bug.
inline constexpr std::size_t kMaxFrameBytes = 8 * 1024 * 1024;
inline constexpr std::size_t kFrameHeaderBytes = 4;

// The peer sent bytes that cannot be a valid frame or message: a protocol
// violation. The stream cannot be resynchronized after it.
struct FrameError : std::runtime_error {
  using std::runtime_error::runtime_error;
};

// Header and serialized `message`. Throws std::invalid_argument if the message
// serializes to 0 bytes (a message without its oneof set) or to more than
// kMaxFrameBytes: the sender has a bug, so nothing is sent.
std::string EncodeFrame(const google::protobuf::MessageLite& message);

// Parses one frame body. Throws FrameError if it is not a valid message.
void ParseFrame(std::string_view body, google::protobuf::MessageLite& message);

// Splits a byte stream, fed in arbitrary pieces, into frame bodies.
//
// A header announcing 0 or more than kMaxFrameBytes is rejected as soon as its
// fourth byte arrives. The decoder never reserves memory from a header: it only
// holds the bytes actually fed, so a hostile length cannot cause a large
// allocation. Not thread-safe.
class FrameDecoder {
 public:
  void Feed(std::string_view bytes);

  // The next complete frame body, or nullopt until more bytes arrive. Throws
  // FrameError for an invalid header; the decoder is then unusable.
  std::optional<std::string> Next();

  // Bytes held that do not yet form a complete frame.
  std::size_t buffered() const { return buffer_.size(); }

 private:
  std::string buffer_;
};

}  // namespace epochflow::ipc
