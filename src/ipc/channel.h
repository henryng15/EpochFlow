#pragma once

// A blocking end of the task socket (docs/protocol.md "Task protocol"): whole
// messages over a stream. The task uses it; the supervisor cannot block and
// frames its own non-blocking socket.

#include "ipc/frame.h"

#include <google/protobuf/message_lite.h>

namespace epochflow::ipc {

// The peer closed the socket between two frames.
struct ChannelClosed : std::runtime_error {
  using std::runtime_error::runtime_error;
};

// Not thread-safe.
class Channel {
 public:
  // `fd` is a connected stream socket; it is not owned.
  explicit Channel(int fd) : fd_(fd) {}

  // Writes one frame. A closed peer is a std::system_error, never SIGPIPE.
  // Throws std::invalid_argument for a message that cannot be framed, with
  // nothing written.
  void Send(const google::protobuf::MessageLite& message);

  // Blocks until one message arrived. Throws ChannelClosed, FrameError (also
  // for a stream that ends inside a frame) or std::system_error.
  void Receive(google::protobuf::MessageLite& message);

  // False if anything is already waiting to be read: bytes, or the peer's
  // close. Between a reply and the next request the supervisor sends nothing,
  // so the task treats that as a protocol violation. Does not block.
  bool Quiet() const;

 private:
  int fd_;
  FrameDecoder decoder_;
};

}  // namespace epochflow::ipc
