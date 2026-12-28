#include "ipc/channel.h"

#include <sys/socket.h>

#include <array>
#include <cerrno>
#include <system_error>

namespace epochflow::ipc {

void Channel::Send(const google::protobuf::MessageLite& message) {
  const std::string frame = EncodeFrame(message);
  for (std::size_t sent = 0; sent < frame.size();) {
    const ssize_t n = ::send(fd_, frame.data() + sent, frame.size() - sent, MSG_NOSIGNAL);
    if (n >= 0) {
      sent += static_cast<std::size_t>(n);
    } else if (errno != EINTR) {
      throw std::system_error(errno, std::generic_category(), "task channel write");
    }
  }
}

void Channel::Receive(google::protobuf::MessageLite& message) {
  std::array<char, 64 * 1024> chunk;
  while (true) {
    if (const auto body = decoder_.Next()) {
      ParseFrame(*body, message);
      return;
    }
    const ssize_t n = ::recv(fd_, chunk.data(), chunk.size(), 0);
    if (n > 0) {
      decoder_.Feed({chunk.data(), static_cast<std::size_t>(n)});
    } else if (n == 0) {
      if (decoder_.buffered() > 0) throw FrameError("task channel closed inside a frame");
      throw ChannelClosed("task channel closed");
    } else if (errno != EINTR) {
      throw std::system_error(errno, std::generic_category(), "task channel read");
    }
  }
}

bool Channel::Quiet() const {
  if (decoder_.buffered() != 0) return false;
  char byte = 0;
  ssize_t n = 0;
  do {
    n = ::recv(fd_, &byte, 1, MSG_PEEK | MSG_DONTWAIT);
  } while (n < 0 && errno == EINTR);
  return n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK);
}

}  // namespace epochflow::ipc
