#include "ipc/channel.h"

#include "epochflow/task/v1/task.pb.h"

#include <gtest/gtest.h>
#include <sys/socket.h>
#include <unistd.h>

#include <string>

namespace epochflow::testing {
namespace {

TEST(Channel, CloseInsideAFrameIsAViolation) {
  int fds[2];
  ASSERT_EQ(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0, fds), 0);
  task::v1::ChildMessage message;
  message.mutable_hello()->set_protocol_version(1);
  const std::string frame = ipc::EncodeFrame(message);
  ASSERT_EQ(::send(fds[1], frame.data(), frame.size() - 1, 0),
            static_cast<ssize_t>(frame.size() - 1));
  ::close(fds[1]);
  ipc::Channel channel(fds[0]);
  EXPECT_THROW(channel.Receive(message), ipc::FrameError);
  ::close(fds[0]);
}

}  // namespace
}  // namespace epochflow::testing
