#include "ipc/frame.h"

#include <format>

namespace epochflow::ipc {

std::string EncodeFrame(const google::protobuf::MessageLite& message) {
  const std::size_t size = message.ByteSizeLong();
  if (size == 0 || size > kMaxFrameBytes) {
    throw std::invalid_argument(std::format("cannot send a frame of {} bytes", size));
  }
  std::string frame;
  frame.reserve(kFrameHeaderBytes + size);
  for (int shift = 24; shift >= 0; shift -= 8) frame.push_back(static_cast<char>(size >> shift));
  if (!message.AppendToString(&frame)) throw std::runtime_error("cannot serialize a task message");
  return frame;
}

void ParseFrame(std::string_view body, google::protobuf::MessageLite& message) {
  if (!message.ParseFromArray(body.data(), static_cast<int>(body.size()))) {
    throw FrameError("unparseable task message");
  }
}

void FrameDecoder::Feed(std::string_view bytes) { buffer_.append(bytes); }

std::optional<std::string> FrameDecoder::Next() {
  if (buffer_.size() < kFrameHeaderBytes) return std::nullopt;
  std::size_t length = 0;
  for (std::size_t i = 0; i < kFrameHeaderBytes; ++i) {
    length = (length << 8) | static_cast<unsigned char>(buffer_[i]);
  }
  // The header stays buffered, so every later call fails the same way.
  if (length == 0 || length > kMaxFrameBytes) {
    throw FrameError(std::format("invalid frame length {}", length));
  }
  if (buffer_.size() - kFrameHeaderBytes < length) return std::nullopt;
  std::string body = buffer_.substr(kFrameHeaderBytes, length);
  buffer_.erase(0, kFrameHeaderBytes + length);
  return body;
}

}  // namespace epochflow::ipc
