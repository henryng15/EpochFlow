#include "ipc/frame.h"

#include "epochflow/task/v1/task.pb.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <string>
#include <vector>

namespace epochflow::testing {
namespace {

namespace v1 = epochflow::task::v1;
using ipc::EncodeFrame;
using ipc::FrameDecoder;
using ipc::FrameError;
using ipc::kMaxFrameBytes;
using ipc::ParseFrame;

std::string Header(std::uint32_t length) {
  return {static_cast<char>(length >> 24), static_cast<char>(length >> 16),
          static_cast<char>(length >> 8), static_cast<char>(length)};
}

// Every complete body currently in `decoder`.
std::vector<std::string> Drain(FrameDecoder& decoder) {
  std::vector<std::string> bodies;
  while (auto body = decoder.Next()) bodies.push_back(std::move(*body));
  return bodies;
}

std::vector<v1::ChildMessage> SampleMessages() {
  std::vector<v1::ChildMessage> out(3);
  out[0].mutable_hello()->set_protocol_version(ipc::kTaskProtocolVersion);
  auto* ledger = out[1].mutable_apply_ledger();
  ledger->set_operation_id("job-7");
  ledger->set_account("acct");
  ledger->set_amount_cents(-42);
  out[2].mutable_result()->set_succeeded("processed:hello");
  return out;
}

TEST(Frame, ReassemblesSplitInput) {
  const auto messages = SampleMessages();
  std::string stream;
  for (const auto& m : messages) stream += EncodeFrame(m);

  const auto check = [&](const std::vector<std::string>& bodies) {
    ASSERT_EQ(bodies.size(), messages.size());
    for (std::size_t i = 0; i < bodies.size(); ++i) {
      v1::ChildMessage parsed;
      ParseFrame(bodies[i], parsed);
      EXPECT_EQ(parsed.SerializeAsString(), messages[i].SerializeAsString()) << "message " << i;
    }
  };
  // Two pieces, split at every byte boundary.
  for (std::size_t split = 0; split <= stream.size(); ++split) {
    SCOPED_TRACE(split);
    FrameDecoder decoder;
    decoder.Feed(std::string_view(stream).substr(0, split));
    auto bodies = Drain(decoder);
    decoder.Feed(std::string_view(stream).substr(split));
    for (auto& b : Drain(decoder)) bodies.push_back(std::move(b));
    check(bodies);
    EXPECT_EQ(decoder.buffered(), 0u);
  }
  // One byte at a time.
  FrameDecoder decoder;
  std::vector<std::string> bodies;
  for (const char c : stream) {
    decoder.Feed(std::string_view(&c, 1));
    for (auto& b : Drain(decoder)) bodies.push_back(std::move(b));
  }
  check(bodies);
}

TEST(Frame, RejectsOversizeAndZero) {
  for (const std::uint32_t length :
       {0u, static_cast<std::uint32_t>(kMaxFrameBytes + 1), 0xFFFFFFFFu}) {
    SCOPED_TRACE(length);
    FrameDecoder decoder;
    const std::string header = Header(length);
    // Rejected on the header alone, with no body bytes: nothing is waited for
    // or allocated for the announced size.
    decoder.Feed(header.substr(0, 3));
    EXPECT_FALSE(decoder.Next().has_value());
    decoder.Feed(header.substr(3));
    EXPECT_THROW(decoder.Next(), FrameError);
  }
  // The maximum itself is valid: the decoder waits for the body, holding only
  // the header.
  FrameDecoder decoder;
  decoder.Feed(Header(kMaxFrameBytes));
  EXPECT_FALSE(decoder.Next().has_value());
  EXPECT_EQ(decoder.buffered(), ipc::kFrameHeaderBytes);

  // The sender refuses to produce such frames.
  EXPECT_THROW(EncodeFrame(v1::ChildMessage{}), std::invalid_argument);
  v1::ChildMessage huge;
  huge.mutable_result()->set_succeeded(std::string(kMaxFrameBytes, 'x'));
  EXPECT_THROW(EncodeFrame(huge), std::invalid_argument);
}

TEST(Frame, RejectsGarbageBody) {
  FrameDecoder decoder;
  decoder.Feed(Header(3) + "\xff\xff\xff");
  const auto body = decoder.Next();
  ASSERT_TRUE(body.has_value());
  v1::ChildMessage parsed;
  EXPECT_THROW(ParseFrame(*body, parsed), FrameError);
}

TEST(TaskProto, PreservesNonUtf8) {
  // Invalid UTF-8, an embedded NUL, and a lone continuation byte.
  const std::string bytes("\xff\xfe\x00op\x80\xc3\x28", 9);

  v1::ChildMessage request;
  auto* ledger = request.mutable_apply_ledger();
  ledger->set_operation_id(bytes);
  ledger->set_account(bytes);
  v1::ChildMessage result;
  auto* failed = result.mutable_result()->mutable_failed();
  failed->set_reason(bytes);
  failed->set_retryable(true);
  v1::SupervisorMessage start;
  start.mutable_start()->set_payload(bytes);
  start.mutable_start()->mutable_config()->set_worker_id(bytes);

  FrameDecoder decoder;
  decoder.Feed(EncodeFrame(request) + EncodeFrame(result) + EncodeFrame(start));
  const auto bodies = Drain(decoder);
  ASSERT_EQ(bodies.size(), 3u);

  v1::ChildMessage parsed_request;
  ParseFrame(bodies[0], parsed_request);
  EXPECT_EQ(parsed_request.apply_ledger().operation_id(), bytes);
  EXPECT_EQ(parsed_request.apply_ledger().account(), bytes);
  v1::ChildMessage parsed_result;
  ParseFrame(bodies[1], parsed_result);
  EXPECT_EQ(parsed_result.result().failed().reason(), bytes);
  v1::SupervisorMessage parsed_start;
  ParseFrame(bodies[2], parsed_start);
  EXPECT_EQ(parsed_start.start().payload(), bytes);
  EXPECT_EQ(parsed_start.start().config().worker_id(), bytes);
}

}  // namespace
}  // namespace epochflow::testing
