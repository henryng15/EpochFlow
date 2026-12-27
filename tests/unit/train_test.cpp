// The train task: reproducible results, resume from a serialized state, the
// version 1 codec, and the determinism rules of its source file.

#include "worker/train.h"

#include "blob/sha256.h"
#include "store/in_memory_job_store.h"
#include "support/manual_clock.h"
#include "worker/tasks.h"
#include "worker/work_source.h"

#include <gtest/gtest.h>

#include <array>
#include <bit>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <initializer_list>
#include <iterator>
#include <regex>
#include <string>
#include <vector>

namespace epochflow::testing {
namespace {

constexpr std::size_t kHeaderSize = 36;
constexpr std::size_t kRngSize = 32;
constexpr std::size_t kElements = 131072;  // per array, at state_mib=1
constexpr std::size_t kWeightsAt = kHeaderSize + kRngSize;
constexpr std::size_t kMomentumAt = kWeightsAt + 4 * kElements;
constexpr std::size_t kBlobSize = kMomentumAt + 4 * kElements;

TrainConfig Config(std::uint64_t steps = 4, std::uint64_t seed = 42) {
  TrainConfig c;
  c.steps = steps;
  c.state_mib = 1;
  c.seed = seed;
  return c;
}

std::vector<std::byte> Bytes(std::initializer_list<int> values) {
  std::vector<std::byte> out;
  for (const int v : values) out.push_back(static_cast<std::byte>(v));
  return out;
}

std::vector<std::byte> Slice(const std::vector<std::byte>& data, std::size_t at, std::size_t n) {
  return {data.begin() + static_cast<std::ptrdiff_t>(at),
          data.begin() + static_cast<std::ptrdiff_t>(at + n)};
}

// Version 1, seed 42, state_mib 1, steps 4, step 2.
std::vector<std::byte> GoldenHeader() {
  return Bytes({'E', 'F', 'T', 'R', 1, 0, 0, 0,  // magic, version
                42,  0,   0,   0,   0, 0, 0, 0,  // seed
                1,   0,   0,   0,                // state_mib
                4,   0,   0,   0,   0, 0, 0, 0,  // steps
                2,   0,   0,   0,   0, 0, 0, 0});  // step
}

// Runs a task payload through the worker's handler.
HandlerResult Handle(const std::string& payload, std::stop_token lease_lost = {}) {
  ManualClock clock;
  InMemoryJobStore store(clock);
  StoreWorkSource source(store, std::chrono::seconds{10});
  store.Submit({payload, 3});
  const auto a = store.Acquire("w", std::chrono::seconds{10});
  return MakeTaskHandler(source, TaskOptions{})(*a, lease_lost);
}

std::string Result(const HandlerResult& r) {
  EXPECT_TRUE(std::holds_alternative<JobSucceeded>(r));
  return std::holds_alternative<JobSucceeded>(r) ? std::get<JobSucceeded>(r).result : "";
}

TEST(Train, SameSeedSameDigest) {
  const std::string payload = "task=train;steps=3;state_mib=1;seed=42";
  const std::string first = Result(Handle(payload));
  EXPECT_TRUE(std::regex_match(first, std::regex("train_digest=[0-9a-f]{64};steps=3"))) << first;
  EXPECT_EQ(Result(Handle(payload)), first);
  EXPECT_EQ(Result(Handle(payload + ";checkpoint_every=2")), first);
  EXPECT_NE(Result(Handle("task=train;steps=3;state_mib=1;seed=43")), first);
}

TEST(Train, RestoreEqualsUninterrupted) {
  const TrainConfig config = Config(6);
  const std::string reference = Result(RunTrain(InitTrainState(config), {}));
  for (const std::uint64_t k : {std::uint64_t{1}, config.steps / 2, config.steps - 1}) {
    TrainState state = InitTrainState(config);
    for (std::uint64_t i = 0; i < k; ++i) TrainStep(state);
    std::string error;
    auto restored = DecodeTrainState(config, EncodeTrainState(state), error);
    ASSERT_TRUE(restored.has_value()) << error;
    EXPECT_EQ(restored->step, k);

    std::vector<std::uint64_t> executed;
    const auto result = RunTrain(std::move(*restored), {},
                                 [&](const TrainState& s) { executed.push_back(s.step); });
    EXPECT_EQ(Result(result), reference) << "k=" << k;
    ASSERT_EQ(executed.size(), config.steps - k);
    EXPECT_EQ(executed.front(), k + 1);
  }
}

TEST(Train, CodecRejectsMismatchedHeader) {
  const TrainConfig config = Config();
  TrainState state = InitTrainState(config);
  TrainStep(state);
  const auto blob = EncodeTrainState(state);
  std::string error;
  ASSERT_TRUE(DecodeTrainState(config, blob, error).has_value()) << error;

  const auto rejects = [&](const TrainConfig& c, const std::vector<std::byte>& data,
                           const std::string& why) {
    std::string reason;
    EXPECT_FALSE(DecodeTrainState(c, data, reason).has_value()) << why;
    EXPECT_NE(reason.find(why), std::string::npos) << reason;
  };
  TrainConfig other = config;
  other.seed = 43;
  rejects(other, blob, "seed");
  other = config;
  other.state_mib = 2;
  rejects(other, blob, "state_mib");
  other = config;
  other.steps = 5;
  rejects(other, blob, "steps");

  const auto with_byte = [&](std::size_t at, int value) {
    auto copy = blob;
    copy[at] = static_cast<std::byte>(value);
    return copy;
  };
  rejects(config, with_byte(4, 0), "version");
  rejects(config, with_byte(4, 2), "version");
  rejects(config, with_byte(0, 'X'), "magic");
  rejects(config, with_byte(28, 5), "step");  // step 5 of 4
  rejects(config, Slice(blob, 0, blob.size() - 1), "size");
  auto longer = blob;
  longer.push_back(std::byte{0});
  rejects(config, longer, "size");
  rejects(config, Slice(blob, 0, 10), "size");
  rejects(config, {}, "size");
}

TEST(Train, StopsOnLostLease) {
  std::stop_source lost;
  std::vector<std::uint64_t> executed;
  const auto result = RunTrain(InitTrainState(Config(10)), lost.get_token(),
                               [&](const TrainState& s) {
                                 executed.push_back(s.step);
                                 if (s.step == 3) lost.request_stop();
                               });
  EXPECT_EQ(executed, (std::vector<std::uint64_t>{1, 2, 3}));
  ASSERT_TRUE(std::holds_alternative<JobFailed>(result));
  EXPECT_TRUE(std::get<JobFailed>(result).retryable);

  // Already lost before the first step.
  executed.clear();
  RunTrain(InitTrainState(Config(10)), lost.get_token(),
           [&](const TrainState& s) { executed.push_back(s.step); });
  EXPECT_TRUE(executed.empty());
}

TEST(Train, InvalidPayloadFailsWithoutRetry) {
  const std::vector<std::string> invalid = {
      "task=train;state_mib=1;seed=1",
      "task=train;steps=0;state_mib=1;seed=1",
      "task=train;steps=-1;state_mib=1;seed=1",
      "task=train;steps=2x;state_mib=1;seed=1",
      "task=train;steps=1;seed=1",
      "task=train;steps=1;state_mib=0;seed=1",
      "task=train;steps=1;state_mib=1025;seed=1",
      "task=train;steps=1;state_mib=4294967297;seed=1",
      "task=train;steps=1;state_mib=1",
      "task=train;steps=1;state_mib=1;seed=",
      "task=train;steps=1;state_mib=1;seed=18446744073709551616",
      "task=train;steps=1;state_mib=1;seed=1;checkpoint_every=-1",
      "task=train;steps=1;state_mib=1;seed=1;checkpoint_every=x",
  };
  for (const auto& payload : invalid) {
    const auto result = Handle(payload);
    ASSERT_TRUE(std::holds_alternative<JobFailed>(result)) << payload;
    EXPECT_FALSE(std::get<JobFailed>(result).retryable) << payload;
  }
  std::string error;
  const auto largest = ParseTrainConfig(
      ParsePayload("steps=1;state_mib=1024;seed=18446744073709551615"), error);
  ASSERT_TRUE(largest.has_value()) << error;
  EXPECT_EQ(largest->state_mib, 1024u);
  EXPECT_EQ(largest->checkpoint_every, 0u);
}

// The expected bytes come from an independent reference implementation of the
// algorithm and layout, not from this code's output.
TEST(Train, EncodingMatchesGoldenBytes) {
  TrainState state = InitTrainState(Config());
  TrainStep(state);
  TrainStep(state);
  const auto blob = EncodeTrainState(state);
  ASSERT_EQ(blob.size(), kBlobSize);
  EXPECT_EQ(Slice(blob, 0, kHeaderSize), GoldenHeader());
  EXPECT_EQ(Slice(blob, kHeaderSize, kRngSize),
            Bytes({0xa9, 0x72, 0x27, 0xac, 0xd1, 0xe6, 0x81, 0x83, 0xe3, 0x7d, 0x3b,
                   0xea, 0x0a, 0x7f, 0xaf, 0x37, 0x09, 0x51, 0x60, 0x3d, 0xa9, 0x42,
                   0x84, 0x09, 0x35, 0x63, 0x71, 0xff, 0x27, 0x75, 0x26, 0x58}));
  EXPECT_EQ(Slice(blob, kWeightsAt, 16),
            Bytes({0x88, 0x5b, 0xcc, 0xbe, 0x2c, 0x38, 0x1d, 0xbe, 0x17, 0x04, 0x34, 0x3e,
                   0xd1, 0x36, 0xdc, 0x3e}));
  EXPECT_EQ(Slice(blob, kMomentumAt, 16),
            Bytes({0xb3, 0xec, 0xa5, 0xbe, 0x16, 0xcf, 0x40, 0x3f, 0x26, 0xfd, 0x8a, 0x3e,
                   0x50, 0x11, 0xa9, 0xbe}));
  const std::string sha = "d422871d92fd3cb186ef93c6c65b3944a8ee30b2f13ef408e454fc0581bfe0c8";
  EXPECT_EQ(blob::ToHex(blob::Sha256Of(blob)).substr(0, sha.size()), sha);
  EXPECT_EQ(TrainDigest(state), blob::ToHex(blob::Sha256Of(blob)));
}

// Version 1 is the only codec version so far. The blob is laid out here by hand
// so that a later encoder cannot hide a reader that stopped accepting it.
TEST(Train, DecodesVersion1Blob) {
  std::vector<std::byte> blob = GoldenHeader();
  const auto put = [&](std::uint64_t value, int width) {
    for (int i = 0; i < width; ++i) blob.push_back(static_cast<std::byte>(value >> (8 * i)));
  };
  for (std::uint64_t word = 1; word <= 4; ++word) put(word, 8);
  for (std::size_t i = 0; i < kElements; ++i) put(std::bit_cast<std::uint32_t>(1.5F), 4);
  for (std::size_t i = 0; i < kElements; ++i) put(std::bit_cast<std::uint32_t>(-0.25F), 4);

  std::string error;
  const auto state = DecodeTrainState(Config(), blob, error);
  ASSERT_TRUE(state.has_value()) << error;
  EXPECT_EQ(state->step, 2u);
  EXPECT_EQ(state->rng, (std::array<std::uint64_t, 4>{1, 2, 3, 4}));
  EXPECT_EQ(state->weights, std::vector<float>(kElements, 1.5F));
  EXPECT_EQ(state->momentum, std::vector<float>(kElements, -0.25F));
}

std::string ReadSource(const std::string& relative) {
  std::ifstream in(std::string(EPOCHFLOW_SOURCE_DIR) + "/" + relative);
  return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

TEST(Train, NoForbiddenMathOrDistributions) {
  const std::string source = ReadSource("src/worker/train.cpp");
  ASSERT_FALSE(source.empty());
  EXPECT_EQ(source.find("_distribution"), std::string::npos);
  const std::regex transcendental(
      R"(\b(exp|exp2|expm1|log|log2|log10|log1p|pow|cbrt|hypot|sin|cos|tan|asin|acos|atan|atan2|)"
      R"(sinh|cosh|tanh|asinh|acosh|atanh|erf|erfc|tgamma|lgamma)[fl]?\s*\()");
  std::smatch match;
  EXPECT_FALSE(std::regex_search(source, match, transcendental)) << match.str();

  const std::string cmake = ReadSource("src/CMakeLists.txt");
  EXPECT_NE(cmake.find("set_source_files_properties(worker/train.cpp PROPERTIES "
                       "COMPILE_OPTIONS \"-ffp-contract=off\")"),
            std::string::npos);
  EXPECT_EQ(cmake.find("-ffast-math"), std::string::npos);
  EXPECT_EQ(cmake.find("-Ofast"), std::string::npos);
}

}  // namespace
}  // namespace epochflow::testing
