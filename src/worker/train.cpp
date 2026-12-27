// See train.h. This file is compiled with -ffp-contract=off (src/CMakeLists.txt)
// and may use no floating-point operation other than + - * / and sqrt, and no
// implementation-defined random helpers: a test inspects the source.

#include "worker/train.h"

#include "blob/sha256.h"

#include <algorithm>
#include <bit>
#include <charconv>
#include <cmath>
#include <format>
#include <string_view>
#include <system_error>
#include <utility>

#ifdef __FAST_MATH__
#error "train.cpp must be built without fast-math: results must be reproducible"
#endif

namespace epochflow {
namespace {

constexpr std::string_view kMagic = "EFTR";
// magic, version, seed, state_mib, steps, step
constexpr std::size_t kHeaderSize = 4 + 4 + 8 + 4 + 8 + 8;
constexpr std::size_t kRngSize = 4 * 8;
constexpr std::uint32_t kMaxStateMib = 1024;
// Floats per array: two arrays of four-byte values per MiB.
constexpr std::size_t kElementsPerMib = (1 << 20) / (2 * sizeof(float));

constexpr float kMomentumDecay = 0.9F;
constexpr float kLearningRate = 0.01F;
constexpr float kWeightDecay = 0.001F;
constexpr double kEpsilon = 1e-8;

std::size_t Elements(const TrainConfig& config) {
  return std::size_t{config.state_mib} * kElementsPerMib;
}

// xoshiro256** (Blackman and Vigna).
std::uint64_t Next(std::array<std::uint64_t, 4>& s) {
  const std::uint64_t result = std::rotl(s[1] * 5, 7) * 9;
  const std::uint64_t t = s[1] << 17;
  s[2] ^= s[0];
  s[3] ^= s[1];
  s[1] ^= s[2];
  s[0] ^= s[3];
  s[2] ^= t;
  s[3] = std::rotl(s[3], 45);
  return result;
}

// SplitMix64, which the xoshiro authors recommend for seeding.
std::uint64_t SplitMix(std::uint64_t& x) {
  std::uint64_t z = (x += 0x9E3779B97F4A7C15ULL);
  z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
  z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
  return z ^ (z >> 31);
}

// Uniform in [-0.5, 0.5) from the top 24 bits, which a float holds exactly.
float Uniform(std::array<std::uint64_t, 4>& rng) {
  return static_cast<float>(Next(rng) >> 40) * 0x1p-24F - 0.5F;
}

// Emits the encoding in bounded chunks, so hashing a large state does not need
// a second copy of it.
template <typename Sink>
void Emit(const TrainState& state, Sink&& sink) {
  constexpr std::size_t kChunk = 64 * 1024;
  std::vector<std::byte> buffer;
  buffer.reserve(kChunk);
  const auto put = [&](std::uint64_t value, int width) {
    for (int i = 0; i < width; ++i) buffer.push_back(static_cast<std::byte>(value >> (8 * i)));
    if (buffer.size() >= kChunk) {
      sink(std::span<const std::byte>(buffer));
      buffer.clear();
    }
  };
  for (const char c : kMagic) put(static_cast<unsigned char>(c), 1);
  put(kTrainCodecVersion, 4);
  put(state.config.seed, 8);
  put(state.config.state_mib, 4);
  put(state.config.steps, 8);
  put(state.step, 8);
  for (const std::uint64_t word : state.rng) put(word, 8);
  for (const float w : state.weights) put(std::bit_cast<std::uint32_t>(w), 4);
  for (const float m : state.momentum) put(std::bit_cast<std::uint32_t>(m), 4);
  if (!buffer.empty()) sink(std::span<const std::byte>(buffer));
}

// Little-endian reads from data whose size the caller has checked.
class Reader {
 public:
  explicit Reader(std::span<const std::byte> data) : data_(data) {}

  std::uint64_t Get(std::size_t width) {
    std::uint64_t value = 0;
    for (std::size_t i = 0; i < width; ++i) {
      value |= std::to_integer<std::uint64_t>(data_[at_++]) << (8 * i);
    }
    return value;
  }
  float GetFloat() { return std::bit_cast<float>(static_cast<std::uint32_t>(Get(4))); }

 private:
  std::span<const std::byte> data_;
  std::size_t at_ = 0;
};

std::optional<std::uint64_t> ParseUnsigned(const std::map<std::string, std::string>& payload,
                                           const std::string& key) {
  const auto it = payload.find(key);
  if (it == payload.end()) return std::nullopt;
  const std::string& text = it->second;
  std::uint64_t value = 0;
  const auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
  if (text.empty() || ec != std::errc{} || end != text.data() + text.size()) return std::nullopt;
  return value;
}

}  // namespace

std::optional<TrainConfig> ParseTrainConfig(const std::map<std::string, std::string>& payload,
                                            std::string& error) {
  const auto steps = ParseUnsigned(payload, "steps");
  const auto mib = ParseUnsigned(payload, "state_mib");
  const auto seed = ParseUnsigned(payload, "seed");
  const auto every = payload.contains("checkpoint_every")
                         ? ParseUnsigned(payload, "checkpoint_every")
                         : std::optional<std::uint64_t>{0};
  if (!steps || *steps == 0) {
    error = "invalid payload: steps must be a positive integer";
  } else if (!mib || *mib < 1 || *mib > kMaxStateMib) {
    error = std::format("invalid payload: state_mib must be 1..{}", kMaxStateMib);
  } else if (!seed) {
    error = "invalid payload: seed must be an unsigned 64-bit integer";
  } else if (!every) {
    error = "invalid payload: checkpoint_every must be a non-negative integer";
  } else {
    return TrainConfig{*steps, static_cast<std::uint32_t>(*mib), *every, *seed};
  }
  return std::nullopt;
}

TrainState InitTrainState(const TrainConfig& config) {
  TrainState state;
  state.config = config;
  std::uint64_t x = config.seed;
  for (std::uint64_t& word : state.rng) word = SplitMix(x);
  state.weights.resize(Elements(config));
  for (float& w : state.weights) w = Uniform(state.rng);
  state.momentum.assign(Elements(config), 0.0F);
  return state;
}

void TrainStep(TrainState& state) {
  const std::size_t n = state.weights.size();
  // Pseudo-gradient (noise plus weight decay) into the momentum, then an update
  // scaled by the momentum's root mean square. Sums run in index order.
  double squares = 0.0;
  for (std::size_t i = 0; i < n; ++i) {
    const float gradient = Uniform(state.rng) + kWeightDecay * state.weights[i];
    const float m = kMomentumDecay * state.momentum[i] + gradient;
    state.momentum[i] = m;
    squares += static_cast<double>(m) * static_cast<double>(m);
  }
  const auto rms = static_cast<float>(std::sqrt(squares / static_cast<double>(n) + kEpsilon));
  const float scale = kLearningRate / rms;
  for (std::size_t i = 0; i < n; ++i) state.weights[i] -= scale * state.momentum[i];
  ++state.step;
}

std::vector<std::byte> EncodeTrainState(const TrainState& state) {
  std::vector<std::byte> out;
  out.reserve(kHeaderSize + kRngSize +
              (state.weights.size() + state.momentum.size()) * sizeof(float));
  Emit(state, [&](std::span<const std::byte> chunk) {
    out.insert(out.end(), chunk.begin(), chunk.end());
  });
  return out;
}

std::optional<TrainState> DecodeTrainState(const TrainConfig& config,
                                           std::span<const std::byte> data, std::string& error) {
  const auto reject = [&](std::string why) {
    error = std::move(why);
    return std::nullopt;
  };
  if (data.size() < kHeaderSize) return reject("bad size: shorter than the header");
  if (!std::ranges::equal(data.first(kMagic.size()), std::as_bytes(std::span(kMagic)))) {
    return reject("bad magic");
  }
  Reader in(data.subspan(kMagic.size()));
  const std::uint64_t version = in.Get(4);
  // Add a branch here when the layout changes; older versions stay readable.
  if (version < 1 || version > kTrainCodecVersion) {
    return reject(std::format("unsupported codec version {}", version));
  }
  if (in.Get(8) != config.seed) return reject("seed differs from the job's");
  if (in.Get(4) != config.state_mib) return reject("state_mib differs from the job's");
  if (in.Get(8) != config.steps) return reject("steps differs from the job's");
  const std::uint64_t step = in.Get(8);
  if (step > config.steps) return reject("step is past the last step");

  const std::size_t n = Elements(config);
  if (data.size() != kHeaderSize + kRngSize + 2 * n * sizeof(float)) {
    return reject("bad size for the job's state_mib");
  }
  TrainState state;
  state.config = config;
  state.step = step;
  for (std::uint64_t& word : state.rng) word = in.Get(8);
  state.weights.resize(n);
  for (float& w : state.weights) w = in.GetFloat();
  state.momentum.resize(n);
  for (float& m : state.momentum) m = in.GetFloat();
  return state;
}

std::string TrainDigest(const TrainState& state) {
  blob::Sha256 hash;
  Emit(state, [&](std::span<const std::byte> chunk) { hash.Update(chunk); });
  return blob::ToHex(hash.Finish());
}

HandlerResult RunTrain(TrainState state, std::stop_token lease_lost,
                       const std::function<void(const TrainState&)>& after_step) {
  while (state.step < state.config.steps) {
    if (lease_lost.stop_requested()) return JobFailed{"lease lost", true};
    TrainStep(state);
    if (after_step) after_step(state);
  }
  return JobSucceeded{
      std::format("train_digest={};steps={}", TrainDigest(state), state.config.steps)};
}

}  // namespace epochflow
