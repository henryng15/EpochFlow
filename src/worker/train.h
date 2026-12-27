#pragma once

// The `task=train` workload: a training-like computation whose result depends
// only on its payload, so that resumed execution can be checked against an
// uninterrupted run.
//
//   task=train;steps=N;state_mib=M;seed=S[;checkpoint_every=K]
//
// N >= 1, M in 1..1024, S and K unsigned 64-bit. Result
// "train_digest=<sha256 hex of the encoded final state>;steps=N".
//
// checkpoint_every is parsed and validated but nothing is saved or resumed yet:
// every attempt starts at step 0. Saving and resuming are planned (Phase A
// Stories 4.2 and 4.3).
//
// Determinism holds for the same build and CPU architecture: values come
// straight from xoshiro256**, the only floating-point operations are
// + - * / and sqrt, steps are single-threaded with fixed-order reductions, and
// train.cpp is compiled with -ffp-contract=off.
//
// Encoding, version 1, little-endian, field by field with no padding:
//   magic "EFTR"[4]  version u32  seed u64  state_mib u32  steps u64  step u64
//   generator u64[4]  weights f32[n]  momentum f32[n]     (n = M * 131072)
// A version bump requires upgrading all workers together; a reader accepts its
// own version and every older one, and rejects newer ones.

#include "worker/worker.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <span>
#include <stop_token>
#include <string>
#include <vector>

namespace epochflow {

inline constexpr std::uint32_t kTrainCodecVersion = 1;

struct TrainConfig {
  std::uint64_t steps = 0;
  std::uint32_t state_mib = 0;
  // Steps between checkpoints, 0 = off. Not part of the state.
  std::uint64_t checkpoint_every = 0;
  std::uint64_t seed = 0;
};

// Everything a later step depends on. weights and momentum have the same size
// and together take config.state_mib MiB.
struct TrainState {
  TrainConfig config;
  std::uint64_t step = 0;  // steps completed
  std::array<std::uint64_t, 4> rng{};
  std::vector<float> weights;
  std::vector<float> momentum;
};

// Validates a parsed payload; nullopt with `error` set if invalid.
std::optional<TrainConfig> ParseTrainConfig(const std::map<std::string, std::string>& payload,
                                            std::string& error);

// The state before the first step. `config` must come from ParseTrainConfig.
TrainState InitTrainState(const TrainConfig& config);

// Advances the state by one step.
void TrainStep(TrainState& state);

std::vector<std::byte> EncodeTrainState(const TrainState& state);

// Inverse of EncodeTrainState for a job with `config`. nullopt with `error` set
// if the magic or size is wrong, the version is unknown, the header's seed,
// state_mib or steps differ from `config`, or step exceeds steps. The body is
// not checked for damage: verify the blob's digest first.
std::optional<TrainState> DecodeTrainState(const TrainConfig& config,
                                           std::span<const std::byte> data, std::string& error);

// SHA-256 hex of EncodeTrainState(state), without building that copy.
std::string TrainDigest(const TrainState& state);

// Runs the remaining steps and returns the result. `lease_lost` is checked
// before every step; once requested no further step runs and the result is a
// retryable failure (which the worker discards). `after_step` is called after
// each completed step.
HandlerResult RunTrain(TrainState state, std::stop_token lease_lost,
                       const std::function<void(const TrainState&)>& after_step = {});

}  // namespace epochflow
