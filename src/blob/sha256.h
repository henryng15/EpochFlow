#pragma once

// SHA-256 through OpenSSL libcrypto's EVP API (ADR 0001 amendment, ADR 0007).
// One helper names checkpoint blobs and verifies them on read, so naming and
// verification cannot disagree.

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

struct evp_md_ctx_st;  // EVP_MD_CTX, kept out of this header

namespace epochflow::blob {

using Digest = std::array<std::uint8_t, 32>;

// Incremental hasher. Not thread-safe; use one per thread. Errors from
// libcrypto (allocation failure) throw std::runtime_error. Finish may be called
// once; Update or Finish after it throws std::logic_error.
class Sha256 {
 public:
  Sha256();
  ~Sha256();
  Sha256(const Sha256&) = delete;
  Sha256& operator=(const Sha256&) = delete;

  void Update(std::span<const std::byte> data);
  void Update(std::string_view data);
  Digest Finish();

 private:
  evp_md_ctx_st* ctx_;
  bool finished_ = false;
};

Digest Sha256Of(std::span<const std::byte> data);
Digest Sha256Of(std::string_view data);

// 64 lowercase hex characters: the blob file name and the wire form.
std::string ToHex(const Digest& digest);

// Inverse of ToHex. Accepts exactly 64 lowercase hex characters, so a name
// has one spelling; anything else is nullopt.
std::optional<Digest> ParseHex(std::string_view hex);

}  // namespace epochflow::blob
