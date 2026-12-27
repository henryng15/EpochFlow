// SHA-256 helper: the published NIST FIPS 180-2 example digests, hashed in one
// call and in uneven chunks, plus the hex form used for blob names.

#include "blob/sha256.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <stdexcept>
#include <string>
#include <string_view>

namespace epochflow::blob {
namespace {

struct Vector {
  std::string message;
  std::string_view hex;
};

std::vector<Vector> NistVectors() {
  return {
      {"", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
      {"abc", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
      {"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq",
       "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"},
      {std::string(1'000'000, 'a'),
       "cdc76e5c9914fb9281a1c7e284d73e67f1809a48a497200e046d39ccc7112cd0"},
  };
}

TEST(Sha256, MatchesNistVectors) {
  for (const auto& v : NistVectors()) {
    EXPECT_EQ(ToHex(Sha256Of(v.message)), v.hex) << "message size " << v.message.size();
  }
}

TEST(Sha256, ChunkedEqualsOneShot) {
  for (const auto& v : NistVectors()) {
    Sha256 hasher;
    std::string_view rest = v.message;
    std::size_t chunk = 1;
    while (!rest.empty()) {
      const std::size_t n = std::min(chunk, rest.size());
      hasher.Update(rest.substr(0, n));
      rest.remove_prefix(n);
      chunk = chunk * 3 + 1;  // uneven sizes that cross the 64-byte block boundary
    }
    EXPECT_EQ(ToHex(hasher.Finish()), v.hex) << "message size " << v.message.size();
  }
}

TEST(Sha256, ByteSpanAndStringAgree) {
  const std::string text = "abc";
  const auto bytes = std::as_bytes(std::span(text.data(), text.size()));
  EXPECT_EQ(Sha256Of(bytes), Sha256Of(text));
}

TEST(Sha256, FinishTwiceThrows) {
  Sha256 hasher;
  hasher.Finish();
  EXPECT_THROW(hasher.Finish(), std::logic_error);
  EXPECT_THROW(hasher.Update("x"), std::logic_error);
}

TEST(Sha256, ParseHexRoundTripsAndRejectsMalformed) {
  const Digest d = Sha256Of("abc");
  const auto parsed = ParseHex(ToHex(d));
  ASSERT_TRUE(parsed.has_value());
  EXPECT_EQ(*parsed, d);

  const std::string good(ToHex(d));
  EXPECT_FALSE(ParseHex(good.substr(1)).has_value());       // 63 characters
  EXPECT_FALSE(ParseHex(good + "0").has_value());           // 65 characters
  std::string upper = good;
  upper[0] = 'B';
  EXPECT_FALSE(ParseHex(upper).has_value());                // names are lowercase only
  std::string bad = good;
  bad[10] = 'g';
  EXPECT_FALSE(ParseHex(bad).has_value());
}

}  // namespace
}  // namespace epochflow::blob
