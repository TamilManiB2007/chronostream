#include <gtest/gtest.h>

#include <algorithm>
#include <random>
#include <string>
#include <tuple>
#include <vector>

#include "chronostream/json_codec.hpp"
#include "chronostream/storage/keys.hpp"
#include "chronostream/storage/value_codec.hpp"

using namespace chronostream;
using namespace chronostream::storage;

TEST(LogKey, RoundTrips) {
  const LogKeyParts k{7, 1'763'712'000'123, 5, 9'876'543'210};
  const auto key = encode_log_key(k);
  const auto back = decode_log_key({key.data(), key.size()});
  ASSERT_TRUE(back);
  EXPECT_EQ(*back, k);
  EXPECT_EQ(log_key_ts({key.data(), key.size()}), k.ts_ms);
}

// The property the whole storage design depends on: comparing keys as raw bytes gives the
// same order as comparing (service, ts, partition, offset) as numbers.
TEST(LogKey, ByteOrderEqualsLogicalOrder) {
  std::mt19937_64 rng(1);
  std::vector<LogKeyParts> parts;
  for (int i = 0; i < 20'000; ++i) {
    parts.push_back({static_cast<std::uint32_t>(rng() % 5), static_cast<std::int64_t>(rng() % 2'000'000'000'000),
                     static_cast<std::int32_t>(rng() % 300), static_cast<std::int64_t>(rng() % 100'000'000'000)});
  }
  // Include boundary values that break naive encodings (e.g. little-endian, signed bytes).
  parts.push_back({0, 0, 0, 0});
  parts.push_back({0, 255, 0, 0});
  parts.push_back({0, 256, 0, 0});
  parts.push_back({0xffffffff, 0x7fffffffffffffff, 0x7fffffff, 0x7fffffffffffffff});

  auto by_logic = parts;
  std::sort(by_logic.begin(), by_logic.end(), [](const auto& a, const auto& b) {
    return std::tie(a.service_id, a.ts_ms, a.partition, a.offset) < std::tie(b.service_id, b.ts_ms, b.partition, b.offset);
  });
  auto by_bytes = parts;
  std::sort(by_bytes.begin(), by_bytes.end(), [](const auto& a, const auto& b) {
    const auto ka = encode_log_key(a), kb = encode_log_key(b);
    return std::string_view(ka.data(), ka.size()) < std::string_view(kb.data(), kb.size());
  });
  EXPECT_EQ(by_logic, by_bytes);
}

TEST(LogKey, RejectsNegativeFieldsAndBadLengths) {
  EXPECT_THROW(encode_log_key({1, -1, 0, 0}), std::invalid_argument);
  EXPECT_THROW(encode_log_key({1, 1, -1, 0}), std::invalid_argument);
  EXPECT_FALSE(decode_log_key("short"));
}

TEST(OffsetKey, RoundTripsAndKeepsTopicsApart) {
  std::string topic;
  std::int32_t p = 0;
  ASSERT_TRUE(decode_offset_key(encode_offset_key("logs.raw", 42), topic, p));
  EXPECT_EQ(topic, "logs.raw");
  EXPECT_EQ(p, 42);
  // "logs" partition 0 must not be a prefix-collision of "logs.raw".
  EXPECT_NE(encode_offset_key("logs", 0).substr(0, 5), encode_offset_key("logs.raw", 0).substr(0, 5));
  EXPECT_THROW(encode_offset_key(std::string("a\0b", 3), 0), std::invalid_argument);
}

TEST(Hex, RoundTripsAndRejectsGarbage) {
  const std::string bytes("\x00\x01\xab\xff", 4);
  EXPECT_EQ(to_hex(bytes), "0001abff");
  EXPECT_EQ(from_hex("0001ABff"), bytes);
  EXPECT_FALSE(from_hex("abc"));
  EXPECT_FALSE(from_hex("zz"));
}

TEST(Varint, RoundTripsBoundaries) {
  for (std::uint64_t v : {0ull, 1ull, 127ull, 128ull, 300ull, 16383ull, 16384ull, 0xffffffffull, ~0ull}) {
    std::string s;
    put_varint(s, v);
    std::string_view in = s;
    std::uint64_t back = 0;
    ASSERT_TRUE(get_varint(in, back));
    EXPECT_EQ(back, v);
    EXPECT_TRUE(in.empty());
  }
  std::string s;
  put_varint(s, 300);
  EXPECT_EQ(s.size(), 2u);  // small numbers stay small
  std::string_view truncated(s.data(), 1);
  std::uint64_t v = 0;
  EXPECT_FALSE(get_varint(truncated, v));
}

namespace {
LogEvent sample() {
  LogEvent e;
  e.level = Level::kError;
  e.status = 503;
  e.latency_us = 84'213;
  e.host = "payments-3";
  e.route = "POST /charge";
  e.message = "upstream timeout · ₹";
  e.trace_id = "9f2c41d0a7b3e815";
  return e;
}
}  // namespace

TEST(ValueCodec, RoundTripsAndIsCompact) {
  const LogEvent in = sample();
  std::string v;
  encode_value(in, v);
  LogEvent out;
  out.service = "kept";
  out.ts_ms = 99;
  ASSERT_TRUE(decode_value(v, out));
  EXPECT_EQ(out.level, in.level);
  EXPECT_EQ(out.status, in.status);
  EXPECT_EQ(out.latency_us, in.latency_us);
  EXPECT_EQ(out.host, in.host);
  EXPECT_EQ(out.route, in.route);
  EXPECT_EQ(out.message, in.message);
  EXPECT_EQ(out.trace_id, in.trace_id);
  EXPECT_EQ(out.service, "kept");  // service/ts come from the key
  // Much smaller than storing the JSON text (which also repeats service, ts and field names).
  LogEvent full = in;
  full.service = "payments";
  full.ts_ms = 1'763'712'000'123;
  EXPECT_LT(v.size() * 2, encode_json(full).size()) << v.size() << " vs " << encode_json(full).size();
}

TEST(ValueCodec, RejectsEveryTruncationAndCorruption) {
  std::string v;
  encode_value(sample(), v);
  LogEvent out;
  for (std::size_t n = 0; n < v.size(); ++n) EXPECT_FALSE(decode_value(std::string_view(v.data(), n), out)) << n;
  std::string extra = v + "x";
  EXPECT_FALSE(decode_value(extra, out));
  std::string bad_version = v;
  bad_version[0] = 9;
  EXPECT_FALSE(decode_value(bad_version, out));
  std::string bad_level = v;
  bad_level[1] = 7;
  EXPECT_FALSE(decode_value(bad_level, out));
}

TEST(ValueCodec, NeverCrashesOnRandomBytes) {
  std::mt19937_64 rng(3);
  LogEvent out;
  for (int i = 0; i < 50'000; ++i) {
    std::string junk(rng() % 64, '\0');
    for (auto& c : junk) c = static_cast<char>(rng());
    if (!junk.empty()) junk[0] = static_cast<char>(kValueFormatV1);
    (void)decode_value(junk, out);  // must not read out of bounds (checked under ASan)
  }
  SUCCEED();
}
