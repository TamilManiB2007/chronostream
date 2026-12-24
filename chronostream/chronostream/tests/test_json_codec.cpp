#include <gtest/gtest.h>

#include <string>

#include "chronostream/json_codec.hpp"

using namespace chronostream;

namespace {

LogEvent sample() {
  LogEvent e;
  e.ts_ms = 1763712000123;
  e.service = "payments";
  e.host = "payments-3";
  e.level = Level::kError;
  e.status = 503;
  e.latency_us = 84213;
  e.route = "POST /charge";
  e.message = "upstream timeout";
  e.trace_id = "9f2c41d0a7b3e815";
  return e;
}

ParseError parse(std::string_view json, LogEvent& out) {
  static EventParser parser;  // also exercises buffer reuse across calls
  return parser.parse(json, out);
}

}  // namespace

TEST(JsonCodec, RoundTripsAnEvent) {
  const LogEvent in = sample();
  LogEvent out;
  ASSERT_EQ(parse(encode_json(in), out), ParseError::kOk);
  EXPECT_EQ(out, in);
}

TEST(JsonCodec, EscapesQuotesBackslashesAndControlCharacters) {
  LogEvent in = sample();
  in.message = "said \"no\"\\path\nline2\ttab\x01" "end";  // split: \x01e would be one hex escape
  const std::string json = encode_json(in);
  EXPECT_NE(json.find(R"(said \"no\"\\path\nline2\ttab\u0001end)"), std::string::npos) << json;
  LogEvent out;
  ASSERT_EQ(parse(json, out), ParseError::kOk);
  EXPECT_EQ(out.message, in.message);
}

TEST(JsonCodec, KeepsUtf8Intact) {
  LogEvent in = sample();
  in.message = "paiement refusé · ₹499 · 支付失败";
  LogEvent out;
  ASSERT_EQ(parse(encode_json(in), out), ParseError::kOk);
  EXPECT_EQ(out.message, in.message);
}

TEST(JsonCodec, AcceptsFieldsInAnyOrderAndIgnoresUnknownFields) {
  LogEvent out;
  const auto json =
      R"({"latency_us":120,"extra":{"nested":[1,2,3]},"status":200,"level":"INFO","service":"auth","ts":5})";
  ASSERT_EQ(parse(json, out), ParseError::kOk);
  EXPECT_EQ(out.service, "auth");
  EXPECT_EQ(out.latency_us, 120u);
  EXPECT_TRUE(out.host.empty());
}

TEST(JsonCodec, ClearsOptionalFieldsBetweenEvents) {
  LogEvent out;
  ASSERT_EQ(parse(encode_json(sample()), out), ParseError::kOk);
  ASSERT_EQ(parse(R"({"ts":1,"service":"a","level":"INFO","status":200,"latency_us":1})", out), ParseError::kOk);
  EXPECT_TRUE(out.host.empty());
  EXPECT_TRUE(out.message.empty());
}

struct BadCase {
  const char* name;
  const char* json;
  ParseError expected;
};

class JsonCodecRejects : public ::testing::TestWithParam<BadCase> {};

TEST_P(JsonCodecRejects, WithTheRightError) {
  LogEvent out;
  EXPECT_EQ(parse(GetParam().json, out), GetParam().expected) << GetParam().name;
}

INSTANTIATE_TEST_SUITE_P(
    BadInput, JsonCodecRejects,
    ::testing::Values(
        BadCase{"empty", "", ParseError::kMalformedJson},
        BadCase{"not_json", "hello", ParseError::kMalformedJson},
        BadCase{"array", "[1,2]", ParseError::kMalformedJson},
        BadCase{"truncated", R"({"ts":1,"service":"a")", ParseError::kMalformedJson},
        BadCase{"trailing", R"({"ts":1,"service":"a","level":"INFO","status":200,"latency_us":1} x)",
                ParseError::kMalformedJson},
        BadCase{"missing_service", R"({"ts":1,"level":"INFO","status":200,"latency_us":1})", ParseError::kMissingField},
        BadCase{"missing_latency", R"({"ts":1,"service":"a","level":"INFO","status":200})", ParseError::kMissingField},
        BadCase{"ts_string", R"({"ts":"1","service":"a","level":"INFO","status":200,"latency_us":1})",
                ParseError::kWrongType},
        BadCase{"status_float", R"({"ts":1,"service":"a","level":"INFO","status":200.5,"latency_us":1})",
                ParseError::kWrongType},
        BadCase{"negative_latency", R"({"ts":1,"service":"a","level":"INFO","status":200,"latency_us":-5})",
                ParseError::kWrongType},
        BadCase{"status_range", R"({"ts":1,"service":"a","level":"INFO","status":700,"latency_us":1})",
                ParseError::kOutOfRange},
        BadCase{"ts_zero", R"({"ts":0,"service":"a","level":"INFO","status":200,"latency_us":1})",
                ParseError::kOutOfRange},
        BadCase{"empty_service", R"({"ts":1,"service":"","level":"INFO","status":200,"latency_us":1})",
                ParseError::kOutOfRange},
        BadCase{"latency_overflow",
                R"({"ts":1,"service":"a","level":"INFO","status":200,"latency_us":99999999999})",
                ParseError::kOutOfRange},
        BadCase{"bad_level", R"({"ts":1,"service":"a","level":"FATAL","status":200,"latency_us":1})",
                ParseError::kUnknownLevel}),
    [](const ::testing::TestParamInfo<BadCase>& p) { return std::string(p.param.name); });

TEST(JsonCodec, RejectsOversizedPayloads) {
  LogEvent out;
  const std::string huge(kMaxEventBytes + 1, ' ');
  EXPECT_EQ(parse(huge, out), ParseError::kTooLarge);
}

TEST(LogEvent, ClassifiesErrors) {
  LogEvent e = sample();
  e.level = Level::kInfo;
  e.status = 200;
  EXPECT_FALSE(e.is_error());
  e.status = 503;
  EXPECT_TRUE(e.is_error());
  e.status = 404;  // client error: not the service's fault
  EXPECT_FALSE(e.is_error());
  e.level = Level::kError;
  EXPECT_TRUE(e.is_error());
}
