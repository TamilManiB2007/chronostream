#pragma once

#include <cstdint>
#include <string>
#include <string_view>

#include "chronostream/event.hpp"

namespace chronostream::storage {

// Stored value of a log record. Service and timestamp live in the key, so they are not
// repeated here.
//
//   v1: [version=1][level u8][status varint][latency_us varint]
//       [host][route][message][trace]          strings: varint length + bytes
inline constexpr std::uint8_t kValueFormatV1 = 1;

void encode_value(const LogEvent& e, std::string& out);

// Fills everything except `service` and `ts_ms`. Returns false on corrupt or unknown-version
// data and never reads past the end of `bytes`.
bool decode_value(std::string_view bytes, LogEvent& out);

// Zero-copy decode: the string fields point into `bytes` (bulk scans such as replay).
struct ValueView {
  Level level = Level::kInfo;
  std::uint16_t status = 0;
  std::uint32_t latency_us = 0;
  std::string_view host, route, message, trace_id;
};
bool decode_value_view(std::string_view bytes, ValueView& out);

// Varint (LEB128) helpers, exposed for tests.
void put_varint(std::string& out, std::uint64_t v);
bool get_varint(std::string_view& in, std::uint64_t& v);

}  // namespace chronostream::storage
