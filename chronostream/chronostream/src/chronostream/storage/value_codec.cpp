#include "chronostream/storage/value_codec.hpp"

#include <limits>

namespace chronostream::storage {

void put_varint(std::string& out, std::uint64_t v) {
  while (v >= 0x80) {
    out.push_back(static_cast<char>((v & 0x7f) | 0x80));
    v >>= 7;
  }
  out.push_back(static_cast<char>(v));
}

bool get_varint(std::string_view& in, std::uint64_t& v) {
  v = 0;
  for (unsigned shift = 0; shift < 64; shift += 7) {
    if (in.empty()) return false;
    const auto b = static_cast<unsigned char>(in.front());
    in.remove_prefix(1);
    v |= static_cast<std::uint64_t>(b & 0x7f) << shift;
    if (!(b & 0x80)) return true;
  }
  return false;  // more than 10 bytes: corrupt
}

namespace {

void put_string(std::string& out, std::string_view s) {
  put_varint(out, s.size());
  out.append(s);
}

bool get_string(std::string_view& in, std::string& s) {
  std::uint64_t n = 0;
  if (!get_varint(in, n) || n > in.size()) return false;
  s.assign(in.substr(0, static_cast<std::size_t>(n)));
  in.remove_prefix(static_cast<std::size_t>(n));
  return true;
}

}  // namespace

void encode_value(const LogEvent& e, std::string& out) {
  out.push_back(static_cast<char>(kValueFormatV1));
  out.push_back(static_cast<char>(e.level));
  put_varint(out, e.status);
  put_varint(out, e.latency_us);
  put_string(out, e.host);
  put_string(out, e.route);
  put_string(out, e.message);
  put_string(out, e.trace_id);
}

namespace {
bool get_view(std::string_view& in, std::string_view& s) {
  std::uint64_t n = 0;
  if (!get_varint(in, n) || n > in.size()) return false;
  s = in.substr(0, n);
  in.remove_prefix(n);
  return true;
}
}  // namespace

bool decode_value_view(std::string_view in, ValueView& out) {
  if (in.size() < 2 || static_cast<std::uint8_t>(in[0]) != kValueFormatV1) return false;
  const auto level = static_cast<std::uint8_t>(in[1]);
  if (level > static_cast<std::uint8_t>(Level::kError)) return false;
  out.level = static_cast<Level>(level);
  in.remove_prefix(2);
  std::uint64_t status = 0, latency = 0;
  if (!get_varint(in, status) || status < 100 || status > 599) return false;
  if (!get_varint(in, latency) || latency > std::numeric_limits<std::uint32_t>::max()) return false;
  out.status = static_cast<std::uint16_t>(status);
  out.latency_us = static_cast<std::uint32_t>(latency);
  return get_view(in, out.host) && get_view(in, out.route) && get_view(in, out.message) && get_view(in, out.trace_id) &&
         in.empty();
}

bool decode_value(std::string_view in, LogEvent& out) {
  if (in.size() < 2 || static_cast<std::uint8_t>(in[0]) != kValueFormatV1) return false;
  const auto level = static_cast<std::uint8_t>(in[1]);
  if (level > static_cast<std::uint8_t>(Level::kError)) return false;
  out.level = static_cast<Level>(level);
  in.remove_prefix(2);
  std::uint64_t status = 0, latency = 0;
  if (!get_varint(in, status) || status < 100 || status > 599) return false;
  if (!get_varint(in, latency) || latency > std::numeric_limits<std::uint32_t>::max()) return false;
  out.status = static_cast<std::uint16_t>(status);
  out.latency_us = static_cast<std::uint32_t>(latency);
  return get_string(in, out.host) && get_string(in, out.route) && get_string(in, out.message) &&
         get_string(in, out.trace_id) && in.empty();
}

}  // namespace chronostream::storage
