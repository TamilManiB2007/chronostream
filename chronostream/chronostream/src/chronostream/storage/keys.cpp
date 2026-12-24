#include "chronostream/storage/keys.hpp"

#include <stdexcept>

namespace chronostream::storage {

void put_be32(char* dst, std::uint32_t v) {
  for (int i = 3; i >= 0; --i) {
    dst[i] = static_cast<char>(v & 0xffu);
    v >>= 8;
  }
}

void put_be64(char* dst, std::uint64_t v) {
  for (int i = 7; i >= 0; --i) {
    dst[i] = static_cast<char>(v & 0xffu);
    v >>= 8;
  }
}

std::uint32_t get_be32(const char* src) {
  std::uint32_t v = 0;
  for (int i = 0; i < 4; ++i) v = (v << 8) | static_cast<unsigned char>(src[i]);
  return v;
}

std::uint64_t get_be64(const char* src) {
  std::uint64_t v = 0;
  for (int i = 0; i < 8; ++i) v = (v << 8) | static_cast<unsigned char>(src[i]);
  return v;
}

LogKey encode_log_key(const LogKeyParts& k) {
  if (k.ts_ms < 0 || k.offset < 0 || k.partition < 0) throw std::invalid_argument("log key fields must be >= 0");
  LogKey key{};
  put_be32(key.data(), k.service_id);
  put_be64(key.data() + 4, static_cast<std::uint64_t>(k.ts_ms));
  put_be32(key.data() + 12, static_cast<std::uint32_t>(k.partition));
  put_be64(key.data() + 16, static_cast<std::uint64_t>(k.offset));
  return key;
}

std::optional<LogKeyParts> decode_log_key(std::string_view b) {
  if (b.size() != kLogKeySize) return std::nullopt;
  LogKeyParts k;
  k.service_id = get_be32(b.data());
  k.ts_ms = static_cast<std::int64_t>(get_be64(b.data() + 4));
  k.partition = static_cast<std::int32_t>(get_be32(b.data() + 12));
  k.offset = static_cast<std::int64_t>(get_be64(b.data() + 16));
  if (k.ts_ms < 0 || k.partition < 0 || k.offset < 0) return std::nullopt;
  return k;
}

LogKey log_key_lower_bound(std::uint32_t service_id, std::int64_t ts_ms) {
  return encode_log_key({service_id, ts_ms < 0 ? 0 : ts_ms, 0, 0});
}

std::int64_t log_key_ts(std::string_view key) {
  return key.size() == kLogKeySize ? static_cast<std::int64_t>(get_be64(key.data() + 4)) : -1;
}

std::array<char, kMetricsKeySize> encode_metrics_key(std::uint32_t service_id, std::int64_t start_ms) {
  if (start_ms < 0) throw std::invalid_argument("window start must be >= 0");
  std::array<char, kMetricsKeySize> k{};
  put_be32(k.data(), service_id);
  put_be64(k.data() + 4, static_cast<std::uint64_t>(start_ms));
  return k;
}

std::string encode_offset_key(std::string_view topic, std::int32_t partition) {
  if (topic.find('\0') != std::string_view::npos) throw std::invalid_argument("topic must not contain NUL");
  std::string k(topic);
  k.push_back('\0');
  k.resize(k.size() + 4);
  put_be32(k.data() + k.size() - 4, static_cast<std::uint32_t>(partition));
  return k;
}

bool decode_offset_key(std::string_view key, std::string& topic, std::int32_t& partition) {
  if (key.size() < 5 || key[key.size() - 5] != '\0') return false;
  topic.assign(key.substr(0, key.size() - 5));
  partition = static_cast<std::int32_t>(get_be32(key.data() + key.size() - 4));
  return true;
}

std::string to_hex(std::string_view bytes) {
  static constexpr char kDigits[] = "0123456789abcdef";
  std::string out;
  out.reserve(bytes.size() * 2);
  for (const char c : bytes) {
    const auto u = static_cast<unsigned char>(c);
    out.push_back(kDigits[u >> 4]);
    out.push_back(kDigits[u & 0xf]);
  }
  return out;
}

std::optional<std::string> from_hex(std::string_view hex) {
  if (hex.size() % 2) return std::nullopt;
  auto nibble = [](char c) -> int {
    if (c >= '0' && c <= '9') return c - '0';
    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
    return -1;
  };
  std::string out(hex.size() / 2, '\0');
  for (std::size_t i = 0; i < out.size(); ++i) {
    const int hi = nibble(hex[2 * i]), lo = nibble(hex[2 * i + 1]);
    if (hi < 0 || lo < 0) return std::nullopt;
    out[i] = static_cast<char>((hi << 4) | lo);
  }
  return out;
}

}  // namespace chronostream::storage
