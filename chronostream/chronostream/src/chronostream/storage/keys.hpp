#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace chronostream::storage {

// Log record key, 24 bytes, all big-endian so byte order == logical order:
//
//   [service id u32][event time ms i64][kafka partition u32][kafka offset i64]
//
// - A (service, time range) query is one seek plus a sequential scan.
// - The first 4 bytes are a fixed-length prefix, so RocksDB can keep prefix Bloom filters.
// - (partition, offset) makes keys unique and makes re-writing the same Kafka message
//   idempotent: it produces the same key.
inline constexpr std::size_t kLogKeySize = 24;
inline constexpr std::size_t kServicePrefixSize = 4;
using LogKey = std::array<char, kLogKeySize>;

struct LogKeyParts {
  std::uint32_t service_id = 0;
  std::int64_t ts_ms = 0;
  std::int32_t partition = 0;
  std::int64_t offset = 0;
  bool operator==(const LogKeyParts&) const = default;
};

// Timestamps and offsets must be >= 0 (negative values would break ordering).
LogKey encode_log_key(const LogKeyParts& k);
std::optional<LogKeyParts> decode_log_key(std::string_view bytes);

// Smallest key of a (service, ts) position; useful as an inclusive lower bound.
LogKey log_key_lower_bound(std::uint32_t service_id, std::int64_t ts_ms);

// Event time stored in a log key, without decoding the rest (hot path in compaction).
std::int64_t log_key_ts(std::string_view key);

// Metrics column family key: service id (u32 BE) | window start ms (i64 BE, >= 0).
inline constexpr std::size_t kMetricsKeySize = 12;
std::array<char, kMetricsKeySize> encode_metrics_key(std::uint32_t service_id, std::int64_t start_ms);

// Offsets column family key: topic bytes, 0x00, partition (u32 big-endian).
std::string encode_offset_key(std::string_view topic, std::int32_t partition);
bool decode_offset_key(std::string_view key, std::string& topic, std::int32_t& partition);

// Big-endian helpers.
void put_be32(char* dst, std::uint32_t v);
void put_be64(char* dst, std::uint64_t v);
std::uint32_t get_be32(const char* src);
std::uint64_t get_be64(const char* src);

// Hex encoding for opaque pagination cursors.
std::string to_hex(std::string_view bytes);
std::optional<std::string> from_hex(std::string_view hex);

}  // namespace chronostream::storage
