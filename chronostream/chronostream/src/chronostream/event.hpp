#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace chronostream {

enum class Level : std::uint8_t { kDebug = 0, kInfo = 1, kWarn = 2, kError = 3 };

std::string_view to_string(Level level) noexcept;
std::optional<Level> parse_level(std::string_view s) noexcept;

// One structured log line. `ts_ms` is event time (when it happened at the source).
struct LogEvent {
  std::int64_t ts_ms = 0;
  std::string service;
  std::string host;
  Level level = Level::kInfo;
  std::uint16_t status = 200;
  std::uint32_t latency_us = 0;
  std::string route;
  std::string message;
  std::string trace_id;

  // An event counts as an error if the server failed or the source logged it at ERROR.
  bool is_error() const noexcept { return status >= 500 || level == Level::kError; }

  bool operator==(const LogEvent&) const = default;
};

}  // namespace chronostream
