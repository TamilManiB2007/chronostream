#include "chronostream/event.hpp"

namespace chronostream {

std::string_view to_string(Level level) noexcept {
  switch (level) {
    case Level::kDebug: return "DEBUG";
    case Level::kInfo: return "INFO";
    case Level::kWarn: return "WARN";
    case Level::kError: return "ERROR";
  }
  return "INFO";
}

std::optional<Level> parse_level(std::string_view s) noexcept {
  if (s == "DEBUG") return Level::kDebug;
  if (s == "INFO") return Level::kInfo;
  if (s == "WARN") return Level::kWarn;
  if (s == "ERROR") return Level::kError;
  return std::nullopt;
}

}  // namespace chronostream
