#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "chronostream/event.hpp"

namespace chronostream {

// Appends the JSON encoding of `e` to `out` (one line, no trailing newline).
void encode_json(const LogEvent& e, std::string& out);
std::string encode_json(const LogEvent& e);

enum class ParseError : std::uint8_t {
  kOk = 0,
  kMalformedJson,  // not valid JSON, or not an object
  kMissingField,   // a required field is absent
  kWrongType,      // a field has the wrong JSON type
  kOutOfRange,     // a value is outside its allowed range
  kUnknownLevel,   // level is not DEBUG/INFO/WARN/ERROR
  kTooLarge,       // payload exceeds kMaxEventBytes
};
inline constexpr std::size_t kParseErrorCount = 7;
std::string_view to_string(ParseError e) noexcept;

inline constexpr std::size_t kMaxEventBytes = 64 * 1024;

// Strict, reusable parser. Not thread-safe: use one per thread. Reuses its padded
// buffer and simdjson state across calls, so steady-state parsing does not allocate
// beyond the strings stored in the event.
class EventParser {
 public:
  EventParser();
  ~EventParser();
  EventParser(const EventParser&) = delete;
  EventParser& operator=(const EventParser&) = delete;

  // On kOk, `out` holds the event. On error, `out` is unspecified.
  ParseError parse(std::string_view json, LogEvent& out);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace chronostream
