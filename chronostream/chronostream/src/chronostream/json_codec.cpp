#include "chronostream/json_codec.hpp"

#include <cstring>
#include <iterator>
#include <utility>
#include <limits>

#include <fmt/format.h>
#include <simdjson.h>

namespace chronostream {

namespace {

void append_escaped(std::string& out, std::string_view s) {
  out.push_back('"');
  for (const char c : s) {
    switch (c) {
      case '"': out += "\\\""; break;
      case '\\': out += "\\\\"; break;
      case '\n': out += "\\n"; break;
      case '\r': out += "\\r"; break;
      case '\t': out += "\\t"; break;
      default:
        if (static_cast<unsigned char>(c) < 0x20) {
          fmt::format_to(std::back_inserter(out), "\\u{:04x}", static_cast<unsigned>(static_cast<unsigned char>(c)));
        } else {
          out.push_back(c);
        }
    }
  }
  out.push_back('"');
}

}  // namespace

void encode_json(const LogEvent& e, std::string& out) {
  out += "{\"ts\":";
  fmt::format_to(std::back_inserter(out), "{}", e.ts_ms);
  out += ",\"service\":";
  append_escaped(out, e.service);
  out += ",\"host\":";
  append_escaped(out, e.host);
  out += ",\"level\":\"";
  out += to_string(e.level);
  fmt::format_to(std::back_inserter(out), "\",\"status\":{},\"latency_us\":{},\"route\":", e.status, e.latency_us);
  append_escaped(out, e.route);
  out += ",\"msg\":";
  append_escaped(out, e.message);
  out += ",\"trace\":";
  append_escaped(out, e.trace_id);
  out.push_back('}');
}

std::string encode_json(const LogEvent& e) {
  std::string s;
  s.reserve(256);
  encode_json(e, s);
  return s;
}

std::string_view to_string(ParseError e) noexcept {
  switch (e) {
    case ParseError::kOk: return "ok";
    case ParseError::kMalformedJson: return "malformed_json";
    case ParseError::kMissingField: return "missing_field";
    case ParseError::kWrongType: return "wrong_type";
    case ParseError::kOutOfRange: return "out_of_range";
    case ParseError::kUnknownLevel: return "unknown_level";
    case ParseError::kTooLarge: return "too_large";
  }
  return "unknown";
}

struct EventParser::Impl {
  simdjson::ondemand::parser parser;
  std::string buffer;  // payload copy + SIMDJSON_PADDING bytes, reused across calls
};

EventParser::EventParser() : impl_(std::make_unique<Impl>()) {
  impl_->buffer.reserve(1024 + simdjson::SIMDJSON_PADDING);
}
EventParser::~EventParser() = default;

namespace {

// Maps a simdjson error on a field to our error taxonomy.
ParseError classify(simdjson::error_code ec) {
  return ec == simdjson::INCORRECT_TYPE || ec == simdjson::NUMBER_ERROR ? ParseError::kWrongType
                                                                        : ParseError::kMalformedJson;
}

}  // namespace

ParseError EventParser::parse(std::string_view json, LogEvent& out) {
  if (json.size() > kMaxEventBytes) return ParseError::kTooLarge;

  // simdjson reads in 64-byte blocks past the end of the input; give it padded memory.
  auto& buf = impl_->buffer;
  buf.resize(json.size() + simdjson::SIMDJSON_PADDING);
  std::memcpy(buf.data(), json.data(), json.size());

  simdjson::ondemand::document doc;
  if (impl_->parser.iterate(buf.data(), json.size(), buf.size()).get(doc)) return ParseError::kMalformedJson;
  simdjson::ondemand::object obj;
  if (doc.get_object().get(obj)) return ParseError::kMalformedJson;

  enum : unsigned { kTs = 1, kService = 2, kLevel = 4, kStatus = 8, kLatency = 16 };
  unsigned seen = 0;
  out.host.clear();
  out.route.clear();
  out.message.clear();
  out.trace_id.clear();

  for (auto field_result : obj) {
    simdjson::ondemand::field field;
    if (std::move(field_result).get(field)) return ParseError::kMalformedJson;  // damaged object mid-way
    std::string_view key;
    if (field.unescaped_key(false).get(key)) return ParseError::kMalformedJson;
    auto value = field.value();

    if (key == "ts") {
      std::int64_t ts = 0;
      if (auto ec = value.get_int64().get(ts)) return classify(ec);
      if (ts <= 0) return ParseError::kOutOfRange;
      out.ts_ms = ts;
      seen |= kTs;
    } else if (key == "service") {
      std::string_view s;
      if (auto ec = value.get_string().get(s)) return classify(ec);
      if (s.empty() || s.size() > 128) return ParseError::kOutOfRange;
      out.service.assign(s);
      seen |= kService;
    } else if (key == "level") {
      std::string_view s;
      if (auto ec = value.get_string().get(s)) return classify(ec);
      auto lvl = parse_level(s);
      if (!lvl) return ParseError::kUnknownLevel;
      out.level = *lvl;
      seen |= kLevel;
    } else if (key == "status") {
      std::uint64_t st = 0;
      if (auto ec = value.get_uint64().get(st)) return classify(ec);
      if (st < 100 || st > 599) return ParseError::kOutOfRange;
      out.status = static_cast<std::uint16_t>(st);
      seen |= kStatus;
    } else if (key == "latency_us") {
      std::uint64_t l = 0;
      if (auto ec = value.get_uint64().get(l)) return classify(ec);
      if (l > std::numeric_limits<std::uint32_t>::max()) return ParseError::kOutOfRange;  // > ~71 minutes
      out.latency_us = static_cast<std::uint32_t>(l);
      seen |= kLatency;
    } else if (key == "host" || key == "route" || key == "msg" || key == "trace") {
      std::string_view s;
      if (auto ec = value.get_string().get(s)) return classify(ec);
      std::string& dst = key == "host" ? out.host : key == "route" ? out.route : key == "msg" ? out.message : out.trace_id;
      dst.assign(s);
    } else {
      // Unknown fields are allowed (forward compatibility) but must still be valid JSON.
      std::string_view raw;
      if (value.raw_json().get(raw)) return ParseError::kMalformedJson;
    }
  }
  if (!doc.at_end()) return ParseError::kMalformedJson;  // trailing content after the object
  if ((seen & (kTs | kService | kLevel | kStatus | kLatency)) != (kTs | kService | kLevel | kStatus | kLatency)) {
    return ParseError::kMissingField;
  }
  return ParseError::kOk;
}

}  // namespace chronostream
