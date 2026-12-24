#include "chronostream/metrics/window.hpp"

#include <algorithm>
#include <limits>

#include "chronostream/storage/value_codec.hpp"

namespace chronostream::metrics {

using storage::get_varint;
using storage::put_varint;

namespace {
Exemplar exemplar(const LogEvent& e) {
  return {e.ts_ms, e.latency_us, e.status, e.host, e.route, e.trace_id, e.message};
}

void put_str(std::string& out, std::string_view s) {
  put_varint(out, s.size());
  out.append(s);
}
bool get_str(std::string_view& in, std::string& s) {
  std::uint64_t n = 0;
  if (!get_varint(in, n) || n > in.size()) return false;
  s.assign(in.substr(0, n));
  in.remove_prefix(n);
  return true;
}

void put_exemplars(std::string& out, const std::vector<Exemplar>& xs) {
  put_varint(out, xs.size());
  for (const auto& x : xs) {
    put_varint(out, static_cast<std::uint64_t>(x.ts_ms));
    put_varint(out, x.latency_us);
    put_varint(out, x.status);
    put_str(out, x.host);
    put_str(out, x.route);
    put_str(out, x.trace_id);
    put_str(out, x.message);
  }
}

bool get_exemplars(std::string_view& in, std::vector<Exemplar>& xs) {
  std::uint64_t n = 0;
  if (!get_varint(in, n) || n > WindowMetrics::kExemplars) return false;
  xs.resize(static_cast<std::size_t>(n));
  for (auto& x : xs) {
    std::uint64_t ts = 0, lat = 0, status = 0;
    if (!get_varint(in, ts) || !get_varint(in, lat) || !get_varint(in, status) ||
        lat > std::numeric_limits<std::uint32_t>::max() || status > 999 || !get_str(in, x.host) ||
        !get_str(in, x.route) || !get_str(in, x.trace_id) || !get_str(in, x.message)) {
      return false;
    }
    x.ts_ms = static_cast<std::int64_t>(ts);
    x.latency_us = static_cast<std::uint32_t>(lat);
    x.status = static_cast<std::uint16_t>(status);
  }
  return true;
}
}  // namespace

void WindowMetrics::add(const LogEvent& e) {
  ++count;
  if (e.is_error()) {
    ++server_errors;
    if (errors.size() < kExemplars) errors.push_back(exemplar(e));
  } else if (e.status >= 400 && e.status < 500) {
    ++client_errors;
  }
  max_latency_us = std::max(max_latency_us, e.latency_us);
  latency_us.add(static_cast<double>(e.latency_us));
  // Keep the kExemplars slowest, slowest first. Ties keep the earlier request.
  if (slowest.size() < kExemplars || e.latency_us > slowest.back().latency_us) {
    auto pos = std::find_if(slowest.begin(), slowest.end(), [&](const Exemplar& x) { return e.latency_us > x.latency_us; });
    slowest.insert(pos, exemplar(e));
    if (slowest.size() > kExemplars) slowest.pop_back();
  }
}

void WindowMetrics::encode_value(std::string& out, bool with_exemplars) const {
  put_varint(out, with_exemplars ? 2 : 1);
  put_varint(out, count);
  put_varint(out, server_errors);
  put_varint(out, client_errors);
  put_varint(out, max_latency_us);
  latency_us.encode(out);
  if (with_exemplars) {
    put_exemplars(out, slowest);
    put_exemplars(out, errors);
  }
}

bool WindowMetrics::decode_value(std::string_view& in, WindowMetrics& out) {
  std::uint64_t version = 0, max_lat = 0;
  if (!get_varint(in, version) || (version != 1 && version != 2)) return false;
  if (!get_varint(in, out.count) || !get_varint(in, out.server_errors) || !get_varint(in, out.client_errors) ||
      !get_varint(in, max_lat) || max_lat > std::numeric_limits<std::uint32_t>::max()) {
    return false;
  }
  out.max_latency_us = static_cast<std::uint32_t>(max_lat);
  if (!DDSketch::decode(in, out.latency_us)) return false;
  if (version == 2 && (!get_exemplars(in, out.slowest) || !get_exemplars(in, out.errors))) return false;
  return out.latency_us.count() == out.count && out.server_errors + out.client_errors <= out.count;
}

bool operator==(const WindowMetrics& a, const WindowMetrics& b) {
  return a.service == b.service && a.start_ms == b.start_ms && a.count == b.count &&
         a.server_errors == b.server_errors && a.client_errors == b.client_errors &&
         a.max_latency_us == b.max_latency_us && a.latency_us == b.latency_us;
}

}  // namespace chronostream::metrics
