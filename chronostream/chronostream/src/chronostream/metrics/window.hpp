#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include "chronostream/event.hpp"
#include "chronostream/metrics/ddsketch.hpp"

namespace chronostream::metrics {

// A real request kept as evidence for a window ("exemplar"): the slowest requests and sample
// failures, so an alert can point at concrete routes, hosts and trace ids.
struct Exemplar {
  std::int64_t ts_ms = 0;
  std::uint32_t latency_us = 0;
  std::uint16_t status = 0;
  std::string host, route, trace_id, message;
  bool operator==(const Exemplar&) const = default;
};

// Health of one service over one window [start_ms, start_ms + window_ms).
struct WindowMetrics {
  static constexpr std::size_t kExemplars = 3;

  std::string service;
  std::int64_t start_ms = 0;
  std::uint64_t count = 0;
  std::uint64_t server_errors = 0;  // status >= 500 or level ERROR
  std::uint64_t client_errors = 0;  // 400 <= status < 500
  std::uint32_t max_latency_us = 0;
  DDSketch latency_us{0.01};
  std::vector<Exemplar> slowest;  // up to kExemplars, slowest first
  std::vector<Exemplar> errors;   // first kExemplars server errors in arrival order

  void add(const LogEvent& e);
  double error_rate() const noexcept { return count ? static_cast<double>(server_errors) / static_cast<double>(count) : 0; }

  // Value encoding (service and start live in the key):
  //   [version][count][server_errors][client_errors][max_latency_us][sketch]   (varints)
  //   version 2 additionally: [n slowest][exemplars...][n errors][exemplars...]
  // Stored metrics use version 1 (no exemplars); checkpoints of open windows use version 2.
  void encode_value(std::string& out, bool with_exemplars = false) const;
  static bool decode_value(std::string_view& in, WindowMetrics& out);  // fills all but service/start
};

// Compares the metric values; exemplars are evidence, not metrics, and are compared separately.
bool operator==(const WindowMetrics& a, const WindowMetrics& b);

}  // namespace chronostream::metrics
