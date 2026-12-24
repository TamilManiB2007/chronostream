#pragma once

#include <cstdint>
#include <optional>
#include <string_view>
#include <string>
#include <unordered_map>
#include <vector>

#include "chronostream/metrics/aggregator.hpp"
#include "chronostream/metrics/detector.hpp"
#include "chronostream/storage/log_store.hpp"

namespace chronostream::replay {

// A stored time range, loaded compactly (~48 bytes per event) with each partition's records
// in Kafka offset order: the exact order the live node processed them. See
// docs/concepts/m55-replay-and-backtesting.md.
class Recording {
 public:
  // Records with from_ms <= ts < to_ms. Read-only; safe next to a live node. Services are
  // separate key ranges, so they are scanned on up to `threads` threads (0 = all cores).
  static Recording load(const storage::LogStore& store, std::int64_t from_ms, std::int64_t to_ms,
                        unsigned threads = 0);

  std::size_t events() const noexcept;
  std::int64_t min_ts() const noexcept { return min_ts_; }
  std::int64_t max_ts() const noexcept { return max_ts_; }

  // Runs aggregation once (idleness disabled: event time only) and returns every on-time
  // window result in production order. This is the detector's input, independent of
  // DetectorOptions, so a sweep reuses it.
  // Partitions are independent, so they are aggregated in parallel; each service's results
  // keep their order.
  std::vector<metrics::WindowMetrics> ontime_windows(metrics::AggregatorOptions opts = {}, unsigned threads = 0) const;

 private:
  struct Compact {
    std::int64_t ts_ms;
    std::int64_t offset;
    std::uint32_t latency_us;
    std::uint16_t status;
    std::uint8_t level;
    std::uint8_t trace_is_hex;  // 1: `trace` is a 16-hex-digit id; 0: `trace` indexes strings_
    std::uint32_t service, host, route, message;
    std::uint64_t trace;
  };
  std::uint32_t intern(std::string_view s);
  void expand(const Compact& c, LogEvent& e) const;  // reuses e's string buffers

  struct Hash {
    using is_transparent = void;
    std::size_t operator()(std::string_view s) const noexcept { return std::hash<std::string_view>{}(s); }
  };

  std::unordered_map<std::int32_t, std::vector<Compact>> partitions_;
  std::vector<std::string> strings_;
  std::unordered_map<std::string, std::uint32_t, Hash, std::equal_to<>> ids_;
  std::int64_t min_ts_ = 0, max_ts_ = 0;
};

std::vector<metrics::Alert> detect(const std::vector<metrics::WindowMetrics>& ontime, const metrics::DetectorOptions& opts);

struct Label {
  std::string service;
  metrics::Signal signal = metrics::Signal::kLatency;
  std::int64_t start_ms = 0, end_ms = 0;
};

// "service:signal:start_ms:end_ms", signal = latency | errors | traffic
std::optional<Label> parse_label(const std::string& spec, std::string* error = nullptr);

struct Score {
  std::size_t labels = 0, detected = 0, false_alerts = 0, firing = 0;
  std::vector<std::int64_t> delays_ms;  // per detected label
  double recall() const { return labels ? static_cast<double>(detected) / static_cast<double>(labels) : 1.0; }
  double precision() const {
    return firing ? static_cast<double>(firing - false_alerts) / static_cast<double>(firing) : 1.0;
  }
};

// Only alerts decided in [from_ms, to_ms) count. A label is detected by a firing alert on the
// same service and signal decided within [start, end + grace]; firing alerts matching no
// label are false alerts.
Score score(const std::vector<metrics::Alert>& alerts, const std::vector<Label>& labels, std::int64_t from_ms,
            std::int64_t to_ms, std::int64_t grace_ms = 10'000);

}  // namespace chronostream::replay
