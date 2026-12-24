#pragma once

#include <array>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "chronostream/metrics/window.hpp"

namespace chronostream::metrics {

enum class Signal : std::uint8_t { kLatency = 0, kErrors = 1, kTraffic = 2 };
inline constexpr std::size_t kSignals = 3;
const char* to_string(Signal s);

// Every threshold in one place, so M5.5 can sweep them. Defaults: docs/concepts/m4-*.md.
struct DetectorOptions {
  double baseline_windows = 60;  // EWMA span N: a = 2 / (N + 1)
  int warmup_windows = 30;       // history needed before a signal may alert
  double z = 4;                  // anomalous if z >= z (plus the practical-size condition)
  double severe_z = 8;           // fires on the first window
  int confirm_windows = 2;       // consecutive anomalous windows to fire
  int resolve_windows = 5;       // consecutive normal windows to resolve
  double latency_ratio = 1.5;    // p99 must also be >= ratio x baseline
  std::uint64_t latency_min_samples = 20;
  double latency_log_std_floor = 0.05;
  double error_ratio = 2;        // error rate must also be >= ratio x baseline
  std::uint64_t error_min_count = 5;
  double error_rate_floor = 0.001;
  double traffic_drop_ratio = 0.5;  // count must also be <= ratio x baseline
  double traffic_rel_std_floor = 0.05;
};

struct Alert {
  enum class State : std::uint8_t { kFiring = 0, kResolved = 1 };
  std::string service;
  Signal signal = Signal::kLatency;
  State state = State::kFiring;
  std::int64_t onset_ms = 0;       // start of the first anomalous window
  std::int64_t decided_ms = 0;     // end of the window that triggered this record (event time)
  std::uint64_t windows = 0;       // anomalous windows so far (firing) / duration in windows (resolved)
  double observed = 0;             // value in the deciding window (p99 ms, error rate, count)
  double baseline = 0;             // baseline value in the same unit
  double z = 0;
  double peak = 0;                 // worst value seen during the alert
  std::uint64_t requests = 0, errors = 0;  // of the deciding window
  std::vector<Exemplar> evidence;  // slowest requests (latency) or sample failures (errors)

  // Stable across replays and crashes: consumers deduplicate on it.
  std::string id() const;
  std::string explanation() const;  // one plain-English line with the numbers
  std::string to_json() const;
  static std::optional<Alert> from_json(std::string_view json);
  bool operator==(const Alert&) const = default;
};

// Streaming anomaly detector over on-time window results, one state machine per
// (service, signal). Deterministic: the same sequence of windows per service always yields
// the same alerts, which is what makes checkpoint/restore and replay (M5.5) exact.
class Detector {
 public:
  explicit Detector(DetectorOptions opts = {});

  // Windows of one service must arrive in start order (the aggregator guarantees it).
  void observe(const WindowMetrics& w, std::vector<Alert>& out);

  std::string snapshot(const std::string& service) const;  // empty if unknown
  bool restore(const std::string& service, std::string_view bytes);
  void drop(const std::string& service);

  struct SignalView {
    bool firing = false;
    std::uint64_t history = 0;
    double baseline = 0;  // in the signal's unit
  };
  SignalView view(const std::string& service, Signal s) const;
  const DetectorOptions& options() const noexcept { return opts_; }

 private:
  struct Ewma {
    std::uint64_t n = 0;
    double mean = 0, var = 0;
    void update(double x, double a);
  };
  struct SignalState {
    Ewma base;
    bool firing = false;
    int anomalous_run = 0;
    int normal_run = 0;
    std::int64_t run_onset_ms = 0;
    std::int64_t alert_onset_ms = 0;
    std::uint64_t alert_windows = 0;
    double peak = 0;
    double alert_baseline = 0;
  };
  struct ServiceState {
    std::array<SignalState, kSignals> sig;
  };
  struct Verdict {
    bool evaluated = false;  // false: not enough data to judge (e.g. latency of an empty window)
    bool anomalous = false;
    double z = 0, observed = 0, baseline = 0, x = 0;  // x: value fed to the baseline
  };

  Verdict judge(Signal s, const SignalState& st, const WindowMetrics& w) const;
  void step(const std::string& service, Signal s, SignalState& st, const WindowMetrics& w, std::vector<Alert>& out);

  DetectorOptions opts_;
  double a_;
  std::map<std::string, ServiceState, std::less<>> services_;
};

}  // namespace chronostream::metrics
