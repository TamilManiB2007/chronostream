// chrono-replay: replay stored logs through the detector, offline.
//
//   Verify that replay equals live (same settings, same alerts):
//     chrono-replay --data-dir ./data --verify
//
//   Backtest a grid of thresholds against labelled incidents:
//     chrono-replay --data-dir ./data --sweep --z-values 3,4,5,6 --confirm-values 1,2,3
//       --label payments:latency:1795438770000:1795438780000
//
//   Labels from load-generator incidents (start_ms is printed by chrono-loadgen):
//     chrono-replay --data-dir ./data --sweep --loadgen-start-ms 1795438730000
//       --incident payments:latency_spike:40:10:6
//
// Opens the store read-only, so it can run next to a live node. See
// docs/concepts/m55-replay-and-backtesting.md.

#include <algorithm>
#include <cmath>
#include <chrono>
#include <cstdio>
#include <limits>
#include <map>
#include <set>
#include <string>
#include <vector>

#include <CLI/CLI.hpp>
#include <fmt/core.h>

#include "chronostream/loadgen/generator.hpp"
#include "chronostream/replay/replay.hpp"
#include "chronostream/version.hpp"

using namespace chronostream;
using Clock = std::chrono::steady_clock;

namespace {

std::vector<double> parse_list(const std::string& s) {
  std::vector<double> out;
  std::size_t start = 0;
  for (std::size_t i = 0; i <= s.size(); ++i) {
    if (i == s.size() || s[i] == ',') {
      out.push_back(std::stod(s.substr(start, i - start)));
      start = i + 1;
    }
  }
  return out;
}

double secs(Clock::duration d) { return std::chrono::duration<double>(d).count(); }

std::string fmt_delay(const replay::Score& s, bool max) {
  if (s.delays_ms.empty()) return "-";
  auto v = s.delays_ms;
  std::sort(v.begin(), v.end());
  return fmt::format("{:.1f}", static_cast<double>(max ? v.back() : v[(v.size() - 1) / 2]) / 1000.0);
}

}  // namespace

int main(int argc, char** argv) {
  CLI::App app{"chrono-replay: replay stored logs through the detector (verification and backtesting)"};
  app.set_version_flag("--version", version_string());
  storage::StoreOptions so;
  so.path = "./data";
  so.read_only = true;
  so.retention_ms = 0;
  so.metrics_retention_ms = 0;
  std::int64_t from_ms = 0, to_ms = std::numeric_limits<std::int64_t>::max() / 2, warmup_s = 120, loadgen_start = -1;
  bool verify = false, sweep = false, show_alerts = false;
  std::string z_values = "3,4,5,6,8", confirm_values = "1,2,3", guard_values = "1";
  std::vector<std::string> label_specs, incident_specs;
  metrics::DetectorOptions base;
  app.add_option("--data-dir", so.path, "RocksDB directory");
  app.add_option("--from", from_ms, "Start of the evaluated range, Unix ms (default: everything)");
  app.add_option("--to", to_ms, "End of the evaluated range, Unix ms, exclusive");
  app.add_option("--warmup-s", warmup_s, "Seconds replayed before --from to warm baselines (not scored)")->check(CLI::NonNegativeNumber);
  app.add_flag("--verify", verify, "Replay with live settings and compare with the alerts stored by the live node");
  app.add_flag("--sweep", sweep, "Backtest a grid of --z-values x --confirm-values against labels");
  app.add_option("--z-values", z_values, "Comma-separated z thresholds for --sweep");
  app.add_option("--confirm-values", confirm_values, "Comma-separated confirmation window counts for --sweep");
  app.add_option("--guard-values", guard_values,
                 "Comma-separated scales for the practical-size guards: 1 = defaults (p99 >= 1.5x, errors >= 2x "
                 "and >= 5, traffic <= 50%), 0 = guards off (z-score only)");
  app.add_option("--alert-z", base.z, "z threshold for --verify (must match the live node)");
  app.add_option("--alert-confirm-windows", base.confirm_windows, "Confirmation windows for --verify (must match live)");
  app.add_option("--label", label_specs, "Ground truth: service:signal:start_ms:end_ms (repeatable)");
  app.add_option("--incident", incident_specs, "Ground truth from a chrono-loadgen incident spec (needs --loadgen-start-ms)");
  app.add_option("--loadgen-start-ms", loadgen_start, "start_ms printed by chrono-loadgen");
  app.add_flag("--show-alerts", show_alerts, "Print each alert of every configuration");
  CLI11_PARSE(app, argc, argv);
  if (!verify && !sweep) {
    fmt::print(stderr, "nothing to do: pass --verify and/or --sweep\n");
    return 2;
  }

  std::vector<replay::Label> labels;
  for (const auto& spec : label_specs) {
    std::string err;
    auto l = replay::parse_label(spec, &err);
    if (!l) {
      fmt::print(stderr, "{}\n", err);
      return 2;
    }
    labels.push_back(*l);
  }
  for (const auto& spec : incident_specs) {
    std::string err;
    auto inc = loadgen::parse_incident(spec, &err);
    if (!inc || loadgen_start < 0) {
      fmt::print(stderr, "{}\n", inc ? "--incident needs --loadgen-start-ms" : err);
      return 2;
    }
    replay::Label l;
    l.service = inc->service;
    l.signal = inc->kind == loadgen::IncidentKind::kLatencySpike ? metrics::Signal::kLatency
               : inc->kind == loadgen::IncidentKind::kErrorSurge ? metrics::Signal::kErrors
                                                                : metrics::Signal::kTraffic;
    l.start_ms = loadgen_start + static_cast<std::int64_t>(inc->start_s * 1000);
    l.end_ms = l.start_ms + static_cast<std::int64_t>(inc->duration_s * 1000);
    labels.push_back(l);
  }

  try {
    auto store = storage::LogStore::open(so);
    const std::int64_t load_from = from_ms > warmup_s * 1000 ? from_ms - warmup_s * 1000 : 0;
    const auto t0 = Clock::now();
    const auto rec = replay::Recording::load(*store, load_from, to_ms);
    const auto t1 = Clock::now();
    const auto windows = rec.ontime_windows();
    const auto t2 = Clock::now();
    if (rec.events() == 0) {
      fmt::print(stderr, "no stored events in range\n");
      return 1;
    }
    const double span_s = static_cast<double>(rec.max_ts() - rec.min_ts()) / 1000.0;
    fmt::print("replayed {} events, {:.0f} s of event time: load {:.2f} s, aggregate {:.2f} s ({:.0f}x real time), "
               "{} window results\n",
               rec.events(), span_s, secs(t1 - t0), secs(t2 - t1), span_s / secs(t2 - t0), windows.size());

    int rc = 0;
    if (verify) {
      const auto t3 = Clock::now();
      auto alerts = replay::detect(windows, base);
      const auto t4 = Clock::now();
      std::multiset<std::string> mine, live;
      for (const auto& a : alerts)
        if (a.decided_ms >= from_ms && a.decided_ms < to_ms) mine.insert(a.to_json());
      for (const auto& a : store->scan_alerts(from_ms, to_ms)) live.insert(a.to_json());
      std::vector<std::string> only_replay, only_live;
      std::set_difference(mine.begin(), mine.end(), live.begin(), live.end(), std::back_inserter(only_replay));
      std::set_difference(live.begin(), live.end(), mine.begin(), mine.end(), std::back_inserter(only_live));
      fmt::print("verify: detect {:.3f} s; replay alerts={} live alerts={} only-in-replay={} only-in-live={}\n",
                 secs(t4 - t3), mine.size(), live.size(), only_replay.size(), only_live.size());
      for (const auto& j : only_replay) fmt::print("  only in replay: {}\n", metrics::Alert::from_json(j)->explanation());
      for (const auto& j : only_live) fmt::print("  only in live:   {}\n", metrics::Alert::from_json(j)->explanation());
      const bool ok = only_replay.empty() && only_live.empty();
      fmt::print("result: {}\n", ok ? "IDENTICAL" : "DIFFERENT");
      if (!ok) rc = 1;
    }

    if (sweep) {
      if (labels.empty()) fmt::print("note: no labels given; every alert counts as false\n");
      fmt::print("\n{:>5} {:>8} {:>6} {:>7} {:>9} {:>11} {:>10} {:>7} {:>10}\n", "z", "confirm", "guard", "alerts",
                 "detected", "median_s", "max_s", "false", "precision");
      const auto t5 = Clock::now();
      std::size_t configs = 0;
      for (double g : parse_list(guard_values)) for (double z : parse_list(z_values)) {
        for (double c : parse_list(confirm_values)) {
          metrics::DetectorOptions o = base;
          o.z = z;
          o.severe_z = std::max(8.0, z);
          o.confirm_windows = static_cast<int>(c);
          o.latency_ratio = 1.0 + 0.5 * g;
          o.error_ratio = 1.0 + g;
          o.error_min_count = static_cast<std::uint64_t>(std::llround(5 * g));
          o.traffic_drop_ratio = 1.0 - 0.5 * g;
          const auto alerts = replay::detect(windows, o);
          const auto s = replay::score(alerts, labels, from_ms, to_ms);
          ++configs;
          fmt::print("{:>5.1f} {:>8} {:>6.2f} {:>7} {:>6}/{:<2} {:>11} {:>10} {:>7} {:>10.2f}\n", z, static_cast<int>(c), g, s.firing,
                     s.detected, s.labels, fmt_delay(s, false), fmt_delay(s, true), s.false_alerts, s.precision());
          if (show_alerts)
            for (const auto& a : alerts)
              if (a.state == metrics::Alert::State::kFiring && a.decided_ms >= from_ms && a.decided_ms < to_ms)
                fmt::print("        {}\n", a.explanation());
        }
      }
      fmt::print("\n{} configurations in {:.3f} s ({:.0f}x real time each, after one aggregation pass)\n", configs,
                 secs(Clock::now() - t5), span_s * static_cast<double>(configs) / secs(Clock::now() - t5));
    }
    return rc;
  } catch (const std::exception& e) {
    fmt::print(stderr, "error: {}\n", e.what());
    return 1;
  }
}
