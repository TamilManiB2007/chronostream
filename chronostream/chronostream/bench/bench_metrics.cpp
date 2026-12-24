#include <benchmark/benchmark.h>

#include <cmath>
#include <random>
#include <vector>

#include "chronostream/metrics/aggregator.hpp"
#include "chronostream/metrics/ddsketch.hpp"
#include "chronostream/metrics/detector.hpp"

using chronostream::LogEvent;
using chronostream::metrics::Aggregator;
using chronostream::metrics::AggregatorOptions;
using chronostream::metrics::DDSketch;
using chronostream::metrics::WindowMetrics;

namespace {
std::vector<double> latencies(std::size_t n) {
  std::mt19937_64 rng(1);
  std::lognormal_distribution<double> d(std::log(40'000.0), 1.0);
  std::vector<double> v(n);
  for (auto& x : v) x = d(rng);
  return v;
}
}  // namespace

static void BM_SketchAdd(benchmark::State& state) {
  const auto v = latencies(1 << 16);
  DDSketch s;
  std::size_t i = 0;
  for (auto _ : state) {
    s.add(v[i++ & 0xffff]);
  }
  benchmark::DoNotOptimize(s.count());
  state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_SketchAdd);

static void BM_SketchQuantileP99(benchmark::State& state) {
  DDSketch s;
  for (double x : latencies(5000)) s.add(x);
  for (auto _ : state) benchmark::DoNotOptimize(s.quantile(0.99));
}
BENCHMARK(BM_SketchQuantileP99);

// Merging 60 one-second sketches: the cost of a per-minute rollup.
static void BM_SketchMerge60(benchmark::State& state) {
  std::vector<DDSketch> secs(60);
  const auto v = latencies(60 * 5000);
  for (std::size_t i = 0; i < v.size(); ++i) secs[i / 5000].add(v[i]);
  for (auto _ : state) {
    DDSketch minute;
    for (const auto& s : secs) minute.merge(s);
    benchmark::DoNotOptimize(minute.count());
  }
}
BENCHMARK(BM_SketchMerge60);

// Full per-event aggregation cost on the hot path: window lookup, counters, sketch insert,
// watermark update, plus closing windows every 5,000 events as the daemon does.
static void BM_AggregatorAdd(benchmark::State& state) {
  const char* names[] = {"checkout", "payments", "search", "catalog", "auth", "inventory"};
  const auto v = latencies(1 << 16);
  Aggregator agg;
  for (int p = 0; p < 3; ++p) agg.assign(p, std::nullopt, 0);
  std::vector<WindowMetrics> closed;
  LogEvent e;
  e.status = 200;
  e.host = "h";
  std::int64_t ts = 1'780'000'000'000;
  std::size_t i = 0;
  for (auto _ : state) {
    const auto s = i % 6;
    e.service = names[s];
    e.ts_ms = ts + static_cast<std::int64_t>(i / 50);  // 50,000 events per second of event time
    e.latency_us = static_cast<std::uint32_t>(v[i & 0xffff]);
    agg.add(static_cast<std::int32_t>(s % 3), e, 0);
    if (++i % 5000 == 0) {
      agg.advance(0, closed);
      closed.clear();
    }
  }
  state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_AggregatorAdd);

static void BM_CheckpointPartition(benchmark::State& state) {
  Aggregator agg;
  agg.assign(0, std::nullopt, 0);
  LogEvent e;
  e.status = 200;
  const auto v = latencies(1 << 16);
  for (int i = 0; i < 60'000; ++i) {  // ~3 open windows x 2 services, as in steady state
    e.service = i % 2 ? "a" : "b";
    e.ts_ms = 1'780'000'000'000 + i / 20;
    e.latency_us = static_cast<std::uint32_t>(v[static_cast<std::size_t>(i) & 0xffff]);
    agg.add(0, e, 0);
  }
  std::vector<WindowMetrics> closed;
  agg.advance(0, closed);
  std::size_t bytes = 0;
  for (auto _ : state) {
    auto snap = agg.snapshot(0);
    bytes = snap.size();
    benchmark::DoNotOptimize(snap);
  }
  state.counters["checkpoint_bytes"] = static_cast<double>(bytes);
  state.counters["open_windows"] = static_cast<double>(agg.open_windows());
}
BENCHMARK(BM_CheckpointPartition);

// Detector cost per on-time window result (three signals, EWMA update, state machine).
static void BM_DetectorObserve(benchmark::State& state) {
  chronostream::metrics::Detector det;
  const auto v = latencies(3000);
  WindowMetrics w;
  w.service = "payments";
  for (std::size_t i = 0; i < v.size(); ++i) {
    LogEvent e;
    e.status = i % 200 == 0 ? 500 : 200;
    e.latency_us = static_cast<std::uint32_t>(v[i]);
    w.add(e);
  }
  std::vector<chronostream::metrics::Alert> out;
  std::int64_t t = 1'780'000'000'000;
  for (auto _ : state) {
    w.start_ms = t;
    t += 1000;
    det.observe(w, out);
    out.clear();
  }
  state.SetItemsProcessed(state.iterations());
}
BENCHMARK(BM_DetectorObserve);
