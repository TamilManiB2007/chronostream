// Anomaly detection on realistic traffic from the load generator: incidents detected within
// the 2 s target, no false alerts on clean traffic, explainable output, exact replay.

#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <map>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "chronostream/loadgen/generator.hpp"
#include "chronostream/metrics/pipeline.hpp"

using namespace chronostream;
using metrics::Alert;
using metrics::DetectorOptions;
using metrics::Pipeline;
using metrics::Signal;
using metrics::WindowMetrics;

namespace {

constexpr std::int64_t kStart = 1'780'000'000'000;

std::int32_t partition_of(const std::string& service) {
  return static_cast<std::int32_t>(std::hash<std::string>{}(service) % 3);
}

metrics::AggregatorOptions agg_opts() {
  metrics::AggregatorOptions o;
  o.idle_timeout_ms = 3000;
  return o;
}

struct Run {
  std::vector<Alert> alerts;
  std::uint64_t events = 0;
};

// Feeds generated traffic through a Pipeline, with the wall clock following event time
// (as in a live system) so that idle partitions behave realistically.
Run run(double rate, double seconds, std::uint64_t seed, std::vector<loadgen::Incident> incidents,
        int restore_every = 0) {
  loadgen::Generator gen(loadgen::default_fleet(), std::move(incidents), rate, seed, kStart);
  auto p = std::make_unique<Pipeline>(agg_opts(), DetectorOptions{});
  for (int i = 0; i < 3; ++i) p->assign(i, std::nullopt, 0);
  Run r;
  std::vector<WindowMetrics> closed;
  std::int64_t last_advance = 0;
  for (;;) {
    const LogEvent e = gen.next();
    if (gen.elapsed_s() >= seconds) break;
    const std::int64_t wall = e.ts_ms - kStart;
    p->add(partition_of(e.service), e, wall);
    ++r.events;
    if (wall - last_advance >= 50) {  // the daemon commits every 50 ms
      p->advance(wall, closed, r.alerts);
      closed.clear();
      last_advance = wall;
    }
    if (restore_every && r.events % static_cast<std::uint64_t>(restore_every) == 0) {
      p->advance(wall, closed, r.alerts);
      closed.clear();
      std::vector<std::string> snaps;
      for (int i = 0; i < 3; ++i) snaps.push_back(p->snapshot(i));
      p = std::make_unique<Pipeline>(agg_opts(), DetectorOptions{});
      for (int i = 0; i < 3; ++i) EXPECT_TRUE(p->assign(i, snaps[static_cast<std::size_t>(i)], wall));
    }
  }
  return r;
}

std::string describe(const std::vector<Alert>& alerts) {
  std::string s;
  for (const auto& a : alerts) s += "\n  " + a.explanation();
  return s;
}

struct Case {
  const char* name;
  loadgen::IncidentKind kind;
  const char* service;
  double factor;
  Signal signal;
};

}  // namespace

// The false-alarm budget: zero alerts across 30 minutes of clean traffic (three seeds,
// 10 minutes each), including small, noisy services (inventory at ~200 requests/s).
TEST(Detector, NoFalseAlertsOnCleanTraffic) {
  std::uint64_t events = 0;
  for (std::uint64_t seed : {1u, 2u, 3u}) {
    const auto r = run(2000, 600, seed, {});
    EXPECT_TRUE(r.alerts.empty()) << "seed " << seed << ":" << describe(r.alerts);
    events += r.events;
  }
  RecordProperty("clean_events", static_cast<int>(events));
}

// Every incident kind is detected within 2 s of onset (in event time), on the right service
// and signal, resolves after it ends, and causes no alert elsewhere.
TEST(Detector, DetectsInjectedIncidentsWithinTwoSeconds) {
  const Case cases[] = {
      {"latency x8", loadgen::IncidentKind::kLatencySpike, "payments", 8, Signal::kLatency},
      {"latency x3", loadgen::IncidentKind::kLatencySpike, "search", 3, Signal::kLatency},
      {"errors x20", loadgen::IncidentKind::kErrorSurge, "checkout", 20, Signal::kErrors},
      {"errors x5", loadgen::IncidentKind::kErrorSurge, "catalog", 5, Signal::kErrors},
      {"traffic to 0%", loadgen::IncidentKind::kTrafficDrop, "auth", 0, Signal::kTraffic},
      {"traffic to 20%", loadgen::IncidentKind::kTrafficDrop, "inventory", 0.2, Signal::kTraffic},
  };
  constexpr double kOnsetS = 120.3, kDurationS = 30;  // onset mid-window on purpose
  for (const auto& c : cases) {
    loadgen::Incident inc;
    inc.service = c.service;
    inc.kind = c.kind;
    inc.start_s = kOnsetS;
    inc.duration_s = kDurationS;
    inc.factor = c.factor;
    const auto r = run(20'000, 200, 42, {inc});
    const auto onset_ms = kStart + static_cast<std::int64_t>(kOnsetS * 1000);
    const auto end_ms = onset_ms + static_cast<std::int64_t>(kDurationS * 1000);

    const Alert* fired = nullptr;
    const Alert* resolved = nullptr;
    for (const auto& a : r.alerts) {
      ASSERT_EQ(a.service, c.service) << c.name << ": alert on another service:" << describe(r.alerts);
      ASSERT_EQ(a.signal, c.signal) << c.name << ": wrong signal:" << describe(r.alerts);
      if (a.state == Alert::State::kFiring && !fired) fired = &a;
      if (a.state == Alert::State::kResolved && !resolved) resolved = &a;
    }
    ASSERT_NE(fired, nullptr) << c.name << ": not detected";
    const auto delay = fired->decided_ms - onset_ms;
    EXPECT_GE(delay, 0) << c.name;
    EXPECT_LE(delay, 2000) << c.name << ": detected " << delay << " ms after onset";
    // The onset is the first window judged anomalous: the incident's first (partial) window,
    // or the next one when a mild incident covers too little of the first to be significant.
    const auto first_window = (onset_ms / 1000) * 1000;
    EXPECT_TRUE(fired->onset_ms == first_window || fired->onset_ms == first_window + 1000)
        << c.name << ": onset " << fired->onset_ms;
    ASSERT_NE(resolved, nullptr) << c.name << ": never resolved";
    EXPECT_GE(resolved->decided_ms, end_ms) << c.name << ": resolved during the incident (baseline not frozen?)";
    EXPECT_LE(resolved->decided_ms, end_ms + 8000) << c.name;
    EXPECT_EQ(std::count_if(r.alerts.begin(), r.alerts.end(), [](const Alert& a) { return a.state == Alert::State::kFiring; }), 1)
        << c.name << ": flapping:" << describe(r.alerts);
    std::printf("%-15s detected after %4lld ms, resolved %5lld ms after the incident ended\n  %s\n", c.name,
                static_cast<long long>(delay), static_cast<long long>(resolved->decided_ms - end_ms),
                fired->explanation().c_str());
  }
}

TEST(Detector, AlertsAreExplainedWithNumbersAndEvidence) {
  loadgen::Incident inc;
  inc.service = "payments";
  inc.kind = loadgen::IncidentKind::kLatencySpike;
  inc.start_s = 90;
  inc.duration_s = 20;
  inc.factor = 10;
  const auto r = run(10'000, 120, 5, {inc});
  ASSERT_FALSE(r.alerts.empty());
  const Alert& a = r.alerts.front();
  EXPECT_GT(a.observed, 5 * a.baseline);
  EXPECT_GT(a.z, 8);
  ASSERT_EQ(a.evidence.size(), 3u);
  EXPECT_GE(a.evidence[0].latency_us, a.evidence[1].latency_us);
  EXPECT_FALSE(a.evidence[0].trace_id.empty());
  const std::string text = a.explanation();
  EXPECT_NE(text.find("payments p99 latency"), std::string::npos) << text;
  EXPECT_NE(text.find("vs baseline"), std::string::npos) << text;
  EXPECT_NE(text.find(a.evidence[0].trace_id), std::string::npos) << text;
  EXPECT_EQ(a.id(), "payments/latency/" + std::to_string(a.onset_ms));

  const auto back = Alert::from_json(a.to_json());
  ASSERT_TRUE(back.has_value());
  EXPECT_EQ(*back, a);
  EXPECT_FALSE(Alert::from_json("{\"service\":1}").has_value());
  EXPECT_FALSE(Alert::from_json("not json").has_value());
}

// A long outage stays one alert: the frozen baseline never learns that "broken" is normal.
TEST(Detector, LongIncidentDoesNotSelfResolve) {
  loadgen::Incident inc;
  inc.service = "checkout";
  inc.kind = loadgen::IncidentKind::kErrorSurge;
  inc.start_s = 60;
  inc.duration_s = 300;
  inc.factor = 15;
  const auto r = run(5'000, 400, 9, {inc});
  ASSERT_EQ(r.alerts.size(), 2u) << describe(r.alerts);
  EXPECT_EQ(r.alerts[0].state, Alert::State::kFiring);
  EXPECT_EQ(r.alerts[1].state, Alert::State::kResolved);
  EXPECT_GE(r.alerts[1].decided_ms, kStart + 360'000);
  EXPECT_GE(r.alerts[1].windows, 295u);
}

// Checkpointing the whole pipeline every 7,919 events and restoring into a fresh instance
// yields exactly the same alerts.
TEST(Detector, CheckpointRestoreYieldsIdenticalAlerts) {
  std::vector<loadgen::Incident> incs(3);
  incs[0] = {"payments", loadgen::IncidentKind::kLatencySpike, 70, 15, 6};
  incs[1] = {"checkout", loadgen::IncidentKind::kErrorSurge, 100, 10, 25};
  incs[2] = {"auth", loadgen::IncidentKind::kTrafficDrop, 130, 12, 0};
  const auto plain = run(8'000, 180, 77, incs);
  const auto restored = run(8'000, 180, 77, incs, 7'919);
  ASSERT_GE(plain.alerts.size(), 6u) << describe(plain.alerts);
  ASSERT_EQ(plain.alerts.size(), restored.alerts.size()) << describe(restored.alerts);
  for (std::size_t i = 0; i < plain.alerts.size(); ++i) EXPECT_EQ(plain.alerts[i], restored.alerts[i]) << i;
}

TEST(Detector, RejectsCorruptState) {
  metrics::Detector d;
  WindowMetrics w;
  w.service = "s";
  for (int i = 0; i < 40; ++i) {
    w.start_ms = kStart + i * 1000;
    std::vector<Alert> out;
    d.observe(w, out);
  }
  const auto bytes = d.snapshot("s");
  ASSERT_FALSE(bytes.empty());
  for (std::size_t n = 0; n < bytes.size(); ++n) {
    metrics::Detector fresh;
    EXPECT_FALSE(fresh.restore("s", std::string_view(bytes.data(), n))) << n;
  }
  metrics::Detector fresh;
  EXPECT_TRUE(fresh.restore("s", bytes));
  EXPECT_EQ(fresh.snapshot("s"), bytes);
}
