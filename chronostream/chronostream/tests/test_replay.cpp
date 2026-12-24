// M5.5: replay equals live, and backtest scoring.

#include <gtest/gtest.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <map>
#include <random>
#include <set>

#include <fmt/format.h>

#include "chronostream/loadgen/generator.hpp"
#include "chronostream/metrics/pipeline.hpp"
#include "chronostream/replay/replay.hpp"

namespace fs = std::filesystem;
using namespace chronostream;
using metrics::Alert;
using metrics::Signal;

namespace {

constexpr std::int64_t kStart = 1'780'000'000'000;
const std::string kTopic = "logs.raw";

class TempDir {
 public:
  TempDir() : path_(fs::temp_directory_path() / fmt::format("chronostream-replay-{}-{}", ::getpid(), counter_++)) {
    fs::remove_all(path_);
  }
  ~TempDir() { fs::remove_all(path_); }
  std::string str() const { return path_.string(); }

 private:
  static inline std::atomic<int> counter_{0};
  fs::path path_;
};

std::vector<loadgen::Incident> incidents() {
  return {{"payments", loadgen::IncidentKind::kLatencySpike, 60, 15, 5},
          {"checkout", loadgen::IncidentKind::kErrorSurge, 90, 10, 12},
          {"auth", loadgen::IncidentKind::kTrafficDrop, 120, 8, 0},
          {"catalog", loadgen::IncidentKind::kErrorSurge, 140, 10, 4}};  // mild: not every config catches it
}

// Ingests generated traffic exactly as chronostreamd does: Kafka-like partitions (by service
// hash), fetches interleaved across partitions, live Pipeline, atomic commits of logs,
// windows, alerts, checkpoints and offsets every ~50 ms of event time.
void ingest_live(const std::string& dir, double seconds) {
  storage::StoreOptions so;
  so.path = dir;
  so.retention_ms = 0;
  so.metrics_retention_ms = 0;
  so.block_cache_bytes = 16u << 20;
  so.write_buffer_bytes = 8u << 20;
  auto store = storage::LogStore::open(so);
  loadgen::Generator gen(loadgen::default_fleet(), incidents(), 10'000, 31, kStart);
  std::map<std::int32_t, std::vector<LogEvent>> queues;
  std::map<std::int32_t, std::int64_t> next_offset;
  metrics::Pipeline pipe;
  for (int p = 0; p < 3; ++p) pipe.assign(p, std::nullopt, 0);
  std::mt19937 rng(5);
  storage::WriteSet ws;
  std::vector<metrics::WindowMetrics> closed;
  std::vector<Alert> alerts;
  auto commit = [&](std::int64_t wall) {
    pipe.advance(wall, closed, alerts);
    for (auto& w : closed) ws.add_window(std::move(w));
    for (const auto& a : alerts) ws.add_alert(a);
    closed.clear();
    alerts.clear();
    for (auto p : pipe.take_dirty()) ws.set_state(kTopic, p, pipe.snapshot(p));
    store->commit(ws);
    ws.clear();
  };
  std::int64_t last_commit = 0;
  for (;;) {
    const LogEvent e = gen.next();
    if (gen.elapsed_s() >= seconds) break;
    queues[static_cast<std::int32_t>(std::hash<std::string>{}(e.service) % 3)].push_back(e);
    const std::int64_t wall = e.ts_ms - kStart;
    // Deliver queued events in random per-partition bursts, like Kafka fetches.
    if (rng() % 64 == 0) {
      for (auto& [p, q] : queues) {
        for (const auto& ev : q) {
          pipe.add(p, ev, wall);
          ws.add(kTopic, p, next_offset[p]++, ev);
        }
        q.clear();
      }
    }
    if (wall - last_commit >= 50) {
      commit(wall);
      last_commit = wall;
    }
  }
  for (auto& [p, q] : queues)
    for (const auto& ev : q) {
      pipe.add(p, ev, 0);
      ws.add(kTopic, p, next_offset[p]++, ev);
    }
  commit(static_cast<std::int64_t>(seconds * 1000));
}

std::vector<replay::Label> labels() {
  std::vector<replay::Label> out;
  for (const auto& inc : incidents()) {
    replay::Label l;
    l.service = inc.service;
    l.signal = inc.kind == loadgen::IncidentKind::kLatencySpike ? Signal::kLatency
               : inc.kind == loadgen::IncidentKind::kErrorSurge ? Signal::kErrors
                                                                : Signal::kTraffic;
    l.start_ms = kStart + static_cast<std::int64_t>(inc.start_s * 1000);
    l.end_ms = l.start_ms + static_cast<std::int64_t>(inc.duration_s * 1000);
    out.push_back(l);
  }
  return out;
}

storage::StoreOptions read_only(const std::string& dir) {
  storage::StoreOptions so;
  so.path = dir;
  so.read_only = true;
  return so;
}

}  // namespace

// The M5.5 exit criterion: the same recorded data with the live settings gives exactly the
// alerts the live pipeline stored.
TEST(Replay, ReplayWithLiveSettingsReproducesStoredAlertsExactly) {
  TempDir dir;
  ingest_live(dir.str(), 180);
  auto store = storage::LogStore::open(read_only(dir.str()));
  const auto rec = replay::Recording::load(*store, 0, kStart * 2);
  std::size_t stored = 0;
  store->for_each([&](const storage::StoredRecord&) { return ++stored, true; });
  EXPECT_EQ(rec.events(), stored);
  const auto replayed = replay::detect(rec.ontime_windows(), metrics::DetectorOptions{});
  const auto live = store->scan_alerts(0, kStart * 2);
  ASSERT_GE(live.size(), 6u);
  std::multiset<std::string> a, b;
  for (const auto& x : replayed) a.insert(x.to_json());
  for (const auto& x : live) b.insert(x.to_json());
  EXPECT_EQ(a, b);
  for (const auto& x : live) std::printf("  %s\n", x.explanation().c_str());
}

TEST(Replay, ScoresDetectionsDelaysAndFalseAlerts) {
  Alert hit;
  hit.service = "payments";
  hit.signal = Signal::kLatency;
  hit.decided_ms = 1'000'700;
  Alert noise = hit;
  noise.service = "search";
  noise.decided_ms = 1'500'000;
  Alert resolved = hit;
  resolved.state = Alert::State::kResolved;
  replay::Label l{"payments", Signal::kLatency, 1'000'000, 1'010'000};
  replay::Label missed{"auth", Signal::kTraffic, 1'200'000, 1'210'000};
  const auto s = replay::score({hit, noise, resolved}, {l, missed}, 0, 2'000'000);
  EXPECT_EQ(s.labels, 2u);
  EXPECT_EQ(s.detected, 1u);
  ASSERT_EQ(s.delays_ms.size(), 1u);
  EXPECT_EQ(s.delays_ms[0], 700);
  EXPECT_EQ(s.firing, 2u);
  EXPECT_EQ(s.false_alerts, 1u);
  EXPECT_DOUBLE_EQ(s.precision(), 0.5);
  EXPECT_DOUBLE_EQ(s.recall(), 0.5);
  // Outside the evaluated range nothing counts.
  EXPECT_EQ(replay::score({hit, noise}, {l}, 1'600'000, 2'000'000).firing, 0u);

  std::string err;
  EXPECT_TRUE(replay::parse_label("payments:latency:10:20").has_value());
  EXPECT_FALSE(replay::parse_label("payments:cpu:10:20", &err).has_value());
  EXPECT_NE(err.find("signal"), std::string::npos);
  EXPECT_FALSE(replay::parse_label("payments:latency:20:10").has_value());
  EXPECT_FALSE(replay::parse_label("payments:latency:10").has_value());
}

// The sweep exposes the trade-off: looser thresholds catch the mild incident; the default
// catches the clear ones with no false alerts; more confirmation never detects sooner.
TEST(Replay, SweepShowsTheThresholdTradeOff) {
  TempDir dir;
  ingest_live(dir.str(), 180);
  auto store = storage::LogStore::open(read_only(dir.str()));
  const auto windows = replay::Recording::load(*store, 0, kStart * 2).ontime_windows();
  std::map<std::pair<double, int>, replay::Score> by;
  for (double z : {3.0, 4.0, 6.0, 10.0}) {
    for (int c : {1, 2, 3}) {
      metrics::DetectorOptions o;
      o.z = z;
      o.severe_z = std::max(8.0, z);
      o.confirm_windows = c;
      by[{z, c}] = replay::score(replay::detect(windows, o), labels(), 0, kStart * 2);
    }
  }
  const auto& def = by.at({4.0, 2});
  EXPECT_GE(def.detected, 3u);
  EXPECT_EQ(def.false_alerts, 0u);
  EXPECT_GE(by.at({3.0, 1}).detected, def.detected);
  EXPECT_LE(by.at({10.0, 3}).detected, def.detected);
  for (double z : {3.0, 4.0, 6.0, 10.0}) {
    const auto& fast = by.at({z, 1});
    const auto& slow = by.at({z, 3});
    if (!fast.delays_ms.empty() && !slow.delays_ms.empty()) {
      EXPECT_LE(*std::min_element(fast.delays_ms.begin(), fast.delays_ms.end()),
                *std::min_element(slow.delays_ms.begin(), slow.delays_ms.end()));
    }
  }
}
