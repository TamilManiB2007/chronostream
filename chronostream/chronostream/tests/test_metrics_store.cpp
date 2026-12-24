// Metrics persistence and exactly-once metrics under SIGKILL.

#include <gtest/gtest.h>

#include "crash_child.hpp"
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <filesystem>
#include <map>
#include <random>
#include <thread>

#include <fmt/format.h>

#include "chronostream/metrics/pipeline.hpp"
#include "chronostream/storage/log_store.hpp"

namespace fs = std::filesystem;
using namespace chronostream;
using metrics::Aggregator;
using metrics::Alert;
using metrics::Pipeline;
using metrics::AggregatorOptions;
using metrics::WindowMetrics;
using storage::LogStore;
using storage::StoreOptions;
using storage::WriteSet;

namespace {

constexpr std::int64_t kT0 = 1'780'000'000'000;
const std::string kTopic = "logs.raw";
constexpr int kPartitions = 3;

class TempDir {
 public:
  TempDir() {
    path_ = fs::temp_directory_path() / fmt::format("chronostream-mtest-{}-{}", ::getpid(), counter_++);
    fs::remove_all(path_);
  }
  ~TempDir() { fs::remove_all(path_); }
  std::string str() const { return path_.string(); }

 private:
  static inline std::atomic<int> counter_{0};
  fs::path path_;
};

StoreOptions opts(const TempDir& d) {
  StoreOptions o;
  o.path = d.str();
  o.retention_ms = 0;
  o.metrics_retention_ms = 0;
  o.block_cache_bytes = 8u << 20;
  o.write_buffer_bytes = 4u << 20;
  return o;
}

AggregatorOptions agg_opts() {
  AggregatorOptions o;
  o.idle_timeout_ms = 1LL << 60;
  return o;
}

// Per-partition message sequences (what Kafka would hold): two services per partition,
// slightly out of order, a few events late, one silent stretch.
std::vector<std::vector<LogEvent>> make_partitions(int per_partition) {
  std::vector<std::vector<LogEvent>> parts(kPartitions);
  for (int p = 0; p < kPartitions; ++p) {
    std::mt19937_64 rng(static_cast<std::uint64_t>(100 + p));
    std::lognormal_distribution<double> lat(std::log(20'000.0 * (p + 1)), 0.8);
    for (int i = 0; i < per_partition; ++i) {
      LogEvent e;
      const bool second = rng() % 3 == 0;
      e.service = fmt::format("svc{}{}", p, second ? 'b' : 'a');
      std::int64_t ts = kT0 + i / 2;  // ~2,000 events/s per partition
      ts -= static_cast<std::int64_t>(rng() % 1500);  // jitter
      if (rng() % 1000 == 0) ts -= 5000;            // late
      if (second && ts > kT0 + 60'000 && ts < kT0 + 68'000) continue;  // svcXb silent (after warm-up)
      e.ts_ms = ts;
      e.host = "h";
      e.status = rng() % 50 == 0 ? 500 : 200;
      e.latency_us = static_cast<std::uint32_t>(std::max(1.0, lat(rng)));
      if (p == 1 && !second && ts > kT0 + 45'000 && ts < kT0 + 55'000) e.latency_us *= 10;  // svc1a latency spike
      parts[static_cast<std::size_t>(p)].push_back(std::move(e));
    }
  }
  return parts;
}

using WindowKey = std::pair<std::string, std::int64_t>;

struct Expected {
  std::map<WindowKey, WindowMetrics> windows;
  std::vector<Alert> alerts;
  std::uint64_t late = 0;
};

Expected reference(const std::vector<std::vector<LogEvent>>& parts) {
  Pipeline pipe(agg_opts());
  for (int p = 0; p < kPartitions; ++p) pipe.assign(p, std::nullopt, 0);
  std::vector<WindowMetrics> closed;
  Expected out;
  for (int p = 0; p < kPartitions; ++p)
    for (const auto& e : parts[static_cast<std::size_t>(p)]) pipe.add(p, e, 0);
  pipe.advance(0, closed, out.alerts);
  out.late = pipe.aggregator().late_events();
  for (auto& w : closed) out.windows.emplace(WindowKey{w.service, w.start_ms}, std::move(w));
  return out;
}

// One node "process": resume from the store, ingest everything with a seed-dependent
// interleaving of partitions, committing logs + windows + checkpoints + offsets together.
void ingest(const std::string& path, const std::vector<std::vector<LogEvent>>& parts, unsigned seed) {
  StoreOptions so;
  so.path = path;
  so.retention_ms = 0;
  so.metrics_retention_ms = 0;
  so.block_cache_bytes = 8u << 20;
  so.write_buffer_bytes = 4u << 20;
  auto store = LogStore::open(so);
  Pipeline agg(agg_opts());
  std::vector<std::int64_t> next(kPartitions);
  for (int p = 0; p < kPartitions; ++p) {
    next[static_cast<std::size_t>(p)] = store->next_offset(kTopic, p).value_or(0);
    const auto st = store->load_state(kTopic, p);
    if (!agg.assign(p, st ? std::optional<std::string_view>(*st) : std::nullopt, 0)) ::_exit(4);
  }
  std::vector<Alert> alerts;
  std::mt19937 rng(seed);
  WriteSet ws;
  std::vector<WindowMetrics> closed;
  auto commit = [&] {
    agg.advance(0, closed, alerts);
    for (auto& w : closed) ws.add_window(std::move(w));
    for (const auto& a : alerts) ws.add_alert(a);
    closed.clear();
    alerts.clear();
    for (auto p : agg.take_dirty()) ws.set_state(kTopic, p, agg.snapshot(p));
    store->commit(ws);
    ws.clear();
  };
  for (;;) {
    std::vector<int> live;
    for (int p = 0; p < kPartitions; ++p)
      if (next[static_cast<std::size_t>(p)] < static_cast<std::int64_t>(parts[static_cast<std::size_t>(p)].size()))
        live.push_back(p);
    if (live.empty()) break;
    const int p = live[rng() % live.size()];
    const std::size_t burst = 1 + rng() % 300;  // like a Kafka fetch from one partition
    auto& n = next[static_cast<std::size_t>(p)];
    for (std::size_t i = 0; i < burst && n < static_cast<std::int64_t>(parts[static_cast<std::size_t>(p)].size()); ++i, ++n) {
      const auto& e = parts[static_cast<std::size_t>(p)][static_cast<std::size_t>(n)];
      agg.add(p, e, 0);
      ws.add(kTopic, p, n, e);
    }
    if (ws.records() >= 2000) commit();
  }
  commit();
}

std::map<WindowKey, WindowMetrics> stored_windows(LogStore& store) {
  std::map<WindowKey, WindowMetrics> out;
  for (const auto& svc : store.services())
    for (auto& w : store.scan_metrics(svc, 0, kT0 * 2)) out.emplace(WindowKey{w.service, w.start_ms}, std::move(w));
  return out;
}

// Stored alerts (any order of commit) must be exactly the reference alerts, once each, and all
// of them must be waiting in the outbox (nothing has delivered them in these tests).
void expect_alerts_equal(LogStore& store, const std::vector<Alert>& expected) {
  auto key = [](const Alert& a) { return std::make_tuple(a.decided_ms, a.id(), static_cast<int>(a.state)); };
  auto got = store.scan_alerts(0, kT0 * 2);
  auto want = expected;
  std::sort(got.begin(), got.end(), [&](auto& x, auto& y) { return key(x) < key(y); });
  std::sort(want.begin(), want.end(), [&](auto& x, auto& y) { return key(x) < key(y); });
  ASSERT_EQ(got.size(), want.size());
  for (std::size_t i = 0; i < got.size(); ++i) EXPECT_EQ(got[i], want[i]) << want[i].id();
  EXPECT_EQ(store.outbox().size(), want.size());
}

}  // namespace

TEST(MetricsStore, WindowsAndCheckpointsCommitAtomicallyAndScanByRange) {
  TempDir dir;
  {
    auto store = LogStore::open(opts(dir));
    WriteSet ws;
    for (int s = 0; s < 10; ++s) {
      WindowMetrics w;
      w.service = "api";
      w.start_ms = kT0 + s * 1000;
      for (int i = 0; i <= s; ++i) {
        LogEvent e;
        e.status = i == 0 ? 503 : 200;
        e.latency_us = static_cast<std::uint32_t>(1000 * (i + 1));
        w.add(e);
      }
      ws.add_window(w);
    }
    ws.set_state(kTopic, 2, "checkpoint-bytes");
    store->commit(ws);
  }
  auto store = LogStore::open([&] {
    auto o = opts(dir);
    o.read_only = true;
    return o;
  }());
  const auto all = store->scan_metrics("api", 0, kT0 * 2);
  ASSERT_EQ(all.size(), 10u);
  EXPECT_EQ(all[3].start_ms, kT0 + 3000);
  EXPECT_EQ(all[3].count, 4u);
  EXPECT_EQ(all[3].server_errors, 1u);
  EXPECT_EQ(all[3].max_latency_us, 4000u);
  const auto mid = store->scan_metrics("api", kT0 + 2000, kT0 + 5000);
  ASSERT_EQ(mid.size(), 3u);
  EXPECT_EQ(mid.front().start_ms, kT0 + 2000);
  EXPECT_EQ(store->scan_metrics("api", 0, kT0 * 2, 4).size(), 4u);
  EXPECT_TRUE(store->scan_metrics("nope", 0, kT0 * 2).empty());
  EXPECT_EQ(store->load_state(kTopic, 2), "checkpoint-bytes");
  EXPECT_FALSE(store->load_state(kTopic, 1).has_value());
}

TEST(MetricsStore, UninterruptedIngestMatchesReference) {
  TempDir dir;
  const auto parts = make_partitions(60'000);
  const auto ref = reference(parts);
  ingest(dir.str(), parts, 1);
  auto store = LogStore::open(opts(dir));
  const auto got = stored_windows(*store);
  ASSERT_EQ(got.size(), ref.windows.size());
  for (const auto& [k, w] : ref.windows) ASSERT_TRUE(got.at(k) == w) << k.first << " " << k.second;
  EXPECT_GT(ref.late, 0u);
  expect_alerts_equal(*store, ref.alerts);
}

// The M3 exit criterion under failure: SIGKILL the ingesting process at random points,
// restart from the store each time, and the final metrics must equal an uninterrupted run,
// window for window and bucket for bucket.
// Child half: runs only when spawned by the test below.
TEST(MetricsCrash, ChildIngest) {
  if (!chronostream::testing::in_child()) GTEST_SKIP() << "helper process for MetricsWithKillNineEqualMetricsWithout";
  try {
    ingest(chronostream::testing::child_env("CHRONO_DIR"), make_partitions(150'000),
           static_cast<unsigned>(std::stoi(chronostream::testing::child_env("CHRONO_SEED"))));
  } catch (...) {
    ::_exit(3);
  }
  ::_exit(0);
}

TEST(MetricsCrash, MetricsWithKillNineEqualMetricsWithout) {
  if (chronostream::testing::in_child()) GTEST_SKIP();
  TempDir dir;
  const auto parts = make_partitions(150'000);
  const auto ref = reference(parts);
  const auto& expected = ref.windows;
  const auto late = ref.late;
  std::mt19937 rng(2026);
  constexpr int kKills = 30;
  int kills = 0;
  bool finished = false;
  for (int round = 0; !finished; ++round) {
    const pid_t pid = chronostream::testing::spawn_child(
        "MetricsCrash.ChildIngest", {{"CHRONO_DIR", dir.str()}, {"CHRONO_SEED", std::to_string(round)}});
    ASSERT_GT(pid, 0);
    if (kills < kKills) {
      std::this_thread::sleep_for(std::chrono::milliseconds(40 + rng() % 200));  // includes exec + open
      int status = 0;
      if (::waitpid(pid, &status, WNOHANG) == 0) {
        ASSERT_EQ(::kill(pid, SIGKILL), 0);
        ASSERT_EQ(::waitpid(pid, &status, 0), pid);
        ASSERT_TRUE(WIFSIGNALED(status));
        ++kills;
        // Whatever is committed so far must already be exactly right.
        auto store = LogStore::open(opts(dir));
        for (const auto& [k, w] : stored_windows(*store)) ASSERT_TRUE(expected.at(k) == w) << k.first << " " << k.second;
        continue;
      }
      ASSERT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0) << "child failed, status " << status;
      finished = true;
    } else {
      const auto status = chronostream::testing::wait_child(pid, std::chrono::minutes(5));
      ASSERT_TRUE(status.has_value()) << "final ingest run hung";
      ASSERT_TRUE(WIFEXITED(*status) && WEXITSTATUS(*status) == 0) << "child failed, status " << *status;
      finished = true;
    }
  }
  ASSERT_EQ(kills, kKills) << "ingest finished before all kills; make the stream longer";

  auto store = LogStore::open(opts(dir));
  const auto got = stored_windows(*store);
  ASSERT_EQ(got.size(), expected.size());
  std::uint64_t events = 0;
  for (const auto& [k, w] : expected) {
    ASSERT_TRUE(got.at(k) == w) << k.first << " " << k.second;
    events += w.count;
  }
  expect_alerts_equal(*store, ref.alerts);
  RecordProperty("kills", kills);
  RecordProperty("windows", static_cast<int>(expected.size()));
  RecordProperty("events_in_windows", static_cast<int>(events));
  std::printf("kills=%d windows=%zu events_in_windows=%llu late=%llu alerts=%zu\n", kills, expected.size(),
              static_cast<unsigned long long>(events), static_cast<unsigned long long>(late), ref.alerts.size());
  for (const auto& a : ref.alerts) std::printf("  %s\n", a.explanation().c_str());
  ASSERT_GE(ref.alerts.size(), 4u) << "the stream should produce latency and traffic alerts";
}
