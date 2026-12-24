#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <map>
#include <random>
#include <string>
#include <vector>

#include "chronostream/metrics/aggregator.hpp"

using chronostream::Level;
using chronostream::LogEvent;
using chronostream::metrics::Aggregator;
using chronostream::metrics::AggregatorOptions;
using chronostream::metrics::WindowMetrics;

namespace {

constexpr std::int64_t kT0 = 1'780'000'000'000;  // a fixed epoch-ms start

struct Input {
  std::int32_t partition;
  LogEvent event;
};

// Six services on three partitions, arriving with random delays of up to `max_delay_ms` (so
// some events are out of order and some are late), with one partition-local silence.
std::vector<Input> make_stream(std::uint64_t seed, int seconds, std::int64_t max_delay_ms) {
  std::mt19937_64 rng(seed);
  std::lognormal_distribution<double> lat(std::log(30'000.0), 0.9);
  std::uniform_int_distribution<std::int64_t> delay(0, max_delay_ms);
  const char* names[] = {"checkout", "payments", "search", "catalog", "auth", "inventory"};
  struct Pending {
    std::int64_t arrival;
    Input in;
  };
  std::vector<Pending> all;
  for (std::int64_t ms = 0; ms < seconds * 1000; ms += 2) {
    const int s = static_cast<int>(rng() % 6);
    if (s == 4 && ms > 20'000 && ms < 27'000) continue;  // auth goes silent for 7 s
    LogEvent e;
    e.ts_ms = kT0 + ms;
    e.service = names[s];
    e.host = "h";
    e.level = Level::kInfo;
    const auto r = rng() % 100;
    e.status = r < 3 ? 503 : (r < 8 ? 404 : 200);
    e.latency_us = static_cast<std::uint32_t>(std::max(1.0, lat(rng)));
    all.push_back({e.ts_ms + delay(rng), {s % 3, e}});
  }
  // Kafka preserves order within a partition: order by arrival time.
  std::stable_sort(all.begin(), all.end(), [](const Pending& a, const Pending& b) { return a.arrival < b.arrival; });
  std::vector<Input> out;
  for (auto& p : all) out.push_back(std::move(p.in));
  return out;
}

struct Expected {
  std::uint64_t count = 0, server = 0, client = 0;
  std::uint32_t max = 0;
  std::vector<double> latencies;
};

// A direct, independent implementation of the documented semantics.
struct Reference {
  std::int64_t lateness;
  std::map<std::int32_t, std::int64_t> wm;
  std::map<std::string, std::map<std::int64_t, Expected>> windows;
  std::uint64_t late = 0;

  void add(const Input& in) {
    const auto& e = in.event;
    const std::int64_t start = (e.ts_ms / 1000) * 1000;
    auto w = wm.find(in.partition);
    if (w != wm.end() && start + 1000 <= w->second) {
      ++late;
      return;
    }
    auto& x = windows[e.service][start];
    ++x.count;
    if (e.status >= 500) ++x.server;
    else if (e.status >= 400) ++x.client;
    x.max = std::max(x.max, e.latency_us);
    x.latencies.push_back(e.latency_us);
    const std::int64_t cand = e.ts_ms - lateness;
    if (w == wm.end()) wm[in.partition] = cand;
    else w->second = std::max(w->second, cand);
  }
};

double exact_q(std::vector<double> v, double q) {
  std::sort(v.begin(), v.end());
  return v[static_cast<std::size_t>(std::floor(q * static_cast<double>(v.size() - 1)))];
}

AggregatorOptions no_idle() {
  AggregatorOptions o;
  o.idle_timeout_ms = 1LL << 60;  // wall clock never advances in these tests
  return o;
}

std::vector<WindowMetrics> run(const std::vector<Input>& stream, AggregatorOptions o) {
  Aggregator agg(o);
  for (int p = 0; p < 3; ++p) agg.assign(p, std::nullopt, 0);
  std::vector<WindowMetrics> closed;
  for (std::size_t i = 0; i < stream.size(); ++i) {
    agg.add(stream[i].partition, stream[i].event, 0);
    if (i % 97 == 0) agg.advance(0, closed);
  }
  agg.advance(0, closed);
  return closed;
}

}  // namespace

TEST(Aggregator, MatchesExactReferenceIncludingLateEventsAndZeroWindows) {
  const auto stream = make_stream(11, 60, 3000);  // delays up to 3 s > 2 s lateness: some late
  Reference ref{2000, {}, {}, 0};
  for (const auto& in : stream) ref.add(in);

  Aggregator agg(no_idle());
  for (int p = 0; p < 3; ++p) agg.assign(p, std::nullopt, 0);
  std::vector<WindowMetrics> closed;
  for (std::size_t i = 0; i < stream.size(); ++i) {
    agg.add(stream[i].partition, stream[i].event, 0);
    if (i % 101 == 0) agg.advance(0, closed);
  }
  agg.advance(0, closed);

  EXPECT_EQ(agg.late_events(), ref.late);
  EXPECT_GT(ref.late, 0u) << "the stream should exercise late events";

  std::map<std::string, std::vector<const WindowMetrics*>> by_service;
  for (const auto& w : closed) by_service[w.service].push_back(&w);
  ASSERT_EQ(by_service.size(), 6u);
  std::size_t zero_windows = 0, checked = 0;
  for (const auto& [svc, ws] : by_service) {
    // Contiguous, ascending, each emitted once.
    for (std::size_t i = 1; i < ws.size(); ++i) ASSERT_EQ(ws[i]->start_ms, ws[i - 1]->start_ms + 1000) << svc;
    for (const auto* w : ws) {
      auto it = ref.windows[svc].find(w->start_ms);
      if (it == ref.windows[svc].end()) {
        EXPECT_EQ(w->count, 0u) << svc << " " << w->start_ms;
        ++zero_windows;
        continue;
      }
      const auto& x = it->second;
      ASSERT_EQ(w->count, x.count) << svc << " " << w->start_ms;
      EXPECT_EQ(w->server_errors, x.server);
      EXPECT_EQ(w->client_errors, x.client);
      EXPECT_EQ(w->max_latency_us, x.max);
      for (double q : {0.5, 0.9, 0.99}) {
        const double truth = exact_q(x.latencies, q);
        EXPECT_LE(std::abs(w->latency_us.quantile(q) - truth) / truth, 0.01 + 1e-9) << svc << " q" << q;
      }
      ++checked;
    }
    // The sequence starts at the service's first window; with contiguity above, that means
    // every reference window up to the last emitted one was emitted exactly once.
    EXPECT_EQ(ws.front()->start_ms, ref.windows[svc].begin()->first) << svc;
  }
  EXPECT_GE(zero_windows, 6u) << "auth's 7 s silence must appear as zero-count windows";
  EXPECT_GT(checked, 300u);
  RecordProperty("windows_checked", static_cast<int>(checked));
}

TEST(Aggregator, CheckpointRestoreAnywhereGivesIdenticalOutput) {
  const auto stream = make_stream(5, 30, 2500);
  const auto expected = run(stream, no_idle());

  std::mt19937 rng(1);
  for (int trial = 0; trial < 20; ++trial) {
    std::vector<WindowMetrics> closed;
    auto agg = std::make_unique<Aggregator>(no_idle());
    for (int p = 0; p < 3; ++p) agg->assign(p, std::nullopt, 0);
    for (std::size_t i = 0; i < stream.size(); ++i) {
      agg->add(stream[i].partition, stream[i].event, 0);
      if (i % 97 == 0) agg->advance(0, closed);
      if (rng() % 2000 == 0) {  // "crash": checkpoint everything, restore into a new instance
        agg->advance(0, closed);
        std::vector<std::string> snaps;
        for (int p = 0; p < 3; ++p) snaps.push_back(agg->snapshot(p));
        agg = std::make_unique<Aggregator>(no_idle());
        for (int p = 0; p < 3; ++p) ASSERT_TRUE(agg->assign(p, snaps[static_cast<std::size_t>(p)], 0));
      }
    }
    agg->advance(0, closed);
    // Same windows, same values; the order of advance() calls can interleave services differently.
    auto key = [](const WindowMetrics& w) { return std::make_pair(w.service, w.start_ms); };
    auto a = expected, b = closed;
    std::sort(a.begin(), a.end(), [&](auto& x, auto& y) { return key(x) < key(y); });
    std::sort(b.begin(), b.end(), [&](auto& x, auto& y) { return key(x) < key(y); });
    ASSERT_EQ(a.size(), b.size());
    for (std::size_t i = 0; i < a.size(); ++i) ASSERT_TRUE(a[i] == b[i]) << a[i].service << " " << a[i].start_ms;
  }
}

TEST(Aggregator, IdlePartitionIsAdvancedToSlowestActiveAndEmitsZeros) {
  AggregatorOptions o;  // idle after 3 s of wall time
  Aggregator agg(o);
  agg.assign(0, std::nullopt, 0);
  agg.assign(1, std::nullopt, 0);
  LogEvent e;
  e.status = 200;
  e.latency_us = 1000;
  e.service = "busy";
  e.ts_ms = kT0;
  agg.add(0, e, 0);
  e.service = "quiet";
  agg.add(1, e, 0);  // quiet sends one event at T0, then stops

  std::vector<WindowMetrics> closed;
  for (std::int64_t s = 1; s <= 20; ++s) {
    e.service = "busy";
    e.ts_ms = kT0 + s * 1000;
    agg.add(0, e, s * 1000);  // wall clock tracks event time
    agg.advance(s * 1000, closed);
  }
  EXPECT_TRUE(agg.idle(1));
  EXPECT_FALSE(agg.idle(0));
  EXPECT_EQ(agg.watermark(1), agg.watermark(0));
  std::vector<const WindowMetrics*> quiet;
  for (const auto& w : closed)
    if (w.service == "quiet") quiet.push_back(&w);
  ASSERT_GE(quiet.size(), 15u);
  EXPECT_EQ(quiet[0]->count, 1u);
  for (std::size_t i = 1; i < quiet.size(); ++i) EXPECT_EQ(quiet[i]->count, 0u);

  // When quiet comes back with old timestamps, those events are late (its windows were final).
  e.service = "quiet";
  e.ts_ms = kT0 + 2000;
  EXPECT_FALSE(agg.add(1, e, 21'000));
  EXPECT_EQ(agg.late_events("quiet"), 1u);
  EXPECT_FALSE(agg.idle(1)) << "data arrived, so the partition is active again";
}

TEST(Aggregator, LongGapsAreBackfilledOnlyUpToTheLimit) {
  AggregatorOptions o = no_idle();
  o.max_backfill_windows = 10;
  Aggregator agg(o);
  agg.assign(0, std::nullopt, 0);
  LogEvent e;
  e.status = 200;
  e.latency_us = 500;
  e.service = "a";
  e.ts_ms = kT0;
  agg.add(0, e, 0);
  e.ts_ms = kT0 + 3'600'000;  // one hour later
  agg.add(0, e, 0);
  std::vector<WindowMetrics> closed;
  agg.advance(0, closed);
  ASSERT_FALSE(closed.empty());
  EXPECT_EQ(closed.front().start_ms, kT0);
  EXPECT_EQ(closed.front().count, 1u);
  EXPECT_LE(closed.size(), 12u) << "should not emit 3,600 zero windows";
  for (std::size_t i = 1; i < closed.size(); ++i) EXPECT_EQ(closed[i].count, 0u);
}

TEST(Aggregator, RejectsCorruptCheckpoints) {
  Aggregator agg(no_idle());
  agg.assign(0, std::nullopt, 0);
  LogEvent e;
  e.status = 200;
  e.latency_us = 700;
  e.service = "svc";
  for (int i = 0; i < 50; ++i) {
    e.ts_ms = kT0 + i * 37;
    agg.add(0, e, 0);
  }
  const std::string snap = agg.snapshot(0);
  for (std::size_t n = 0; n < snap.size(); ++n) {
    Aggregator fresh(no_idle());
    EXPECT_FALSE(fresh.assign(0, std::string_view(snap.data(), n), 0)) << n;
    EXPECT_FALSE(fresh.watermark(0).has_value());
  }
  Aggregator fresh(no_idle());
  EXPECT_TRUE(fresh.assign(0, snap, 0));
  EXPECT_EQ(fresh.watermark(0), agg.watermark(0));
  EXPECT_EQ(fresh.open_windows(), agg.open_windows());
}

TEST(Aggregator, OnTimeResultsMatchReferenceAndPrecedeFinal) {
  const auto stream = make_stream(21, 40, 1500);
  // Reference: per partition, the on-time result of window W is the set of accepted events
  // in W that arrived before the first event with ts >= end(W) in that partition.
  std::map<std::pair<std::string, std::int64_t>, std::uint64_t> ref_counts;  // (service, start) -> count
  std::map<std::int32_t, std::int64_t> frontier;
  std::map<std::pair<std::string, std::int64_t>, std::uint64_t> running;
  std::map<std::string, std::int32_t> part_of;
  Reference ref{2000, {}, {}, 0};
  for (const auto& in : stream) {
    const auto& e = in.event;
    part_of[e.service] = in.partition;
    auto f = frontier.find(in.partition);
    const std::int64_t old = f == frontier.end() ? Aggregator::kNoTime : f->second;
    if (old == Aggregator::kNoTime || e.ts_ms > old) {
      // Snapshot every window that this event's timestamp passes for the first time.
      for (auto& [k, c] : running) {
        if (part_of[k.first] != in.partition) continue;
        const bool passed_now = k.second + 1000 <= e.ts_ms && (old == Aggregator::kNoTime || k.second + 1000 > old);
        if (passed_now) ref_counts[k] = c;
      }
      frontier[in.partition] = e.ts_ms;
    }
    const auto late_before = ref.late;
    ref.add(in);
    if (ref.late == late_before) ++running[{e.service, (e.ts_ms / 1000) * 1000}];
  }

  Aggregator agg(no_idle());
  for (int p = 0; p < 3; ++p) agg.assign(p, std::nullopt, 0);
  std::vector<WindowMetrics> closed, ontime;
  std::map<std::pair<std::string, std::int64_t>, int> seen_final;
  for (std::size_t i = 0; i < stream.size(); ++i) {
    agg.add(stream[i].partition, stream[i].event, 0);
    if (i % 89 == 0) {
      agg.drain_ontime(ontime);
      agg.advance(0, closed);
      for (const auto& w : closed) seen_final[{w.service, w.start_ms}]++;
      closed.clear();
    }
  }
  agg.drain_ontime(ontime);

  std::map<std::pair<std::string, std::int64_t>, int> times;
  std::size_t compared = 0;
  for (const auto& w : ontime) {
    const auto key = std::make_pair(w.service, w.start_ms);
    ASSERT_EQ(++times[key], 1) << "two on-time results for " << w.service << " " << w.start_ms;
    auto it = ref_counts.find(key);
    const std::uint64_t expected = it == ref_counts.end() ? 0 : it->second;
    ASSERT_EQ(w.count, expected) << w.service << " " << w.start_ms;
    ++compared;
  }
  // Every final window had an on-time result first.
  for (const auto& [key, n] : seen_final) EXPECT_EQ(times.count(key), 1u) << key.first << " " << key.second;
  EXPECT_GT(compared, 200u);
}

TEST(Aggregator, OnTimeResultsSurviveCheckpointRestore) {
  const auto stream = make_stream(8, 30, 2500);
  auto collect = [&](bool restore) {
    auto agg = std::make_unique<Aggregator>(no_idle());
    for (int p = 0; p < 3; ++p) agg->assign(p, std::nullopt, 0);
    std::vector<WindowMetrics> ontime, closed;
    for (std::size_t i = 0; i < stream.size(); ++i) {
      agg->add(stream[i].partition, stream[i].event, 0);
      if (restore && i % 1777 == 0) {
        agg->drain_ontime(ontime);
        agg->advance(0, closed);
        std::vector<std::string> snaps;
        for (int p = 0; p < 3; ++p) snaps.push_back(agg->snapshot(p));
        agg = std::make_unique<Aggregator>(no_idle());
        for (int p = 0; p < 3; ++p) EXPECT_TRUE(agg->assign(p, snaps[static_cast<std::size_t>(p)], 0));
      }
    }
    agg->drain_ontime(ontime);
    std::map<std::pair<std::string, std::int64_t>, WindowMetrics> out;
    for (auto& w : ontime) out.emplace(std::make_pair(w.service, w.start_ms), std::move(w));
    return out;
  };
  const auto a = collect(false), b = collect(true);
  ASSERT_EQ(a.size(), b.size());
  for (const auto& [k, w] : a) {
    const auto& o = b.at(k);
    ASSERT_TRUE(w == o) << k.first << " " << k.second;
    EXPECT_EQ(w.slowest, o.slowest);
    EXPECT_EQ(w.errors, o.errors);
  }
}

TEST(WindowMetrics, KeepsSlowestAndFirstErrorExemplars) {
  WindowMetrics w;
  const std::uint32_t lats[] = {50, 900, 300, 900, 10, 2000, 700};
  for (std::size_t i = 0; i < 7; ++i) {
    LogEvent e;
    e.ts_ms = static_cast<std::int64_t>(i);
    e.latency_us = lats[i];
    e.status = i % 2 ? 503 : 200;
    e.trace_id = "t" + std::to_string(i);
    w.add(e);
  }
  ASSERT_EQ(w.slowest.size(), 3u);
  EXPECT_EQ(w.slowest[0].latency_us, 2000u);
  EXPECT_EQ(w.slowest[1].trace_id, "t1");  // tie at 900: the earlier request is kept first
  EXPECT_EQ(w.slowest[2].trace_id, "t3");
  ASSERT_EQ(w.errors.size(), 3u);
  EXPECT_EQ(w.errors[0].trace_id, "t1");
  EXPECT_EQ(w.errors[2].trace_id, "t5");
  std::string bytes;
  w.encode_value(bytes, true);
  std::string_view in = bytes;
  WindowMetrics back;
  ASSERT_TRUE(WindowMetrics::decode_value(in, back));
  EXPECT_TRUE(in.empty());
  EXPECT_EQ(back.slowest, w.slowest);
  EXPECT_EQ(back.errors, w.errors);
}
