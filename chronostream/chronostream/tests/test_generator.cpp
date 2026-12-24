#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <map>
#include <vector>

#include "chronostream/loadgen/generator.hpp"

using namespace chronostream;
using namespace chronostream::loadgen;

namespace {
constexpr std::int64_t kStart = 1'763'712'000'000;

std::vector<LogEvent> run(std::vector<Incident> incidents, double rate, double seconds, std::uint64_t seed = 42) {
  Generator g(default_fleet(), std::move(incidents), rate, seed, kStart);
  std::vector<LogEvent> out;
  while (true) {
    auto e = g.next();
    if (e.ts_ms >= kStart + static_cast<std::int64_t>(seconds * 1000)) break;
    out.push_back(std::move(e));
  }
  return out;
}

double median_latency_ms(const std::vector<LogEvent>& evs, const std::string& svc, double from_s, double to_s) {
  std::vector<double> v;
  for (const auto& e : evs) {
    const double t = static_cast<double>(e.ts_ms - kStart) / 1000.0;
    if (e.service == svc && t >= from_s && t < to_s) v.push_back(e.latency_us / 1000.0);
  }
  std::nth_element(v.begin(), v.begin() + static_cast<std::ptrdiff_t>(v.size() / 2), v.end());
  return v[v.size() / 2];
}
}  // namespace

TEST(Generator, IsDeterministicForTheSameSeed) {
  EXPECT_EQ(run({}, 1000, 5, 7), run({}, 1000, 5, 7));
  EXPECT_NE(run({}, 1000, 5, 7), run({}, 1000, 5, 8));
}

TEST(Generator, ProducesTheConfiguredRateAndTimeOrder) {
  const auto evs = run({}, 2000, 10);
  EXPECT_EQ(evs.size(), 20'000u);
  EXPECT_TRUE(std::is_sorted(evs.begin(), evs.end(), [](const auto& a, const auto& b) { return a.ts_ms < b.ts_ms; }));
}

TEST(Generator, SplitsTrafficByWeight) {
  const auto evs = run({}, 5000, 10);
  std::map<std::string, double> share;
  for (const auto& e : evs) share[e.service] += 1.0 / static_cast<double>(evs.size());
  EXPECT_NEAR(share["search"], 0.30, 0.02);
  EXPECT_NEAR(share["payments"], 0.10, 0.02);
}

TEST(Generator, LatencyMedianMatchesProfile) {
  const auto evs = run({}, 5000, 10);
  EXPECT_NEAR(median_latency_ms(evs, "payments", 0, 10), 120.0, 12.0);
}

TEST(Generator, LatencySpikeAppliesOnlyDuringTheIncident) {
  const auto evs = run({*parse_incident("payments:latency_spike:3:4:8")}, 5000, 10);
  EXPECT_NEAR(median_latency_ms(evs, "payments", 0, 3), 120.0, 20.0);
  EXPECT_NEAR(median_latency_ms(evs, "payments", 3, 7), 960.0, 150.0);
  EXPECT_NEAR(median_latency_ms(evs, "payments", 7, 10), 120.0, 20.0);
  EXPECT_NEAR(median_latency_ms(evs, "search", 3, 7), 25.0, 5.0);  // other services unaffected
}

TEST(Generator, ErrorSurgeRaisesServerErrors) {
  const auto evs = run({*parse_incident("checkout:error_surge:0:10:50")}, 5000, 10);
  double n = 0, errs = 0;
  for (const auto& e : evs)
    if (e.service == "checkout") { n += 1; errs += e.status >= 500 ? 1 : 0; }
  EXPECT_NEAR(errs / n, 0.004 * 50, 0.03);
}

TEST(Generator, TrafficDropRemovesMostEventsForThatServiceOnly) {
  const auto base = run({}, 5000, 10);
  const auto drop = run({*parse_incident("auth:traffic_drop:0:10:0.05")}, 5000, 10);
  auto count = [](const auto& evs, const char* s) { return std::count_if(evs.begin(), evs.end(), [&](const auto& e) { return e.service == s; }); };
  EXPECT_NEAR(static_cast<double>(count(drop, "auth")) / static_cast<double>(count(base, "auth")), 0.05, 0.02);
  EXPECT_EQ(count(drop, "search"), count(base, "search"));  // same slots, same randomness for others
}

TEST(Generator, ProducesValidFields) {
  for (const auto& e : run({}, 2000, 3)) {
    ASSERT_GE(e.status, 100);
    ASSERT_LE(e.status, 599);
    ASSERT_GT(e.latency_us, 0u);
    ASSERT_EQ(e.trace_id.size(), 16u);
    ASSERT_EQ(e.host.rfind(e.service + "-", 0), 0u);
    ASSERT_EQ(e.is_error(), e.status >= 500);
  }
}

TEST(Incident, ParsesValidSpecs) {
  const auto inc = parse_incident("payments:traffic_drop:5.5:10:0.1");
  ASSERT_TRUE(inc);
  EXPECT_EQ(inc->service, "payments");
  EXPECT_EQ(inc->kind, IncidentKind::kTrafficDrop);
  EXPECT_DOUBLE_EQ(inc->start_s, 5.5);
  EXPECT_TRUE(inc->active_at(5.5));
  EXPECT_FALSE(inc->active_at(15.5));
}

TEST(Incident, RejectsInvalidSpecs) {
  std::string err;
  for (const char* bad : {"", "payments", "payments:latency_spike:1:2", "payments:boom:1:2:3", "payments:latency_spike:x:2:3",
                          "payments:latency_spike:1:0:3", ":latency_spike:1:2:3", "a:traffic_drop:0:1:2",
                          "a:latency_spike:1:2:3:extra"}) {
    EXPECT_FALSE(parse_incident(bad, &err)) << bad;
    EXPECT_FALSE(err.empty());
  }
}

TEST(Generator, RejectsIncidentsForUnknownServices) {
  EXPECT_THROW(Generator(default_fleet(), {*parse_incident("billing:error_surge:0:1:2")}, 100, 1, kStart), std::invalid_argument);
}
