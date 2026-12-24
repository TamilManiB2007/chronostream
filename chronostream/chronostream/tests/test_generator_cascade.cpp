// ChronoSleuth S1: dependency graph, cascading faults and host-scoped incidents.

#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <map>
#include <string>
#include <vector>

#include <fmt/format.h>

#include "chronostream/loadgen/generator.hpp"

using namespace chronostream;
using loadgen::Generator;
using loadgen::Incident;
using loadgen::IncidentKind;

namespace {

constexpr std::uint64_t kExpectedDefaultFingerprint = 15030825870577952887ULL;  // M6 (856b20b)

constexpr std::int64_t kStart = 1'780'000'000'000;

// FNV-1a over every field of every event: a fingerprint of the exact event stream.
std::uint64_t fingerprint(Generator& g, int n) {
  std::uint64_t h = 1469598103934665603ULL;
  auto mix = [&](const std::string& s) {
    for (char c : s) h = (h ^ static_cast<unsigned char>(c)) * 1099511628211ULL;
  };
  for (int i = 0; i < n; ++i) {
    const auto e = g.next();
    mix(fmt::format("{}|{}|{}|{}|{}|{}|{}|{}|{}", e.ts_ms, e.service, e.host, static_cast<int>(e.level), e.status,
                    e.latency_us, e.route, e.message, e.trace_id));
  }
  return h;
}

struct Stats {
  std::uint64_t n = 0, server_errors = 0, timeouts = 0;
  std::vector<double> latency_ms;
  double p(double q) {
    std::sort(latency_ms.begin(), latency_ms.end());
    return latency_ms.empty() ? 0 : latency_ms[static_cast<std::size_t>(q * static_cast<double>(latency_ms.size() - 1))];
  }
  double error_rate() const { return n ? static_cast<double>(server_errors) / static_cast<double>(n) : 0; }
};

// Per-service (and per-host) stats for events in [from_s, to_s).
std::map<std::string, Stats> run(std::vector<Incident> incidents, double from_s, double to_s, bool by_host = false,
                                 bool deps = true) {
  Generator g(deps ? loadgen::dependency_fleet() : loadgen::default_fleet(), std::move(incidents), 5000, 11, kStart);
  std::map<std::string, Stats> out;
  for (;;) {
    const auto e = g.next();
    if (g.elapsed_s() >= to_s) break;
    if (g.elapsed_s() < from_s) continue;
    auto& s = out[by_host ? e.host : e.service];
    ++s.n;
    s.server_errors += e.status >= 500;
    s.timeouts += e.message.starts_with("upstream timeout calling ");  // not intrinsic 504s
    s.latency_ms.push_back(e.latency_us / 1000.0);
  }
  return out;
}

}  // namespace

// The default fleet (no calls) must produce exactly the event stream it produced before
// dependencies existed: every ChronoStream result stays reproducible. The constant was
// computed by this same test compiled against the M6 commit (856b20b).
TEST(GeneratorCascade, DefaultFleetStreamIsUnchanged) {
  std::vector<Incident> incidents{{"payments", IncidentKind::kLatencySpike, 10, 5, 6},
                                  {"auth", IncidentKind::kTrafficDrop, 20, 5, 0}};
  Generator g(loadgen::default_fleet(), incidents, 5000, 42, kStart);
  const auto h = fingerprint(g, 200'000);
  std::printf("default fleet fingerprint: %llu\n", static_cast<unsigned long long>(h));
  EXPECT_EQ(h, kExpectedDefaultFingerprint);
}

// Enabling dependencies draws from a separate random stream: which service, host, route and
// trace each event has must be identical with and without the graph.
TEST(GeneratorCascade, DependenciesDoNotShiftTheMainStream) {
  Generator a(loadgen::default_fleet(), {}, 5000, 7, kStart);
  Generator b(loadgen::dependency_fleet(), {}, 5000, 7, kStart);
  for (int i = 0; i < 50'000; ++i) {
    const auto x = a.next(), y = b.next();
    ASSERT_EQ(x.ts_ms, y.ts_ms);
    ASSERT_EQ(x.service, y.service);
    ASSERT_EQ(x.host, y.host);
    ASSERT_EQ(x.trace_id, y.trace_id);
    ASSERT_EQ(x.route, y.route);
  }
}

TEST(GeneratorCascade, CalleeLatencyFaultCascadesToCallersOnly) {
  const double t0 = 30, t1 = 60;
  auto base = run({}, t0, t1);
  auto inc = run({{"payments", IncidentKind::kLatencySpike, t0, t1 - t0, 6}}, t0, t1);
  // Root: payments much slower.
  EXPECT_GT(inc["payments"].p(0.5), 5 * base["payments"].p(0.5));
  // Caller: checkout slower too (60% of its requests call payments)...
  EXPECT_GT(inc["checkout"].p(0.99), 3 * base["checkout"].p(0.99));
  // ...and calls past the 1.5 s timeout turn the root's LATENCY into checkout ERRORS.
  EXPECT_GT(inc["checkout"].timeouts, 50u);
  EXPECT_GT(inc["checkout"].error_rate(), 5 * base["checkout"].error_rate());
  // Services that do not depend on payments are untouched.
  for (const char* s : {"search", "catalog", "auth", "inventory"}) {
    EXPECT_NEAR(inc[s].p(0.5), base[s].p(0.5), 0.02 * base[s].p(0.5)) << s;
    EXPECT_EQ(inc[s].timeouts, 0u) << s;
  }
  std::printf("payments x6: payments p50 %.0f -> %.0f ms; checkout p99 %.0f -> %.0f ms, err %.2f%% -> %.2f%% (%llu timeouts)\n",
              base["payments"].p(0.5), inc["payments"].p(0.5), base["checkout"].p(0.99), inc["checkout"].p(0.99),
              100 * base["checkout"].error_rate(), 100 * inc["checkout"].error_rate(),
              static_cast<unsigned long long>(inc["checkout"].timeouts));
}

TEST(GeneratorCascade, CalleeErrorsPropagatePartially) {
  const double t0 = 30, t1 = 60;
  auto base = run({}, t0, t1);
  auto inc = run({{"catalog", IncidentKind::kErrorSurge, t0, t1 - t0, 100}}, t0, t1);  // catalog ~10% errors
  EXPECT_GT(inc["catalog"].error_rate(), 0.08);
  // search calls catalog in 80% of requests, 70% of failures propagate: ~0.8*0.1*0.7 = 5.6%.
  EXPECT_GT(inc["search"].error_rate(), 0.03);
  EXPECT_LT(inc["search"].error_rate(), inc["catalog"].error_rate());  // weaker than at the root
  EXPECT_LT(inc["checkout"].error_rate(), 3 * base["checkout"].error_rate() + 0.002);
}

TEST(GeneratorCascade, HostScopedFaultHitsOnlyThatHost) {
  const double t0 = 30, t1 = 60;
  auto inc = run({{"payments", IncidentKind::kLatencySpike, t0, t1 - t0, 8, 3}}, t0, t1, /*by_host=*/true);
  auto base = run({}, t0, t1, true);
  EXPECT_GT(inc["payments-3"].p(0.5), 6 * base["payments-3"].p(0.5));
  for (const char* h : {"payments-1", "payments-2"}) EXPECT_NEAR(inc[h].p(0.5), base[h].p(0.5), 0.05 * base[h].p(0.5)) << h;
}

TEST(GeneratorCascade, SameSeedSameStreamWithDependencies) {
  std::vector<Incident> inc{{"inventory", IncidentKind::kErrorSurge, 5, 10, 50, 2}};
  Generator a(loadgen::dependency_fleet(), inc, 5000, 99, kStart);
  Generator b(loadgen::dependency_fleet(), inc, 5000, 99, kStart);
  EXPECT_EQ(fingerprint(a, 100'000), fingerprint(b, 100'000));
}

TEST(GeneratorCascade, IncidentHostFieldParsing) {
  auto ok = loadgen::parse_incident("payments:latency_spike:30:20:8:3");
  ASSERT_TRUE(ok.has_value());
  EXPECT_EQ(ok->host, 3);
  EXPECT_EQ(loadgen::parse_incident("payments:latency_spike:30:20:8")->host, 0);
  for (const char* bad : {"payments:latency_spike:30:20:8:0", "payments:latency_spike:30:20:8:1.5",
                          "payments:latency_spike:30:20:8:x", "payments:latency_spike:30:20:8:3:9"}) {
    EXPECT_FALSE(loadgen::parse_incident(bad).has_value()) << bad;
  }
  // A host beyond the service's host count is rejected when the generator is built.
  EXPECT_THROW(Generator(loadgen::default_fleet(), {{"inventory", IncidentKind::kErrorSurge, 0, 1, 2, 3}}, 100, 1, kStart),
               std::invalid_argument);
}

// A fault in a shared infrastructure component (no logs of its own) is visible only through
// its callers: their metrics, their errors and their log messages naming the component.
TEST(GeneratorCascade, SilentInfrastructureRootShowsOnlyThroughCallers) {
  const double t0 = 30, t1 = 60;
  std::map<std::string, Stats> base, inc;
  std::map<std::string, std::uint64_t> mentions;
  for (int pass = 0; pass < 2; ++pass) {
    std::vector<Incident> incidents;
    if (pass) incidents = {{"payments-db", IncidentKind::kLatencySpike, t0, t1 - t0, 50}};
    Generator g(loadgen::dependency_fleet(), incidents, 5000, 11, kStart);
    for (;;) {
      const auto e = g.next();
      if (g.elapsed_s() >= t1) break;
      if (g.elapsed_s() < t0) continue;
      auto& s = (pass ? inc : base)[e.service];
      ++s.n;
      s.server_errors += e.status >= 500;
      s.latency_ms.push_back(e.latency_us / 1000.0);
      if (pass && e.message.find("payments-db") != std::string::npos) ++mentions[e.service];
    }
  }
  EXPECT_EQ(inc.count("payments-db"), 0u) << "infrastructure must not log";
  EXPECT_EQ(base.count("cache"), 0u);
  EXPECT_GT(inc["payments"].p(0.5), 2 * base["payments"].p(0.5));
  EXPECT_GT(inc["inventory"].p(0.5), 2 * base["inventory"].p(0.5));
  EXPECT_GT(mentions["payments"], 1000u);  // "slow call to payments-db (... ms)"
  EXPECT_GT(mentions["inventory"], 300u);
  for (const char* s : {"search", "catalog", "auth"}) EXPECT_NEAR(inc[s].p(0.5), base[s].p(0.5), 0.02 * base[s].p(0.5)) << s;
  std::printf("payments-db x50: payments p50 %.0f -> %.0f ms, inventory p50 %.0f -> %.0f ms; log mentions %llu / %llu\n",
              base["payments"].p(0.5), inc["payments"].p(0.5), base["inventory"].p(0.5), inc["inventory"].p(0.5),
              static_cast<unsigned long long>(mentions["payments"]), static_cast<unsigned long long>(mentions["inventory"]));
}

TEST(GeneratorCascade, NoSlowCallNoiseWithoutFaults) {
  Generator g(loadgen::dependency_fleet(), {}, 5000, 3, kStart);
  std::uint64_t slow = 0, n = 0;
  for (; n < 200'000; ++n) slow += g.next().message.starts_with("slow call");
  EXPECT_LT(static_cast<double>(slow) / static_cast<double>(n), 0.001);  // healthy dependencies are almost never "slow"
}

// Log lines name the callee instance, so a single-host fault on a silent component is
// locatable from its callers' logs.
TEST(GeneratorCascade, CallerLogsNameTheCalleeInstance) {
  Generator g(loadgen::dependency_fleet(), {{"payments-db", IncidentKind::kLatencySpike, 0, 30, 100, 2}}, 5000, 5, kStart);
  std::map<std::string, int> named;
  for (int i = 0; i < 100'000; ++i) {
    const auto e = g.next();
    if (e.message.starts_with("slow call to payments-db-")) ++named[e.message.substr(13, 13)];
  }
  EXPECT_GT(named["payments-db-2"], 1000);
  EXPECT_EQ(named["payments-db-1"], 0);  // the healthy instance is never slow enough to be logged
}
