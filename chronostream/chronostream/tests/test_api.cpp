// M5: self-metrics registry, query API, HTTP server.

#include <gtest/gtest.h>
#include <httplib.h>
#include <unistd.h>

#include <atomic>
#include <mutex>
#include <filesystem>
#include <regex>
#include <set>
#include <sstream>
#include <thread>

#include <fmt/format.h>
#include <nlohmann/json.hpp>

#include "chronostream/api/query_api.hpp"
#include "chronostream/obs/registry.hpp"
#include "chronostream/storage/log_store.hpp"

namespace fs = std::filesystem;
using namespace chronostream;
using api::QueryApi;
using api::Request;
using nlohmann::json;

namespace {

constexpr std::int64_t kT0 = 1'780'000'000'000;

class TempDir {
 public:
  TempDir() : path_(fs::temp_directory_path() / fmt::format("chronostream-api-{}-{}", ::getpid(), counter_++)) {
    fs::remove_all(path_);
  }
  ~TempDir() { fs::remove_all(path_); }
  std::string str() const { return path_.string(); }

 private:
  static inline std::atomic<int> counter_{0};
  fs::path path_;
};

// Every sample line of the Prometheus text format: name{labels} value
bool valid_exposition(const std::string& text, std::string* bad) {
  static const std::regex sample(R"(^[a-zA-Z_:][a-zA-Z0-9_:]*(\{([a-zA-Z_][a-zA-Z0-9_]*="([^"\\]|\\.)*",?)*\})? (-?[0-9.eE+-]+|\+Inf|-Inf|NaN)$)");
  static const std::regex meta(R"(^# (HELP|TYPE) [a-zA-Z_:][a-zA-Z0-9_:]* .+$)");
  std::istringstream in(text);
  std::string line;
  while (std::getline(in, line)) {
    if (!std::regex_match(line, line[0] == '#' ? meta : sample)) {
      if (bad) *bad = line;
      return false;
    }
  }
  return true;
}

struct Fixture {
  TempDir dir;
  std::unique_ptr<storage::LogStore> store;
  api::NodeStatus status;
  obs::Registry registry;
  std::unique_ptr<QueryApi> api;

  Fixture() {
    storage::StoreOptions o;
    o.path = dir.str();
    o.retention_ms = 0;
    o.metrics_retention_ms = 0;
    o.block_cache_bytes = 8u << 20;
    o.write_buffer_bytes = 4u << 20;
    store = storage::LogStore::open(o);
    storage::WriteSet ws;
    for (int i = 0; i < 2500; ++i) {
      LogEvent e;
      e.service = i % 5 ? "payments" : "auth";
      e.ts_ms = kT0 + i * 4;  // 10 s of data
      e.host = "h1";
      e.route = "POST /charge";
      e.status = i % 50 == 0 ? 503 : 200;
      e.latency_us = static_cast<std::uint32_t>(1000 + i);
      e.message = "msg \"quoted\"";
      e.trace_id = fmt::format("t{}", i);
      ws.add("logs.raw", 0, i, e);
    }
    for (int s = 0; s < 10; ++s) {
      metrics::WindowMetrics w;
      w.service = "payments";
      w.start_ms = kT0 + s * 1000;
      for (int i = 0; i < 100; ++i) {
        LogEvent e;
        e.status = i < s ? 500 : 200;
        e.latency_us = static_cast<std::uint32_t>(1000 * (s + 1));
        w.add(e);
      }
      ws.add_window(w);
    }
    metrics::Alert a;
    a.service = "payments";
    a.signal = metrics::Signal::kErrors;
    a.onset_ms = kT0 + 5000;
    a.decided_ms = kT0 + 6000;
    a.observed = 0.08;
    a.baseline = 0.01;
    a.z = 9.5;
    ws.add_alert(a);
    store->commit(ws);
    api = std::make_unique<QueryApi>(*store, status, registry, [] { return kT0 + 10'000; });
  }

  api::Response get(const std::string& path, std::map<std::string, std::string> params = {}) const {
    return api->handle(Request{path, std::move(params)});
  }
};

std::string s(std::int64_t v) { return std::to_string(v); }

}  // namespace

TEST(Registry, RendersPrometheusTextFormat) {
  obs::Registry r;
  r.counter("app_events_total", "Events.").inc(5);
  r.counter("app_errors_total", "Errors by reason.", {{"reason", "bad \"json\"\n"}}).inc();
  r.gauge("app_lag_seconds", "Lag.").set(1.5);
  auto& h = r.histogram("app_commit_seconds", "Commit time.", {0.001, 0.01, 0.1});
  for (double v : {0.0005, 0.001, 0.002, 0.5}) h.observe(v);
  const std::string out = r.render();
  EXPECT_NE(out.find("# TYPE app_events_total counter\napp_events_total 5\n"), std::string::npos) << out;
  EXPECT_NE(out.find("app_errors_total{reason=\"bad \\\"json\\\"\\n\"} 1"), std::string::npos) << out;
  EXPECT_NE(out.find("app_lag_seconds 1.5"), std::string::npos);
  EXPECT_NE(out.find("app_commit_seconds_bucket{le=\"0.001\"} 2"), std::string::npos) << out;  // le is inclusive
  EXPECT_NE(out.find("app_commit_seconds_bucket{le=\"0.01\"} 3"), std::string::npos);
  EXPECT_NE(out.find("app_commit_seconds_bucket{le=\"+Inf\"} 4"), std::string::npos);
  EXPECT_NE(out.find("app_commit_seconds_count 4"), std::string::npos);
  std::string bad;
  EXPECT_TRUE(valid_exposition(out, &bad)) << bad;
  EXPECT_THROW(r.gauge("app_events_total", "x"), std::invalid_argument);  // type conflict
  EXPECT_THROW(r.counter("9bad", "x"), std::invalid_argument);
  EXPECT_THROW(obs::Histogram({1, 1}), std::invalid_argument);
}

TEST(Registry, ConcurrentUpdatesAreExact) {
  obs::Registry r;
  auto& c = r.counter("c_total", "c");
  auto& h = r.histogram("h", "h", {1, 2});
  std::vector<std::thread> ts;
  for (int t = 0; t < 8; ++t)
    ts.emplace_back([&] {
      for (int i = 0; i < 100'000; ++i) {
        c.inc();
        h.observe(1.5);
      }
    });
  std::thread scraper([&] {
    for (int i = 0; i < 50; ++i) (void)r.render();
  });
  for (auto& t : ts) t.join();
  scraper.join();
  EXPECT_EQ(c.value(), 800'000u);
  const auto snap = h.snapshot();
  EXPECT_EQ(snap.count, 800'000u);
  EXPECT_DOUBLE_EQ(snap.sum, 1'200'000.0);
}

TEST(QueryApi, ServicesHealthAnd404) {
  Fixture f;
  auto r = f.get("/v1/services");
  ASSERT_EQ(r.status, 200);
  EXPECT_EQ(json::parse(r.body)["services"], json::array({"auth", "payments"}));
  EXPECT_EQ(f.get("/v1/health").status, 200);
  r = f.get("/v1/nope");
  EXPECT_EQ(r.status, 404);
  EXPECT_EQ(json::parse(r.body)["error"], "not_found");
}

TEST(QueryApi, LogsPaginateWithCursorsExactlyOnce) {
  Fixture f;
  std::set<std::string> traces;
  std::string cursor;
  int pages = 0;
  for (;;) {
    std::map<std::string, std::string> p{{"service", "payments"}, {"from", s(kT0)}, {"to", s(kT0 + 10'000)}, {"limit", "300"}};
    if (!cursor.empty()) p["cursor"] = cursor;
    const auto r = f.get("/v1/logs", p);
    ASSERT_EQ(r.status, 200) << r.body;
    const auto j = json::parse(r.body);
    std::int64_t prev = 0;
    for (const auto& rec : j["records"]) {
      EXPECT_TRUE(traces.insert(rec["trace"].get<std::string>()).second) << "duplicate across pages";
      EXPECT_GE(rec["ts_ms"].get<std::int64_t>(), prev);
      prev = rec["ts_ms"].get<std::int64_t>();
      EXPECT_EQ(rec["msg"], "msg \"quoted\"");
    }
    ++pages;
    if (j["next_cursor"].is_null()) break;
    cursor = j["next_cursor"].get<std::string>();
  }
  EXPECT_EQ(traces.size(), 2000u);  // 4 of every 5 events are payments
  EXPECT_EQ(pages, 7);
  const auto last = f.get("/v1/logs", {{"service", "auth"}, {"last", "1d"}, {"limit", "10"}});
  EXPECT_EQ(json::parse(last.body)["records"].size(), 10u);
}

TEST(QueryApi, MetricsAndRollupMergeSketches) {
  Fixture f;
  auto r = f.get("/v1/metrics", {{"service", "payments"}, {"from", s(kT0)}, {"to", s(kT0 + 10'000)}});
  ASSERT_EQ(r.status, 200) << r.body;
  auto j = json::parse(r.body);
  ASSERT_EQ(j["windows"].size(), 10u);
  EXPECT_EQ(j["windows"][3]["count"], 100);
  EXPECT_EQ(j["windows"][3]["server_errors"], 3);
  EXPECT_NEAR(j["windows"][3]["p99_ms"].get<double>(), 4.0, 0.04);
  r = f.get("/v1/metrics", {{"service", "payments"}, {"from", s(kT0)}, {"to", s(kT0 + 10'000)}, {"rollup", "5"}});
  j = json::parse(r.body);
  ASSERT_EQ(j["windows"].size(), 2u);
  EXPECT_EQ(j["windows"][0]["count"], 500);
  EXPECT_EQ(j["windows"][1]["server_errors"], 5 + 6 + 7 + 8 + 9);
  EXPECT_NEAR(j["windows"][1]["p50_ms"].get<double>(), 8.0, 0.08);  // median of 6..10 ms
  EXPECT_NEAR(j["windows"][1]["max_ms"].get<double>(), 10.0, 1e-9);
}

TEST(QueryApi, AlertsAreExplained) {
  Fixture f;
  auto r = f.get("/v1/alerts", {{"last", "1h"}});
  ASSERT_EQ(r.status, 200) << r.body;
  auto j = json::parse(r.body);
  ASSERT_EQ(j["alerts"].size(), 1u);
  EXPECT_EQ(j["alerts"][0]["id"], "payments/errors/" + s(kT0 + 5000));
  EXPECT_NE(j["alerts"][0]["explanation"].get<std::string>().find("8.00% vs baseline 1.00%"), std::string::npos);
  EXPECT_TRUE(json::parse(f.get("/v1/alerts", {{"last", "1h"}, {"service", "auth"}}).body)["alerts"].empty());
}

TEST(QueryApi, ReadinessReflectsAssignmentAndLag) {
  Fixture f;
  auto j = json::parse(f.get("/v1/ready").body);
  EXPECT_EQ(f.get("/v1/ready").status, 503);
  EXPECT_EQ(j["reason"], "no partitions assigned");
  f.status.assigned_partitions = 3;
  EXPECT_EQ(json::parse(f.get("/v1/ready").body)["reason"], "consumer lag not known yet");
  f.status.lag_known = true;
  f.status.consumer_lag = 2'000'000;
  EXPECT_EQ(f.get("/v1/ready").status, 503);
  EXPECT_EQ(json::parse(f.get("/v1/ready").body)["reason"], "catching up");
  f.status.consumer_lag = 120;
  EXPECT_EQ(f.get("/v1/ready").status, 200);
  EXPECT_EQ(json::parse(f.get("/v1/ready").body)["ready"], true);
}

// Hostile and malformed input: always a 400 with a JSON error, never a crash or a 500.
TEST(QueryApi, RejectsBadInputWith400) {
  Fixture f;
  const std::string from = s(kT0), to = s(kT0 + 1000);
  const std::vector<std::pair<std::string, std::map<std::string, std::string>>> bad = {
      {"/v1/logs", {{"from", from}, {"to", to}}},                                            // no service
      {"/v1/logs", {{"service", "payments"}}},                                               // no range
      {"/v1/logs", {{"service", "payments"}, {"from", to}, {"to", from}}},                    // reversed
      {"/v1/logs", {{"service", "payments"}, {"from", "-5"}, {"to", to}}},                    // negative
      {"/v1/logs", {{"service", "payments"}, {"from", "12abc"}, {"to", to}}},                 // not a number
      {"/v1/logs", {{"service", "payments"}, {"from", "99999999999999999999"}, {"to", to}}},  // overflow
      {"/v1/logs", {{"service", "payments"}, {"from", "0"}, {"to", s(kT0)}}},                 // range too large
      {"/v1/logs", {{"service", "payments"}, {"last", "5x"}}},
      {"/v1/logs", {{"service", "payments"}, {"last", "-5m"}}},
      {"/v1/logs", {{"service", "payments"}, {"last", "5m"}, {"from", from}}},
      {"/v1/logs", {{"service", "payments"}, {"last", "5m"}, {"limit", "0"}}},
      {"/v1/logs", {{"service", "payments"}, {"last", "5m"}, {"limit", "10001"}}},
      {"/v1/logs", {{"service", "payments"}, {"last", "5m"}, {"cursor", "zz"}}},
      {"/v1/logs", {{"service", "payments"}, {"last", "5m"}, {"cursor", "00000000"}}},
      {"/v1/metrics", {{"service", "payments"}, {"last", "5m"}, {"rollup", "0"}}},
      {"/v1/metrics", {{"service", "payments"}, {"last", "5m"}, {"rollup", "1e3"}}},
      {"/v1/alerts", {}},
  };
  for (const auto& [path, params] : bad) {
    const auto r = f.get(path, params);
    EXPECT_EQ(r.status, 400) << path << " " << r.body;
    const auto j = json::parse(r.body, nullptr, false);
    ASSERT_FALSE(j.is_discarded()) << r.body;
    EXPECT_EQ(j["error"], "bad_request");
    EXPECT_FALSE(j["message"].get<std::string>().empty());
  }
}

// Over real sockets: 8 clients x 150 requests while a writer keeps committing. Every request
// must succeed, readers must see consistent data, and the server must count every request.
TEST(HttpServer, ServesConcurrentClientsDuringIngestion) {
  Fixture f;
  // Default pool size (16): each keep-alive connection holds a worker thread, so the pool
  // must be at least as large as the number of concurrent clients (ADR-006).
  api::HttpServer server(*f.api, f.registry, "127.0.0.1", 0);
  server.start();
  ASSERT_GT(server.port(), 0);

  std::atomic<bool> stop{false};
  std::atomic<int> commits{0};
  std::thread writer([&] {
    std::int64_t off = 10'000;
    while (!stop) {
      storage::WriteSet ws;
      for (int i = 0; i < 200; ++i, ++off) {
        LogEvent e;
        e.service = "payments";
        e.ts_ms = kT0 + 10'000 + off;
        e.status = 200;
        e.latency_us = 1000;
        ws.add("logs.raw", 1, off, e);
      }
      f.store->commit(ws);
      ++commits;
    }
  });

  std::atomic<int> ok{0}, failed{0};
  std::mutex why_mu;
  std::map<std::string, int> why;
  std::vector<std::thread> clients;
  for (int c = 0; c < 8; ++c) {
    clients.emplace_back([&, c] {
      httplib::Client cli("127.0.0.1", server.port());
      cli.set_keep_alive(true);
      for (int i = 0; i < 150; ++i) {
        const std::string path = (i + c) % 3 == 0 ? "/v1/services"
                                 : (i + c) % 3 == 1 ? fmt::format("/v1/logs?service=payments&from={}&to={}&limit=500", kT0, kT0 + 86'000'000)
                                                    : std::string("/metrics");
        const auto t0 = std::chrono::steady_clock::now();
        auto res = cli.Get(path);
        const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - t0).count();
        if (res && res->status == 200) {
          ++ok;
        } else {
          ++failed;
          std::lock_guard lock(why_mu);
          why[(res ? "status " + std::to_string(res->status) : httplib::to_string(res.error())) +
              fmt::format(" (client {}, request {}, {} ms, {})", c, i, ms, path.substr(0, 12))]++;
        }
      }
    });
  }
  for (auto& t : clients) t.join();
  stop = true;
  writer.join();
  for (const auto& [reason, n] : why) ADD_FAILURE() << n << " request(s) failed: " << reason;
  EXPECT_EQ(failed.load(), 0);
  EXPECT_EQ(ok.load(), 1200);
  EXPECT_GT(commits.load(), 0);

  httplib::Client cli("127.0.0.1", server.port());
  auto res = cli.Get("/v1/logs?service=payments&from=1&to=0");
  ASSERT_TRUE(res);
  EXPECT_EQ(res->status, 400);
  res = cli.Get("/metrics");
  ASSERT_TRUE(res);
  EXPECT_NE(res->get_header_value("Content-Type").find("text/plain"), std::string::npos);
  EXPECT_NE(res->body.find("chronostream_http_requests_total{endpoint=\"/v1/logs\",code=\"400\"} 1"), std::string::npos)
      << res->body.substr(0, 2000);
  std::string bad;
  EXPECT_TRUE(valid_exposition(res->body, &bad)) << bad;
  server.stop();
}
