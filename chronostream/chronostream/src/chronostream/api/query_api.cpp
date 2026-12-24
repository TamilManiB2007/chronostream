#include "chronostream/api/query_api.hpp"

#include <charconv>
#include <chrono>
#include <limits>
#include <optional>
#include <stdexcept>

#include <fmt/format.h>
#include <httplib.h>
#include <nlohmann/json.hpp>

#include "chronostream/json_codec.hpp"

namespace chronostream::api {

using json = nlohmann::ordered_json;

namespace {

struct BadRequest : std::runtime_error {
  using std::runtime_error::runtime_error;
};

Response json_response(int status, const json& body) { return {status, "application/json", body.dump() + "\n"}; }

Response error(int status, std::string_view code, std::string_view message) {
  return json_response(status, json{{"error", code}, {"message", message}});
}

const std::string* param(const Request& r, const std::string& name) {
  auto it = r.params.find(name);
  return it == r.params.end() ? nullptr : &it->second;
}

std::optional<std::int64_t> int_param(const Request& r, const std::string& name) {
  const auto* v = param(r, name);
  if (!v) return std::nullopt;
  std::int64_t out = 0;
  const auto [ptr, ec] = std::from_chars(v->data(), v->data() + v->size(), out);
  if (ec != std::errc() || ptr != v->data() + v->size()) throw BadRequest(name + " must be an integer");
  return out;
}

std::int64_t parse_duration_ms(const std::string& s) {
  if (s.size() < 2) throw BadRequest("last must look like 90s, 5m, 2h or 1d");
  std::int64_t n = 0;
  const auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size() - 1, n);
  if (ec != std::errc() || ptr != s.data() + s.size() - 1 || n <= 0 || n > 10'000'000)
    throw BadRequest("last must look like 90s, 5m, 2h or 1d");
  switch (s.back()) {
    case 's': return n * 1000;
    case 'm': return n * 60'000;
    case 'h': return n * 3'600'000;
    case 'd': return n * 86'400'000;
    default: throw BadRequest("last must look like 90s, 5m, 2h or 1d");
  }
}

// [from, to) from from/to or last; validated.
std::pair<std::int64_t, std::int64_t> time_range(const Request& r, std::int64_t now_ms, std::int64_t max_range) {
  std::int64_t from = 0, to = 0;
  if (const auto* last = param(r, "last")) {
    if (param(r, "from") || param(r, "to")) throw BadRequest("use either last or from/to, not both");
    to = now_ms + 1;
    from = to - parse_duration_ms(*last);
  } else {
    const auto f = int_param(r, "from");
    const auto t = int_param(r, "to");
    if (!f || !t) throw BadRequest("a time range is required: from and to (Unix ms), or last (e.g. 5m)");
    from = *f;
    to = *t;
  }
  if (from < 0 || to <= from) throw BadRequest("need 0 <= from < to");
  if (to - from > max_range) throw BadRequest(fmt::format("time range too large (max {} s)", max_range / 1000));
  return {from, to};
}

std::size_t limit_param(const Request& r, const ApiLimits& l) {
  const auto v = int_param(r, "limit");
  if (!v) return l.default_limit;
  if (*v <= 0 || static_cast<std::uint64_t>(*v) > l.max_limit)
    throw BadRequest(fmt::format("limit must be between 1 and {}", l.max_limit));
  return static_cast<std::size_t>(*v);
}

std::string required(const Request& r, const std::string& name) {
  const auto* v = param(r, name);
  if (!v || v->empty()) throw BadRequest(name + " is required");
  return *v;
}

json window_json(const metrics::WindowMetrics& w) {
  return {{"start_ms", w.start_ms},
          {"count", w.count},
          {"server_errors", w.server_errors},
          {"client_errors", w.client_errors},
          {"error_rate", w.error_rate()},
          {"p50_ms", w.latency_us.quantile(0.5) / 1000.0},
          {"p90_ms", w.latency_us.quantile(0.9) / 1000.0},
          {"p99_ms", w.latency_us.quantile(0.99) / 1000.0},
          {"max_ms", w.max_latency_us / 1000.0}};
}

}  // namespace

QueryApi::QueryApi(const storage::LogStore& store, const NodeStatus& status, const obs::Registry& registry, NowFn now,
                   ApiLimits limits)
    : store_(store), status_(status), registry_(registry), now_(std::move(now)), limits_(limits) {}

Response QueryApi::handle(const Request& req) const {
  try {
    if (req.path == "/v1/services") return services();
    if (req.path == "/v1/logs") return logs(req);
    if (req.path == "/v1/metrics") return metrics(req);
    if (req.path == "/v1/alerts") return alerts(req);
    if (req.path == "/v1/health") return health();
    if (req.path == "/v1/ready") return ready();
    if (req.path == "/metrics") return {200, "text/plain; version=0.0.4", registry_.render()};
    return error(404, "not_found", "no such endpoint; see docs/api.md");
  } catch (const BadRequest& e) {
    return error(400, "bad_request", e.what());
  } catch (const std::invalid_argument& e) {  // e.g. a cursor that is not ours
    return error(400, "bad_request", e.what());
  } catch (const std::exception& e) {
    return error(500, "internal", e.what());
  }
}

Response QueryApi::services() const {
  return json_response(200, json{{"services", store_.services()}});
}

Response QueryApi::logs(const Request& req) const {
  storage::ScanRequest scan;
  scan.service = required(req, "service");
  std::tie(scan.from_ms, scan.to_ms) = time_range(req, now_(), limits_.max_log_range_ms);
  scan.limit = limit_param(req, limits_);
  if (const auto* c = param(req, "cursor")) scan.cursor = *c;
  const auto page = store_.scan(scan);
  json records = json::array();
  for (const auto& r : page.records) {
    const auto& e = r.event;
    records.push_back({{"ts_ms", e.ts_ms},
                       {"service", e.service},
                       {"host", e.host},
                       {"level", to_string(e.level)},
                       {"status", e.status},
                       {"latency_us", e.latency_us},
                       {"route", e.route},
                       {"msg", e.message},
                       {"trace", e.trace_id},
                       {"partition", r.partition},
                       {"offset", r.offset}});
  }
  json body{{"records", std::move(records)}};
  body["next_cursor"] = page.next_cursor.empty() ? json(nullptr) : json(page.next_cursor);
  return json_response(200, body);
}

Response QueryApi::metrics(const Request& req) const {
  const std::string service = required(req, "service");
  const auto [from, to] = time_range(req, now_(), limits_.max_metrics_range_ms);
  const auto rollup_s = int_param(req, "rollup").value_or(1);
  if (rollup_s < 1 || rollup_s > 86'400) throw BadRequest("rollup must be between 1 and 86400 seconds");
  const std::size_t limit = limit_param(req, limits_);
  const auto ws = store_.scan_metrics(service, from, to, limit * static_cast<std::size_t>(rollup_s));
  const std::int64_t bucket = rollup_s * 1000;
  json windows = json::array();
  for (std::size_t i = 0; i < ws.size() && windows.size() < limit;) {
    metrics::WindowMetrics agg;
    agg.start_ms = ws[i].start_ms - ws[i].start_ms % bucket;
    for (; i < ws.size() && ws[i].start_ms < agg.start_ms + bucket; ++i) {
      agg.count += ws[i].count;
      agg.server_errors += ws[i].server_errors;
      agg.client_errors += ws[i].client_errors;
      agg.max_latency_us = std::max(agg.max_latency_us, ws[i].max_latency_us);
      agg.latency_us.merge(ws[i].latency_us);
    }
    windows.push_back(window_json(agg));
  }
  return json_response(200, json{{"service", service}, {"rollup_s", rollup_s}, {"windows", std::move(windows)}});
}

Response QueryApi::alerts(const Request& req) const {
  const auto [from, to] = time_range(req, now_(), limits_.max_metrics_range_ms);
  const auto* service = param(req, "service");
  const std::size_t limit = limit_param(req, limits_);
  json out = json::array();
  for (const auto& a : store_.scan_alerts(from, to, limits_.max_limit * 10)) {
    if (service && a.service != *service) continue;
    if (out.size() >= limit) break;
    out.push_back(json::parse(a.to_json()));
  }
  return json_response(200, json{{"alerts", std::move(out)}});
}

Response QueryApi::health() const { return json_response(200, json{{"status", "ok"}}); }

Response QueryApi::ready() const {
  const int parts = status_.assigned_partitions.load();
  const bool known = status_.lag_known.load();
  const auto lag = status_.consumer_lag.load();
  const auto max_lag = status_.ready_max_lag.load();
  json body{{"assigned_partitions", parts}, {"consumer_lag", known ? json(lag) : json(nullptr)}, {"max_lag", max_lag}};
  std::string reason;
  if (parts == 0) reason = "no partitions assigned";
  else if (!known) reason = "consumer lag not known yet";
  else if (lag > max_lag) reason = "catching up";
  body["ready"] = reason.empty();
  if (!reason.empty()) body["reason"] = reason;
  return json_response(reason.empty() ? 200 : 503, body);
}

// ------------------------------------------------------------------------------- HttpServer

struct HttpServer::Impl {
  Impl(const QueryApi& a, obs::Registry& r, std::string h, int t) : api(a), registry(r), host(std::move(h)), threads(t) {}
  const QueryApi& api;
  obs::Registry& registry;
  std::string host;
  int threads;
  httplib::Server server;
  std::thread thread;
  obs::Histogram* duration = nullptr;
};

HttpServer::HttpServer(const QueryApi& api, obs::Registry& registry, std::string host, int port, int threads)
    : impl_(std::make_unique<Impl>(api, registry, std::move(host), threads)), port_(port) {}

HttpServer::~HttpServer() { stop(); }

void HttpServer::start() {
  auto& im = *impl_;
  im.duration = &im.registry.histogram("chronostream_http_request_duration_seconds", "HTTP request handling time.",
                                       {0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5});
  const int n = im.threads;
  im.server.new_task_queue = [n] { return new httplib::ThreadPool(static_cast<std::size_t>(n)); };
  im.server.set_read_timeout(5, 0);
  im.server.set_write_timeout(10, 0);
  im.server.set_payload_max_length(64 * 1024);  // the API takes no request bodies
  // A keep-alive connection holds a pool thread while it stays open, so a small pool with
  // idle keep-alive clients starves new connections (measured: p99 3.8 s with 4 threads and
  // 8 clients). Size the pool for the expected connections and close idle ones quickly.
  im.server.set_keep_alive_max_count(1000);
  im.server.set_keep_alive_timeout(1);
  // Headers and body go out as separate writes; without TCP_NODELAY, Nagle's algorithm plus
  // the client's delayed ACK adds ~40 ms to every response (measured: p50 44 ms).
  im.server.set_tcp_nodelay(true);

  auto handler = [&im](const httplib::Request& hreq, httplib::Response& hres) {
    const auto t0 = std::chrono::steady_clock::now();
    Request req;
    req.path = hreq.path;
    for (const auto& [k, v] : hreq.params) req.params[k] = v;  // last value wins for repeats
    const Response r = im.api.handle(req);
    hres.status = r.status;
    hres.set_content(r.body, r.content_type);
    static const char* known[] = {"/v1/services", "/v1/logs", "/v1/metrics", "/v1/alerts", "/v1/health", "/v1/ready", "/metrics"};
    std::string endpoint = "other";  // bounded label values: never the raw path
    for (const char* k : known)
      if (req.path == k) endpoint = k;
    im.registry.counter("chronostream_http_requests_total", "HTTP requests by endpoint and status code.",
                        {{"endpoint", endpoint}, {"code", std::to_string(r.status)}}).inc();
    im.duration->observe(std::chrono::duration<double>(std::chrono::steady_clock::now() - t0).count());
  };
  im.server.Get(R"(/.*)", handler);

  if (port_ == 0) {
    port_ = im.server.bind_to_any_port(im.host);
    if (port_ <= 0) throw std::runtime_error("http: cannot bind " + im.host);
  } else if (!im.server.bind_to_port(im.host, port_)) {
    throw std::runtime_error(fmt::format("http: cannot bind {}:{}", im.host, port_));
  }
  im.thread = std::thread([&im] { im.server.listen_after_bind(); });
}

void HttpServer::stop() {
  if (!impl_) return;
  impl_->server.stop();
  if (impl_->thread.joinable()) impl_->thread.join();
}

}  // namespace chronostream::api
