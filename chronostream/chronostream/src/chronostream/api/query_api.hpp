#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <thread>

#include "chronostream/obs/registry.hpp"
#include "chronostream/storage/log_store.hpp"

namespace chronostream::api {

// Live facts the ingest thread publishes for readiness; atomics only, never a lock.
struct NodeStatus {
  std::atomic<int> assigned_partitions{0};
  std::atomic<bool> lag_known{false};
  std::atomic<std::int64_t> consumer_lag{0};
  std::atomic<std::int64_t> ready_max_lag{100'000};  // ~2 s of traffic at 50k/s
};

struct Request {
  std::string path;
  std::map<std::string, std::string> params;
};

struct Response {
  int status = 200;
  std::string content_type = "application/json";
  std::string body;
};

struct ApiLimits {
  std::size_t default_limit = 1'000;
  std::size_t max_limit = 10'000;
  std::int64_t max_log_range_ms = 24LL * 3600 * 1000;       // one request reads at most a day of logs
  std::int64_t max_metrics_range_ms = 31LL * 86400 * 1000;  // and at most a month of windows
};

// The HTTP API as a pure function of (request, store, status): testable without sockets.
// Endpoints and formats: docs/api.md.
class QueryApi {
 public:
  using NowFn = std::function<std::int64_t()>;  // epoch ms, for `last=` ranges
  QueryApi(const storage::LogStore& store, const NodeStatus& status, const obs::Registry& registry, NowFn now,
           ApiLimits limits = {});

  Response handle(const Request& req) const;

 private:
  Response services() const;
  Response logs(const Request& req) const;
  Response metrics(const Request& req) const;
  Response alerts(const Request& req) const;
  Response health() const;
  Response ready() const;

  const storage::LogStore& store_;
  const NodeStatus& status_;
  const obs::Registry& registry_;
  NowFn now_;
  ApiLimits limits_;
};

// Serves a QueryApi over HTTP on a small thread pool, separate from the ingest thread.
// Records chronostream_http_requests_total{endpoint,code} and request durations.
class HttpServer {
 public:
  HttpServer(const QueryApi& api, obs::Registry& registry, std::string host, int port, int threads = 16);
  ~HttpServer();
  HttpServer(const HttpServer&) = delete;
  HttpServer& operator=(const HttpServer&) = delete;

  void start();  // throws std::runtime_error if the port cannot be bound
  void stop();
  int port() const noexcept { return port_; }  // the bound port (useful with port 0)

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
  int port_;
};

}  // namespace chronostream::api
