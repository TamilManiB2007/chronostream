#pragma once

#include <cstdint>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <vector>

#include "chronostream/event.hpp"

namespace chronostream::loadgen {

// A synchronous call from one service to another, made by a fraction of its requests.
struct Call {
  std::string service;
  double probability = 1.0;
};

// Steady-state behaviour of one simulated service.
struct ServiceProfile {
  std::string name;
  double weight = 1.0;              // share of total traffic
  double latency_median_ms = 20.0;  // log-normal latency: median ...
  double latency_sigma = 0.5;       // ... and spread (sigma of the underlying normal)
  double error_rate = 0.002;        // probability a request fails with 5xx
  double client_error_rate = 0.02;  // probability of a 4xx
  int hosts = 4;
  std::vector<std::string> routes;
  std::vector<Call> calls;  // dependencies; empty = a leaf service
};

// How failures travel along calls (used only when some service has calls).
struct CascadeModel {
  double timeout_ms = 1500.0;    // a call slower than this fails and the caller returns 504
  double slow_call_factor = 5.0; // a call slower than this x the callee's median is logged by the caller
  double propagate_prob = 0.7;   // a failed call fails the caller (else retried/handled)
  int max_depth = 3;             // nested calls deeper than this are not simulated
};

enum class IncidentKind : std::uint8_t { kLatencySpike, kErrorSurge, kTrafficDrop };
std::string_view to_string(IncidentKind k) noexcept;

// A scheduled anomaly. Times are seconds since the start of the run (event time).
struct Incident {
  std::string service;
  IncidentKind kind = IncidentKind::kLatencySpike;
  double start_s = 0;
  double duration_s = 0;
  // latency_spike: median latency multiplier; error_surge: error-rate multiplier;
  // traffic_drop: fraction of traffic kept (e.g. 0.05 keeps 5%).
  double factor = 1;
  // 0: the whole service. k >= 1: only host k ("<service>-<k>"), e.g. one bad machine.
  int host = 0;

  bool active_at(double t_s) const noexcept { return t_s >= start_s && t_s < start_s + duration_s; }
  bool affects_host(int h) const noexcept { return host == 0 || host == h; }
};

// Parses "service:kind:start_s:duration_s:factor[:host]", e.g. "payments:latency_spike:30:20:8"
// or "payments:latency_spike:30:20:8:3" (host payments-3 only).
std::optional<Incident> parse_incident(std::string_view spec, std::string* error = nullptr);

// The default fleet of six services used by the load generator and tests. No calls.
std::vector<ServiceProfile> default_fleet();

// The same six services with a dependency graph (ChronoSleuth S1), plus two shared
// infrastructure components that produce no logs of their own (weight 0):
//   checkout  -> payments (60%), inventory (50%), auth (30%)
//   search    -> catalog (80%), auth (20%)
//   payments  -> payments-db (90%);  inventory -> payments-db (70%)
//   catalog   -> cache (80%);        auth      -> cache (50%)
// Faults in a callee show up as symptoms in its callers; a fault in payments-db or cache is
// visible ONLY through its callers (a "silent" root cause, like a shared database).
std::vector<ServiceProfile> dependency_fleet();

// Deterministic event source: the same profiles, incidents, rate, seed and start time
// always produce exactly the same sequence of events.
//
// Time advances in fixed slots of 1/rate seconds. Each slot picks a service by weight
// and produces one event, except when that service is in a traffic drop, in which case
// the slot may stay empty. So a traffic drop lowers the real rate, as it would in production.
class Generator {
 public:
  Generator(std::vector<ServiceProfile> fleet, std::vector<Incident> incidents, double rate_per_sec,
            std::uint64_t seed, std::int64_t start_ms, CascadeModel cascade = {});

  // Next event in event-time order.
  LogEvent next();

  // Event time of the most recently generated event, in seconds since start.
  double elapsed_s() const noexcept { return last_t_s_; }
  std::int64_t start_ms() const noexcept { return start_ms_; }

 private:
  const Incident* incident_for(std::size_t service, IncidentKind kind, double t_s, int host) const noexcept;

  // Outcome of serving one request at a service (own work plus its calls).
  struct Outcome {
    double latency_ms = 0;
    bool failed = false;          // server error
    bool timed_out_call = false;  // failed because a call exceeded the timeout
    std::string failed_dependency;
    int host = 0;  // which instance of the callee served the call
  };
  Outcome call(std::size_t service, double t_s, int depth);  // a downstream call (random host)

  struct ResolvedCall {
    std::size_t service;
    double probability;
  };

  std::vector<ServiceProfile> fleet_;
  std::vector<Incident> incidents_;
  std::vector<std::vector<ResolvedCall>> calls_;  // per service index
  CascadeModel cascade_;
  double rate_;
  std::int64_t start_ms_;
  std::uint64_t slot_ = 0;  // next slot to generate; slot k happens at k / rate seconds
  double last_t_s_ = 0;
  std::mt19937_64 rng_;
  std::discrete_distribution<std::size_t> pick_service_;
  std::normal_distribution<double> normal_{0.0, 1.0};
  std::uniform_real_distribution<double> uniform_{0.0, 1.0};
  // Separate stream for simulated calls, so enabling dependencies leaves the main event
  // stream (services, traces, hosts) exactly as it was. It needs its own distribution
  // objects too: std::normal_distribution caches its second value, so sharing one between
  // two engines leaks state from one stream into the other (caught by a test).
  std::mt19937_64 call_rng_;
  std::normal_distribution<double> call_normal_{0.0, 1.0};
  std::uniform_real_distribution<double> call_uniform_{0.0, 1.0};
};

}  // namespace chronostream::loadgen
