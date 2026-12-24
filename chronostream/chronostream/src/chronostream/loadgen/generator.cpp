#include "chronostream/loadgen/generator.hpp"

#include <algorithm>
#include <array>
#include <charconv>
#include <cmath>
#include <stdexcept>

#include <fmt/format.h>

namespace chronostream::loadgen {

std::string_view to_string(IncidentKind k) noexcept {
  switch (k) {
    case IncidentKind::kLatencySpike: return "latency_spike";
    case IncidentKind::kErrorSurge: return "error_surge";
    case IncidentKind::kTrafficDrop: return "traffic_drop";
  }
  return "latency_spike";
}

namespace {

bool parse_double(std::string_view s, double& out) {
  const auto* end = s.data() + s.size();
  auto [ptr, ec] = std::from_chars(s.data(), end, out);
  return ec == std::errc{} && ptr == end;
}

}  // namespace

std::optional<Incident> parse_incident(std::string_view spec, std::string* error) {
  auto fail = [&](std::string msg) -> std::optional<Incident> {
    if (error) *error = fmt::format("invalid incident '{}': {}", spec, msg);
    return std::nullopt;
  };
  std::array<std::string_view, 6> parts{};
  std::size_t n = 0;
  std::string_view rest = spec;
  while (n < parts.size()) {
    const auto pos = rest.find(':');
    parts[n++] = rest.substr(0, pos);
    if (pos == std::string_view::npos) break;
    rest.remove_prefix(pos + 1);
    if (n == parts.size()) return fail("expected service:kind:start_s:duration_s:factor[:host]");
  }
  if (n != 5 && n != 6) return fail("expected service:kind:start_s:duration_s:factor[:host]");

  Incident inc;
  inc.service = std::string(parts[0]);
  if (inc.service.empty()) return fail("service is empty");
  if (parts[1] == "latency_spike") inc.kind = IncidentKind::kLatencySpike;
  else if (parts[1] == "error_surge") inc.kind = IncidentKind::kErrorSurge;
  else if (parts[1] == "traffic_drop") inc.kind = IncidentKind::kTrafficDrop;
  else return fail("kind must be latency_spike, error_surge or traffic_drop");
  if (!parse_double(parts[2], inc.start_s) || inc.start_s < 0) return fail("start_s must be a number >= 0");
  if (!parse_double(parts[3], inc.duration_s) || inc.duration_s <= 0) return fail("duration_s must be > 0");
  if (!parse_double(parts[4], inc.factor) || inc.factor < 0) return fail("factor must be >= 0");
  if (inc.kind == IncidentKind::kTrafficDrop && inc.factor > 1) return fail("traffic_drop factor is the fraction kept, 0..1");
  if (n == 6) {
    double h = 0;
    if (!parse_double(parts[5], h) || h < 1 || h != std::floor(h) || h > 1000) return fail("host must be an integer >= 1");
    inc.host = static_cast<int>(h);
  }
  return inc;
}

std::vector<ServiceProfile> default_fleet() {
  return {
      {"checkout", 0.15, 45.0, 0.5, 0.004, 0.02, 4, {"POST /checkout", "GET /cart", "POST /cart/items"}, {}},
      {"payments", 0.10, 120.0, 0.6, 0.006, 0.01, 3, {"POST /charge", "POST /refund", "GET /payment"}, {}},
      {"search", 0.30, 25.0, 0.7, 0.002, 0.03, 6, {"GET /search", "GET /suggest"}, {}},
      {"catalog", 0.20, 15.0, 0.4, 0.001, 0.02, 4, {"GET /products", "GET /product"}, {}},
      {"auth", 0.15, 8.0, 0.3, 0.001, 0.05, 3, {"POST /login", "POST /token/refresh", "GET /me"}, {}},
      {"inventory", 0.10, 30.0, 0.5, 0.003, 0.01, 2, {"GET /stock", "POST /reserve"}, {}},
  };
}

std::vector<ServiceProfile> dependency_fleet() {
  auto fleet = default_fleet();
  for (auto& s : fleet) {
    if (s.name == "checkout") s.calls = {{"payments", 0.6}, {"inventory", 0.5}, {"auth", 0.3}};
    if (s.name == "search") s.calls = {{"catalog", 0.8}, {"auth", 0.2}};
    if (s.name == "payments") s.calls = {{"payments-db", 0.9}};
    if (s.name == "inventory") s.calls = {{"payments-db", 0.7}};
    if (s.name == "catalog") s.calls = {{"cache", 0.8}};
    if (s.name == "auth") s.calls = {{"cache", 0.5}};
  }
  // Appended with weight 0: never picked as a request's own service, so they emit no logs,
  // and the services above keep their indexes (and the main random stream its sequence).
  fleet.push_back({"payments-db", 0.0, 4.0, 0.4, 0.0005, 0.0, 2, {"query"}, {}});
  fleet.push_back({"cache", 0.0, 1.0, 0.3, 0.0002, 0.0, 3, {"get"}, {}});
  return fleet;
}

Generator::Generator(std::vector<ServiceProfile> fleet, std::vector<Incident> incidents, double rate_per_sec,
                     std::uint64_t seed, std::int64_t start_ms, CascadeModel cascade)
    : fleet_(std::move(fleet)),
      incidents_(std::move(incidents)),
      cascade_(cascade),
      rate_(rate_per_sec),
      start_ms_(start_ms),
      rng_(seed),
      call_rng_(seed ^ 0x9e3779b97f4a7c15ULL) {
  if (fleet_.empty()) throw std::invalid_argument("fleet must not be empty");
  if (!(rate_ > 0)) throw std::invalid_argument("rate must be > 0");
  std::vector<double> weights;
  weights.reserve(fleet_.size());
  for (const auto& s : fleet_) {
    if (s.routes.empty() || s.hosts < 1) throw std::invalid_argument("service needs routes and hosts");
    weights.push_back(s.weight);
  }
  if (std::all_of(weights.begin(), weights.end(), [](double w) { return w <= 0; }))
    throw std::invalid_argument("at least one service needs a positive weight");
  pick_service_ = std::discrete_distribution<std::size_t>(weights.begin(), weights.end());
  auto index_of = [&](const std::string& name) -> std::size_t {
    for (std::size_t i = 0; i < fleet_.size(); ++i)
      if (fleet_[i].name == name) return i;
    throw std::invalid_argument(fmt::format("unknown service '{}'", name));
  };
  for (const auto& inc : incidents_) {
    const auto& svc = fleet_[index_of(inc.service)];
    if (inc.host > svc.hosts) {
      throw std::invalid_argument(fmt::format("incident host {} but {} has {} hosts", inc.host, svc.name, svc.hosts));
    }
  }
  calls_.resize(fleet_.size());
  for (std::size_t i = 0; i < fleet_.size(); ++i) {
    for (const auto& c : fleet_[i].calls) {
      if (c.service == fleet_[i].name) throw std::invalid_argument("a service cannot call itself");
      if (!(c.probability > 0 && c.probability <= 1)) throw std::invalid_argument("call probability must be in (0, 1]");
      calls_[i].push_back({index_of(c.service), c.probability});
    }
  }
}

const Incident* Generator::incident_for(std::size_t service, IncidentKind kind, double t_s, int host) const noexcept {
  for (const auto& inc : incidents_) {
    if (inc.kind == kind && inc.service == fleet_[service].name && inc.active_at(t_s) && inc.affects_host(host)) return &inc;
  }
  return nullptr;
}

// A request from a caller to `service`: random host, own latency and errors (with any active
// incident on that host), plus its own calls. Uses call_rng_ only.
Generator::Outcome Generator::call(std::size_t service, double t_s, int depth) {
  const ServiceProfile& svc = fleet_[service];
  const int host = 1 + static_cast<int>(call_rng_() % static_cast<std::uint64_t>(svc.hosts));
  double median = svc.latency_median_ms;
  if (const auto* spike = incident_for(service, IncidentKind::kLatencySpike, t_s, host)) median *= spike->factor;
  double error_rate = svc.error_rate;
  if (const auto* surge = incident_for(service, IncidentKind::kErrorSurge, t_s, host))
    error_rate = std::min(1.0, error_rate * surge->factor);
  Outcome out;
  out.host = host;
  out.latency_ms = median * std::exp(svc.latency_sigma * call_normal_(call_rng_));
  out.failed = call_uniform_(call_rng_) < error_rate;
  if (depth < cascade_.max_depth) {
    for (const auto& c : calls_[service]) {
      if (call_uniform_(call_rng_) >= c.probability) continue;
      const Outcome sub = call(c.service, t_s, depth + 1);
      const bool timeout = sub.latency_ms > cascade_.timeout_ms;
      out.latency_ms += timeout ? cascade_.timeout_ms : sub.latency_ms;
      if ((timeout || sub.failed) && call_uniform_(call_rng_) < cascade_.propagate_prob) out.failed = true;
    }
  }
  return out;
}

LogEvent Generator::next() {
  for (;;) {
    const double t_s = static_cast<double>(slot_++) / rate_;
    const std::size_t idx = pick_service_(rng_);
    const ServiceProfile& svc = fleet_[idx];

    // Always draw the same random numbers per slot, so a skipped slot doesn't shift
    // the sequence for other services. This keeps runs comparable with and without incidents.
    const double u_keep = uniform_(rng_);
    const double z = normal_(rng_);
    const double u_outcome = uniform_(rng_);
    const double u_pick = uniform_(rng_);
    const std::uint64_t trace = rng_();

    const int host = 1 + static_cast<int>(trace % static_cast<std::uint64_t>(svc.hosts));
    if (const auto* drop = incident_for(idx, IncidentKind::kTrafficDrop, t_s, host); drop && u_keep >= drop->factor) continue;

    double median = svc.latency_median_ms;
    if (const auto* spike = incident_for(idx, IncidentKind::kLatencySpike, t_s, host)) median *= spike->factor;
    double error_rate = svc.error_rate;
    if (const auto* surge = incident_for(idx, IncidentKind::kErrorSurge, t_s, host))
      error_rate = std::min(1.0, error_rate * surge->factor);

    LogEvent e;
    // Truncate to the millisecond, as a real clock would report it.
    e.ts_ms = start_ms_ + static_cast<std::int64_t>(std::floor(t_s * 1000.0));
    last_t_s_ = t_s;
    e.service = svc.name;
    e.host = fmt::format("{}-{}", svc.name, host);
    e.route = svc.routes[static_cast<std::size_t>(u_pick * static_cast<double>(svc.routes.size())) % svc.routes.size()];
    e.trace_id = fmt::format("{:016x}", trace);

    double latency_ms = median * std::exp(svc.latency_sigma * z);

    // Dependencies (only when this service has calls): their latency adds to this request;
    // a call over the timeout fails with a 504; failed calls fail this request with
    // probability propagate_prob. Uses call_rng_, so the draws above are unchanged.
    std::string dep_failure, slow_call;
    bool dep_timeout = false;
    for (const auto& c : calls_[idx]) {
      if (call_uniform_(call_rng_) >= c.probability) continue;
      const Outcome sub = call(c.service, t_s, 1);
      const bool timeout = sub.latency_ms > cascade_.timeout_ms;
      latency_ms += timeout ? cascade_.timeout_ms : sub.latency_ms;
      // Log lines name the callee instance ("payments-db-2"), as real connection and
      // slow-query logs carry the address: otherwise a fault on one instance of a silent
      // component would be impossible for anyone to locate.
      const std::string callee = fmt::format("{}-{}", fleet_[c.service].name, sub.host);
      if ((timeout || sub.failed) && dep_failure.empty() && call_uniform_(call_rng_) < cascade_.propagate_prob) {
        dep_failure = callee;
        dep_timeout = timeout;
      }
      // Services log unusually slow dependency calls (a common practice): without this, a
      // dependency slowdown below the timeout would leave no evidence in any log line.
      if (!timeout && slow_call.empty() && sub.latency_ms > cascade_.slow_call_factor * fleet_[c.service].latency_median_ms &&
          sub.latency_ms > 20.0) {
        slow_call = fmt::format("slow call to {} ({:.0f} ms)", callee, sub.latency_ms);
      }
    }
    e.latency_us = static_cast<std::uint32_t>(std::clamp(latency_ms * 1000.0, 50.0, 600'000'000.0));

    if (!dep_failure.empty()) {
      // What a real service logs when a dependency fails it.
      e.status = dep_timeout ? 504 : 502;
      e.level = Level::kError;
      e.message = fmt::format("{} calling {}", dep_timeout ? "upstream timeout" : "upstream error", dep_failure);
    } else if (u_outcome < error_rate) {
      static constexpr std::array<std::pair<std::uint16_t, const char*>, 4> kErrors{{
          {500, "internal error"}, {502, "bad gateway"}, {503, "upstream unavailable"}, {504, "upstream timeout"}}};
      const auto& [status, msg] = kErrors[static_cast<std::size_t>(u_pick * 4.0) % 4];
      e.status = status;
      e.level = Level::kError;
      e.message = msg;
    } else if (u_outcome < error_rate + svc.client_error_rate) {
      static constexpr std::array<std::pair<std::uint16_t, const char*>, 4> kClient{{
          {400, "bad request"}, {401, "unauthorized"}, {404, "not found"}, {429, "rate limited"}}};
      const auto& [status, msg] = kClient[static_cast<std::size_t>(u_pick * 4.0) % 4];
      e.status = status;
      e.level = Level::kWarn;
      e.message = msg;
    } else {
      e.status = 200;
      e.level = slow_call.empty() ? Level::kInfo : Level::kWarn;
      e.message = slow_call.empty() ? "ok" : slow_call;
    }
    return e;
  }
}

}  // namespace chronostream::loadgen
