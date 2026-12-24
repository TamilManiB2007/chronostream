#include "chronostream/metrics/detector.hpp"

#include <algorithm>
#include <cmath>
#include <cstring>
#include <ctime>
#include <stdexcept>

#include <fmt/format.h>
#include <nlohmann/json.hpp>

#include "chronostream/storage/value_codec.hpp"

namespace chronostream::metrics {

using storage::get_varint;
using storage::put_varint;

const char* to_string(Signal s) {
  switch (s) {
    case Signal::kLatency: return "latency";
    case Signal::kErrors: return "errors";
    case Signal::kTraffic: return "traffic";
  }
  return "latency";
}

namespace {

std::optional<Signal> parse_signal(std::string_view s) {
  if (s == "latency") return Signal::kLatency;
  if (s == "errors") return Signal::kErrors;
  if (s == "traffic") return Signal::kTraffic;
  return std::nullopt;
}

std::string iso_utc(std::int64_t ms) {
  const auto secs = static_cast<std::time_t>(ms / 1000);
  std::tm tm{};
  gmtime_r(&secs, &tm);
  return fmt::format("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z", tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday, tm.tm_hour,
                     tm.tm_min, tm.tm_sec);
}

void put_double(std::string& out, double v) {
  std::uint64_t bits = 0;
  std::memcpy(&bits, &v, sizeof bits);
  put_varint(out, bits);
}
bool get_double(std::string_view& in, double& v) {
  std::uint64_t bits = 0;
  if (!get_varint(in, bits)) return false;
  std::memcpy(&v, &bits, sizeof v);
  return std::isfinite(v);
}
std::uint64_t zz(std::int64_t v) { return (static_cast<std::uint64_t>(v) << 1) ^ static_cast<std::uint64_t>(v >> 63); }
std::int64_t unzz(std::uint64_t v) { return static_cast<std::int64_t>(v >> 1) ^ -static_cast<std::int64_t>(v & 1); }

std::string unit_value(Signal s, double v) {
  switch (s) {
    case Signal::kLatency: return fmt::format("{:.1f} ms", v);
    case Signal::kErrors: return fmt::format("{:.2f}%", 100 * v);
    case Signal::kTraffic: return fmt::format("{:.0f} req/s", v);
  }
  return {};
}

}  // namespace

// ------------------------------------------------------------------------------------ Alert

std::string Alert::id() const { return fmt::format("{}/{}/{}", service, to_string(signal), onset_ms); }

std::string Alert::explanation() const {
  const char* what = signal == Signal::kLatency ? "p99 latency" : signal == Signal::kErrors ? "server error rate"
                                                                                          : "request rate";
  if (state == State::kResolved) {
    return fmt::format("RESOLVED {} {}: back to normal at {} after {} s; peak {} vs baseline {}", service, what,
                       iso_utc(decided_ms), windows, unit_value(signal, peak), unit_value(signal, baseline));
  }
  std::string s = "FIRING ";
  if (signal == Signal::kTraffic) {
    s += fmt::format("{} {} dropped to {} vs baseline {} ({:.0f}% of normal, z={:.1f}) since {}", service, what,
                    unit_value(signal, observed), unit_value(signal, baseline),
                    baseline > 0 ? 100.0 * observed / baseline : 0.0, z, iso_utc(onset_ms));
  } else {
    s += fmt::format("{} {} {} vs baseline {} ({:.1f}x, z={:.1f}) since {}", service, what, unit_value(signal, observed),
                    unit_value(signal, baseline), baseline > 0 ? observed / baseline : 0.0, z, iso_utc(onset_ms));
    if (signal == Signal::kErrors) s += fmt::format("; {} of {} requests failed", errors, requests);
  }
  if (!evidence.empty()) {
    const auto& x = evidence.front();
    s += fmt::format("; e.g. {} {} {:.1f} ms on {} trace {}", x.status, x.route, x.latency_us / 1000.0, x.host,
                     x.trace_id);
  }
  return s;
}

std::string Alert::to_json() const {
  nlohmann::ordered_json j;
  j["id"] = id();
  j["state"] = state == State::kFiring ? "firing" : "resolved";
  j["service"] = service;
  j["signal"] = to_string(signal);
  j["onset_ms"] = onset_ms;
  j["decided_ms"] = decided_ms;
  j["windows"] = windows;
  j["observed"] = observed;
  j["baseline"] = baseline;
  j["z"] = z;
  j["peak"] = peak;
  j["requests"] = requests;
  j["errors"] = errors;
  j["explanation"] = explanation();
  auto& ev = j["evidence"] = nlohmann::ordered_json::array();
  for (const auto& x : evidence) {
    ev.push_back({{"ts_ms", x.ts_ms}, {"latency_us", x.latency_us}, {"status", x.status}, {"host", x.host},
                  {"route", x.route}, {"trace_id", x.trace_id}, {"message", x.message}});
  }
  return j.dump();
}

std::optional<Alert> Alert::from_json(std::string_view text) {
  try {
    const auto j = nlohmann::json::parse(text);
    Alert a;
    a.service = j.at("service").get<std::string>();
    const auto sig = parse_signal(j.at("signal").get<std::string>());
    if (!sig) return std::nullopt;
    a.signal = *sig;
    const auto st = j.at("state").get<std::string>();
    if (st != "firing" && st != "resolved") return std::nullopt;
    a.state = st == "firing" ? State::kFiring : State::kResolved;
    a.onset_ms = j.at("onset_ms").get<std::int64_t>();
    a.decided_ms = j.at("decided_ms").get<std::int64_t>();
    a.windows = j.at("windows").get<std::uint64_t>();
    a.observed = j.at("observed").get<double>();
    a.baseline = j.at("baseline").get<double>();
    a.z = j.at("z").get<double>();
    a.peak = j.at("peak").get<double>();
    a.requests = j.at("requests").get<std::uint64_t>();
    a.errors = j.at("errors").get<std::uint64_t>();
    for (const auto& x : j.at("evidence")) {
      a.evidence.push_back({x.at("ts_ms").get<std::int64_t>(), x.at("latency_us").get<std::uint32_t>(),
                            x.at("status").get<std::uint16_t>(), x.at("host").get<std::string>(),
                            x.at("route").get<std::string>(), x.at("trace_id").get<std::string>(),
                            x.at("message").get<std::string>()});
    }
    return a;
  } catch (const std::exception&) {
    return std::nullopt;
  }
}

// --------------------------------------------------------------------------------- Detector

void Detector::Ewma::update(double x, double a) {
  // Bias correction: the first ~1/a samples use equal weights (step 1/n, an exact running
  // mean and variance), so the baseline is right from the start instead of converging slowly
  // from its first sample. After that it is an ordinary EWMA.
  ++n;
  const double step = std::max(a, 1.0 / static_cast<double>(n));
  const double d = x - mean;
  mean += step * d;
  var = (1 - step) * (var + step * d * d);
}

Detector::Detector(DetectorOptions opts) : opts_(opts) {
  if (opts_.baseline_windows < 1 || opts_.warmup_windows < 1 || opts_.confirm_windows < 1 ||
      opts_.resolve_windows < 1 || opts_.z <= 0 || opts_.severe_z < opts_.z) {
    throw std::invalid_argument("invalid DetectorOptions");
  }
  a_ = 2.0 / (opts_.baseline_windows + 1.0);
}

Detector::Verdict Detector::judge(Signal s, const SignalState& st, const WindowMetrics& w) const {
  Verdict v;
  const bool warm = st.base.n >= static_cast<std::uint64_t>(opts_.warmup_windows);
  switch (s) {
    case Signal::kLatency: {
      if (w.count < opts_.latency_min_samples) return v;  // p99 of a handful of requests is noise
      const double p99_ms = w.latency_us.quantile(0.99) / 1000.0;
      v.evaluated = true;
      v.x = std::log(std::max(p99_ms, 1e-3));
      v.observed = p99_ms;
      v.baseline = std::exp(st.base.mean);
      if (!warm) return v;
      v.z = (v.x - st.base.mean) / std::max(std::sqrt(st.base.var), opts_.latency_log_std_floor);
      v.anomalous = v.z >= opts_.z && p99_ms >= opts_.latency_ratio * v.baseline;
      return v;
    }
    case Signal::kErrors: {
      if (w.count == 0) return v;
      const double rate = w.error_rate();
      v.evaluated = true;
      v.x = rate;
      v.observed = rate;
      const double p = std::clamp(st.base.mean, opts_.error_rate_floor, 0.5);
      v.baseline = st.base.mean;
      if (!warm) return v;
      const double n = static_cast<double>(w.count);
      v.z = (static_cast<double>(w.server_errors) - n * p) / std::sqrt(n * p * (1 - p));
      v.anomalous = v.z >= opts_.z && rate >= opts_.error_ratio * p && w.server_errors >= opts_.error_min_count;
      return v;
    }
    case Signal::kTraffic: {
      const double c = static_cast<double>(w.count);
      v.evaluated = true;
      v.x = c;
      v.observed = c;
      v.baseline = st.base.mean;
      if (!warm) return v;
      const double m = st.base.mean;
      const double std = std::max({std::sqrt(st.base.var), std::sqrt(std::max(m, 1.0)), opts_.traffic_rel_std_floor * m});
      v.z = (m - c) / std;  // positive when traffic is below normal
      v.anomalous = v.z >= opts_.z && c <= opts_.traffic_drop_ratio * m;
      return v;
    }
  }
  return v;
}

void Detector::step(const std::string& service, Signal s, SignalState& st, const WindowMetrics& w,
                    std::vector<Alert>& out) {
  const Verdict v = judge(s, st, w);
  if (!v.evaluated) return;
  const std::int64_t window_end = w.start_ms + 1000;

  auto make = [&](Alert::State state) {
    Alert a;
    a.service = service;
    a.signal = s;
    a.state = state;
    a.onset_ms = st.alert_onset_ms;
    a.decided_ms = window_end;
    a.windows = st.alert_windows;
    a.observed = v.observed;
    a.baseline = st.alert_baseline;
    a.z = v.z;
    a.peak = st.peak;
    a.requests = w.count;
    a.errors = w.server_errors;
    if (state == Alert::State::kFiring) {
      if (s == Signal::kLatency) a.evidence = w.slowest;
      if (s == Signal::kErrors) a.evidence = w.errors;
    }
    return a;
  };
  auto worse = [&](double x, double peak) { return s == Signal::kTraffic ? x < peak : x > peak; };

  if (v.anomalous) {
    if (st.anomalous_run == 0) st.run_onset_ms = w.start_ms;
    ++st.anomalous_run;
    st.normal_run = 0;
    if (st.firing) {
      ++st.alert_windows;
      if (worse(v.observed, st.peak)) st.peak = v.observed;
    } else if (st.anomalous_run >= opts_.confirm_windows || v.z >= opts_.severe_z) {
      st.firing = true;
      st.alert_onset_ms = st.run_onset_ms;
      st.alert_windows = static_cast<std::uint64_t>(st.anomalous_run);
      st.peak = v.observed;
      st.alert_baseline = v.baseline;
      out.push_back(make(Alert::State::kFiring));
    }
    return;  // the baseline is frozen while anything looks wrong
  }

  st.anomalous_run = 0;
  if (st.firing) {
    if (++st.normal_run >= opts_.resolve_windows) {
      out.push_back(make(Alert::State::kResolved));
      st.firing = false;
      st.normal_run = 0;
    }
    return;  // still frozen until resolved
  }
  st.base.update(v.x, a_);
}

void Detector::observe(const WindowMetrics& w, std::vector<Alert>& out) {
  auto it = services_.find(w.service);
  if (it == services_.end()) {
    // A service's first window almost always covers only part of a second (it started
    // mid-window); learning from it would distort the baseline. Skip it.
    services_.emplace(w.service, ServiceState{});
    return;
  }
  for (std::size_t i = 0; i < kSignals; ++i) step(w.service, static_cast<Signal>(i), it->second.sig[i], w, out);
}

Detector::SignalView Detector::view(const std::string& service, Signal s) const {
  SignalView out;
  auto it = services_.find(service);
  if (it == services_.end()) return out;
  const auto& st = it->second.sig[static_cast<std::size_t>(s)];
  out.firing = st.firing;
  out.history = st.base.n;
  out.baseline = s == Signal::kLatency ? std::exp(st.base.mean) : st.base.mean;
  return out;
}

// State encoding v1: [1] then per signal:
//   [n][mean][var][firing][anomalous_run][normal_run][run_onset][alert_onset][alert_windows][peak][alert_baseline]
std::string Detector::snapshot(const std::string& service) const {
  auto it = services_.find(service);
  if (it == services_.end()) return {};
  std::string out;
  put_varint(out, 1);
  for (const auto& st : it->second.sig) {
    put_varint(out, st.base.n);
    put_double(out, st.base.mean);
    put_double(out, st.base.var);
    put_varint(out, st.firing ? 1 : 0);
    put_varint(out, static_cast<std::uint64_t>(st.anomalous_run));
    put_varint(out, static_cast<std::uint64_t>(st.normal_run));
    put_varint(out, zz(st.run_onset_ms));
    put_varint(out, zz(st.alert_onset_ms));
    put_varint(out, st.alert_windows);
    put_double(out, st.peak);
    put_double(out, st.alert_baseline);
  }
  return out;
}

bool Detector::restore(const std::string& service, std::string_view in) {
  std::uint64_t version = 0;
  if (!get_varint(in, version) || version != 1) return false;
  ServiceState ss;
  for (auto& st : ss.sig) {
    std::uint64_t firing = 0, arun = 0, nrun = 0, ro = 0, ao = 0;
    if (!get_varint(in, st.base.n) || !get_double(in, st.base.mean) || !get_double(in, st.base.var) ||
        !get_varint(in, firing) || firing > 1 || !get_varint(in, arun) || arun > 1'000'000'000 ||
        !get_varint(in, nrun) || nrun > 1'000'000'000 || !get_varint(in, ro) || !get_varint(in, ao) ||
        !get_varint(in, st.alert_windows) || !get_double(in, st.peak) || !get_double(in, st.alert_baseline)) {
      return false;
    }
    st.firing = firing == 1;
    st.anomalous_run = static_cast<int>(arun);
    st.normal_run = static_cast<int>(nrun);
    st.run_onset_ms = unzz(ro);
    st.alert_onset_ms = unzz(ao);
  }
  if (!in.empty()) return false;
  services_[service] = ss;
  return true;
}

void Detector::drop(const std::string& service) {
  if (auto it = services_.find(service); it != services_.end()) services_.erase(it);
}

}  // namespace chronostream::metrics
