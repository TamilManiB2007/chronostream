#include "chronostream/replay/replay.hpp"

#include "chronostream/storage/value_codec.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <exception>
#include <thread>
#include <charconv>
#include <limits>
#include <stdexcept>

#include <fmt/format.h>

namespace chronostream::replay {

namespace {
std::optional<std::uint64_t> parse_hex16(std::string_view s) {
  if (s.size() != 16) return std::nullopt;
  std::uint64_t v = 0;
  for (char c : s) {
    v <<= 4;
    if (c >= '0' && c <= '9') v |= static_cast<std::uint64_t>(c - '0');
    else if (c >= 'a' && c <= 'f') v |= static_cast<std::uint64_t>(c - 'a' + 10);
    else return std::nullopt;  // uppercase or other: keep as a string so it round-trips exactly
  }
  return v;
}
}  // namespace

std::uint32_t Recording::intern(std::string_view s) {
  if (auto it = ids_.find(s); it != ids_.end()) return it->second;  // no allocation on a hit
  const auto id = static_cast<std::uint32_t>(strings_.size());
  strings_.emplace_back(s);
  ids_.emplace(std::string(s), id);
  return id;
}

Recording Recording::load(const storage::LogStore& store, std::int64_t from_ms, std::int64_t to_ms, unsigned threads) {
  if (threads == 0) threads = std::max(1u, std::thread::hardware_concurrency());
  // Work items: each service's time extent cut into slices, so one big service does not
  // leave the other threads idle (measured: alphabetical per-service scheduling left the
  // largest service, 30% of the data, running alone at the end).
  struct Task {
    std::string service;
    std::int64_t from, to;
  };
  std::vector<Task> tasks;
  for (const auto& svc : store.services()) {
    const auto ext = store.time_extent(svc);
    if (!ext) continue;
    const std::int64_t lo = std::max(from_ms, ext->first), hi = std::min(to_ms, ext->second + 1);
    if (hi <= lo) continue;
    const std::int64_t slices = 4 * static_cast<std::int64_t>(threads);
    const std::int64_t step = std::max<std::int64_t>(1000, (hi - lo + slices - 1) / slices);
    for (std::int64_t t = lo; t < hi; t += step) tasks.push_back({svc, t, std::min(hi, t + step)});
  }

  // Each worker loads whole services into its own Recording (own string table, no locks).
  std::vector<Recording> parts(threads);
  std::atomic<std::size_t> next{0};
  std::vector<std::exception_ptr> errors(threads);
  auto work = [&](unsigned w) {
    try {
      Recording& r = parts[w];
      storage::ValueView v;
      for (std::size_t i; (i = next.fetch_add(1)) < tasks.size();) {
        const std::uint32_t service = r.intern(tasks[i].service);
        store.for_each_raw(tasks[i].service, tasks[i].from, tasks[i].to, [&](const storage::LogKeyParts& k, std::string_view value) {
          if (!storage::decode_value_view(value, v)) throw std::runtime_error("corrupt log value");
          Compact c{};
          c.ts_ms = k.ts_ms;
          c.offset = k.offset;
          c.latency_us = v.latency_us;
          c.status = v.status;
          c.level = static_cast<std::uint8_t>(v.level);
          c.service = service;
          c.host = r.intern(v.host);
          c.route = r.intern(v.route);
          c.message = r.intern(v.message);
          if (auto hex = parse_hex16(v.trace_id)) {
            c.trace_is_hex = 1;
            c.trace = *hex;
          } else {
            c.trace = r.intern(v.trace_id);
          }
          r.partitions_[k.partition].push_back(c);
          return true;
        });
      }
    } catch (...) {
      errors[w] = std::current_exception();
    }
  };
  const auto t_scan = std::chrono::steady_clock::now();
  std::vector<std::thread> pool;
  for (unsigned w = 1; w < threads; ++w) pool.emplace_back(work, w);
  work(0);
  for (auto& t : pool) t.join();
  for (auto& e : errors)
    if (e) std::rethrow_exception(e);
  const auto t_merge = std::chrono::steady_clock::now();

  // Merge: remap each worker's string ids into one table, then restore offset order.
  Recording out;
  out.min_ts_ = std::numeric_limits<std::int64_t>::max();
  out.max_ts_ = std::numeric_limits<std::int64_t>::min();
  for (auto& r : parts) {
    std::vector<std::uint32_t> remap(r.strings_.size());
    for (std::size_t i = 0; i < r.strings_.size(); ++i) remap[i] = out.intern(r.strings_[i]);
    for (auto& [p, vec] : r.partitions_) {
      auto& dst = out.partitions_[p];
      dst.reserve(dst.size() + vec.size());
      for (auto c : vec) {
        c.service = remap[c.service];
        c.host = remap[c.host];
        c.route = remap[c.route];
        c.message = remap[c.message];
        if (!c.trace_is_hex) c.trace = remap[static_cast<std::size_t>(c.trace)];
        out.min_ts_ = std::min(out.min_ts_, c.ts_ms);
        out.max_ts_ = std::max(out.max_ts_, c.ts_ms);
        dst.push_back(c);
      }
      std::vector<Compact>().swap(vec);
    }
  }
  const auto t_sort = std::chrono::steady_clock::now();
  std::vector<std::thread> sorters;
  for (auto& [p, vec] : out.partitions_) {
    sorters.emplace_back([&v = vec] {
      std::sort(v.begin(), v.end(), [](const Compact& a, const Compact& b) { return a.offset < b.offset; });
    });
  }
  for (auto& t : sorters) t.join();
  if (std::getenv("CHRONO_REPLAY_PROFILE")) {
    const auto t_end = std::chrono::steady_clock::now();
    auto d = [](auto a, auto b) { return std::chrono::duration<double>(b - a).count(); };
    std::fprintf(stderr, "load phases: scan %.2f s, merge %.2f s, sort %.2f s\n", d(t_scan, t_merge), d(t_merge, t_sort),
                 d(t_sort, t_end));
  }
  if (out.partitions_.empty()) out.min_ts_ = out.max_ts_ = 0;
  return out;
}

std::size_t Recording::events() const noexcept {
  std::size_t n = 0;
  for (const auto& [p, v] : partitions_) n += v.size();
  return n;
}

void Recording::expand(const Compact& c, LogEvent& e) const {
  e.ts_ms = c.ts_ms;
  e.latency_us = c.latency_us;
  e.status = c.status;
  e.level = static_cast<Level>(c.level);
  e.service = strings_[c.service];
  e.host = strings_[c.host];
  e.route = strings_[c.route];
  e.message = strings_[c.message];
  if (c.trace_is_hex) {
    e.trace_id.resize(16);
    static constexpr char kHex[] = "0123456789abcdef";
    for (int i = 15; i >= 0; --i) e.trace_id[static_cast<std::size_t>(i)] = kHex[(c.trace >> (4 * (15 - i))) & 0xf];
  } else {
    e.trace_id = strings_[static_cast<std::size_t>(c.trace)];
  }
}

std::vector<metrics::WindowMetrics> Recording::ontime_windows(metrics::AggregatorOptions opts, unsigned threads) const {
  opts.idle_timeout_ms = std::numeric_limits<std::int64_t>::max() / 4;  // event time only
  std::vector<std::int32_t> parts;
  for (const auto& [p, v] : partitions_) parts.push_back(p);
  std::sort(parts.begin(), parts.end());
  if (threads == 0) threads = std::max(1u, std::thread::hardware_concurrency());
  std::vector<std::vector<metrics::WindowMetrics>> results(parts.size());
  std::atomic<std::size_t> next{0};
  auto work = [&] {
    LogEvent e;
    for (std::size_t i; (i = next.fetch_add(1)) < parts.size();) {
      metrics::Aggregator agg(opts);  // partitions are independent: one aggregator each
      agg.assign(parts[i], std::nullopt, 0);
      for (const auto& c : partitions_.at(parts[i])) {
        expand(c, e);
        agg.add(parts[i], e, 0);
      }
      agg.drain_ontime(results[i]);
    }
  };
  std::vector<std::thread> pool;
  for (unsigned t = 1; t < std::min<unsigned>(threads, static_cast<unsigned>(parts.size())); ++t) pool.emplace_back(work);
  work();
  for (auto& t : pool) t.join();
  std::vector<metrics::WindowMetrics> out;
  for (auto& r : results)
    for (auto& w : r) out.push_back(std::move(w));
  return out;
}

std::vector<metrics::Alert> detect(const std::vector<metrics::WindowMetrics>& ontime, const metrics::DetectorOptions& opts) {
  metrics::Detector det(opts);
  std::vector<metrics::Alert> alerts;
  for (const auto& w : ontime) det.observe(w, alerts);
  return alerts;
}

std::optional<Label> parse_label(const std::string& spec, std::string* error) {
  auto fail = [&](const char* why) -> std::optional<Label> {
    if (error) *error = fmt::format("label '{}': {}", spec, why);
    return std::nullopt;
  };
  std::vector<std::string> parts;
  std::size_t start = 0;
  for (std::size_t i = 0; i <= spec.size(); ++i) {
    if (i == spec.size() || spec[i] == ':') {
      parts.push_back(spec.substr(start, i - start));
      start = i + 1;
    }
  }
  if (parts.size() != 4) return fail("expected service:signal:start_ms:end_ms");
  Label l;
  l.service = parts[0];
  if (l.service.empty()) return fail("service is empty");
  if (parts[1] == "latency") l.signal = metrics::Signal::kLatency;
  else if (parts[1] == "errors") l.signal = metrics::Signal::kErrors;
  else if (parts[1] == "traffic") l.signal = metrics::Signal::kTraffic;
  else return fail("signal must be latency, errors or traffic");
  auto num = [](const std::string& s, std::int64_t& v) {
    const auto [p, ec] = std::from_chars(s.data(), s.data() + s.size(), v);
    return ec == std::errc() && p == s.data() + s.size();
  };
  if (!num(parts[2], l.start_ms) || !num(parts[3], l.end_ms) || l.end_ms <= l.start_ms) return fail("need start_ms < end_ms");
  return l;
}

Score score(const std::vector<metrics::Alert>& alerts, const std::vector<Label>& labels, std::int64_t from_ms,
            std::int64_t to_ms, std::int64_t grace_ms) {
  Score s;
  s.labels = labels.size();
  std::vector<const metrics::Alert*> firing;
  for (const auto& a : alerts)
    if (a.state == metrics::Alert::State::kFiring && a.decided_ms >= from_ms && a.decided_ms < to_ms) firing.push_back(&a);
  s.firing = firing.size();
  auto matches = [&](const metrics::Alert& a, const Label& l) {
    return a.service == l.service && a.signal == l.signal && a.decided_ms >= l.start_ms && a.decided_ms <= l.end_ms + grace_ms;
  };
  for (const auto& l : labels) {
    const metrics::Alert* first = nullptr;
    for (const auto* a : firing)
      if (matches(*a, l) && (!first || a->decided_ms < first->decided_ms)) first = a;
    if (first) {
      ++s.detected;
      s.delays_ms.push_back(first->decided_ms - l.start_ms);
    }
  }
  for (const auto* a : firing) {
    const bool any = std::any_of(labels.begin(), labels.end(), [&](const Label& l) { return matches(*a, l); });
    if (!any) ++s.false_alerts;
  }
  return s;
}

}  // namespace chronostream::replay
