// chrono-query: read logs from a ChronoStream data directory.
//
//   chrono-query --data-dir ./data --service payments --last 5m
//   chrono-query --data-dir ./data --service payments --from 1763712000000 --to 1763712060000 --json
//   chrono-query --data-dir ./data --list-services
//   chrono-query --data-dir ./data --service payments --last 2m --metrics             per second
//   chrono-query --data-dir ./data --service payments --last 1h --metrics --rollup 60 per minute
//   chrono-query --data-dir ./data --verify-metrics   recompute every window from stored logs
//   chrono-query --data-dir ./data --alerts --last 1h [--json]   alerts decided in the range
//
// Opens the store read-only, so it can run next to a live node (it sees data as of opening).

#include <algorithm>
#include <chrono>
#include <map>
#include <memory>
#include <vector>
#include <ctime>
#include <limits>
#include <string>

#include <CLI/CLI.hpp>
#include <fmt/core.h>

#include "chronostream/json_codec.hpp"
#include "chronostream/metrics/window.hpp"
#include "chronostream/storage/log_store.hpp"
#include "chronostream/version.hpp"

using namespace chronostream;

namespace {

// "90s", "5m", "2h", "1d" -> milliseconds
std::int64_t parse_duration_ms(const std::string& s) {
  if (s.size() < 2) throw CLI::ValidationError("--last", "use e.g. 90s, 5m, 2h, 1d");
  const double n = std::stod(s.substr(0, s.size() - 1));
  switch (s.back()) {
    case 's': return static_cast<std::int64_t>(n * 1e3);
    case 'm': return static_cast<std::int64_t>(n * 60e3);
    case 'h': return static_cast<std::int64_t>(n * 3600e3);
    case 'd': return static_cast<std::int64_t>(n * 86400e3);
    default: throw CLI::ValidationError("--last", "use e.g. 90s, 5m, 2h, 1d");
  }
}

std::string iso_utc(std::int64_t ms) {
  const std::time_t secs = static_cast<std::time_t>(ms / 1000);
  std::tm tm{};
  gmtime_r(&secs, &tm);
  return fmt::format("{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z", tm.tm_year + 1900, tm.tm_mon + 1, tm.tm_mday,
                     tm.tm_hour, tm.tm_min, tm.tm_sec, ms % 1000);
}

void print_metrics_header() {
  fmt::print("{:<24} {:>8} {:>7} {:>6} {:>9} {:>9} {:>9} {:>9}\n", "window_start_utc", "count", "err%", "4xx",
             "p50_ms", "p90_ms", "p99_ms", "max_ms");
}

void print_metrics_row(const metrics::WindowMetrics& w) {
  fmt::print("{:<24} {:>8} {:>7.2f} {:>6} {:>9.1f} {:>9.1f} {:>9.1f} {:>9.1f}\n", iso_utc(w.start_ms), w.count,
             100.0 * w.error_rate(), w.client_errors, w.latency_us.quantile(0.5) / 1000.0,
             w.latency_us.quantile(0.9) / 1000.0, w.latency_us.quantile(0.99) / 1000.0, w.max_latency_us / 1000.0);
}

// Recomputes every stored window from the stored logs it covers. Logs are exactly-once (M2),
// so a match proves each event was counted exactly once in exactly one window. Windows that
// received late events legitimately differ (late events are stored but not counted).
int verify_metrics(const storage::LogStore& store) {
  std::uint64_t windows = 0, mismatched = 0, gaps = 0, events = 0;
  for (const auto& svc : store.services()) {
    const auto ws = store.scan_metrics(svc, 0, std::numeric_limits<std::int64_t>::max() / 2, 100'000'000);
    std::uint64_t svc_mismatch = 0;
    for (std::size_t i = 0; i < ws.size(); ++i) {
      const auto& w = ws[i];
      if (i > 0 && w.start_ms != ws[i - 1].start_ms + 1000) ++gaps;
      metrics::WindowMetrics ref;
      ref.service = svc;
      ref.start_ms = w.start_ms;
      storage::ScanRequest req;
      req.service = svc;
      req.from_ms = w.start_ms;
      req.to_ms = w.start_ms + 1000;
      req.limit = 100'000;
      do {
        const auto page = store.scan(req);
        for (const auto& r : page.records) ref.add(r.event);
        req.cursor = page.next_cursor;
      } while (!req.cursor.empty());
      ++windows;
      events += w.count;
      if (!(ref == w)) ++svc_mismatch;
    }
    mismatched += svc_mismatch;
    fmt::print("{:<12} windows={:>7} first={} last={} mismatched={}\n", svc, ws.size(),
               ws.empty() ? "-" : iso_utc(ws.front().start_ms), ws.empty() ? "-" : iso_utc(ws.back().start_ms),
               svc_mismatch);
  }
  const bool ok = mismatched == 0 && gaps == 0 && windows > 0;
  fmt::print("windows={} events_in_windows={} mismatched={} gaps={}\nresult: {}\n", windows, events, mismatched, gaps,
             ok ? "PASS" : "FAIL");
  return ok ? 0 : 1;
}

}  // namespace

int main(int argc, char** argv) {
  CLI::App app{"chrono-query: range queries over stored logs"};
  app.set_version_flag("--version", version_string());
  storage::StoreOptions o;
  o.path = "./data";
  o.read_only = true;
  o.retention_ms = 0;
  storage::ScanRequest req;
  std::string last;
  bool json = false, list = false, count_only = false, verify = false, show_metrics = false, verify_m = false,
       show_alerts = false;
  int rollup_s = 1;
  std::vector<std::string> also_dirs;
  std::string topic = "logs.raw";
  std::size_t max_rows = 100;
  app.add_option("--data-dir", o.path, "RocksDB directory");
  app.add_option("--service", req.service, "Service name");
  app.add_option("--from", req.from_ms, "Start, Unix ms (inclusive)");
  app.add_option("--to", req.to_ms, "End, Unix ms (exclusive)");
  app.add_option("--last", last, "Relative window ending now, e.g. 5m (instead of --from/--to)");
  app.add_option("--limit", max_rows, "Maximum rows to print");
  app.add_flag("--json", json, "Print JSON lines");
  app.add_flag("--count", count_only, "Only print the number of matching records");
  app.add_flag("--list-services", list, "List known services and exit");
  app.add_flag("--verify", verify, "Check every partition holds exactly offsets 0..N-1 (no gaps, no duplicates)");
  app.add_option("--topic", topic, "Topic for --verify");
  app.add_option("--also-data-dir", also_dirs,
                 "With --verify: more stores (other nodes); checks that together they hold every offset exactly once");
  app.add_flag("--metrics", show_metrics, "Show per-window health metrics instead of log records");
  app.add_option("--rollup", rollup_s, "With --metrics: merge windows into buckets of N seconds (exact sketch merge)")
      ->check(CLI::Range(1, 86'400));
  app.add_flag("--verify-metrics", verify_m, "Recompute every stored window from stored logs and compare");
  app.add_flag("--alerts", show_alerts, "Show alerts decided in the range (all services; --service filters)");
  CLI11_PARSE(app, argc, argv);

  try {
    auto store = storage::LogStore::open(o);
    if (list) {
      for (const auto& s : store->services()) fmt::print("{}\n", s);
      return 0;
    }
    if (verify && !also_dirs.empty()) {
      // Union check across nodes: per partition, every offset in [0, max next offset) must be
      // stored in exactly one of the stores.
      std::vector<std::unique_ptr<storage::LogStore>> stores;
      stores.push_back(std::move(store));
      for (const auto& d : also_dirs) {
        auto so = o;
        so.path = d;
        stores.push_back(storage::LogStore::open(so));
      }
      std::map<std::int32_t, std::int64_t> next;
      for (const auto& st : stores)
        for (const auto& [p, n] : st->next_offsets(topic)) next[p] = std::max(next[p], n);
      std::map<std::int32_t, std::vector<std::uint8_t>> seen;
      for (const auto& [p, n] : next) seen[p].assign(static_cast<std::size_t>(n), 0);
      std::vector<std::uint64_t> per_store(stores.size(), 0);
      std::uint64_t beyond = 0;
      for (std::size_t i = 0; i < stores.size(); ++i) {
        stores[i]->for_each([&](const storage::StoredRecord& r) {
          ++per_store[i];
          auto& v = seen[r.partition];
          if (r.offset < 0 || static_cast<std::size_t>(r.offset) >= v.size()) {
            ++beyond;
          } else if (v[static_cast<std::size_t>(r.offset)] < 255) {
            ++v[static_cast<std::size_t>(r.offset)];
          }
          return true;
        });
      }
      std::uint64_t total_missing = 0, total_dups = 0, total = 0;
      for (const auto& [p, v] : seen) {
        std::uint64_t missing = 0, dups = 0;
        for (auto c : v) {
          if (c == 0) ++missing;
          if (c > 1) dups += c - 1u;
        }
        total_missing += missing;
        total_dups += dups;
        total += v.size();
        fmt::print("partition {:>3}: offsets={:>9} missing={} duplicated={}\n", p, v.size(), missing, dups);
      }
      for (std::size_t i = 0; i < stores.size(); ++i)
        fmt::print("store {}: {} records ({})\n", i, per_store[i], i == 0 ? o.path : also_dirs[i - 1]);
      const bool ok = total_missing == 0 && total_dups == 0 && beyond == 0;
      fmt::print("union: offsets={} missing={} duplicated={} beyond_next_offset={}\nresult: {}\n", total, total_missing,
                 total_dups, beyond, ok ? "PASS" : "FAIL");
      return ok ? 0 : 1;
    }
    if (verify) {
      // Offsets per partition must form exactly the contiguous range [0, next_offset).
      // Parse-failed messages advance the offset without a record, so they show as gaps
      // only if the topic contained bad messages; this check assumes a clean topic.
      std::map<std::int32_t, std::vector<std::int64_t>> seen;
      std::uint64_t total = 0;
      store->for_each([&](const storage::StoredRecord& r) {
        seen[r.partition].push_back(r.offset);
        ++total;
        return true;
      });
      bool ok = true;
      for (const auto& [p, next] : store->next_offsets(topic)) {
        auto& v = seen[p];
        std::sort(v.begin(), v.end());
        const auto dups = static_cast<std::size_t>(std::distance(std::unique(v.begin(), v.end()), v.end()));
        v.erase(std::unique(v.begin(), v.end()), v.end());
        const bool contiguous = static_cast<std::int64_t>(v.size()) == next && (v.empty() || (v.front() == 0 && v.back() == next - 1));
        ok = ok && contiguous && dups == 0;
        fmt::print("partition {:>3}: next_offset={:>9} records={:>9} duplicates={} {}\n", p, next, v.size(), dups,
                   contiguous && dups == 0 ? "OK" : "MISMATCH");
      }
      fmt::print("total records: {}\nresult: {}\n", total, ok ? "PASS" : "FAIL");
      return ok ? 0 : 1;
    }
    if (verify_m) return verify_metrics(*store);
    if (show_alerts) {
      if (!last.empty()) {
        req.to_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count() + 1;
        req.from_ms = req.to_ms - parse_duration_ms(last);
      } else if (req.to_ms <= req.from_ms) {
        req.from_ms = 0;
        req.to_ms = std::numeric_limits<std::int64_t>::max() / 2;
      }
      std::size_t n = 0;
      for (const auto& a : store->scan_alerts(req.from_ms, req.to_ms)) {
        if (!req.service.empty() && a.service != req.service) continue;
        if (n++ >= max_rows) break;
        if (json) fmt::print("{}\n", a.to_json());
        else fmt::print("{}  {}\n", iso_utc(a.decided_ms), a.explanation());
      }
      if (n == 0) fmt::print(stderr, "(no alerts in range)\n");
      return 0;
    }
    if (req.service.empty()) throw CLI::ValidationError("--service", "required (or use --list-services)");
    if (!last.empty()) {
      req.to_ms = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count() + 1;
      req.from_ms = req.to_ms - parse_duration_ms(last);
    }
    if (req.to_ms <= req.from_ms) throw CLI::ValidationError("--to", "must be after --from (or use --last)");

    if (show_metrics) {
      const auto ws = store->scan_metrics(req.service, req.from_ms, req.to_ms, 10'000'000);
      print_metrics_header();
      const std::int64_t bucket_ms = std::int64_t{rollup_s} * 1000;
      std::size_t printed = 0;
      for (std::size_t i = 0; i < ws.size() && printed < max_rows;) {
        metrics::WindowMetrics agg;
        agg.start_ms = ws[i].start_ms - ws[i].start_ms % bucket_ms;
        for (; i < ws.size() && ws[i].start_ms < agg.start_ms + bucket_ms; ++i) {
          agg.count += ws[i].count;
          agg.server_errors += ws[i].server_errors;
          agg.client_errors += ws[i].client_errors;
          agg.max_latency_us = std::max(agg.max_latency_us, ws[i].max_latency_us);
          agg.latency_us.merge(ws[i].latency_us);
        }
        print_metrics_row(agg);
        ++printed;
      }
      if (ws.empty()) fmt::print(stderr, "(no closed windows for {} in range)\n", req.service);
      return 0;
    }

    std::size_t printed = 0, matched = 0;
    req.limit = 10'000;
    do {
      const auto page = store->scan(req);
      matched += page.records.size();
      for (const auto& r : page.records) {
        if (count_only || printed >= max_rows) continue;
        ++printed;
        if (json) {
          fmt::print("{}\n", encode_json(r.event));
        } else {
          fmt::print("{}  {:<5} {:>3} {:>9.1f}ms  {:<12} {:<18} {}\n", iso_utc(r.event.ts_ms), to_string(r.event.level),
                     r.event.status, r.event.latency_us / 1000.0, r.event.host, r.event.route, r.event.message);
        }
      }
      req.cursor = page.next_cursor;
    } while (!req.cursor.empty());
    if (count_only) fmt::print("{}\n", matched);
    else if (matched > printed) fmt::print(stderr, "({} of {} records shown; use --limit)\n", printed, matched);
  } catch (const CLI::Error& e) {
    return app.exit(e);
  } catch (const std::exception& e) {
    fmt::print(stderr, "error: {}\n", e.what());
    return 1;
  }
  return 0;
}
