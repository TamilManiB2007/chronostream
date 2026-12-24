#include "chronostream/metrics/aggregator.hpp"

#include <algorithm>
#include <stdexcept>

#include "chronostream/storage/value_codec.hpp"

namespace chronostream::metrics {

using storage::get_varint;
using storage::put_varint;

namespace {
std::uint64_t zz(std::int64_t v) { return (static_cast<std::uint64_t>(v) << 1) ^ static_cast<std::uint64_t>(v >> 63); }
std::int64_t unzz(std::uint64_t v) { return static_cast<std::int64_t>(v >> 1) ^ -static_cast<std::int64_t>(v & 1); }

void put_str(std::string& out, std::string_view s) {
  put_varint(out, s.size());
  out.append(s);
}
bool get_str(std::string_view& in, std::string& s) {
  std::uint64_t n = 0;
  if (!get_varint(in, n) || n > in.size()) return false;
  s.assign(in.substr(0, n));
  in.remove_prefix(n);
  return true;
}
bool get_i64(std::string_view& in, std::int64_t& v) {
  std::uint64_t u = 0;
  if (!get_varint(in, u)) return false;
  v = unzz(u);
  return true;
}
}  // namespace

Aggregator::Aggregator(AggregatorOptions opts) : opts_(opts) {
  if (opts_.window_ms <= 0 || opts_.allowed_lateness_ms < 0 || opts_.idle_timeout_ms <= 0 ||
      opts_.max_backfill_windows <= 0) {
    throw std::invalid_argument("invalid AggregatorOptions");
  }
}

std::int64_t Aggregator::window_start(std::int64_t ts) const {
  // Floor division (correct for negative timestamps too).
  std::int64_t q = ts / opts_.window_ms;
  if (ts % opts_.window_ms < 0) --q;
  return q * opts_.window_ms;
}

bool Aggregator::assign(std::int32_t partition, std::optional<std::string_view> checkpoint, std::int64_t now_wall_ms) {
  PartitionState ps;
  bool ok = true;
  if (checkpoint && !decode(*checkpoint, ps)) {
    ps = PartitionState{};
    ok = false;
  }
  ps.last_data_wall_ms = now_wall_ms;
  ps.idle = false;
  parts_[partition] = std::move(ps);
  return ok;
}

void Aggregator::revoke(std::int32_t partition) {
  parts_.erase(partition);
  dirty_.erase(partition);
}

bool Aggregator::add(std::int32_t partition, const LogEvent& e, std::int64_t now_wall_ms) {
  auto pit = parts_.find(partition);
  if (pit == parts_.end()) throw std::logic_error("event for a partition this node does not own");
  auto& ps = pit->second;
  ps.last_data_wall_ms = now_wall_ms;
  ps.idle = false;
  dirty_.insert(partition);

  const std::int64_t start = window_start(e.ts_ms);
  auto sit = ps.services.find(e.service);
  if (sit == ps.services.end()) {
    sit = ps.services.emplace(e.service, ServiceState{}).first;
    // A new service starts at its first window, or right after the watermark if that window
    // is already closed (its first events are then late, like anyone else's).
    sit->second.next_emit_ms = start;
    if (ps.watermark != kNoTime) sit->second.next_emit_ms = std::max(start, window_start(ps.watermark));
    sit->second.next_ontime_ms = sit->second.next_emit_ms;
    if (ps.max_ts != kNoTime) sit->second.next_ontime_ms = std::max(sit->second.next_emit_ms, window_start(ps.max_ts));
  }
  auto& ss = sit->second;
  if (start < ss.next_emit_ms || (ps.watermark != kNoTime && start + opts_.window_ms <= ps.watermark)) {
    ++ss.late;
    return false;
  }
  auto [wit, inserted] = ss.open.try_emplace(start);
  if (inserted) {
    wit->second.service = e.service;
    wit->second.start_ms = start;
  }
  wit->second.add(e);

  if (ps.max_ts == kNoTime || e.ts_ms > ps.max_ts) {
    // The stream just passed the end of every window before this event's window. Their
    // on-time results hold exactly the events that preceded this one in the partition (this
    // event belongs to a later window).
    if (ps.max_ts == kNoTime || window_start(e.ts_ms) > window_start(ps.max_ts)) emit_ontime(ps, e.ts_ms);
    ps.max_ts = e.ts_ms;
    const std::int64_t wm = ps.max_ts - opts_.allowed_lateness_ms;
    if (ps.watermark == kNoTime || wm > ps.watermark) ps.watermark = wm;
  }
  return true;
}

void Aggregator::emit_ready(PartitionState& ps, std::vector<WindowMetrics>& closed) {
  if (ps.watermark == kNoTime) return;
  const std::int64_t backfill_limit = window_start(ps.watermark) - opts_.max_backfill_windows * opts_.window_ms;
  for (auto& [name, ss] : ps.services) {
    while (ss.next_emit_ms + opts_.window_ms <= ps.watermark) {
      if (ss.next_emit_ms < backfill_limit) {
        // A long silent gap (service down, or node offline): skip the zero windows older than
        // the back-fill limit, but never skip a window that has data.
        std::int64_t target = backfill_limit;
        if (!ss.open.empty()) target = std::min(target, ss.open.begin()->first);
        if (target > ss.next_emit_ms) {
          ss.next_emit_ms = target;
          continue;
        }
      }
      auto wit = ss.open.find(ss.next_emit_ms);
      if (wit != ss.open.end()) {
        closed.push_back(std::move(wit->second));
        ss.open.erase(wit);
      } else {
        WindowMetrics zero;
        zero.service = name;
        zero.start_ms = ss.next_emit_ms;
        closed.push_back(std::move(zero));
      }
      ss.next_emit_ms += opts_.window_ms;
    }
  }
}

void Aggregator::emit_ontime(PartitionState& ps, std::int64_t frontier) {
  const std::int64_t backfill_limit = window_start(frontier) - opts_.max_backfill_windows * opts_.window_ms;
  for (auto& [name, ss] : ps.services) {
    ss.next_ontime_ms = std::max(ss.next_ontime_ms, ss.next_emit_ms);
    while (ss.next_ontime_ms + opts_.window_ms <= frontier) {
      if (ss.next_ontime_ms < backfill_limit) {
        std::int64_t target = backfill_limit;
        if (auto it = ss.open.lower_bound(ss.next_ontime_ms); it != ss.open.end()) target = std::min(target, it->first);
        if (target > ss.next_ontime_ms) {
          ss.next_ontime_ms = target;
          continue;
        }
      }
      if (auto it = ss.open.find(ss.next_ontime_ms); it != ss.open.end()) {
        ontime_.push_back(it->second);
      } else {
        WindowMetrics zero;
        zero.service = name;
        zero.start_ms = ss.next_ontime_ms;
        ontime_.push_back(std::move(zero));
      }
      ss.next_ontime_ms += opts_.window_ms;
    }
  }
}

void Aggregator::drain_ontime(std::vector<WindowMetrics>& out) {
  for (auto& w : ontime_) out.push_back(std::move(w));
  ontime_.clear();
}

std::vector<std::string> Aggregator::services(std::int32_t partition) const {
  std::vector<std::string> out;
  if (auto it = parts_.find(partition); it != parts_.end())
    for (const auto& [name, ss] : it->second.services) out.push_back(name);
  return out;
}

void Aggregator::advance(std::int64_t now_wall_ms, std::vector<WindowMetrics>& closed) {
  // 1. Idleness: the slowest active partition defines how far idle partitions may advance.
  std::int64_t active_min = kNoTime;
  bool any_active = false;
  for (auto& [p, ps] : parts_) {
    ps.idle = now_wall_ms - ps.last_data_wall_ms >= opts_.idle_timeout_ms;
    if (!ps.idle && ps.watermark != kNoTime) {
      active_min = any_active ? std::min(active_min, ps.watermark) : ps.watermark;
      any_active = true;
    }
  }
  if (any_active) {
    for (auto& [p, ps] : parts_) {
      if (ps.idle && !ps.services.empty() && (ps.watermark == kNoTime || active_min > ps.watermark)) {
        ps.watermark = active_min;
        emit_ontime(ps, active_min);  // silent services get on-time zero results too
        dirty_.insert(p);
      }
    }
  }
  // 2. Emit every window that its partition's watermark has passed.
  for (auto& [p, ps] : parts_) {
    const auto before = closed.size();
    emit_ready(ps, closed);
    if (closed.size() != before) dirty_.insert(p);
  }
}

std::set<std::int32_t> Aggregator::take_dirty() {
  std::set<std::int32_t> out;
  out.swap(dirty_);
  return out;
}

std::string Aggregator::snapshot(std::int32_t partition) const {
  auto it = parts_.find(partition);
  if (it == parts_.end()) throw std::logic_error("snapshot of a partition this node does not own");
  return encode(it->second);
}

// Checkpoint format (all integers varint, signed ones zigzag):
//   [version=2][has_time][max_ts][watermark][n_services]
//     per service: [name][next_emit_ms][next_ontime_ms][late][n_open]
//       per open window: [start][window value with exemplars]
// Version 1 (M3) had no next_ontime_ms and no exemplars; it is still read.
std::string Aggregator::encode(const PartitionState& ps) {
  std::string out;
  put_varint(out, 2);
  put_varint(out, ps.max_ts == kNoTime ? 0 : 1);
  if (ps.max_ts != kNoTime) {
    put_varint(out, zz(ps.max_ts));
    put_varint(out, zz(ps.watermark));
  }
  put_varint(out, ps.services.size());
  for (const auto& [name, ss] : ps.services) {
    put_str(out, name);
    put_varint(out, zz(ss.next_emit_ms));
    put_varint(out, zz(ss.next_ontime_ms));
    put_varint(out, ss.late);
    put_varint(out, ss.open.size());
    for (const auto& [start, w] : ss.open) {
      put_varint(out, zz(start));
      w.encode_value(out, /*with_exemplars=*/true);
    }
  }
  return out;
}

bool Aggregator::decode(std::string_view in, PartitionState& ps) {
  std::uint64_t version = 0, has_time = 0, n_services = 0;
  if (!get_varint(in, version) || (version != 1 && version != 2) || !get_varint(in, has_time) || has_time > 1)
    return false;
  if (has_time) {
    if (!get_i64(in, ps.max_ts) || !get_i64(in, ps.watermark)) return false;
  }
  if (!get_varint(in, n_services) || n_services > in.size()) return false;
  for (std::uint64_t i = 0; i < n_services; ++i) {
    std::string name;
    ServiceState ss;
    std::uint64_t n_open = 0;
    if (!get_str(in, name) || !get_i64(in, ss.next_emit_ms)) return false;
    ss.next_ontime_ms = ss.next_emit_ms;
    if (version >= 2 && (!get_i64(in, ss.next_ontime_ms) || ss.next_ontime_ms < ss.next_emit_ms)) return false;
    if (!get_varint(in, ss.late) || !get_varint(in, n_open) || n_open > in.size()) return false;
    for (std::uint64_t j = 0; j < n_open; ++j) {
      WindowMetrics w;
      if (!get_i64(in, w.start_ms) || !WindowMetrics::decode_value(in, w)) return false;
      w.service = name;
      ss.open.emplace(w.start_ms, std::move(w));
    }
    ps.services.emplace(std::move(name), std::move(ss));
  }
  return in.empty();
}

std::optional<std::int64_t> Aggregator::watermark(std::int32_t partition) const {
  auto it = parts_.find(partition);
  if (it == parts_.end() || it->second.watermark == kNoTime) return std::nullopt;
  return it->second.watermark;
}

bool Aggregator::idle(std::int32_t partition) const {
  auto it = parts_.find(partition);
  return it != parts_.end() && it->second.idle;
}

std::optional<std::int64_t> Aggregator::min_active_watermark() const {
  std::optional<std::int64_t> out;
  for (const auto& [p, ps] : parts_)
    if (!ps.idle && ps.watermark != kNoTime) out = out ? std::min(*out, ps.watermark) : ps.watermark;
  return out;
}

std::uint64_t Aggregator::late_events() const noexcept {
  std::uint64_t n = 0;
  for (const auto& [p, ps] : parts_)
    for (const auto& [name, ss] : ps.services) n += ss.late;
  return n;
}

std::uint64_t Aggregator::late_events(const std::string& service) const {
  for (const auto& [p, ps] : parts_)
    if (auto it = ps.services.find(service); it != ps.services.end()) return it->second.late;
  return 0;
}

std::size_t Aggregator::open_windows() const noexcept {
  std::size_t n = 0;
  for (const auto& [p, ps] : parts_)
    for (const auto& [name, ss] : ps.services) n += ss.open.size();
  return n;
}

}  // namespace chronostream::metrics
