#include "chronostream/metrics/pipeline.hpp"

#include "chronostream/storage/value_codec.hpp"

namespace chronostream::metrics {

using storage::get_varint;
using storage::put_varint;

namespace {
void put_bytes(std::string& out, std::string_view s) {
  put_varint(out, s.size());
  out.append(s);
}
bool get_bytes(std::string_view& in, std::string_view& s) {
  std::uint64_t n = 0;
  if (!get_varint(in, n) || n > in.size()) return false;
  s = in.substr(0, n);
  in.remove_prefix(n);
  return true;
}
}  // namespace

Pipeline::Pipeline(AggregatorOptions aopts, DetectorOptions dopts) : agg_(aopts), det_(dopts) {}

// Checkpoint: [version=3][aggregator bytes][n][per service: [name][detector bytes]]
// Version 3 because a bare aggregator checkpoint starts with 1 (M3) or 2: anything that does
// not start with 3 is read as a bare aggregator checkpoint (detectors then start cold).
constexpr std::uint64_t kPipelineCheckpointVersion = 3;
bool Pipeline::assign(std::int32_t partition, std::optional<std::string_view> checkpoint, std::int64_t now_wall_ms) {
  if (!checkpoint) return agg_.assign(partition, std::nullopt, now_wall_ms);
  std::string_view in = *checkpoint, agg_bytes;
  std::uint64_t version = 0, n = 0;
  if (!get_varint(in, version)) {
    agg_.assign(partition, std::nullopt, now_wall_ms);
    return false;
  }
  if (version != kPipelineCheckpointVersion) return agg_.assign(partition, checkpoint, now_wall_ms);  // M3 format
  bool ok = get_bytes(in, agg_bytes) && get_varint(in, n) && n <= in.size();
  std::vector<std::pair<std::string, std::string_view>> dets;
  for (std::uint64_t i = 0; ok && i < n; ++i) {
    std::string_view name, bytes;
    ok = get_bytes(in, name) && get_bytes(in, bytes);
    if (ok) dets.emplace_back(std::string(name), bytes);
  }
  if (!ok || !in.empty()) {
    agg_.assign(partition, std::nullopt, now_wall_ms);
    return false;  // corrupt
  }
  if (!agg_.assign(partition, agg_bytes, now_wall_ms)) return false;
  for (const auto& [name, bytes] : dets) {
    if (!det_.restore(name, bytes)) {
      revoke(partition);
      agg_.assign(partition, std::nullopt, now_wall_ms);
      return false;
    }
  }
  return true;
}

void Pipeline::revoke(std::int32_t partition) {
  for (const auto& s : agg_.services(partition)) det_.drop(s);
  agg_.revoke(partition);
}

void Pipeline::advance(std::int64_t now_wall_ms, std::vector<WindowMetrics>& closed, std::vector<Alert>& alerts) {
  agg_.drain_ontime(ontime_);
  for (const auto& w : ontime_) det_.observe(w, alerts);
  ontime_.clear();
  agg_.advance(now_wall_ms, closed);
  agg_.drain_ontime(ontime_);  // idle partitions advanced by advance() produce on-time zeros
  for (const auto& w : ontime_) det_.observe(w, alerts);
  ontime_.clear();
}

std::string Pipeline::snapshot(std::int32_t partition) const {
  std::string out;
  put_varint(out, kPipelineCheckpointVersion);
  put_bytes(out, agg_.snapshot(partition));
  const auto services = agg_.services(partition);
  std::vector<std::pair<std::string, std::string>> dets;
  for (const auto& s : services)
    if (auto bytes = det_.snapshot(s); !bytes.empty()) dets.emplace_back(s, std::move(bytes));
  put_varint(out, dets.size());
  for (const auto& [name, bytes] : dets) {
    put_bytes(out, name);
    put_bytes(out, bytes);
  }
  return out;
}

}  // namespace chronostream::metrics
