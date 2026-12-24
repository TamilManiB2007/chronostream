#pragma once

#include <cstdint>
#include <limits>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "chronostream/event.hpp"
#include "chronostream/metrics/window.hpp"

namespace chronostream::metrics {

struct AggregatorOptions {
  std::int64_t window_ms = 1000;
  std::int64_t allowed_lateness_ms = 2000;
  // A partition with no messages for this long (wall clock) is idle: it no longer holds time
  // back, and its silent services are advanced to the slowest active partition.
  std::int64_t idle_timeout_ms = 3000;
  // When a service has been silent for a long stretch (or the node was down), emit at most
  // this many back-filled zero windows per service; older gaps are skipped.
  std::int64_t max_backfill_windows = 300;
};

// Event-time tumbling-window aggregation for the partitions this node owns.
//
// Every service maps to exactly one Kafka partition (the message key is the service name), so
// each partition closes its own windows by its own watermark:
//
//     watermark(p) = max event time seen in p - allowed_lateness           (never decreases)
//
// That depends only on the ordered contents of the partition, so replaying a partition from
// a checkpoint reproduces exactly the same windows and late events. Wall clock is used for one
// thing only: a partition that has been silent for idle_timeout is advanced to the minimum
// watermark of the active partitions, so a service that stopped sending still gets
// (zero-count) windows. See ADR-004.
//
// Each window produces two results (the Dataflow / Apache Beam model):
//   on-time: as soon as the partition's stream passes the window's end (max event time >=
//            end), emitted from inside add() so its content depends only on partition order.
//            The anomaly detector runs on these, ~1 s after a window starts.
//   final:   when the watermark passes the end (allowed lateness later); stored as metrics.
//
// Not thread-safe; owned by the ingest thread.
class Aggregator {
 public:
  explicit Aggregator(AggregatorOptions opts = {});

  // Take ownership of a partition, optionally restoring a checkpoint from snapshot().
  // Returns false (and assigns a fresh partition) if the checkpoint is corrupt.
  bool assign(std::int32_t partition, std::optional<std::string_view> checkpoint, std::int64_t now_wall_ms);
  void revoke(std::int32_t partition);
  bool owns(std::int32_t partition) const { return parts_.count(partition) != 0; }

  // Returns false if the event was late (its window had already closed); it is then counted
  // in late_events but does not change any metric.
  bool add(std::int32_t partition, const LogEvent& e, std::int64_t now_wall_ms);

  // Applies idleness, then appends every window whose end <= its partition's watermark to
  // `closed`, in (partition, service, start) order. Call before each storage commit.
  void advance(std::int64_t now_wall_ms, std::vector<WindowMetrics>& closed);

  // Moves the on-time results produced since the last call into `out`, in production order.
  void drain_ontime(std::vector<WindowMetrics>& out);

  // Services currently tracked in a partition.
  std::vector<std::string> services(std::int32_t partition) const;

  // Partitions whose state changed since the last take_dirty() (they need a new checkpoint).
  std::set<std::int32_t> take_dirty();
  std::string snapshot(std::int32_t partition) const;

  std::optional<std::int64_t> watermark(std::int32_t partition) const;
  bool idle(std::int32_t partition) const;
  // Lowest watermark among non-idle partitions: how far event time has progressed node-wide.
  std::optional<std::int64_t> min_active_watermark() const;
  std::uint64_t late_events() const noexcept;
  std::uint64_t late_events(const std::string& service) const;
  std::size_t open_windows() const noexcept;

  static constexpr std::int64_t kNoTime = std::numeric_limits<std::int64_t>::min();

 private:
  struct ServiceState {
    std::int64_t next_emit_ms = 0;        // start of the oldest window not yet emitted (final)
    std::int64_t next_ontime_ms = 0;      // start of the oldest window without an on-time result
    std::uint64_t late = 0;
    std::map<std::int64_t, WindowMetrics> open;  // start -> partial window
  };
  struct PartitionState {
    std::int64_t max_ts = kNoTime;
    std::int64_t watermark = kNoTime;
    std::map<std::string, ServiceState, std::less<>> services;
    std::int64_t last_data_wall_ms = 0;  // not checkpointed: reset on restore
    bool idle = false;
  };

  std::int64_t window_start(std::int64_t ts) const;
  void emit_ready(PartitionState& ps, std::vector<WindowMetrics>& closed);
  void emit_ontime(PartitionState& ps, std::int64_t frontier);
  static std::string encode(const PartitionState& ps);
  static bool decode(std::string_view in, PartitionState& ps);

  AggregatorOptions opts_;
  std::map<std::int32_t, PartitionState> parts_;
  std::set<std::int32_t> dirty_;
  std::vector<WindowMetrics> ontime_;
};

}  // namespace chronostream::metrics
