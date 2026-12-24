#pragma once

#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include "chronostream/metrics/aggregator.hpp"
#include "chronostream/metrics/detector.hpp"

namespace chronostream::metrics {

// The per-node streaming computation: Aggregator (windows) feeding Detector (alerts), with
// one checkpoint per partition that covers both. Services are partition-local, so a
// partition's checkpoint holds its open windows, its watermark and the detector state of its
// services; restoring it and re-reading from the stored offset reproduces windows and alerts
// exactly (ADR-004, ADR-005).
class Pipeline {
 public:
  Pipeline(AggregatorOptions aopts = {}, DetectorOptions dopts = {});

  bool assign(std::int32_t partition, std::optional<std::string_view> checkpoint, std::int64_t now_wall_ms);
  void revoke(std::int32_t partition);
  bool add(std::int32_t partition, const LogEvent& e, std::int64_t now_wall_ms) {
    return agg_.add(partition, e, now_wall_ms);
  }

  // Runs the detector over new on-time results (appending alerts), then appends final windows.
  void advance(std::int64_t now_wall_ms, std::vector<WindowMetrics>& closed, std::vector<Alert>& alerts);

  std::set<std::int32_t> take_dirty() { return agg_.take_dirty(); }
  std::string snapshot(std::int32_t partition) const;

  const Aggregator& aggregator() const noexcept { return agg_; }
  const Detector& detector() const noexcept { return det_; }

 private:
  Aggregator agg_;
  Detector det_;
  std::vector<WindowMetrics> ontime_;
};

}  // namespace chronostream::metrics
