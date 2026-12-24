#pragma once

#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace chronostream::metrics {

// DDSketch (Masson, Rim, Lee; VLDB 2019): a quantile sketch with a relative-error guarantee.
// Every quantile it returns is within ±alpha (relative) of the true quantile of the inserted
// values. Two sketches with the same alpha merge exactly by adding bucket counts, so
// per-second sketches roll up into a correct per-minute p99.
//
// Values <= 0 are counted in a dedicated zero bucket. Buckets are kept in a dense array that
// grows to cover the observed index range (latencies of 1 us .. 10 min need ~1,100 buckets
// at alpha = 1%).
class DDSketch {
 public:
  explicit DDSketch(double alpha = 0.01);

  void add(double value, std::uint64_t n = 1);
  void merge(const DDSketch& other);  // throws std::invalid_argument if alpha differs

  // q in [0, 1]. Returns 0 for an empty sketch.
  double quantile(double q) const;
  std::uint64_t count() const noexcept { return count_; }
  double alpha() const noexcept { return alpha_; }
  bool empty() const noexcept { return count_ == 0; }

  void encode(std::string& out) const;
  // Returns false on corrupt input; never reads past the end.
  static bool decode(std::string_view& in, DDSketch& out);

  bool operator==(const DDSketch& o) const;

 private:
  std::int32_t index_of(double value) const;
  double value_of(std::int32_t index) const;

  double alpha_;
  double gamma_;
  double log_gamma_;
  std::uint64_t count_ = 0;
  std::uint64_t zero_count_ = 0;
  std::int32_t min_index_ = 0;           // index of bins_[0]
  std::vector<std::uint64_t> bins_;      // dense counts for [min_index_, min_index_ + size)
};

}  // namespace chronostream::metrics
