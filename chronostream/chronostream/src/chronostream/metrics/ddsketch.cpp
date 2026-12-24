#include "chronostream/metrics/ddsketch.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <stdexcept>

#include "chronostream/storage/value_codec.hpp"

namespace chronostream::metrics {

using storage::get_varint;
using storage::put_varint;

namespace {
constexpr std::int32_t kMaxBins = 4096;  // guards against corrupt input and absurd value ranges

std::uint64_t zigzag(std::int64_t v) { return (static_cast<std::uint64_t>(v) << 1) ^ static_cast<std::uint64_t>(v >> 63); }
std::int64_t unzigzag(std::uint64_t v) { return static_cast<std::int64_t>(v >> 1) ^ -static_cast<std::int64_t>(v & 1); }
}  // namespace

DDSketch::DDSketch(double alpha) : alpha_(alpha) {
  if (!(alpha > 0 && alpha < 1)) throw std::invalid_argument("alpha must be in (0, 1)");
  gamma_ = (1 + alpha) / (1 - alpha);
  log_gamma_ = std::log(gamma_);
}

std::int32_t DDSketch::index_of(double value) const {
  // Bucket i holds values in (gamma^(i-1), gamma^i].
  return static_cast<std::int32_t>(std::ceil(std::log(value) / log_gamma_));
}

double DDSketch::value_of(std::int32_t index) const {
  // The point in the bucket with equal relative distance to both edges: error <= alpha.
  return 2.0 * std::pow(gamma_, index) / (gamma_ + 1.0);
}

void DDSketch::add(double value, std::uint64_t n) {
  if (n == 0) return;
  count_ += n;
  if (!(value > 0)) {
    zero_count_ += n;
    return;
  }
  const std::int32_t idx = index_of(value);
  if (bins_.empty()) {
    min_index_ = idx;
    bins_.assign(1, 0);
  } else if (idx < min_index_) {
    const auto grow = static_cast<std::size_t>(min_index_ - idx);
    bins_.insert(bins_.begin(), grow, 0);
    min_index_ = idx;
  } else if (idx >= min_index_ + static_cast<std::int32_t>(bins_.size())) {
    bins_.resize(static_cast<std::size_t>(idx - min_index_ + 1), 0);
  }
  if (bins_.size() > static_cast<std::size_t>(kMaxBins)) throw std::length_error("DDSketch value range too wide");
  bins_[static_cast<std::size_t>(idx - min_index_)] += n;
}

void DDSketch::merge(const DDSketch& o) {
  if (o.alpha_ != alpha_) throw std::invalid_argument("cannot merge sketches with different alpha");
  count_ += o.count_;
  zero_count_ += o.zero_count_;
  if (o.bins_.empty()) return;
  // Same alpha => identical bucket boundaries: align the index ranges once, then add counts.
  const std::int32_t o_hi = o.min_index_ + static_cast<std::int32_t>(o.bins_.size());
  if (bins_.empty()) {
    min_index_ = o.min_index_;
    bins_ = o.bins_;
    return;
  }
  const std::int32_t lo = std::min(min_index_, o.min_index_);
  const std::int32_t hi = std::max(min_index_ + static_cast<std::int32_t>(bins_.size()), o_hi);
  if (hi - lo > kMaxBins) throw std::length_error("DDSketch value range too wide");
  if (lo < min_index_) {
    bins_.insert(bins_.begin(), static_cast<std::size_t>(min_index_ - lo), 0);
    min_index_ = lo;
  }
  bins_.resize(static_cast<std::size_t>(hi - lo), 0);
  const auto offset = static_cast<std::size_t>(o.min_index_ - min_index_);
  for (std::size_t i = 0; i < o.bins_.size(); ++i) bins_[offset + i] += o.bins_[i];
}

double DDSketch::quantile(double q) const {
  if (count_ == 0) return 0;
  q = std::clamp(q, 0.0, 1.0);
  const double rank = q * static_cast<double>(count_ - 1);
  double seen = static_cast<double>(zero_count_);
  if (seen > rank) return 0;
  for (std::size_t i = 0; i < bins_.size(); ++i) {
    seen += static_cast<double>(bins_[i]);
    if (seen > rank) return value_of(min_index_ + static_cast<std::int32_t>(i));
  }
  return value_of(min_index_ + static_cast<std::int32_t>(bins_.size()) - 1);
}

void DDSketch::encode(std::string& out) const {
  // [alpha * 1e6][count][zero_count][min_index zigzag][n bins][bins...]
  put_varint(out, static_cast<std::uint64_t>(std::llround(alpha_ * 1e6)));
  put_varint(out, count_);
  put_varint(out, zero_count_);
  put_varint(out, zigzag(min_index_));
  put_varint(out, bins_.size());
  for (auto b : bins_) put_varint(out, b);
}

bool DDSketch::decode(std::string_view& in, DDSketch& out) {
  std::uint64_t alpha_micro = 0, count = 0, zero = 0, min_idx = 0, n = 0;
  if (!get_varint(in, alpha_micro) || alpha_micro == 0 || alpha_micro >= 1'000'000) return false;
  if (!get_varint(in, count) || !get_varint(in, zero) || !get_varint(in, min_idx) || !get_varint(in, n)) return false;
  if (n > static_cast<std::uint64_t>(kMaxBins) || zero > count) return false;
  const std::int64_t mi = unzigzag(min_idx);
  if (mi < std::numeric_limits<std::int32_t>::min() / 2 || mi > std::numeric_limits<std::int32_t>::max() / 2) return false;
  DDSketch s(static_cast<double>(alpha_micro) / 1e6);
  s.zero_count_ = zero;
  s.min_index_ = static_cast<std::int32_t>(mi);
  s.bins_.resize(static_cast<std::size_t>(n));
  std::uint64_t total = zero;
  for (auto& b : s.bins_) {
    if (!get_varint(in, b)) return false;
    total += b;
  }
  if (total != count) return false;
  s.count_ = count;
  out = std::move(s);
  return true;
}

bool DDSketch::operator==(const DDSketch& o) const {
  if (alpha_ != o.alpha_ || count_ != o.count_ || zero_count_ != o.zero_count_) return false;
  // Compare logically: ignore leading/trailing empty bins.
  auto trimmed = [](const DDSketch& s) {
    std::size_t lo = 0, hi = s.bins_.size();
    while (lo < hi && s.bins_[lo] == 0) ++lo;
    while (hi > lo && s.bins_[hi - 1] == 0) --hi;
    return std::make_pair(s.min_index_ + static_cast<std::int32_t>(lo),
                          std::vector<std::uint64_t>(s.bins_.begin() + static_cast<std::ptrdiff_t>(lo),
                                                     s.bins_.begin() + static_cast<std::ptrdiff_t>(hi)));
  };
  return trimmed(*this) == trimmed(o);
}

}  // namespace chronostream::metrics
