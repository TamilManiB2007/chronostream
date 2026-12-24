#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <random>
#include <vector>

#include "chronostream/metrics/ddsketch.hpp"

using chronostream::metrics::DDSketch;

namespace {
double exact_quantile(std::vector<double> v, double q) {
  std::sort(v.begin(), v.end());
  return v[static_cast<std::size_t>(std::floor(q * static_cast<double>(v.size() - 1)))];
}
}  // namespace

// The guarantee: every quantile within alpha relative error, on a realistic heavy-tailed
// latency distribution (log-normal, like the load generator) spanning several decades.
TEST(DDSketch, QuantilesAreWithinOnePercentRelativeError) {
  std::mt19937_64 rng(7);
  std::lognormal_distribution<double> latency(std::log(120'000.0), 1.1);  // median 120 ms, in us
  std::vector<double> values;
  DDSketch s(0.01);
  for (int i = 0; i < 200'000; ++i) {
    const double v = std::max(1.0, latency(rng));
    values.push_back(v);
    s.add(v);
  }
  for (double q : {0.0, 0.01, 0.1, 0.25, 0.5, 0.75, 0.9, 0.95, 0.99, 0.999, 1.0}) {
    const double truth = exact_quantile(values, q);
    const double est = s.quantile(q);
    EXPECT_LE(std::abs(est - truth) / truth, 0.01 + 1e-9) << "q=" << q << " truth=" << truth << " est=" << est;
  }
  EXPECT_EQ(s.count(), 200'000u);
}

TEST(DDSketch, MergingEqualsInsertingEverythingIntoOne) {
  std::mt19937_64 rng(9);
  std::uniform_real_distribution<double> u(50, 5'000'000);
  DDSketch all(0.01), a(0.01), b(0.01);
  for (int i = 0; i < 50'000; ++i) {
    const double v = u(rng);
    all.add(v);
    (i % 3 ? a : b).add(v);
  }
  a.merge(b);
  EXPECT_EQ(a, all);
  for (double q : {0.5, 0.9, 0.99}) EXPECT_DOUBLE_EQ(a.quantile(q), all.quantile(q));
  EXPECT_THROW(a.merge(DDSketch(0.02)), std::invalid_argument);
}

TEST(DDSketch, HandlesZeroEmptyAndSingleValues) {
  DDSketch s;
  EXPECT_EQ(s.quantile(0.99), 0.0);
  s.add(0);
  s.add(-3);
  EXPECT_EQ(s.count(), 2u);
  EXPECT_EQ(s.quantile(0.5), 0.0);
  DDSketch one;
  one.add(1000);
  EXPECT_NEAR(one.quantile(0.0), 1000, 10);
  EXPECT_NEAR(one.quantile(1.0), 1000, 10);
}

TEST(DDSketch, EncodesCompactlyAndRoundTrips) {
  std::mt19937_64 rng(3);
  std::lognormal_distribution<double> latency(std::log(25'000.0), 0.7);
  DDSketch s;
  for (int i = 0; i < 3000; ++i) s.add(latency(rng));
  std::string bytes;
  s.encode(bytes);
  EXPECT_LT(bytes.size(), 600u) << bytes.size();  // ~3,000 values in a few hundred bytes
  std::string_view in = bytes;
  DDSketch back;
  ASSERT_TRUE(DDSketch::decode(in, back));
  EXPECT_TRUE(in.empty());
  EXPECT_EQ(back, s);
}

TEST(DDSketch, RejectsCorruptEncodings) {
  DDSketch s;
  for (int i = 1; i < 100; ++i) s.add(i * 1000.0);
  std::string bytes;
  s.encode(bytes);
  DDSketch out;
  for (std::size_t n = 0; n < bytes.size(); ++n) {
    std::string_view in(bytes.data(), n);
    EXPECT_FALSE(DDSketch::decode(in, out)) << n;
  }
  std::string tampered = bytes;
  tampered[2] = static_cast<char>(tampered[2] ^ 1);  // count no longer matches bins
  std::string_view in = tampered;
  EXPECT_FALSE(DDSketch::decode(in, out));
}
