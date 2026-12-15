#include <gtest/gtest.h>

#include <algorithm>
#include <random>
#include <vector>

#include "flint/histogram.hpp"

using flint::Histogram;

TEST(Histogram, SmallValuesAreExact) {
  Histogram h;
  for (std::uint64_t v = 0; v < 32; ++v) h.record(v);
  EXPECT_EQ(h.quantile(0.0), 0u);
  EXPECT_EQ(h.quantile(0.5), 16u);
  EXPECT_EQ(h.max(), 31u);
}

TEST(Histogram, BucketsAreContiguousAndMonotonic) {
  for (unsigned i = 1; i < Histogram::kBuckets - 1; ++i) {
    ASSERT_EQ(Histogram::index(Histogram::upper(i - 1) + 1), i) << i;
    ASSERT_EQ(Histogram::index(Histogram::upper(i)), i) << i;
  }
}

TEST(Histogram, QuantilesWithinRelativeError) {
  Histogram h;
  std::mt19937_64 rng(7);
  std::lognormal_distribution<double> d(6.0, 1.2);  // ~400ns median, long tail
  std::vector<std::uint64_t> xs;
  for (int i = 0; i < 200'000; ++i) {
    const auto v = std::uint64_t(d(rng));
    xs.push_back(v);
    h.record(v);
  }
  std::sort(xs.begin(), xs.end());
  for (double q : {0.5, 0.9, 0.99, 0.999}) {
    const double exact = double(xs[std::size_t(q * double(xs.size()))]);
    const double got = double(h.quantile(q));
    EXPECT_GE(got, exact) << q;  // reports the bucket's upper bound
    EXPECT_LE(got, exact * 1.0 + exact / 16.0 + 1) << q;
  }
  EXPECT_EQ(h.max(), xs.back());
}
