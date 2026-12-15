#include <gtest/gtest.h>

#include <random>
#include <set>

#include "flint/price_bitmap.hpp"

using flint::PriceBitmap;

namespace {

std::int64_t ref_next(const std::set<std::uint32_t>& s, std::uint32_t i) {
  auto it = s.lower_bound(i);
  return it == s.end() ? PriceBitmap::kNone : std::int64_t(*it);
}

std::int64_t ref_prev(const std::set<std::uint32_t>& s, std::uint32_t i) {
  auto it = s.upper_bound(i);
  if (it == s.begin()) return PriceBitmap::kNone;
  return std::int64_t(*--it);
}

}  // namespace

TEST(PriceBitmap, EmptyFindsNothing) {
  PriceBitmap b(PriceBitmap::kMaxSize);
  EXPECT_EQ(b.next_at_or_above(0), PriceBitmap::kNone);
  EXPECT_EQ(b.prev_at_or_below(PriceBitmap::kMaxSize - 1), PriceBitmap::kNone);
}

TEST(PriceBitmap, WordAndBlockBoundaries) {
  PriceBitmap b(PriceBitmap::kMaxSize);
  for (std::uint32_t p : {0u, 63u, 64u, 4095u, 4096u, 262143u}) {
    b.set(p);
    EXPECT_EQ(b.next_at_or_above(p), p);
    EXPECT_EQ(b.prev_at_or_below(p), p);
    if (p > 0) {
      EXPECT_EQ(b.next_at_or_above(0), p);
    }
    b.clear(p);
    EXPECT_FALSE(b.test(p));
  }
  b.set(5);
  b.set(200000);
  EXPECT_EQ(b.next_at_or_above(6), 200000);
  EXPECT_EQ(b.prev_at_or_below(199999), 5);
  EXPECT_EQ(b.next_at_or_above(200001), PriceBitmap::kNone);
  EXPECT_EQ(b.prev_at_or_below(4), PriceBitmap::kNone);
}

class PriceBitmapRandom : public ::testing::TestWithParam<std::uint32_t> {};

TEST_P(PriceBitmapRandom, MatchesStdSet) {
  const std::uint32_t size = GetParam();
  PriceBitmap b(size);
  std::set<std::uint32_t> ref;
  std::mt19937_64 rng(size);
  std::uniform_int_distribution<std::uint32_t> any(0, size - 1);
  // Mix of clustered and spread-out indices to hit every level of the tree.
  for (int step = 0; step < 200'000; ++step) {
    const std::uint32_t i = (step % 3 == 0) ? any(rng) : (size / 2 + any(rng) % 300) % size;
    if (rng() & 1) {
      b.set(i);
      ref.insert(i);
    } else {
      b.clear(i);
      ref.erase(i);
    }
    const std::uint32_t q = any(rng);
    ASSERT_EQ(b.next_at_or_above(q), ref_next(ref, q)) << "q=" << q;
    ASSERT_EQ(b.prev_at_or_below(q), ref_prev(ref, q)) << "q=" << q;
  }
}

INSTANTIATE_TEST_SUITE_P(Sizes, PriceBitmapRandom, ::testing::Values(64u, 1000u, 4096u, 70000u, 262144u));
