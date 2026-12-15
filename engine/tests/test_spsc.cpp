#include <gtest/gtest.h>

#include <cstdint>
#include <thread>

#include "flint/spsc_ring.hpp"

TEST(SpscRing, FifoSingleThread) {
  flint::SpscRing<int, 8> r;
  for (int i = 0; i < 8; ++i) ASSERT_TRUE(r.try_push(i));
  EXPECT_FALSE(r.try_push(99));
  for (int i = 0; i < 8; ++i) {
    const int* v = r.front();
    ASSERT_NE(v, nullptr);
    EXPECT_EQ(*v, i);
    r.pop();
  }
  EXPECT_EQ(r.front(), nullptr);
}

TEST(SpscRing, StagedFramesInvisibleUntilPublish) {
  flint::SpscRing<int, 8> r;
  for (int i = 0; i < 3; ++i) {
    *r.claim() = i;
    r.stage();
  }
  EXPECT_EQ(r.front(), nullptr);
  r.publish();
  ASSERT_NE(r.front(), nullptr);
  EXPECT_EQ(*r.front(), 0);
}

TEST(SpscRing, TwoThreadsTenMillion) {
  constexpr std::uint64_t kN = 10'000'000;
  auto r = std::make_unique<flint::SpscRing<std::uint64_t, 1024>>();
  std::thread producer([&] {
    for (std::uint64_t i = 0; i < kN; ++i)
      while (!r->try_push(i)) {
      }
  });
  std::uint64_t expect = 0;
  while (expect < kN) {
    if (const std::uint64_t* v = r->front()) {
      ASSERT_EQ(*v, expect);
      r->pop();
      ++expect;
    }
  }
  producer.join();
}
