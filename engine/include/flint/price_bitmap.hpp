#pragma once

#include <bit>
#include <cassert>
#include <cstdint>
#include <vector>

namespace flint {

// Three-level bitmap over price indices [0, 64^3). Answers "nearest non-empty
// price level at or above / at or below i" in at most 6 word operations,
// independent of how far away that level is. This is what keeps best-price
// recovery O(1) after the top level of a sparse book is swept.
class PriceBitmap {
 public:
  static constexpr std::uint32_t kMaxSize = 64u * 64u * 64u;  // 262'144
  static constexpr std::int64_t kNone = -1;

  explicit PriceBitmap(std::uint32_t size) : size_(size) {
    assert(size > 0 && size <= kMaxSize);
    l0_.assign((size + 63) / 64, 0);
    l1_.assign((l0_.size() + 63) / 64, 0);
  }

  std::uint32_t size() const noexcept { return size_; }

  bool test(std::uint32_t i) const noexcept { return (l0_[i >> 6] >> (i & 63)) & 1u; }

  void set(std::uint32_t i) noexcept {
    l0_[i >> 6] |= bit(i);
    l1_[i >> 12] |= bit(i >> 6);
    l2_ |= bit(i >> 12);
  }

  void clear(std::uint32_t i) noexcept {
    std::uint64_t& w0 = l0_[i >> 6];
    w0 &= ~bit(i);
    if (w0 != 0) return;
    std::uint64_t& w1 = l1_[i >> 12];
    w1 &= ~bit(i >> 6);
    if (w1 != 0) return;
    l2_ &= ~bit(i >> 12);
  }

  // Smallest set index >= i, or kNone.
  std::int64_t next_at_or_above(std::uint32_t i) const noexcept {
    if (i >= size_) return kNone;
    // Same l0 word.
    std::uint64_t w = l0_[i >> 6] & (~0ull << (i & 63));
    if (w) return (std::int64_t(i >> 6) << 6) | std::countr_zero(w);
    // Same l1 word, later l0 words.
    const std::uint32_t j = (i >> 6) + 1;  // next l0 word index
    if ((j & 63) != 0) {
      w = l1_[j >> 6] & (~0ull << (j & 63));
      if (w) return first_in_l0((std::uint32_t(j >> 6) << 6) | std::countr_zero(w));
    }
    // Later l1 words via l2.
    const std::uint32_t k = (j + 63) >> 6;  // next l1 word index not yet covered
    if (k >= 64) return kNone;
    w = l2_ & (~0ull << k);
    if (!w) return kNone;
    const std::uint32_t l1i = std::countr_zero(w);
    return first_in_l0((l1i << 6) | std::countr_zero(l1_[l1i]));
  }

  // Largest set index <= i, or kNone.
  std::int64_t prev_at_or_below(std::uint32_t i) const noexcept {
    if (i >= size_) i = size_ - 1;
    std::uint64_t w = l0_[i >> 6] & mask_upto(i & 63);
    if (w) return (std::int64_t(i >> 6) << 6) | (63 - std::countl_zero(w));
    const std::uint32_t j = i >> 6;  // current l0 word; look at words < j
    if ((j & 63) != 0) {
      w = l1_[j >> 6] & mask_upto((j & 63) - 1);
      if (w) return last_in_l0((std::uint32_t(j >> 6) << 6) | (63 - std::countl_zero(w)));
    }
    const std::uint32_t k = j >> 6;  // current l1 word; look at words < k
    if (k == 0) return kNone;
    w = l2_ & mask_upto(k - 1);
    if (!w) return kNone;
    const std::uint32_t l1i = 63 - std::countl_zero(w);
    return last_in_l0((l1i << 6) | (63 - std::countl_zero(l1_[l1i])));
  }

 private:
  static constexpr std::uint64_t bit(std::uint32_t i) noexcept { return 1ull << (i & 63); }
  // Bits [0, b] set.
  static constexpr std::uint64_t mask_upto(std::uint32_t b) noexcept {
    return b >= 63 ? ~0ull : ((1ull << (b + 1)) - 1);
  }
  std::int64_t first_in_l0(std::uint32_t word) const noexcept {
    return (std::int64_t(word) << 6) | std::countr_zero(l0_[word]);
  }
  std::int64_t last_in_l0(std::uint32_t word) const noexcept {
    return (std::int64_t(word) << 6) | (63 - std::countl_zero(l0_[word]));
  }

  std::uint32_t size_;
  std::vector<std::uint64_t> l0_;
  std::vector<std::uint64_t> l1_;
  std::uint64_t l2_ = 0;
};

}  // namespace flint
