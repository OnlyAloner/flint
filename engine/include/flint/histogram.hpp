#pragma once

#include <array>
#include <bit>
#include <cstdint>

namespace flint {

// Log-linear latency histogram (HDR-style): values are bucketed by power of
// two, each power split into 2^kSubBits linear sub-buckets, so the relative
// error is below 1/2^kSubBits (~3% with 5 bits) across the whole range.
// Fixed size, no allocation: safe to record from the matching thread.
class Histogram {
 public:
  static constexpr unsigned kSubBits = 5;
  static constexpr unsigned kSub = 1u << kSubBits;
  static constexpr unsigned kMaxExp = 40;  // up to ~1.1e12 ns
  static constexpr unsigned kBuckets = (kMaxExp + 1) * kSub;

  void record(std::uint64_t v) noexcept {
    ++counts_[index(v)];
    ++total_;
    if (v > max_) max_ = v;
  }

  std::uint64_t count() const noexcept { return total_; }
  std::uint64_t max() const noexcept { return max_; }

  // Upper bound of the bucket holding quantile q (0..1).
  std::uint64_t quantile(double q) const noexcept {
    if (total_ == 0) return 0;
    std::uint64_t rank = std::uint64_t(q * double(total_));
    if (rank >= total_) rank = total_ - 1;
    std::uint64_t seen = 0;
    for (unsigned i = 0; i < kBuckets; ++i) {
      seen += counts_[i];
      if (seen > rank) {
        const std::uint64_t hi = upper(i);
        return hi < max_ ? hi : max_;
      }
    }
    return max_;
  }

  void merge(const Histogram& o) noexcept {
    for (unsigned i = 0; i < kBuckets; ++i) counts_[i] += o.counts_[i];
    total_ += o.total_;
    if (o.max_ > max_) max_ = o.max_;
  }

  void reset() noexcept {
    counts_.fill(0);
    total_ = 0;
    max_ = 0;
  }

  static constexpr unsigned index(std::uint64_t v) noexcept {
    if (v < kSub) return unsigned(v);
    const unsigned exp = unsigned(std::bit_width(v)) - kSubBits;  // >= 1
    if (exp > kMaxExp) return kBuckets - 1;
    const unsigned sub = unsigned(v >> (exp - 1)) & (kSub - 1);
    return exp * kSub + sub;
  }

  static constexpr std::uint64_t upper(unsigned i) noexcept {
    const unsigned exp = i / kSub, sub = i % kSub;
    if (exp == 0) return sub;
    return (((std::uint64_t(kSub) | sub) + 1) << (exp - 1)) - 1;
  }

 private:
  std::array<std::uint64_t, kBuckets> counts_{};
  std::uint64_t total_ = 0;
  std::uint64_t max_ = 0;
};

}  // namespace flint
