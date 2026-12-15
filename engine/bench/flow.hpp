#pragma once

// Synthetic order flow that looks like a liquid instrument: most orders land
// within a few ticks of a drifting mid, a fraction are marketable, and a large
// share of resting orders get cancelled (real books see far more cancels than
// trades).

#include <cstdint>
#include <random>
#include <vector>

#include "flint/protocol.hpp"
#include "flint/types.hpp"

namespace flint::bench {

struct Input {
  std::uint32_t session;
  std::uint16_t len;
  alignas(8) std::byte data[48];
};

inline std::vector<Input> make_flow(std::size_t n, std::uint64_t seed, std::uint32_t symbols = 1) {
  std::mt19937_64 rng(seed);
  std::vector<Input> v;
  v.reserve(n);
  std::vector<std::uint64_t> live;  // engine ids are predictable: we only cancel by guessed ids
  double mid = 100'000;
  std::uint64_t tag = 0;
  std::normal_distribution<double> off(0.0, 6.0);
  std::uint32_t next_slot = 0;
  for (std::size_t i = 0; i < n; ++i) {
    mid += (double(rng() % 3) - 1.0) * 0.3;
    Input in{};
    in.session = 1 + std::uint32_t(rng() % 8);
    const unsigned k = unsigned(rng() % 100);
    if (k < 35 && next_slot > 0) {
      auto m = wire::make<wire::Cancel>(wire::kCancel);
      m.client_tag = ++tag;
      m.symbol = 1 + std::uint32_t(rng() % symbols);
      m.order_id = (1ull << 32) | (rng() % next_slot);  // may be stale: realistic reject path
      in.len = sizeof m;
      std::memcpy(in.data, &m, sizeof m);
    } else {
      auto m = wire::make<wire::NewOrder>(wire::kNewOrder);
      m.client_tag = ++tag;
      m.symbol = 1 + std::uint32_t(rng() % symbols);
      m.side = std::uint8_t(rng() & 1);
      const double d = std::abs(off(rng));
      const bool marketable = k >= 92;
      const double px = m.side == 0 ? (marketable ? mid + d : mid - 1 - d) : (marketable ? mid - d : mid + 1 + d);
      m.price = Price(px);
      m.qty = 1 + rng() % 100;
      m.tif = marketable ? 1 : 0;
      in.len = sizeof m;
      std::memcpy(in.data, &m, sizeof m);
      ++next_slot;
    }
    v.push_back(in);
  }
  return v;
}

}  // namespace flint::bench
