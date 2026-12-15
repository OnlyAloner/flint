#pragma once

#include <cstdint>

namespace flint {

using Price = std::int64_t;     // integer ticks
using Qty = std::uint64_t;      // integer lots
using OrderId = std::uint64_t;  // (generation << 32) | slot
using SymbolId = std::uint32_t;
using SessionId = std::uint32_t;

enum class Side : std::uint8_t { Buy = 0, Sell = 1 };
enum class OrdType : std::uint8_t { Limit = 0, Market = 1 };
enum class Tif : std::uint8_t { Gtc = 0, Ioc = 1, Fok = 2 };
enum class Liquidity : std::uint8_t { Maker = 0, Taker = 1 };

enum class RejectReason : std::uint32_t {
  UnknownSymbol = 1,
  BadPrice = 2,
  BadQty = 3,
  UnknownOrder = 4,
  NotOwner = 5,
  BadField = 6,
  BookFull = 7,
};

enum class CancelReason : std::uint32_t {
  User = 0,
  IocRemainder = 1,
  FokNotFillable = 2,
  Disconnect = 3,
};

constexpr Side opposite(Side s) noexcept { return s == Side::Buy ? Side::Sell : Side::Buy; }

inline constexpr Qty kMaxQty = 1'000'000'000;
inline constexpr std::uint32_t kNullIndex = 0xFFFF'FFFFu;

}  // namespace flint
