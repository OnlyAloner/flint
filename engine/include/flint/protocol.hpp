#pragma once

// Wire structs for docs/PROTOCOL.md. Every struct mirrors the frame byte for
// byte (little-endian host assumed and checked); offsets are pinned by
// static_asserts so a layout change cannot slip through silently.

#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <type_traits>

namespace flint::wire {

static_assert(std::endian::native == std::endian::little, "wire format is little-endian");

inline constexpr std::uint8_t kVersion = 1;
inline constexpr std::size_t kMaxFrame = 512;

enum MsgType : std::uint8_t {
  kHello = 0x01,
  kNewOrder = 0x10,
  kCancel = 0x11,
  kModify = 0x12,
  kAck = 0x20,
  kReject = 0x21,
  kFill = 0x22,
  kCancelled = 0x23,
  kModified = 0x24,
  kTrade = 0x30,
  kBookLevel = 0x31,
  kStats = 0x32,
  kSnapshotEnd = 0x34,
  kHelloAck = 0x40,
  // Internal only (never on the wire): the I/O thread injects it into the
  // input stream so that disconnect handling is journaled and replayable.
  kDisconnect = 0x7F,
};

enum HelloFlags : std::uint32_t {
  kFlagMarketData = 1u << 0,
  kFlagStats = 1u << 1,
  kFlagCancelOnDisconnect = 1u << 2,
};

struct Header {
  std::uint16_t length;
  std::uint8_t type;
  std::uint8_t version;
  std::uint32_t reserved;
};
static_assert(sizeof(Header) == 8);

// ---- client -> engine ------------------------------------------------------

struct Hello {
  Header h;
  std::uint32_t flags;
  std::uint32_t reserved;
};

struct NewOrder {
  Header h;
  std::uint64_t client_tag;
  std::int64_t price;
  std::uint64_t qty;
  std::uint32_t symbol;
  std::uint8_t side;
  std::uint8_t ord_type;
  std::uint8_t tif;
  std::uint8_t reserved;
};

struct Cancel {
  Header h;
  std::uint64_t client_tag;
  std::uint64_t order_id;
  std::uint32_t symbol;
  std::uint32_t reserved;
};

struct Modify {
  Header h;
  std::uint64_t client_tag;
  std::uint64_t order_id;
  std::int64_t new_price;
  std::uint64_t new_qty;
  std::uint32_t symbol;
  std::uint32_t reserved;
};

// ---- engine -> client ------------------------------------------------------

struct OutHeader {
  Header h;
  std::uint64_t in_seq;
  std::uint64_t ts_ns;
};
static_assert(sizeof(OutHeader) == 24);

struct HelloAck {
  OutHeader o;
  std::uint32_t session_id;
  std::uint32_t flags;
  std::uint32_t symbol_count;
  std::uint32_t max_price_ticks;
};

struct Ack {
  OutHeader o;
  std::uint64_t client_tag;
  std::uint64_t order_id;
  std::int64_t price;
  std::uint64_t qty;
  std::uint32_t symbol;
  std::uint8_t side;
  std::uint8_t ord_type;
  std::uint8_t tif;
  std::uint8_t reserved;
};

struct Reject {
  OutHeader o;
  std::uint64_t client_tag;
  std::uint32_t symbol;
  std::uint32_t reason;
};

struct Fill {
  OutHeader o;
  std::uint64_t client_tag;
  std::uint64_t order_id;
  std::int64_t price;
  std::uint64_t qty;
  std::uint64_t leaves;
  std::uint32_t symbol;
  std::uint8_t side;
  std::uint8_t liquidity;
  std::uint16_t reserved;
};

struct Cancelled {
  OutHeader o;
  std::uint64_t client_tag;
  std::uint64_t order_id;
  std::uint64_t cancelled_qty;
  std::uint32_t symbol;
  std::uint32_t reason;
};

struct Modified {
  OutHeader o;
  std::uint64_t client_tag;
  std::uint64_t order_id;
  std::int64_t price;
  std::uint64_t qty;
  std::uint32_t symbol;
  std::uint8_t priority_kept;
  std::uint8_t reserved[3];
};

struct Trade {
  OutHeader o;
  std::uint32_t symbol;
  std::uint8_t aggressor_side;
  std::uint8_t reserved[3];
  std::int64_t price;
  std::uint64_t qty;
  std::uint64_t maker_order_id;
  std::uint64_t taker_order_id;
};

struct BookLevel {
  OutHeader o;
  std::uint32_t symbol;
  std::uint8_t side;
  std::uint8_t reserved[3];
  std::int64_t price;
  std::uint64_t total_qty;
  std::uint32_t order_count;
  std::uint32_t reserved2;
};

struct SnapshotEnd {
  OutHeader o;
  std::uint32_t symbol_count;
  std::uint32_t reserved;
};

struct Stats {
  OutHeader o;
  std::uint64_t msgs_total;
  std::uint64_t trades_total;
  std::uint64_t resting_orders;
  std::uint64_t msgs_last_sec;
  std::uint32_t p50_ns;
  std::uint32_t p99_ns;
  std::uint32_t p999_ns;
  std::uint32_t max_ns;
  std::uint32_t sessions;
  std::uint32_t reserved;
};

// Sizes pinned by PROTOCOL.md.
static_assert(sizeof(Hello) == 16);
static_assert(sizeof(NewOrder) == 40 && offsetof(NewOrder, symbol) == 32 && offsetof(NewOrder, tif) == 38);
static_assert(sizeof(Cancel) == 32 && offsetof(Cancel, symbol) == 24);
static_assert(sizeof(Modify) == 48 && offsetof(Modify, symbol) == 40);
static_assert(sizeof(HelloAck) == 40 && offsetof(HelloAck, max_price_ticks) == 36);
static_assert(sizeof(Ack) == 64 && offsetof(Ack, symbol) == 56 && offsetof(Ack, tif) == 62);
static_assert(sizeof(Reject) == 40 && offsetof(Reject, reason) == 36);
static_assert(sizeof(Fill) == 72 && offsetof(Fill, symbol) == 64 && offsetof(Fill, liquidity) == 69);
static_assert(sizeof(Cancelled) == 56 && offsetof(Cancelled, reason) == 52);
static_assert(sizeof(Modified) == 64 && offsetof(Modified, priority_kept) == 60);
static_assert(sizeof(Trade) == 64 && offsetof(Trade, price) == 32 && offsetof(Trade, taker_order_id) == 56);
static_assert(sizeof(BookLevel) == 56 && offsetof(BookLevel, order_count) == 48);
static_assert(sizeof(SnapshotEnd) == 32);
static_assert(sizeof(Stats) == 80 && offsetof(Stats, p50_ns) == 56 && offsetof(Stats, sessions) == 72);

template <class T>
concept WireMessage = std::is_trivially_copyable_v<T> && std::is_standard_layout_v<T>;

// Expected size of an inbound message type, 0 if the type is not accepted
// from clients.
constexpr std::size_t inbound_size(std::uint8_t type) noexcept {
  switch (type) {
    case kHello: return sizeof(Hello);
    case kNewOrder: return sizeof(NewOrder);
    case kCancel: return sizeof(Cancel);
    case kModify: return sizeof(Modify);
    default: return 0;
  }
}

template <WireMessage T>
T make(std::uint8_t type) noexcept {
  T m;
  std::memset(&m, 0, sizeof m);
  Header& h = reinterpret_cast<Header&>(m);
  h.length = std::uint16_t(sizeof(T));
  h.type = type;
  h.version = kVersion;
  return m;
}

// Unaligned-safe read of a frame into a struct.
template <WireMessage T>
T read(const void* frame) noexcept {
  T m;
  std::memcpy(&m, frame, sizeof m);
  return m;
}

}  // namespace flint::wire
