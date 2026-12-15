#include <gtest/gtest.h>

#include <cstring>
#include <random>
#include <vector>

#include "flint/engine.hpp"
#include "flint/protocol.hpp"

using namespace flint;

namespace {

struct Captured {
  SessionId target;
  std::vector<std::byte> frame;
  std::uint8_t type() const { return std::uint8_t(frame[2]); }
  template <class T>
  T as() const { return wire::read<T>(frame.data()); }
};

struct VecSink {
  std::vector<Captured> out;
  void emit(SessionId t, const void* f, std::size_t n) {
    const auto* b = static_cast<const std::byte*>(f);
    out.push_back({t, std::vector<std::byte>(b, b + n)});
  }
  std::vector<Captured> of(std::uint8_t type) const {
    std::vector<Captured> v;
    for (auto& c : out)
      if (c.type() == type) v.push_back(c);
    return v;
  }
};

template <class T>
std::vector<std::byte> bytes(const T& m) {
  std::vector<std::byte> v(sizeof m);
  std::memcpy(v.data(), &m, sizeof m);
  return v;
}

std::vector<std::byte> new_order(std::uint64_t tag, std::uint32_t sym, Side s, Price px, Qty q,
                                 Tif tif = Tif::Gtc, OrdType t = OrdType::Limit) {
  auto m = wire::make<wire::NewOrder>(wire::kNewOrder);
  m.client_tag = tag;
  m.symbol = sym;
  m.side = std::uint8_t(s);
  m.price = px;
  m.qty = q;
  m.tif = std::uint8_t(tif);
  m.ord_type = std::uint8_t(t);
  return bytes(m);
}

std::vector<std::byte> hello(std::uint32_t flags) {
  auto m = wire::make<wire::Hello>(wire::kHello);
  m.flags = flags;
  return bytes(m);
}

std::vector<std::byte> disconnect() {
  wire::Header h{sizeof(wire::Header), wire::kDisconnect, wire::kVersion, 0};
  return bytes(h);
}

struct Rig {
  VecSink sink;
  Engine<VecSink> eng{EngineConfig{2, 1000, 1024}, sink};
  std::uint64_t ts = 1000;
  void in(SessionId s, const std::vector<std::byte>& f) { eng.apply(s, f.data(), f.size(), ++ts); }
};

}  // namespace

TEST(Engine, AckFillTradeRouting) {
  Rig r;
  r.in(1, new_order(11, 1, Side::Sell, 100, 5));
  r.in(2, new_order(22, 1, Side::Buy, 100, 3));
  const auto acks = r.sink.of(wire::kAck);
  ASSERT_EQ(acks.size(), 2u);
  EXPECT_EQ(acks[0].target, 1u);
  EXPECT_EQ(acks[0].as<wire::Ack>().client_tag, 11u);
  const auto fills = r.sink.of(wire::kFill);
  ASSERT_EQ(fills.size(), 2u);
  EXPECT_EQ(fills[0].target, 1u);  // maker
  EXPECT_EQ(fills[0].as<wire::Fill>().leaves, 2u);
  EXPECT_EQ(fills[0].as<wire::Fill>().liquidity, 0);
  EXPECT_EQ(fills[1].target, 2u);  // taker
  EXPECT_EQ(fills[1].as<wire::Fill>().client_tag, 22u);
  const auto trades = r.sink.of(wire::kTrade);
  ASSERT_EQ(trades.size(), 1u);
  EXPECT_EQ(trades[0].target, kTargetMarketData);
  const auto t = trades[0].as<wire::Trade>();
  EXPECT_EQ(t.o.in_seq, 2u);
  EXPECT_EQ(t.price, 100);
  EXPECT_EQ(t.qty, 3u);
  EXPECT_EQ(t.aggressor_side, std::uint8_t(Side::Buy));
  EXPECT_EQ(t.o.h.length, sizeof(wire::Trade));
  EXPECT_EQ(t.o.h.version, wire::kVersion);
}

TEST(Engine, RejectsBadInput) {
  Rig r;
  r.in(1, new_order(1, 9, Side::Buy, 100, 1));                  // unknown symbol
  auto bad = new_order(2, 1, Side::Buy, 100, 1);
  bad[36] = std::byte{7};                                        // side = 7
  r.in(1, bad);
  r.in(1, new_order(3, 1, Side::Buy, 5000, 1));                  // price out of range
  const auto rj = r.sink.of(wire::kReject);
  ASSERT_EQ(rj.size(), 3u);
  EXPECT_EQ(rj[0].as<wire::Reject>().reason, std::uint32_t(RejectReason::UnknownSymbol));
  EXPECT_EQ(rj[1].as<wire::Reject>().reason, std::uint32_t(RejectReason::BadField));
  EXPECT_EQ(rj[2].as<wire::Reject>().reason, std::uint32_t(RejectReason::BadPrice));
  EXPECT_EQ(rj[2].as<wire::Reject>().client_tag, 3u);
}

TEST(Engine, HelloSnapshotThenSnapshotEnd) {
  Rig r;
  r.in(1, new_order(1, 1, Side::Buy, 100, 2));
  r.in(1, new_order(2, 1, Side::Buy, 100, 3));
  r.in(1, new_order(3, 2, Side::Sell, 200, 4));
  r.sink.out.clear();
  r.in(5, hello(wire::kFlagMarketData));
  ASSERT_EQ(r.sink.out.size(), 4u);
  EXPECT_EQ(r.sink.out[0].type(), wire::kHelloAck);
  const auto ack = r.sink.out[0].as<wire::HelloAck>();
  EXPECT_EQ(ack.session_id, 5u);
  EXPECT_EQ(ack.symbol_count, 2u);
  EXPECT_EQ(ack.max_price_ticks, 1000u);
  const auto l1 = r.sink.out[1].as<wire::BookLevel>();
  EXPECT_EQ(r.sink.out[1].target, 5u);  // snapshot is private to the subscriber
  EXPECT_EQ(l1.symbol, 1u);
  EXPECT_EQ(l1.total_qty, 5u);
  EXPECT_EQ(l1.order_count, 2u);
  EXPECT_EQ(r.sink.out[2].as<wire::BookLevel>().symbol, 2u);
  EXPECT_EQ(r.sink.out[3].type(), wire::kSnapshotEnd);
}

TEST(Engine, CancelOnDisconnectOnlyWhenRequested) {
  Rig r;
  r.in(1, hello(wire::kFlagCancelOnDisconnect));
  r.in(2, hello(0));
  r.in(1, new_order(1, 1, Side::Buy, 100, 1));
  r.in(1, new_order(2, 2, Side::Sell, 300, 1));
  r.in(2, new_order(3, 1, Side::Buy, 99, 1));
  r.sink.out.clear();
  r.in(1, disconnect());
  r.in(2, disconnect());
  const auto c = r.sink.of(wire::kCancelled);
  ASSERT_EQ(c.size(), 2u);
  EXPECT_EQ(c[0].as<wire::Cancelled>().reason, std::uint32_t(CancelReason::Disconnect));
  EXPECT_EQ(c[1].as<wire::Cancelled>().symbol, 2u);
  EXPECT_EQ(r.eng.resting(), 1u);
  EXPECT_TRUE(r.eng.open_sessions().empty());
}

TEST(Engine, ModifyKeepsIdAndReportsPriority) {
  Rig r;
  r.in(1, new_order(1, 1, Side::Buy, 100, 10));
  const OrderId id = r.sink.of(wire::kAck)[0].as<wire::Ack>().order_id;
  auto m = wire::make<wire::Modify>(wire::kModify);
  m.client_tag = 77;
  m.order_id = id;
  m.symbol = 1;
  m.new_price = 100;
  m.new_qty = 4;
  r.in(1, bytes(m));
  m.new_price = 101;
  r.in(1, bytes(m));
  const auto mods = r.sink.of(wire::kModified);
  ASSERT_EQ(mods.size(), 2u);
  EXPECT_EQ(mods[0].as<wire::Modified>().priority_kept, 1);
  EXPECT_EQ(mods[1].as<wire::Modified>().priority_kept, 0);
  EXPECT_EQ(mods[1].as<wire::Modified>().order_id, id);
  EXPECT_EQ(mods[1].as<wire::Modified>().client_tag, 77u);
}

// The core property behind the journal: same inputs, same outputs, bit for
// bit (timestamps come from the caller, so pass identical ones).
TEST(Engine, DeterministicOutputForSameInput) {
  std::mt19937_64 rng(42);
  std::vector<std::pair<SessionId, std::vector<std::byte>>> inputs;
  std::uint64_t tag = 0;
  for (int i = 0; i < 20'000; ++i) {
    const SessionId s = SessionId(1 + rng() % 3);
    if (rng() % 10 < 7) {
      inputs.emplace_back(s, new_order(++tag, 1 + std::uint32_t(rng() % 2), (rng() & 1) ? Side::Buy : Side::Sell,
                                       Price(480 + rng() % 40), 1 + rng() % 9, Tif(rng() % 3)));
    } else {
      auto c = wire::make<wire::Cancel>(wire::kCancel);
      c.symbol = 1 + std::uint32_t(rng() % 2);
      c.order_id = ((1ull + rng() % 3) << 32) | (rng() % 64);
      inputs.emplace_back(s, bytes(c));
    }
  }
  auto run = [&] {
    VecSink sink;
    Engine<VecSink> e(EngineConfig{2, 1000, 4096}, sink);
    std::uint64_t ts = 0;
    for (auto& [s, f] : inputs) e.apply(s, f.data(), f.size(), ++ts);
    return sink.out;
  };
  const auto a = run(), b = run();
  ASSERT_EQ(a.size(), b.size());
  for (std::size_t i = 0; i < a.size(); ++i) {
    ASSERT_EQ(a[i].target, b[i].target);
    ASSERT_EQ(a[i].frame, b[i].frame) << "output " << i;
  }
  EXPECT_GT(a.size(), inputs.size());
}
