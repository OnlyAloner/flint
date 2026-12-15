// Differential test: the optimized book against a deliberately naive model
// (std::map + std::list, written for obviousness, not speed). Millions of
// random commands; after every command the trades, cancels and the whole L2
// book must agree.
#include <gtest/gtest.h>

#include <algorithm>
#include <list>
#include <map>
#include <random>
#include <tuple>
#include <unordered_map>
#include <vector>

#include "flint/order_book.hpp"
#include "recorder.hpp"

using namespace flint;
using flint::test::Event;
using flint::test::Recorder;

namespace {

struct RefOrder {
  std::uint64_t tag;
  SessionId session;
  Side side;
  Price price;
  Qty qty;
};

struct RefTrade {
  std::uint64_t maker, taker;
  Price price;
  Qty qty;
  bool operator==(const RefTrade&) const = default;
};

struct RefCancel {
  std::uint64_t tag;
  Qty qty;
  std::uint32_t reason;
  bool operator==(const RefCancel&) const = default;
};

class RefBook {
 public:
  std::vector<RefTrade> trades;
  std::vector<RefCancel> cancels;

  void add(RefOrder o, Tif tif, bool market) {
    if (market) {
      tif = Tif::Ioc;
      o.price = o.side == Side::Buy ? 999 : 1;
    }
    if (tif == Tif::Fok && available(o.side, o.price) < o.qty) {
      cancels.push_back({o.tag, o.qty, 2});
      return;
    }
    match(o);
    if (o.qty == 0) return;
    if (tif == Tif::Gtc) rest(o);
    else cancels.push_back({o.tag, o.qty, 1});
  }

  bool cancel(std::uint64_t tag, std::uint32_t reason = 0) {
    for (auto* side : {&bids_, &asks_})
      for (auto& [p, q] : *side)
        for (auto it = q.begin(); it != q.end(); ++it)
          if (it->tag == tag) {
            cancels.push_back({tag, it->qty, reason});
            q.erase(it);
            if (q.empty()) side->erase(p);
            return true;
          }
    return false;
  }

  void modify(std::uint64_t tag, Price price, Qty qty) {
    RefOrder* o = find(tag);
    if (!o) return;
    if (price == o->price && qty <= o->qty) {
      o->qty = qty;
      return;
    }
    RefOrder copy = *o;
    remove(tag);
    copy.price = price;
    copy.qty = qty;
    match(copy);
    if (copy.qty > 0) rest(copy);
  }

  void cancel_session(SessionId s) {
    std::vector<std::uint64_t> tags;
    for (auto& [p, q] : bids_)
      for (auto& o : q)
        if (o.session == s) tags.push_back(o.tag);
    for (auto& [p, q] : asks_)
      for (auto& o : q)
        if (o.session == s) tags.push_back(o.tag);
    for (auto t : tags) cancel(t, 3);
  }

  // L2 as (side, price, total, count), bids descending then asks ascending.
  std::vector<std::tuple<int, Price, Qty, std::uint32_t>> l2() const {
    std::vector<std::tuple<int, Price, Qty, std::uint32_t>> v;
    for (auto it = bids_.rbegin(); it != bids_.rend(); ++it) v.emplace_back(0, it->first, total(it->second), std::uint32_t(it->second.size()));
    for (auto& [p, q] : asks_) v.emplace_back(1, p, total(q), std::uint32_t(q.size()));
    return v;
  }

 private:
  static Qty total(const std::list<RefOrder>& q) {
    Qty t = 0;
    for (auto& o : q) t += o.qty;
    return t;
  }
  Qty available(Side taker, Price limit) const {
    Qty a = 0;
    if (taker == Side::Buy) {
      for (auto& [p, q] : asks_) if (p <= limit) a += total(q);
    } else {
      for (auto& [p, q] : bids_) if (p >= limit) a += total(q);
    }
    return a;
  }
  void match(RefOrder& t) {
    for (;;) {
      if (t.qty == 0) return;
      std::map<Price, std::list<RefOrder>>& opp = t.side == Side::Buy ? asks_ : bids_;
      if (opp.empty()) return;
      auto lvl = t.side == Side::Buy ? opp.begin() : std::prev(opp.end());
      if (t.side == Side::Buy ? lvl->first > t.price : lvl->first < t.price) return;
      RefOrder& m = lvl->second.front();
      const Qty q = std::min(m.qty, t.qty);
      trades.push_back({m.tag, t.tag, lvl->first, q});
      m.qty -= q;
      t.qty -= q;
      if (m.qty == 0) {
        lvl->second.pop_front();
        if (lvl->second.empty()) opp.erase(lvl);
      }
    }
  }
  void rest(const RefOrder& o) { (o.side == Side::Buy ? bids_ : asks_)[o.price].push_back(o); }
  RefOrder* find(std::uint64_t tag) {
    for (auto* side : {&bids_, &asks_})
      for (auto& [p, q] : *side)
        for (auto& o : q)
          if (o.tag == tag) return &o;
    return nullptr;
  }
  void remove(std::uint64_t tag) {
    for (auto* side : {&bids_, &asks_})
      for (auto& [p, q] : *side)
        for (auto it = q.begin(); it != q.end(); ++it)
          if (it->tag == tag) {
            q.erase(it);
            if (q.empty()) side->erase(p);
            return;
          }
  }
  std::map<Price, std::list<RefOrder>> bids_, asks_;
};

std::vector<std::tuple<int, Price, Qty, std::uint32_t>> l2_of(const OrderBook<Recorder>& b) {
  std::vector<std::tuple<int, Price, Qty, std::uint32_t>> v;
  b.for_each_level([&](Side s, Price p, const Level& lv) { v.emplace_back(int(s), p, lv.total, lv.count); });
  return v;
}

std::uint64_t run_differential(std::uint64_t seed, int steps) {
  std::uint64_t trades_seen = 0;
  Recorder rec;
  OrderBook<Recorder> book(1, 1000, 1 << 16, rec);
  RefBook ref;
  std::mt19937_64 rng(seed);
  auto rnd = [&](std::uint64_t lo, std::uint64_t hi) { return lo + rng() % (hi - lo + 1); };

  std::unordered_map<std::uint64_t, OrderId> id_of;  // tag -> engine id
  std::unordered_map<OrderId, std::uint64_t> tag_of;
  std::unordered_map<std::uint64_t, SessionId> owner;
  std::vector<std::uint64_t> tags;  // every tag ever submitted
  std::uint64_t next_tag = 1;
  Price mid = 500;

  for (int step = 0; step < steps; ++step) {
    rec.clear();
    ref.trades.clear();
    ref.cancels.clear();
    if (rng() % 50 == 0) mid = Price(std::clamp<std::int64_t>(mid + std::int64_t(rnd(0, 20)) - 10, 50, 950));
    const unsigned op = unsigned(rnd(0, 99));
    const SessionId sess = SessionId(rnd(1, 4));

    if (op < 60 || tags.empty()) {
      const std::uint64_t tag = next_tag++;
      const Side side = (rng() & 1) ? Side::Buy : Side::Sell;
      const Price px = mid + std::int64_t(rnd(0, 30)) - 15;
      const Qty qty = rnd(1, 25);
      const unsigned k = unsigned(rnd(0, 99));
      const bool market = k < 4;
      const Tif tif = k < 12 ? Tif::Ioc : (k < 18 ? Tif::Fok : Tif::Gtc);
      book.add(sess, tag, side, market ? OrdType::Market : OrdType::Limit, tif, px, qty);
      ref.add({tag, sess, side, px, qty}, tif, market);
      const OrderId id = rec.last_ack_id();
      id_of[tag] = id;
      tag_of[id] = tag;
      owner[tag] = sess;
      tags.push_back(tag);
    } else if (op < 85) {
      const std::uint64_t tag = tags[rnd(0, tags.size() - 1)];
      const SessionId who = owner[tag];
      book.cancel(who, 0, id_of[tag]);
      ref.cancel(tag);
    } else if (op < 99) {
      const std::uint64_t tag = tags[rnd(0, tags.size() - 1)];
      const SessionId who = owner[tag];
      const Price px = (rng() % 3 == 0) ? mid + std::int64_t(rnd(0, 30)) - 15 : -1;
      const Qty qty = rnd(1, 25);
      const OrderId id = id_of[tag];
      const Order* o = book.find(id);
      const Price use_px = px < 0 ? (o ? o->price : mid) : px;
      book.modify(who, 0, id, use_px, qty);
      ref.modify(tag, use_px, qty);
    } else {
      book.cancel_session(sess);
      ref.cancel_session(sess);
    }

    std::vector<RefTrade> got_trades;
    for (const auto& e : rec.of(Event::Trade)) got_trades.push_back({tag_of[e.id], tag_of[e.other], e.price, e.qty});
    std::vector<RefCancel> got_cancels;
    for (const auto& e : rec.of(Event::Cancel)) got_cancels.push_back({e.tag, e.qty, e.code});

    trades_seen += got_trades.size();
    EXPECT_EQ(got_trades, ref.trades) << "seed " << seed << " step " << step;
    EXPECT_EQ(got_cancels, ref.cancels) << "seed " << seed << " step " << step;
    EXPECT_EQ(l2_of(book), ref.l2()) << "seed " << seed << " step " << step;
    if (::testing::Test::HasFailure()) return trades_seen;
  }
  return trades_seen;
}

}  // namespace

TEST(Differential, RandomCommandsAgreeWithNaiveModel) {
  std::uint64_t trades = 0;
  for (std::uint64_t seed = 1; seed <= 20 && !HasFailure(); ++seed) trades += run_differential(seed, 50'000);
  EXPECT_GT(trades, 100'000u);  // the flow really exercises matching
}
