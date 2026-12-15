#pragma once

#include <cassert>
#include <cstdint>
#include <utility>
#include <vector>

#include "flint/bytes.hpp"
#include "flint/price_bitmap.hpp"
#include "flint/types.hpp"

namespace flint {

// One resting (or in-flight) order. Lives in a pre-allocated pool; levels are
// intrusive doubly linked lists of pool indices, so the hot path never
// allocates and never touches a hash map.
struct Order {
  OrderId id = 0;           // (generation << 32) | slot
  std::uint64_t client_tag = 0;
  Price price = 0;
  Qty qty = 0;              // remaining
  SessionId session = 0;
  std::uint32_t prev = kNullIndex;
  std::uint32_t next = kNullIndex;
  Side side = Side::Buy;
  bool live = false;
};

struct Level {
  std::uint32_t head = kNullIndex;
  std::uint32_t tail = kNullIndex;
  std::uint32_t count = 0;
  bool dirty = false;
  Qty total = 0;
};

// Listener is a compile-time interface (no virtual calls on the hot path):
//   void on_ack(const Order&, OrdType, Tif);
//   void on_reject(SessionId, std::uint64_t client_tag, SymbolId, RejectReason);
//   void on_fill(const Order&, Price, Qty, Liquidity);        // order.qty == leaves
//   void on_trade(SymbolId, Side aggressor, Price, Qty, OrderId maker, OrderId taker);
//   void on_cancel(const Order&, Qty cancelled, CancelReason);
//   void on_modify(SessionId, std::uint64_t request_tag, const Order&, bool priority_kept);
//   void on_level(SymbolId, Side, Price, Qty total, std::uint32_t count);
//
// Price-time priority, single-threaded by design: one matching thread owns
// the book, so there are no locks or atomics here at all.
template <class Listener>
class OrderBook {
 public:
  OrderBook(SymbolId symbol, std::uint32_t max_price_ticks, std::uint32_t capacity, Listener& listener)
      : symbol_(symbol),
        max_price_(max_price_ticks),
        listener_(listener),
        pool_(capacity),
        bid_levels_(max_price_ticks),
        ask_levels_(max_price_ticks),
        bid_map_(max_price_ticks),
        ask_map_(max_price_ticks) {
    assert(max_price_ticks >= 2 && max_price_ticks <= PriceBitmap::kMaxSize);
    free_.reserve(capacity);
    for (std::uint32_t i = capacity; i-- > 0;) free_.push_back(i);
    dirty_.reserve(64);
  }

  OrderBook(const OrderBook&) = delete;
  OrderBook& operator=(const OrderBook&) = delete;

  SymbolId symbol() const noexcept { return symbol_; }
  std::uint32_t max_price() const noexcept { return max_price_; }
  std::size_t resting() const noexcept { return pool_.size() - free_.size(); }
  Price best_bid() const noexcept { return best_bid_; }  // -1 if empty
  Price best_ask() const noexcept { return best_ask_; }  // -1 if empty

  const Level& level(Side s, Price p) const noexcept { return levels(s)[std::size_t(p)]; }

  const Order* find(OrderId id) const noexcept {
    const std::uint32_t slot = std::uint32_t(id);
    if (slot >= pool_.size()) return nullptr;
    const Order& o = pool_[slot];
    return (o.live && o.id == id) ? &o : nullptr;
  }

  // ---- commands -----------------------------------------------------------

  void add(SessionId session, std::uint64_t tag, Side side, OrdType type, Tif tif, Price price, Qty qty) {
    if (qty == 0 || qty > kMaxQty) return listener_.on_reject(session, tag, symbol_, RejectReason::BadQty);
    if (type == OrdType::Market) {
      tif = Tif::Ioc;
      price = side == Side::Buy ? Price(max_price_ - 1) : 1;
    } else if (!valid_price(price)) {
      return listener_.on_reject(session, tag, symbol_, RejectReason::BadPrice);
    }
    if (free_.empty()) return listener_.on_reject(session, tag, symbol_, RejectReason::BookFull);

    Order& o = alloc();
    o.client_tag = tag;
    o.price = price;
    o.qty = qty;
    o.session = session;
    o.side = side;
    listener_.on_ack(o, type, tif);

    if (tif == Tif::Fok && !can_fill(side, price, qty)) {
      listener_.on_cancel(o, o.qty, CancelReason::FokNotFillable);
      release(o);
      return;
    }

    match(o);

    if (o.qty > 0) {
      if (tif == Tif::Gtc) {
        rest(o);
      } else {
        listener_.on_cancel(o, o.qty, CancelReason::IocRemainder);
        release(o);
      }
    } else {
      release(o);
    }
    end_command();
  }

  void cancel(SessionId session, std::uint64_t tag, OrderId id) {
    Order* o = lookup(id);
    if (!o) return listener_.on_reject(session, tag, symbol_, RejectReason::UnknownOrder);
    if (o->session != session) return listener_.on_reject(session, tag, symbol_, RejectReason::NotOwner);
    cancel_resting(*o, CancelReason::User);
    end_command();
  }

  void modify(SessionId session, std::uint64_t tag, OrderId id, Price new_price, Qty new_qty) {
    Order* op = lookup(id);
    if (!op) return listener_.on_reject(session, tag, symbol_, RejectReason::UnknownOrder);
    if (op->session != session) return listener_.on_reject(session, tag, symbol_, RejectReason::NotOwner);
    if (new_qty == 0 || new_qty > kMaxQty) return listener_.on_reject(session, tag, symbol_, RejectReason::BadQty);
    if (!valid_price(new_price)) return listener_.on_reject(session, tag, symbol_, RejectReason::BadPrice);
    Order& o = *op;

    if (new_price == o.price && new_qty <= o.qty) {
      // Pure size reduction keeps queue position.
      Level& lv = levels(o.side)[std::size_t(o.price)];
      lv.total -= o.qty - new_qty;
      o.qty = new_qty;
      mark_dirty(o.side, o.price);
      listener_.on_modify(session, tag, o, true);
      end_command();
      return;
    }

    // Cancel/replace semantics: loses priority, may trade if it now crosses.
    unlink(o);
    o.price = new_price;
    o.qty = new_qty;
    match(o);
    listener_.on_modify(session, tag, o, false);
    if (o.qty > 0) {
      rest(o);
    } else {
      release(o);
    }
    end_command();
  }

  // Cancel every resting order owned by `session` (cancel-on-disconnect).
  // O(resting orders); disconnects are rare, so no per-session index is kept
  // on the hot path.
  void cancel_session(SessionId session) {
    for (Side s : {Side::Buy, Side::Sell}) {
      const PriceBitmap& map = bitmap(s);
      std::int64_t p = map.next_at_or_above(1);
      while (p != PriceBitmap::kNone) {
        std::uint32_t idx = levels(s)[std::size_t(p)].head;
        while (idx != kNullIndex) {
          Order& o = pool_[idx];
          idx = o.next;
          if (o.session == session) cancel_resting(o, CancelReason::Disconnect);
        }
        p = map.next_at_or_above(std::uint32_t(p) + 1);
      }
    }
    end_command();
  }

  // Visit every non-empty level: fn(Side, Price, const Level&). Bids best
  // first, then asks best first.
  template <class Fn>
  void for_each_level(Fn&& fn) const {
    for (std::int64_t p = best_bid_; p > 0; p = bid_map_.prev_at_or_below(std::uint32_t(p) - 1))
      fn(Side::Buy, Price(p), bid_levels_[std::size_t(p)]);
    for (std::int64_t p = best_ask_; p > 0; p = ask_map_.next_at_or_above(std::uint32_t(p) + 1))
      fn(Side::Sell, Price(p), ask_levels_[std::size_t(p)]);
  }

  // Visit orders of one level in time priority.
  template <class Fn>
  void for_each_order(Side s, Price p, Fn&& fn) const {
    for (std::uint32_t i = levels(s)[std::size_t(p)].head; i != kNullIndex; i = pool_[i].next) fn(pool_[i]);
  }

  // Conflation (see end_command): publish level updates only on
  // publish_levels() instead of after every command.
  void set_conflate(bool on) noexcept { conflate_ = on; }
  void publish_levels() { flush_levels(); }

  // ---- snapshot -----------------------------------------------------------
  // Captures everything that influences future outputs: the generation of
  // every pool slot (future order ids), the free-list order (which slot the
  // next order gets) and the resting orders in queue order.

  struct SnapOrder {
    std::uint64_t id, client_tag;
    Price price;
    Qty qty;
    SessionId session;
    std::uint8_t side;
    std::uint8_t pad[3];
  };

  void save(ByteWriter& w) const {
    w.put<std::uint32_t>(symbol_);
    w.put<std::uint32_t>(max_price_);
    w.put<std::uint64_t>(pool_.size());
    std::vector<std::uint32_t> gens(pool_.size());
    for (std::size_t i = 0; i < pool_.size(); ++i) gens[i] = std::uint32_t(pool_[i].id >> 32);
    w.put_array(gens.data(), gens.size());
    w.put_array(free_.data(), free_.size());
    std::vector<SnapOrder> orders;
    orders.reserve(resting());
    for_each_level([&](Side s, Price p, const Level&) {
      for_each_order(s, p, [&](const Order& o) {
        orders.push_back({o.id, o.client_tag, o.price, o.qty, o.session, std::uint8_t(o.side), {}});
      });
    });
    w.put_array(orders.data(), orders.size());
  }

  // Load into a freshly constructed book with the same configuration.
  bool load(ByteReader& r) {
    std::uint32_t sym, maxp;
    std::uint64_t cap;
    if (!r.get(sym) || !r.get(maxp) || !r.get(cap)) return false;
    if (sym != symbol_ || maxp != max_price_ || cap != pool_.size() || resting() != 0) return false;
    std::vector<std::uint32_t> gens, freelist;
    std::vector<SnapOrder> orders;
    if (!r.get_array(gens, pool_.size()) || gens.size() != pool_.size()) return false;
    if (!r.get_array(freelist, pool_.size())) return false;
    if (!r.get_array(orders, pool_.size()) || freelist.size() + orders.size() != pool_.size()) return false;
    for (std::size_t i = 0; i < pool_.size(); ++i) {
      pool_[i] = Order{};
      pool_[i].id = (std::uint64_t(gens[i]) << 32) | i;
    }
    for (const SnapOrder& so : orders) {
      const std::uint32_t slot = std::uint32_t(so.id);
      if (slot >= pool_.size() || pool_[slot].live || so.id != pool_[slot].id || !valid_price(so.price) ||
          so.qty == 0 || so.side > 1)
        return false;
      Order& o = pool_[slot];
      o.client_tag = so.client_tag;
      o.price = so.price;
      o.qty = so.qty;
      o.session = so.session;
      o.side = Side(so.side);
      o.live = true;
      rest(o);  // in saved order => same queue positions
    }
    for (std::uint32_t slot : freelist)
      if (slot >= pool_.size() || pool_[slot].live) return false;
    free_ = std::move(freelist);
    for (auto& d : dirty_) levels(d.side)[std::size_t(d.price)].dirty = false;
    dirty_.clear();
    return true;
  }

 private:
  bool valid_price(Price p) const noexcept { return p >= 1 && p < Price(max_price_); }

  std::vector<Level>& levels(Side s) noexcept { return s == Side::Buy ? bid_levels_ : ask_levels_; }
  const std::vector<Level>& levels(Side s) const noexcept { return s == Side::Buy ? bid_levels_ : ask_levels_; }
  PriceBitmap& bitmap(Side s) noexcept { return s == Side::Buy ? bid_map_ : ask_map_; }
  const PriceBitmap& bitmap(Side s) const noexcept { return s == Side::Buy ? bid_map_ : ask_map_; }

  Order* lookup(OrderId id) noexcept { return const_cast<Order*>(std::as_const(*this).find(id)); }

  Order& alloc() noexcept {
    const std::uint32_t slot = free_.back();
    free_.pop_back();
    Order& o = pool_[slot];
    const std::uint64_t gen = (o.id >> 32) + 1;
    o.id = (gen << 32) | slot;
    o.prev = o.next = kNullIndex;
    o.live = true;
    return o;
  }

  void release(Order& o) noexcept {
    o.live = false;
    free_.push_back(std::uint32_t(o.id));
  }

  std::uint32_t slot_of(const Order& o) const noexcept { return std::uint32_t(o.id); }

  void mark_dirty(Side s, Price p) {
    Level& lv = levels(s)[std::size_t(p)];
    if (!lv.dirty) {
      lv.dirty = true;
      dirty_.push_back({s, p});
    }
  }

  // Level updates are published at the end of every command, or — with
  // conflation on — only when the owner calls flush_levels(), e.g. once per
  // batch of inputs: a level touched by 50 commands in a batch produces one
  // update with its final state. Updates carry absolute state, so a
  // conflated stream is exactly as correct, just with fewer intermediate
  // states.
  void end_command() {
    if (!conflate_) flush_levels();
  }

  void flush_levels() {
    for (const auto& d : dirty_) {
      Level& lv = levels(d.side)[std::size_t(d.price)];
      lv.dirty = false;
      listener_.on_level(symbol_, d.side, d.price, lv.total, lv.count);
    }
    dirty_.clear();
  }

  // Append to the tail of its price level.
  void rest(Order& o) {
    Level& lv = levels(o.side)[std::size_t(o.price)];
    const std::uint32_t slot = slot_of(o);
    o.next = kNullIndex;
    o.prev = lv.tail;
    if (lv.tail != kNullIndex) pool_[lv.tail].next = slot; else lv.head = slot;
    lv.tail = slot;
    if (lv.count++ == 0) {
      bitmap(o.side).set(std::uint32_t(o.price));
      if (o.side == Side::Buy) {
        if (o.price > best_bid_) best_bid_ = o.price;
      } else if (best_ask_ < 0 || o.price < best_ask_) {
        best_ask_ = o.price;
      }
    }
    lv.total += o.qty;
    mark_dirty(o.side, o.price);
  }

  void unlink(Order& o) {
    Level& lv = levels(o.side)[std::size_t(o.price)];
    if (o.prev != kNullIndex) pool_[o.prev].next = o.next; else lv.head = o.next;
    if (o.next != kNullIndex) pool_[o.next].prev = o.prev; else lv.tail = o.prev;
    o.prev = o.next = kNullIndex;
    lv.total -= o.qty;
    if (--lv.count == 0) level_emptied(o.side, o.price);
    mark_dirty(o.side, o.price);
  }

  void level_emptied(Side s, Price p) {
    bitmap(s).clear(std::uint32_t(p));
    if (s == Side::Buy) {
      if (p == best_bid_) best_bid_ = bid_map_.prev_at_or_below(std::uint32_t(p - 1));
    } else if (p == best_ask_) {
      best_ask_ = ask_map_.next_at_or_above(std::uint32_t(p + 1));
    }
  }

  void cancel_resting(Order& o, CancelReason why) {
    unlink(o);
    const Qty q = o.qty;
    listener_.on_cancel(o, q, why);
    release(o);
  }

  bool crosses(Side taker, Price limit) const noexcept {
    if (taker == Side::Buy) return best_ask_ > 0 && best_ask_ <= limit;
    return best_bid_ > 0 && best_bid_ >= limit;
  }

  // FOK pre-check: is there enough opposite liquidity within the limit?
  bool can_fill(Side taker, Price limit, Qty want) const noexcept {
    Qty seen = 0;
    if (taker == Side::Buy) {
      for (std::int64_t p = best_ask_; p > 0 && p <= limit; p = ask_map_.next_at_or_above(std::uint32_t(p) + 1)) {
        seen += ask_levels_[std::size_t(p)].total;
        if (seen >= want) return true;
      }
    } else {
      for (std::int64_t p = best_bid_; p > 0 && p >= limit; p = bid_map_.prev_at_or_below(std::uint32_t(p) - 1)) {
        seen += bid_levels_[std::size_t(p)].total;
        if (seen >= want) return true;
      }
    }
    return false;
  }

  // Sweep the opposite side while the taker crosses. Trades print at the
  // maker's price.
  void match(Order& t) {
    const Side ms = opposite(t.side);
    std::vector<Level>& book = levels(ms);
    while (t.qty > 0 && crosses(t.side, t.price)) {
      const Price px = t.side == Side::Buy ? best_ask_ : best_bid_;
      Level& lv = book[std::size_t(px)];
      while (t.qty > 0 && lv.head != kNullIndex) {
        Order& m = pool_[lv.head];
        const Qty q = m.qty < t.qty ? m.qty : t.qty;
        m.qty -= q;
        t.qty -= q;
        lv.total -= q;
        mark_dirty(ms, px);
        listener_.on_trade(symbol_, t.side, px, q, m.id, t.id);
        listener_.on_fill(m, px, q, Liquidity::Maker);
        listener_.on_fill(t, px, q, Liquidity::Taker);
        if (m.qty == 0) {
          lv.head = m.next;
          if (lv.head != kNullIndex) pool_[lv.head].prev = kNullIndex; else lv.tail = kNullIndex;
          --lv.count;
          release(m);
        }
      }
      if (lv.count == 0) level_emptied(ms, px);
    }
  }

  struct DirtyLevel {
    Side side;
    Price price;
  };

  SymbolId symbol_;
  std::uint32_t max_price_;
  Listener& listener_;
  std::vector<Order> pool_;
  std::vector<std::uint32_t> free_;
  std::vector<Level> bid_levels_;
  std::vector<Level> ask_levels_;
  PriceBitmap bid_map_;
  PriceBitmap ask_map_;
  Price best_bid_ = -1;
  Price best_ask_ = -1;
  std::vector<DirtyLevel> dirty_;
  bool conflate_ = false;
};

}  // namespace flint
