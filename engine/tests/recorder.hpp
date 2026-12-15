#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "flint/order_book.hpp"

namespace flint::test {

// Records book events as compact structs for assertions.
struct Event {
  enum Kind { Ack, Reject, Fill, Trade, Cancel, Modify, Level } kind;
  SessionId session = 0;
  std::uint64_t tag = 0;
  OrderId id = 0;
  Price price = 0;
  Qty qty = 0;
  Qty leaves = 0;
  std::uint32_t code = 0;  // reject/cancel reason, liquidity, side, count...
  OrderId other = 0;       // taker id on trades
};

struct Recorder {
  std::vector<Event> ev;

  void on_ack(const Order& o, OrdType, Tif) { ev.push_back({Event::Ack, o.session, o.client_tag, o.id, o.price, o.qty}); }
  void on_reject(SessionId s, std::uint64_t tag, SymbolId, RejectReason r) {
    ev.push_back({Event::Reject, s, tag, 0, 0, 0, 0, std::uint32_t(r)});
  }
  void on_fill(const Order& o, Price px, Qty q, Liquidity l) {
    ev.push_back({Event::Fill, o.session, o.client_tag, o.id, px, q, o.qty, std::uint32_t(l)});
  }
  void on_trade(SymbolId, Side aggr, Price px, Qty q, OrderId maker, OrderId taker) {
    ev.push_back({Event::Trade, 0, 0, maker, px, q, 0, std::uint32_t(aggr), taker});
  }
  void on_cancel(const Order& o, Qty q, CancelReason r) {
    ev.push_back({Event::Cancel, o.session, o.client_tag, o.id, o.price, q, 0, std::uint32_t(r)});
  }
  void on_modify(SessionId s, std::uint64_t tag, const Order& o, bool kept) {
    ev.push_back({Event::Modify, s, tag, o.id, o.price, o.qty, 0, kept ? 1u : 0u});
  }
  void on_level(SymbolId, Side side, Price px, Qty total, std::uint32_t count) {
    ev.push_back({Event::Level, 0, 0, 0, px, total, count, std::uint32_t(side)});
  }

  std::vector<Event> of(Event::Kind k) const {
    std::vector<Event> out;
    for (const auto& e : ev)
      if (e.kind == k) out.push_back(e);
    return out;
  }
  OrderId last_ack_id() const {
    for (auto it = ev.rbegin(); it != ev.rend(); ++it)
      if (it->kind == Event::Ack) return it->id;
    return 0;
  }
  void clear() { ev.clear(); }
};

}  // namespace flint::test
