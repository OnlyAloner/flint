#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <unordered_map>
#include <vector>

#include "flint/order_book.hpp"
#include "flint/protocol.hpp"
#include "flint/types.hpp"

namespace flint {

// Output routing: a real session id (>= 1), or one of the fan-out streams.
inline constexpr SessionId kTargetMarketData = 0;
inline constexpr SessionId kTargetStats = 0xFFFF'FFFFu;

struct EngineConfig {
  std::uint32_t symbols = 3;
  std::uint32_t max_price_ticks = 1u << 18;
  std::uint32_t orders_per_book = 1u << 19;
};

struct StatsSnapshot {
  std::uint64_t msgs_last_sec = 0;
  std::uint32_t p50_ns = 0, p99_ns = 0, p999_ns = 0, max_ns = 0;
  std::uint32_t sessions = 0;
};

// The deterministic core: wire frames in, wire frames out. Owns one order book
// per symbol and translates book events into protocol messages. Holds no
// threads, sockets or clocks of its own — the caller supplies the timestamp
// for each input — which is what makes it trivially testable and replayable
// from the journal.
//
// Sink: void emit(SessionId target, const void* frame, std::size_t len);
template <class Sink>
class Engine {
 public:
  using Book = OrderBook<Engine>;

  Engine(const EngineConfig& cfg, Sink& sink) : cfg_(cfg), sink_(sink) {
    books_.reserve(cfg.symbols);
    for (std::uint32_t s = 1; s <= cfg.symbols; ++s)
      books_.push_back(std::make_unique<Book>(s, cfg.max_price_ticks, cfg.orders_per_book, *this));
  }

  // Apply one validated-size input frame. Returns its sequence number.
  std::uint64_t apply(SessionId session, const std::byte* frame, std::size_t len, std::uint64_t ts_ns) {
    ++in_seq_;
    if (session > max_session_) max_session_ = session;
    ts_ns_ = ts_ns;
    ++msgs_total_;
    const auto type = std::uint8_t(frame[2]);
    if (len != (type == wire::kDisconnect ? sizeof(wire::Header) : wire::inbound_size(type))) return in_seq_;
    switch (type) {
      case wire::kNewOrder: on_new_order(session, wire::read<wire::NewOrder>(frame)); break;
      case wire::kCancel: on_cancel_req(session, wire::read<wire::Cancel>(frame)); break;
      case wire::kModify: on_modify_req(session, wire::read<wire::Modify>(frame)); break;
      case wire::kHello: on_hello(session, wire::read<wire::Hello>(frame)); break;
      case wire::kDisconnect: on_disconnect(session); break;
      default: break;
    }
    return in_seq_;
  }

  // Market-data conflation: with it on, BookLevel updates are held back until
  // end_batch() and each touched level is published once with its final
  // state. Trades and all private messages are never conflated.
  void set_conflate(bool on) {
    for (auto& b : books_) b->set_conflate(on);
  }
  void end_batch() {
    for (auto& b : books_) {
      cur_symbol_ = b->symbol();
      b->publish_levels();
    }
  }

  void emit_stats(const StatsSnapshot& s, std::uint64_t ts_ns) {
    auto m = out<wire::Stats>(wire::kStats);
    m.o.ts_ns = ts_ns;
    m.msgs_total = msgs_total_;
    m.trades_total = trades_total_;
    m.resting_orders = resting();
    m.msgs_last_sec = s.msgs_last_sec;
    m.p50_ns = s.p50_ns;
    m.p99_ns = s.p99_ns;
    m.p999_ns = s.p999_ns;
    m.max_ns = s.max_ns;
    m.sessions = s.sessions;
    send(kTargetStats, m);
  }

  std::uint64_t in_seq() const noexcept { return in_seq_; }
  std::uint64_t msgs_total() const noexcept { return msgs_total_; }
  std::uint64_t trades_total() const noexcept { return trades_total_; }
  std::uint64_t resting() const noexcept {
    std::uint64_t n = 0;
    for (const auto& b : books_) n += b->resting();
    return n;
  }
  const Book& book(SymbolId s) const { return *books_.at(s - 1); }

  // Highest session id ever seen; new connections must get larger ids so a
  // reconnecting client can never inherit somebody else's resting orders.
  SessionId max_session() const noexcept { return max_session_; }

  // ---- snapshot -----------------------------------------------------------
  void save(ByteWriter& w) const {
    w.put<std::uint32_t>(cfg_.symbols);
    w.put<std::uint32_t>(cfg_.max_price_ticks);
    w.put<std::uint32_t>(cfg_.orders_per_book);
    w.put<std::uint32_t>(max_session_);
    w.put<std::uint64_t>(in_seq_);
    w.put<std::uint64_t>(msgs_total_);
    w.put<std::uint64_t>(trades_total_);
    std::vector<SessionFlags> sess;
    for (const auto& [id, flags] : sessions_) sess.push_back({id, flags});
    std::sort(sess.begin(), sess.end(), [](auto& x, auto& y) { return x.session < y.session; });
    w.put_array(sess.data(), sess.size());
    for (const auto& b : books_) b->save(w);
  }

  // Load into a freshly constructed engine with the same configuration.
  bool load(ByteReader& r) {
    std::uint32_t syms, maxp, cap;
    if (!r.get(syms) || !r.get(maxp) || !r.get(cap)) return false;
    if (syms != cfg_.symbols || maxp != cfg_.max_price_ticks || cap != cfg_.orders_per_book) return false;
    std::vector<SessionFlags> sess;
    if (!r.get(max_session_) || !r.get(in_seq_) || !r.get(msgs_total_) || !r.get(trades_total_) ||
        !r.get_array(sess, 1u << 24))
      return false;
    sessions_.clear();
    for (const auto& sf : sess) sessions_[sf.session] = sf.flags;
    for (auto& b : books_)
      if (!b->load(r)) return false;
    return r.done();
  }

  // Sessions that sent Hello and have not disconnected, ascending.
  std::vector<SessionId> open_sessions() const {
    std::vector<SessionId> v;
    v.reserve(sessions_.size());
    for (const auto& [s, flags] : sessions_) v.push_back(s);
    std::sort(v.begin(), v.end());
    return v;
  }
  const EngineConfig& config() const noexcept { return cfg_; }

  // ---- OrderBook listener interface --------------------------------------

  void on_ack(const Order& o, OrdType type, Tif tif) {
    auto m = out<wire::Ack>(wire::kAck);
    m.client_tag = o.client_tag;
    m.order_id = o.id;
    m.price = o.price;
    m.qty = o.qty;
    m.symbol = cur_symbol_;
    m.side = std::uint8_t(o.side);
    m.ord_type = std::uint8_t(type);
    m.tif = std::uint8_t(tif);
    send(o.session, m);
  }

  void on_reject(SessionId session, std::uint64_t tag, SymbolId symbol, RejectReason why) {
    auto m = out<wire::Reject>(wire::kReject);
    m.client_tag = tag;
    m.symbol = symbol;
    m.reason = std::uint32_t(why);
    send(session, m);
  }

  void on_fill(const Order& o, Price px, Qty q, Liquidity liq) {
    auto m = out<wire::Fill>(wire::kFill);
    m.client_tag = o.client_tag;
    m.order_id = o.id;
    m.price = px;
    m.qty = q;
    m.leaves = o.qty;
    m.symbol = cur_symbol_;
    m.side = std::uint8_t(o.side);
    m.liquidity = std::uint8_t(liq);
    send(o.session, m);
  }

  void on_trade(SymbolId symbol, Side aggressor, Price px, Qty q, OrderId maker, OrderId taker) {
    ++trades_total_;
    auto m = out<wire::Trade>(wire::kTrade);
    m.symbol = symbol;
    m.aggressor_side = std::uint8_t(aggressor);
    m.price = px;
    m.qty = q;
    m.maker_order_id = maker;
    m.taker_order_id = taker;
    send(kTargetMarketData, m);
  }

  void on_cancel(const Order& o, Qty q, CancelReason why) {
    auto m = out<wire::Cancelled>(wire::kCancelled);
    m.client_tag = o.client_tag;
    m.order_id = o.id;
    m.cancelled_qty = q;
    m.symbol = cur_symbol_;
    m.reason = std::uint32_t(why);
    send(o.session, m);
  }

  void on_modify(SessionId session, std::uint64_t tag, const Order& o, bool kept) {
    auto m = out<wire::Modified>(wire::kModified);
    m.client_tag = tag;
    m.order_id = o.id;
    m.price = o.price;
    m.qty = o.qty;
    m.symbol = cur_symbol_;
    m.priority_kept = kept ? 1 : 0;
    send(session, m);
  }

  void on_level(SymbolId symbol, Side side, Price px, Qty total, std::uint32_t count) {
    send(kTargetMarketData, level_msg(symbol, side, px, total, count));
  }

 private:
  Book* book_for(SessionId session, std::uint64_t tag, std::uint32_t symbol) {
    if (symbol == 0 || symbol > books_.size()) {
      on_reject(session, tag, symbol, RejectReason::UnknownSymbol);
      return nullptr;
    }
    cur_symbol_ = symbol;
    return books_[symbol - 1].get();
  }

  void on_new_order(SessionId session, const wire::NewOrder& m) {
    Book* b = book_for(session, m.client_tag, m.symbol);
    if (!b) return;
    if (m.side > 1 || m.ord_type > 1 || m.tif > 2)
      return on_reject(session, m.client_tag, m.symbol, RejectReason::BadField);
    b->add(session, m.client_tag, Side(m.side), OrdType(m.ord_type), Tif(m.tif), m.price, m.qty);
  }

  void on_cancel_req(SessionId session, const wire::Cancel& m) {
    if (Book* b = book_for(session, m.client_tag, m.symbol)) b->cancel(session, m.client_tag, m.order_id);
  }

  void on_modify_req(SessionId session, const wire::Modify& m) {
    if (Book* b = book_for(session, m.client_tag, m.symbol))
      b->modify(session, m.client_tag, m.order_id, m.new_price, m.new_qty);
  }

  void on_hello(SessionId session, const wire::Hello& m) {
    sessions_[session] = m.flags;
    auto ack = out<wire::HelloAck>(wire::kHelloAck);
    ack.session_id = session;
    ack.flags = m.flags;
    ack.symbol_count = cfg_.symbols;
    ack.max_price_ticks = cfg_.max_price_ticks;
    send(session, ack);
    if (m.flags & wire::kFlagMarketData) {
      for (const auto& b : books_)
        b->for_each_level([&](Side s, Price p, const Level& lv) {
          send(session, level_msg(b->symbol(), s, p, lv.total, lv.count));
        });
      auto end = out<wire::SnapshotEnd>(wire::kSnapshotEnd);
      end.symbol_count = cfg_.symbols;
      send(session, end);
    }
  }

  void on_disconnect(SessionId session) {
    const auto it = sessions_.find(session);
    if (it == sessions_.end()) return;
    if (it->second & wire::kFlagCancelOnDisconnect) {
      for (auto& b : books_) {
        cur_symbol_ = b->symbol();
        b->cancel_session(session);
      }
    }
    sessions_.erase(it);
  }

  wire::BookLevel level_msg(SymbolId symbol, Side side, Price px, Qty total, std::uint32_t count) {
    auto m = out<wire::BookLevel>(wire::kBookLevel);
    m.symbol = symbol;
    m.side = std::uint8_t(side);
    m.price = px;
    m.total_qty = total;
    m.order_count = count;
    return m;
  }

  template <class T>
  T out(std::uint8_t type) const noexcept {
    T m = wire::make<T>(type);
    m.o.in_seq = in_seq_;
    m.o.ts_ns = ts_ns_;
    return m;
  }

  template <class T>
  void send(SessionId target, const T& m) {
    sink_.emit(target, &m, sizeof m);
  }

  struct SessionFlags {
    SessionId session;
    std::uint32_t flags;
  };

  EngineConfig cfg_;
  Sink& sink_;
  std::vector<std::unique_ptr<Book>> books_;
  std::unordered_map<SessionId, std::uint32_t> sessions_;  // Hello flags
  SymbolId cur_symbol_ = 0;
  SessionId max_session_ = 0;
  std::uint64_t in_seq_ = 0;
  std::uint64_t ts_ns_ = 0;
  std::uint64_t msgs_total_ = 0;
  std::uint64_t trades_total_ = 0;
};

}  // namespace flint
