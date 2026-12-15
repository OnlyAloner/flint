#include <benchmark/benchmark.h>

#include "flint/order_book.hpp"
#include "flint/price_bitmap.hpp"
#include "flint/spsc_ring.hpp"

using namespace flint;

namespace {

struct NoopListener {
  std::uint64_t n = 0;
  void on_ack(const Order&, OrdType, Tif) { ++n; }
  void on_reject(SessionId, std::uint64_t, SymbolId, RejectReason) { ++n; }
  void on_fill(const Order&, Price, Qty, Liquidity) { ++n; }
  void on_trade(SymbolId, Side, Price, Qty, OrderId, OrderId) { ++n; }
  void on_cancel(const Order&, Qty, CancelReason) { ++n; }
  void on_modify(SessionId, std::uint64_t, const Order&, bool) { ++n; }
  void on_level(SymbolId, Side, Price, Qty, std::uint32_t) { ++n; }
};

}  // namespace

// Add a resting order and cancel it: the most common pair in real flow.
static void BM_AddCancel(benchmark::State& st) {
  NoopListener l;
  OrderBook<NoopListener> b(1, 1u << 18, 1u << 16, l);
  for (int i = 0; i < 1000; ++i) b.add(1, 0, Side::Buy, OrdType::Limit, Tif::Gtc, 99'000 + i % 50, 10);
  for (auto _ : st) {
    b.add(1, 0, Side::Sell, OrdType::Limit, Tif::Gtc, 101'000, 10);
    // Slot reuse is LIFO, so the order we just added is the newest generation of the last freed slot.
    const Order* o = nullptr;
    b.for_each_order(Side::Sell, 101'000, [&](const Order& x) { o = &x; });
    b.cancel(1, 0, o->id);
  }
  benchmark::DoNotOptimize(l.n);
}
BENCHMARK(BM_AddCancel);

// N makers rest at one level, then one IOC sweeps them all. Items = orders
// processed (N makers + 1 taker); every maker produces a trade and two fills.
static void BM_RestAndSweep(benchmark::State& st) {
  NoopListener l;
  OrderBook<NoopListener> b(1, 1u << 18, 1u << 16, l);
  const int depth = int(st.range(0));
  for (auto _ : st) {
    for (int i = 0; i < depth; ++i) b.add(1, 0, Side::Sell, OrdType::Limit, Tif::Gtc, 100'000, 1);
    b.add(2, 0, Side::Buy, OrdType::Limit, Tif::Ioc, 100'000, Qty(depth));
  }
  st.SetItemsProcessed(st.iterations() * (depth + 1));
  benchmark::DoNotOptimize(l.n);
}
BENCHMARK(BM_RestAndSweep)->Arg(1)->Arg(16)->Arg(256);

// Best-price recovery when the top level is swept and the next one is far.
static void BM_BitmapNextFar(benchmark::State& st) {
  PriceBitmap m(PriceBitmap::kMaxSize);
  m.set(250'000);
  std::uint32_t q = 10;
  for (auto _ : st) {
    benchmark::DoNotOptimize(m.next_at_or_above(q));
    q = (q + 7) & 0xFFFF;
  }
}
BENCHMARK(BM_BitmapNextFar);

static void BM_SpscPingPong(benchmark::State& st) {
  SpscRing<std::uint64_t, 1024> r;
  std::uint64_t i = 0;
  for (auto _ : st) {
    r.try_push(i++);
    benchmark::DoNotOptimize(r.front());
    r.pop();
  }
}
BENCHMARK(BM_SpscPingPong);
