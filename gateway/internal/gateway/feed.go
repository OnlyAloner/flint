package gateway

import (
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/client"
	"github.com/OnlyAloner/flint/gateway/internal/market"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// feed is the Gateway seen as the engine session's event handler. A separate
// named type keeps OnAck & co. out of Gateway's public method set.
type feed Gateway

var (
	_ client.Handler   = (*feed)(nil)
	_ client.Lifecycle = (*feed)(nil)
)

func (f *feed) g() *Gateway { return (*Gateway)(f) }

func (f *feed) OnConnect(c *client.Conn) {
	g := f.g()
	ack := c.HelloAck()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.connected = true
	g.ready = false
	g.maxPrice = int64(ack.MaxPriceTicks)
	for _, s := range g.syms {
		s.book.Reset()
	}
	if int(ack.SymbolCount) < len(g.syms) {
		g.log.Warn("engine has fewer symbols than configured", "engine", ack.SymbolCount, "configured", len(g.syms))
	}
	g.metrics.engineConnected.Store(1)
	g.metrics.reconnects.Store(g.sess.Reconnects())
}

func (f *feed) OnDisconnect(err error) {
	g := f.g()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.connected = false
	g.ready = false
	g.metrics.engineConnected.Store(0)
	// The engine cancels our resting orders (CANCEL_ON_DISCONNECT).
	for _, o := range g.orders {
		g.finishLocked(o, "cancelled", "engine disconnected")
	}
	g.broadcastLocked(mustJSON(engineEventJSON{T: "engine", Connected: false}))
}

func (f *feed) OnHelloAck(wire.HelloAck) { f.metrics.count(wire.TypeHelloAck) }

func (f *feed) OnBookLevel(m wire.BookLevel) {
	g := f.g()
	g.metrics.count(wire.TypeBookLevel)
	g.mu.Lock()
	if s := g.sym(m.Symbol); s != nil {
		s.book.Apply(m.Side, m.Price, m.TotalQty, m.OrderCount)
	}
	g.mu.Unlock()
}

func (f *feed) OnSnapshotEnd(wire.SnapshotEnd) {
	g := f.g()
	g.metrics.count(wire.TypeSnapshotEnd)
	g.mu.Lock()
	defer g.mu.Unlock()
	g.ready = true
	for _, s := range g.syms {
		for side := range s.view {
			s.view[side] = append(s.view[side][:0], s.book.Top(wire.Side(side), g.cfg.BookDepth)...)
		}
	}
	// Every browser rebuilds its state from a fresh snapshot.
	for c := range g.clients {
		g.sendLocked(c, g.snapshotLocked(c))
	}
	g.log.Info("engine book snapshot loaded", "levels", g.levelCountLocked())
}

func (g *Gateway) levelCountLocked() int {
	n := 0
	for _, s := range g.syms {
		n += s.book.Depth(wire.Buy) + s.book.Depth(wire.Sell)
	}
	return n
}

func (f *feed) OnTrade(m wire.Trade) {
	g := f.g()
	g.metrics.count(wire.TypeTrade)
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.sym(m.Symbol)
	if s == nil {
		return
	}
	t := tradeJSON{Sym: m.Symbol, P: m.Price, Q: m.Qty, Side: sideStr(m.AggressorSide), TS: int64(m.TsNs / 1e6)}
	s.trades = appendRing(s.trades, t, g.cfg.TradeHistory)
	g.deltaTrades = appendRing(g.deltaTrades, t, 4*g.cfg.TradeHistory)
	s.lastPrice = m.Price
	// Bars are bucketed by arrival time so they line up with the flat bars
	// the flush loop adds while the market is quiet.
	c := s.candles.AddTrade(time.Now().Unix(), m.Price, m.Qty)
	s.markCandle(c)
}

func (s *symState) markCandle(c market.Candle) {
	if s.dirtyFrom == 0 || c.T < s.dirtyFrom {
		s.dirtyFrom = c.T
	}
}

func (f *feed) OnStats(m wire.Stats) {
	g := f.g()
	g.metrics.count(wire.TypeStats)
	g.metrics.setStats(&m)
	st := toStatsJSON(&m)
	g.mu.Lock()
	g.stats = &st
	g.statsHist = appendRing(g.statsHist, st, g.cfg.StatsHistory)
	g.statsDirty = true
	g.mu.Unlock()
}

func (f *feed) OnAck(m wire.Ack) {
	g := f.g()
	g.metrics.count(wire.TypeAck)
	g.mu.Lock()
	defer g.mu.Unlock()
	o := g.orders[m.ClientTag]
	if o == nil {
		return
	}
	g.rtt.RecordDuration(time.Since(o.sent))
	o.id = m.OrderID
	o.status = "open"
	if o.v.closed {
		// The visitor left before the engine accepted the order.
		g.cancelLocked(o)
		return
	}
	g.pushOrderLocked(o, "ack", nil, "")
}

func (f *feed) OnReject(m wire.Reject) {
	g := f.g()
	g.metrics.count(wire.TypeReject)
	g.mu.Lock()
	defer g.mu.Unlock()
	// Only NewOrder tags are registered; a rejected Cancel (e.g. the order
	// filled meanwhile) needs no action.
	if o := g.orders[m.ClientTag]; o != nil {
		g.rtt.RecordDuration(time.Since(o.sent))
		g.finishLocked(o, "rejected", m.Reason.String())
	}
}

func (f *feed) OnFill(m wire.Fill) {
	g := f.g()
	g.metrics.count(wire.TypeFill)
	g.mu.Lock()
	defer g.mu.Unlock()
	o := g.orders[m.ClientTag]
	if o == nil {
		return
	}
	o.leaves = m.Leaves
	liq := "maker"
	if m.Liquidity == wire.Taker {
		liq = "taker"
	}
	fl := fillJSON{Ref: idStr(o.ref), ID: idStr(m.OrderID), Sym: m.Symbol, Side: sideStr(m.Side),
		Price: m.Price, Qty: m.Qty, Liq: liq, TS: int64(m.TsNs / 1e6)}
	o.v.fills = appendRing(o.v.fills, fl, 50)
	if m.Leaves == 0 {
		o.status = "filled"
	}
	g.pushOrderLocked(o, "fill", &fl, "")
	if m.Leaves == 0 {
		g.removeLocked(o)
	}
}

func (f *feed) OnCancelled(m wire.Cancelled) {
	g := f.g()
	g.metrics.count(wire.TypeCancelled)
	g.mu.Lock()
	defer g.mu.Unlock()
	if o := g.orders[m.ClientTag]; o != nil {
		g.finishLocked(o, "cancelled", m.Reason.String())
	}
}

func (f *feed) OnModified(wire.Modified) { f.metrics.count(wire.TypeModified) }

// appendRing appends v and keeps only the newest n elements.
func appendRing[T any](s []T, v T, n int) []T {
	s = append(s, v)
	if len(s) > n {
		// Shift in bulk once the slice is 2n long, so the amortised cost
		// stays O(1) per append.
		if len(s) >= 2*n {
			s = append(s[:0], s[len(s)-n:]...)
		} else {
			return s
		}
	}
	return s
}

// tail returns the newest n elements of a ring kept by appendRing.
func tail[T any](s []T, n int) []T {
	if len(s) > n {
		return s[len(s)-n:]
	}
	return s
}
