package bots

import (
	"context"
	"log/slog"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/client"
	"github.com/OnlyAloner/flint/gateway/internal/market"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// View is what a bot can see of one symbol's public market, published every
// few milliseconds (so bots react with a realistic, small delay).
type View struct {
	Ready          bool
	Bid, Ask       int64 // 0 if that side is empty
	BidQty, AskQty uint64
	Last           int64   // last trade price, 0 before the first trade
	Trades         uint64  // cumulative trade count (a Hawkes trigger)
	Volume         uint64  // cumulative traded quantity (whales pace on it)
	Flow           float64 // EWMA of trade signs, buy aggressor = +1, in [-1, 1]
	VolBps         float64 // realized volatility of the mid, bp per √s (sampled every 0.5 s)
	Ret1s          float64 // log return of the mid over ~1 s
}

// Micro returns the size-weighted microprice (leans towards the thinner
// side), falling back to the last trade when a side is missing.
func (v *View) Micro() (float64, bool) {
	switch {
	case v.Bid > 0 && v.Ask > 0:
		bq, aq := float64(v.BidQty), float64(v.AskQty)
		if bq+aq == 0 {
			return float64(v.Bid+v.Ask) / 2, true
		}
		return (float64(v.Bid)*aq + float64(v.Ask)*bq) / (bq + aq), true
	case v.Last > 0:
		return float64(v.Last), true
	case v.Bid > 0:
		return float64(v.Bid), true
	case v.Ask > 0:
		return float64(v.Ask), true
	}
	return 0, false
}

// Feed is one market-data session shared by every bot of the process: it
// rebuilds the L2 books and publishes a View per symbol.
type Feed struct {
	sess *client.Session
	syms map[uint32]*symFeed
	list []*symFeed
}

type symFeed struct {
	mu     sync.Mutex // guards book and the trade fields (read goroutine vs publisher)
	book   market.Book
	ready  bool
	last   int64
	trades uint64
	volume uint64
	flow   float64

	// publisher-only state
	prevMid   float64
	varPerSec float64    // EWMA of squared log returns, scaled to 1 s
	hist      [2]float64 // mid ring, one sample per 0.5 s
	histN     int

	view atomic.Pointer[View]
}

// NewFeed creates the feed; Run connects it.
func NewFeed(addr string, symbols []uint32, log *slog.Logger) *Feed {
	f := &Feed{syms: make(map[uint32]*symFeed)}
	for _, s := range symbols {
		sf := &symFeed{}
		sf.view.Store(&View{})
		f.syms[s] = sf
		f.list = append(f.list, sf)
	}
	f.sess = client.NewSession(client.Config{Addr: addr, Flags: wire.FlagMarketData,
		Logger: log.With("bot", "feed")}, (*feedHandler)(f))
	return f
}

// View returns the latest published view of a symbol.
func (f *Feed) View(sym uint32) *View { return f.syms[sym].view.Load() }

// Run keeps the session alive and publishes views until ctx ends.
func (f *Feed) Run(ctx context.Context) {
	go func() { _ = f.sess.Run(ctx) }()
	pub := time.NewTicker(2 * time.Millisecond)
	defer pub.Stop()
	n := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-pub.C:
			n++
			for _, sf := range f.list {
				// Sampling the mid at 0.5 s, not every tick, keeps bid-ask
				// bounce out of the volatility estimate: otherwise a wide
				// spread looks volatile, makers widen further, and so on.
				sf.publish(n%250 == 0)
			}
		}
	}
}

func (sf *symFeed) publish(sample bool) {
	sf.mu.Lock()
	v := View{Ready: sf.ready, Last: sf.last, Trades: sf.trades, Volume: sf.volume, Flow: sf.flow}
	if lv := sf.book.Top(wire.Buy, 1); len(lv) > 0 {
		v.Bid, v.BidQty = lv[0].Price, lv[0].Qty
	}
	if lv := sf.book.Top(wire.Sell, 1); len(lv) > 0 {
		v.Ask, v.AskQty = lv[0].Price, lv[0].Qty
	}
	sf.mu.Unlock()

	if v.Bid > 0 && v.Ask > 0 && sample {
		mid := float64(v.Bid+v.Ask) / 2
		if sf.prevMid > 0 {
			r := math.Log(mid / sf.prevMid)
			sf.varPerSec = 0.95*sf.varPerSec + 0.05*(r*r*2) // 2 samples per second, ~10 s memory
		}
		sf.prevMid = mid
		sf.hist[sf.histN%len(sf.hist)] = mid
		sf.histN++
	}
	if sf.histN >= len(sf.hist) && sf.prevMid > 0 {
		old := sf.hist[sf.histN%len(sf.hist)] // ~1 s ago
		v.Ret1s = math.Log(sf.prevMid / old)
	}
	if math.IsNaN(sf.varPerSec) || math.IsInf(sf.varPerSec, 0) {
		sf.varPerSec = 0 // never let one bad sample poison every agent
	}
	v.VolBps = math.Sqrt(sf.varPerSec) * 1e4
	sf.view.Store(&v)
}

// feedHandler receives engine events on the session's read goroutine.
type feedHandler Feed

func (h *feedHandler) reset() {
	for _, sf := range h.list {
		sf.mu.Lock()
		sf.book.Reset()
		sf.ready = false
		sf.mu.Unlock()
	}
}

func (h *feedHandler) OnConnect(*client.Conn)     { h.reset() }
func (h *feedHandler) OnDisconnect(error)         { h.reset() }
func (h *feedHandler) OnHelloAck(wire.HelloAck)   {}
func (h *feedHandler) OnAck(wire.Ack)             {}
func (h *feedHandler) OnReject(wire.Reject)       {}
func (h *feedHandler) OnFill(wire.Fill)           {}
func (h *feedHandler) OnCancelled(wire.Cancelled) {}
func (h *feedHandler) OnModified(wire.Modified)   {}
func (h *feedHandler) OnStats(wire.Stats)         {}

func (h *feedHandler) OnBookLevel(m wire.BookLevel) {
	if sf := h.syms[m.Symbol]; sf != nil {
		sf.mu.Lock()
		sf.book.Apply(m.Side, m.Price, m.TotalQty, m.OrderCount)
		sf.mu.Unlock()
	}
}

func (h *feedHandler) OnTrade(m wire.Trade) {
	if sf := h.syms[m.Symbol]; sf != nil {
		s := 1.0
		if m.AggressorSide == wire.Sell {
			s = -1
		}
		sf.mu.Lock()
		sf.last = m.Price
		sf.trades++
		sf.volume += m.Qty
		sf.flow += 0.02 * (s - sf.flow)
		sf.mu.Unlock()
	}
}

func (h *feedHandler) OnSnapshotEnd(wire.SnapshotEnd) {
	for _, sf := range h.list {
		sf.mu.Lock()
		sf.ready = true
		sf.mu.Unlock()
	}
}
