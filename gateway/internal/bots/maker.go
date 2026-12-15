package bots

import (
	"math"
	"math/rand/v2"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

type slotState uint8

const (
	slotEmpty   slotState = iota
	slotPending           // NewOrder sent, not yet acked
	slotLive              // resting
	slotBusy              // Modify or Cancel in flight
)

// slot is one quote: level i on one side.
type slot struct {
	state slotState
	tag   uint64 // the order's NewOrder tag (fills and cancels carry it)
	id    uint64
	price int64
	qty   uint64
	busy  uint64 // tag of the Modify/Cancel in flight, if any
}

type slotRef struct {
	side wire.Side
	lvl  int
}

// makerParams differ per maker, so the book is made of distinct styles
// rather than one strategy cloned thirty times.
type makerParams struct {
	baseBps float64 // half-spread at level 0 in a calm market
	volMult float64 // extra half-spread per bp/√s of realized volatility
	gapBps  float64 // distance between successive levels
	skew    float64 // inventory skew: full inventory shifts quotes by skew × spread
	lean    float64 // how much quotes lean with recent trade flow
	size0   float64 // typical size at level 0
	maxInv  int64   // inventory limit (lots)
}

// maker is a market maker in the Avellaneda–Stoikov spirit, adapted to a
// demo that must look like a real book:
//
//   - it does NOT know the fundamental value; it quotes around the observed
//     microprice, nudged in the direction of recent trade flow;
//   - inventory shifts both sides away from the position (long → lower
//     quotes, to sell more and buy less) and shrinks the side that would add
//     to it; at the limit it stops quoting that side and unwinds with IOC;
//   - the spread widens with realized volatility and, for a while, after each
//     fill ("toxicity": getting filled is bad news for a maker);
//   - deeper levels are wider apart, larger and re-priced less eagerly;
//   - spare message budget goes into size updates that keep queue priority,
//     the way real market makers generate most of an exchange's messages.
type maker struct {
	*base
	sym    uint32
	feed   *Feed
	levels int
	p      makerParams
	rng    *rand.Rand
	cr     credits

	connected bool
	bids      []quote // plan buffers, reused every tick
	asks      []quote
	ref       float64 // last usable reference price (cold start: the symbol's mid)
	inv       int64   // position in lots, + long
	tox       float64 // extra half-spread in bp after recent fills, decays
	lastClear time.Time

	slots  [2][]slot
	byTag  map[uint64]slotRef   // order tag → slot
	modTag map[uint64]slotRef   // in-flight Modify/Cancel tag → slot
	ioc    map[uint64]wire.Side // unwind orders in flight
}

func newMaker(b *base, sym uint32, feed *Feed, mid int64, levels int, rate float64, seed uint64) *maker {
	r := rand.New(rand.NewPCG(seed, uint64(sym)))
	size0 := 8 * math.Exp(0.6*r.NormFloat64())
	m := &maker{base: b, sym: sym, feed: feed, levels: levels, rng: r, ref: float64(mid),
		cr:     credits{rate: rate, burst: max(5, rate/50)},
		byTag:  make(map[uint64]slotRef),
		modTag: make(map[uint64]slotRef),
		ioc:    make(map[uint64]wire.Side),
		p: makerParams{
			baseBps: 0.4 + 1.6*r.Float64(),
			volMult: 0.1 + 0.2*r.Float64(),
			gapBps:  0.6 + 1.4*r.Float64(),
			skew:    0.3 + 0.7*r.Float64(),
			lean:    0.5 * r.Float64(),
			size0:   size0,
			maxInv:  int64(math.Max(50, 60*size0)),
		},
	}
	for s := range m.slots {
		m.slots[s] = make([]slot, levels)
	}
	m.bids, m.asks = make([]quote, levels), make([]quote, levels)
	return m
}

// quote is where one level should be and how big; qty 0 means "pull it".
type quote struct {
	price int64
	qty   uint64
}

// plan computes the desired ladder from the current view.
func (m *maker) plan(v *View, bids, asks []quote) {
	if micro, ok := v.Micro(); ok && v.Ready {
		m.ref = micro
	}
	ref := m.ref
	bp := ref / 1e4                            // one basis point in ticks
	sig := math.Min(math.Max(v.VolBps, 1), 15) // a crazy estimate must not blow the book open
	half := math.Max(0.5, (m.p.baseBps+m.p.volMult*sig+m.tox)*bp)
	gap := math.Max(1, math.Round(m.p.gapBps*bp))
	invFrac := math.Max(-1, math.Min(1, float64(m.inv)/float64(m.p.maxInv)))
	r := ref - invFrac*m.p.skew*2*half + m.p.lean*v.Flow*half

	bid0 := int64(math.Floor(r - half))
	ask0 := int64(math.Ceil(r + half))
	if ask0 <= bid0 {
		ask0 = bid0 + 1
	}
	// Never quote through the opposite side: a maker that crosses is a taker.
	if v.Ask > 0 && bid0 >= v.Ask {
		bid0 = v.Ask - 1
	}
	if v.Bid > 0 && ask0 <= v.Bid {
		ask0 = v.Bid + 1
	}
	// Size multipliers: shrink the side that would add to the position.
	bidMul, askMul := 1.0, 1.0
	if invFrac > 0.5 {
		bidMul = math.Max(0, 1-(invFrac-0.5)/0.5)
	}
	if invFrac < -0.5 {
		askMul = math.Max(0, 1-(-invFrac-0.5)/0.5)
	}
	for i := range m.levels {
		// Level spacing grows slowly with depth: tight near the touch.
		off := int64(i)*int64(gap) + int64(i*i/8)
		sz := m.p.size0 * (1 + 0.45*float64(i))
		bids[i] = quote{bid0 - off, uint64(math.Round(sz * bidMul))}
		if bids[i].price < 1 { // no room below: leave the level empty
			bids[i] = quote{1, 0}
		}
		asks[i] = quote{ask0 + off, uint64(math.Round(sz * askMul))}
	}
}

func (m *maker) jitter(q uint64) uint64 {
	if q == 0 {
		return 0
	}
	x := float64(q) * math.Exp(0.35*m.rng.NormFloat64())
	if m.rng.IntN(60) == 0 {
		x *= 6 // the occasional size that makes people look
	}
	return uint64(math.Max(1, math.Round(x)))
}

// step runs once per worker tick (2 ms): fold in engine events, re-plan,
// send. Everything queued here leaves in one write when the worker flushes.
func (m *maker) step(now time.Time) {
	for _, ev := range m.drain() {
		switch ev.kind {
		case evConnect:
			m.connected = true
		case evDisconnect:
			m.connected = false
			m.reset() // the engine cancelled everything on disconnect
		default:
			m.apply(ev)
		}
	}
	m.cr.refill(now)
	m.tox *= 0.99 // half-life ~0.14 s
	if !m.connected {
		return
	}
	v := m.feed.View(m.sym)
	m.plan(v, m.bids, m.asks)
	m.unwind(now, v)
	m.requote(m.bids, m.asks)
}

func (m *maker) reset() {
	for s := range m.slots {
		clear(m.slots[s])
	}
	clear(m.byTag)
	clear(m.modTag)
	clear(m.ioc)
}

func (m *maker) slot(r slotRef) *slot { return &m.slots[r.side][r.lvl] }

func (m *maker) free(r slotRef) {
	s := m.slot(r)
	delete(m.byTag, s.tag)
	if s.busy != 0 {
		delete(m.modTag, s.busy) // a late answer to it is now meaningless
	}
	*s = slot{}
}

func (m *maker) onFill(side wire.Side, qty uint64) {
	if side == wire.Buy {
		m.inv += int64(qty)
	} else {
		m.inv -= int64(qty)
	}
	m.tox = math.Min(m.tox+0.3*float64(qty)/m.p.size0, 4)
}

func (m *maker) apply(ev event) {
	switch ev.kind {
	case evAck:
		if r, ok := m.byTag[ev.tag]; ok {
			s := m.slot(r)
			s.id = ev.id
			if s.state == slotPending {
				s.state = slotLive
			}
		}
	case evFill:
		if side, ok := m.ioc[ev.tag]; ok {
			if side == wire.Buy {
				m.inv += int64(ev.qty)
			} else {
				m.inv -= int64(ev.qty)
			}
			if ev.leaves == 0 {
				delete(m.ioc, ev.tag)
			}
			return
		}
		if r, ok := m.byTag[ev.tag]; ok {
			m.onFill(r.side, ev.qty)
			s := m.slot(r)
			s.qty = ev.leaves
			if ev.leaves == 0 {
				m.free(r)
			}
		}
	case evCancelled:
		delete(m.ioc, ev.tag)
		if r, ok := m.byTag[ev.tag]; ok {
			m.free(r)
		}
	case evModified:
		if r, ok := m.modTag[ev.tag]; ok {
			delete(m.modTag, ev.tag)
			s := m.slot(r)
			s.price, s.qty, s.state, s.busy = ev.price, ev.qty, slotLive, 0
			if ev.qty == 0 {
				m.free(r)
			}
		}
	case evReject:
		if r, ok := m.modTag[ev.tag]; ok { // Modify/Cancel raced a fill
			delete(m.modTag, ev.tag)
			s := m.slot(r)
			s.state, s.busy = slotLive, 0
			if wire.RejectReason(ev.reason) == wire.RejectUnknownOrder {
				m.free(r)
			}
			return
		}
		delete(m.ioc, ev.tag)
		if r, ok := m.byTag[ev.tag]; ok {
			m.free(r)
		}
	}
}

// unwind trims a position at its limit with an IOC at the touch.
func (m *maker) unwind(now time.Time, v *View) {
	if len(m.ioc) > 0 || now.Sub(m.lastClear) < 250*time.Millisecond {
		return
	}
	excess := m.inv
	if excess < 0 {
		excess = -excess
	}
	if excess < m.p.maxInv*85/100 || !m.cr.take() {
		return
	}
	m.lastClear = now
	qty := uint64(excess - m.p.maxInv/2)
	tag := m.nextTag()
	o := wire.NewOrder{ClientTag: tag, Symbol: m.sym, Qty: qty, TIF: wire.IOC}
	switch {
	case m.inv > 0 && v.Bid > 0:
		o.Side, o.Price = wire.Sell, v.Bid
	case m.inv < 0 && v.Ask > 0:
		o.Side, o.Price = wire.Buy, v.Ask
	default:
		return
	}
	if m.newOrder(o) {
		m.ioc[tag] = o.Side
	}
}

// requote moves the ladder towards the plan: fill empty levels, re-price
// levels that drifted past their hysteresis, pull levels the plan zeroed,
// then spend spare budget on size updates.
func (m *maker) requote(bids, asks []quote) {
	first := wire.Side(m.rng.IntN(2)) // no side gets the budget first every time
	for k := range 2 {
		side := first ^ wire.Side(k)
		plan := bids
		if side == wire.Sell {
			plan = asks
		}
		for lvl := range m.levels {
			s := &m.slots[side][lvl]
			want := plan[lvl]
			switch s.state {
			case slotEmpty:
				if want.qty == 0 || !m.cr.take() {
					continue
				}
				tag := m.nextTag()
				q := m.jitter(want.qty)
				if m.newOrder(wire.NewOrder{ClientTag: tag, Price: want.price, Qty: q, Symbol: m.sym, Side: side}) {
					*s = slot{state: slotPending, tag: tag, price: want.price, qty: q}
					m.byTag[tag] = slotRef{side, lvl}
				}
			case slotLive:
				if want.qty == 0 {
					if m.cr.take() {
						m.sendCancel(slotRef{side, lvl})
					}
					continue
				}
				drift := s.price - want.price
				if drift < 0 {
					drift = -drift
				}
				hyst := int64(1 + lvl/4) // deep quotes are re-priced lazily
				if drift < hyst || !m.cr.take() {
					continue
				}
				m.sendModify(slotRef{side, lvl}, want.price, m.jitter(want.qty))
			}
		}
	}
	// Spare budget: size updates. Shrinking keeps queue priority.
	for tries := 4 * m.levels; m.cr.n >= 1 && tries > 0; tries-- {
		r := slotRef{wire.Side(m.rng.IntN(2)), m.rng.IntN(m.levels)}
		s := m.slot(r)
		if s.state != slotLive {
			continue
		}
		m.cr.take()
		switch {
		case m.rng.IntN(8) == 0:
			m.sendCancel(r)
		case s.qty > 1 && m.rng.IntN(2) == 0:
			m.sendModify(r, s.price, s.qty-uint64(1+m.rng.IntN(int(s.qty-1))))
		default:
			plan := bids
			if r.side == wire.Sell {
				plan = asks
			}
			m.sendModify(r, s.price, m.jitter(max(plan[r.lvl].qty, 1)))
		}
	}
}

func (m *maker) sendModify(r slotRef, price int64, qty uint64) {
	s := m.slot(r)
	tag := m.nextTag()
	if m.modify(wire.Modify{ClientTag: tag, OrderID: s.id, NewPrice: price, NewQty: max(qty, 1), Symbol: m.sym}) {
		s.state, s.busy = slotBusy, tag
		m.modTag[tag] = r
	}
}

func (m *maker) sendCancel(r slotRef) {
	s := m.slot(r)
	tag := m.nextTag()
	if m.cancel(wire.Cancel{ClientTag: tag, OrderID: s.id, Symbol: m.sym}) {
		s.state, s.busy = slotBusy, tag
		m.modTag[tag] = r
	}
}
