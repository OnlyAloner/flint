package bots

import (
	"context"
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

// maker quotes `levels` price levels on each side around the fair value and
// keeps them there with Modify, occasionally re-sizing or pulling a quote.
type maker struct {
	*base
	sym    uint32
	fair   *Fair
	levels int
	edge   float64 // extra half-spread in units of the base spread
	rng    *rand.Rand
	cr     credits

	slots  [2][]slot
	byTag  map[uint64]slotRef // order tag → slot
	modTag map[uint64]slotRef // in-flight Modify tag → slot
}

func newMaker(b *base, sym uint32, fair *Fair, levels int, rate float64, seed uint64) *maker {
	m := &maker{base: b, sym: sym, fair: fair, levels: levels,
		rng:    rand.New(rand.NewPCG(seed, uint64(sym))),
		cr:     credits{rate: rate, burst: max(5, rate/10)},
		byTag:  make(map[uint64]slotRef),
		modTag: make(map[uint64]slotRef),
	}
	m.edge = m.rng.Float64()
	for s := range m.slots {
		m.slots[s] = make([]slot, levels)
	}
	return m
}

// target is where level lvl of a side should rest given the fair value.
func (m *maker) target(side wire.Side, lvl int, fair int64) int64 {
	unit := max(1, float64(fair)*0.0001) // 1 bp in ticks, at least one tick
	half := math.Round(unit * (1 + m.edge))
	gap := math.Max(1, math.Round(unit*(1.2+m.edge))) // makers interleave levels
	off := int64(half + gap*float64(lvl))
	if side == wire.Buy {
		return max(1, fair-off)
	}
	return fair + off
}

func (m *maker) size() uint64 {
	// Deeper levels and the odd whale make the book look organic.
	q := math.Exp(m.rng.NormFloat64()*0.8 + 3.2)
	if m.rng.IntN(40) == 0 {
		q *= 8
	}
	return uint64(max(1, math.Round(q)))
}

func (m *maker) loop(ctx context.Context) {
	t := time.NewTicker(10 * time.Millisecond)
	defer t.Stop()
	connected := false
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-m.events:
			switch ev.kind {
			case evConnect:
				connected = true
			case evDisconnect:
				connected = false
				m.reset() // the engine cancelled everything on disconnect
			default:
				m.apply(ev)
			}
		case now := <-t.C:
			m.cr.refill(now)
			if connected {
				m.requote()
			}
		}
	}
}

func (m *maker) reset() {
	for s := range m.slots {
		clear(m.slots[s])
	}
	clear(m.byTag)
	clear(m.modTag)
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
		if r, ok := m.byTag[ev.tag]; ok {
			s := m.slot(r)
			s.qty = ev.leaves
			if ev.leaves == 0 {
				m.free(r)
			}
		}
	case evCancelled:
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
		if r, ok := m.byTag[ev.tag]; ok {
			m.free(r)
		}
	}
}

// requote spends this tick's credits: fill empty levels first, then move
// stale quotes, then add noise (re-size or pull a random quote).
func (m *maker) requote() {
	fair := m.fair.Get()
	first := wire.Side(m.rng.IntN(2)) // no side gets the budget first every time
	for k := range 2 {
		side := first ^ wire.Side(k)
		for lvl := range m.levels {
			s := &m.slots[side][lvl]
			want := m.target(side, lvl, fair)
			switch s.state {
			case slotEmpty:
				if !m.cr.take() {
					return
				}
				tag := m.nextTag()
				q := m.size() * uint64(1+lvl/2)
				if m.newOrder(wire.NewOrder{ClientTag: tag, Price: want, Qty: q, Symbol: m.sym, Side: side}) {
					*s = slot{state: slotPending, tag: tag, price: want, qty: q}
					m.byTag[tag] = slotRef{side, lvl}
				}
			case slotLive:
				drift := s.price - want
				if drift < 0 {
					drift = -drift
				}
				if drift == 0 || (drift < 2 && m.rng.IntN(4) != 0) {
					continue
				}
				if !m.cr.take() {
					return
				}
				m.sendModify(slotRef{side, lvl}, want, m.size()*uint64(1+lvl/2))
			}
		}
	}
	// Spare budget: realistic churn. Shrinking keeps queue priority.
	for tries := 4 * m.levels; m.cr.n >= 1 && tries > 0; tries-- {
		r := slotRef{wire.Side(m.rng.IntN(2)), m.rng.IntN(m.levels)}
		s := m.slot(r)
		if s.state != slotLive {
			continue // in flight; try another quote rather than waste the tick
		}
		m.cr.take()
		switch {
		case m.rng.IntN(5) == 0:
			tag := m.nextTag()
			if m.cancel(wire.Cancel{ClientTag: tag, OrderID: s.id, Symbol: m.sym}) {
				s.state, s.busy = slotBusy, tag
				m.modTag[tag] = r
			}
		case s.qty > 1 && m.rng.IntN(2) == 0:
			m.sendModify(r, s.price, s.qty-uint64(1+m.rng.IntN(int(s.qty-1))))
		default:
			m.sendModify(r, s.price, m.size()*uint64(1+r.lvl/2))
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
