package bots

import (
	"log/slog"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// whale is a large, patient trader working a parent ("meta") order that is
// many times what the book shows: a fund rebalancing, not someone with a
// view on the next minute. It never sees the hidden value. It alternates
// between long idle spells and campaigns; each campaign picks a side (tilted
// towards buying below the symbol's starting price and selling above it), a
// size scaled to the volume it has observed, a deadline and a limit price it
// will not pay past, and one of three execution styles:
//
//   - slicer: aggressive child IOCs that keep a target share of the traded
//     volume (POV), sometimes opening with a block that sweeps several
//     levels, and catching up when it falls behind a time schedule;
//   - iceberg: a modest visible clip pegged to its side's best price,
//     refreshed as soon as it fills — the tape shows the same price traded
//     again and again while the book never looks big;
//   - wall: one big resting order a few bp behind the touch that holds the
//     price like a support/resistance line until it is eaten or expires,
//     trailing the market if it runs away.
//
// Iceberg and wall fall back to slicing when they are far behind schedule.
// Makers absorb the one-sided flow, skew against their inventory and so walk
// the price in the whale's direction; once the campaign is over informed
// traders pull it back towards the value, except for a permanent part: a
// share of the whale's slippage is folded into the value (Value.Nudge), as
// persistent order flow carries information.
type whale struct {
	*base
	sym    uint32
	feed   *Feed
	value  *Value
	anchor float64 // the symbol's starting price
	log    *slog.Logger
	rng    *rand.Rand
	cr     credits
	idle   time.Duration // mean pause between campaigns
	styles []whaleStyle  // if set, campaigns pick only these (tests)

	connected bool
	next      time.Time // next decision
	idleUntil time.Time
	c         *campaign

	volRate float64 // EWMA of public traded volume, lots per second
	volLast uint64
	volAt   time.Time

	ioc       uint64 // tag of the aggressive child in flight, 0 if none
	iocQty    uint64 // its leaves
	rest      uint64 // tag of the resting child (clip or wall), 0 if none
	restID    uint64 // 0 until acked
	restPx    int64
	restQty   uint64 // leaves
	pend      uint64 // tag of the Modify/Cancel in flight on the resting child
	lastPeg   time.Time
	campaigns atomic.Uint64 // campaigns finished
	filled    atomic.Uint64 // lots filled, all campaigns
}

type whaleStyle uint8

const (
	whaleSlicer whaleStyle = iota
	whaleIceberg
	whaleWall
)

func (s whaleStyle) String() string {
	switch s {
	case whaleSlicer:
		return "slicer"
	case whaleIceberg:
		return "iceberg"
	}
	return "wall"
}

// campaign is one parent order.
type campaign struct {
	side     wire.Side
	style    whaleStyle
	total    uint64
	done     uint64
	notional float64 // Σ price × qty of fills
	start    time.Time
	deadline time.Time
	arrival  float64 // microprice when the campaign started
	limit    int64   // never buys above / sells below this
	pov      float64 // target share of the traded volume
	vol0     uint64  // public volume at the start
	wallBps  float64 // wall: distance behind the touch
	slices   int     // aggressive children sent
	blocks   int     // of which opening blocks
}

const whaleDecide = 50 * time.Millisecond

func newWhale(b *base, sym uint32, feed *Feed, value *Value, mid int64, idle time.Duration, log *slog.Logger, seed uint64) *whale {
	r := rand.New(rand.NewPCG(seed, 0x3a1e))
	return &whale{base: b, sym: sym, feed: feed, value: value, anchor: float64(mid), log: log, rng: r,
		cr:   credits{rate: 40, burst: 8},
		idle: idle,
	}
}

func (w *whale) step(now time.Time) {
	for _, ev := range w.drain() {
		switch ev.kind {
		case evConnect:
			w.connected = true
			// The first campaign comes soon, so a fresh demo shows one.
			w.idleUntil = now.Add(time.Duration((0.05 + 0.25*w.rng.Float64()) * float64(w.idle)))
		case evDisconnect:
			w.connected = false
			if w.c != nil {
				w.finish(now, "disconnected")
			}
			w.ioc, w.iocQty = 0, 0 // the engine cancelled everything
			w.clearRest()
		default:
			w.apply(ev)
		}
	}
	if now.Before(w.next) {
		return
	}
	w.next = now.Add(whaleDecide + time.Duration(w.rng.IntN(int(whaleDecide))))
	w.cr.refill(now)
	v := w.feed.View(w.sym)
	w.measure(now, v)
	if !w.connected || !v.Ready {
		return
	}
	if w.c == nil {
		w.cleanup()
		if now.After(w.idleUntil) && w.rest == 0 && w.ioc == 0 {
			w.begin(now, v)
		}
		return
	}
	c := w.c
	if c.done >= c.total || now.After(c.deadline) {
		w.finish(now, "")
		w.cleanup()
		return
	}
	switch c.style {
	case whaleSlicer:
		w.slice(now, v, false)
	case whaleIceberg:
		w.iceberg(now, v)
	case whaleWall:
		w.wall(now, v)
	}
}

// measure keeps an EWMA of the public volume rate, which sizes campaigns.
func (w *whale) measure(now time.Time, v *View) {
	if w.volAt.IsZero() || v.Volume < w.volLast {
		w.volAt, w.volLast = now, v.Volume
		return
	}
	dt := now.Sub(w.volAt).Seconds()
	if dt < 1 {
		return
	}
	r := float64(v.Volume-w.volLast) / dt
	if w.volRate == 0 {
		w.volRate = r
	} else {
		w.volRate += 0.15 * (r - w.volRate)
	}
	w.volAt, w.volLast = now, v.Volume
}

func (w *whale) begin(now time.Time, v *View) {
	ref, ok := v.Micro()
	if !ok || w.volRate <= 0 {
		return
	}
	r := w.rng
	dur := time.Duration((0.25 + r.Float64()) * float64(w.idle))
	c := &campaign{
		start: now, deadline: now.Add(dur), arrival: ref, vol0: v.Volume,
		pov: 0.08 + 0.17*r.Float64(),
	}
	c.total = uint64(math.Max(10, math.Round(c.pov*w.volRate*dur.Seconds()*math.Exp(0.4*r.NormFloat64()))))
	// A liquidity trader, but one that buys cheap and sells dear: the tilt
	// also keeps weeks of campaigns from walking the price out of range.
	pBuy := 0.5 - 0.4*math.Tanh(math.Log(ref/w.anchor)/0.1)
	c.side = wire.Sell
	if r.Float64() < pBuy {
		c.side = wire.Buy
	}
	switch x := r.Float64(); {
	case x < 0.45:
		c.style = whaleSlicer
	case x < 0.8:
		c.style = whaleIceberg
	default:
		c.style = whaleWall
	}
	if len(w.styles) > 0 {
		c.style = w.styles[r.IntN(len(w.styles))]
	}
	if c.style == whaleWall {
		c.total = max(c.total/2, 10)
		c.wallBps = 3 + 5*r.Float64()
	}
	maxBps := 15 + 35*r.Float64()
	if c.side == wire.Buy {
		c.limit = int64(math.Ceil(ref * (1 + maxBps/1e4)))
	} else {
		c.limit = max(1, int64(math.Floor(ref*(1-maxBps/1e4))))
	}
	w.c = c
	w.log.Info("whale: campaign", "sym", w.sym, "side", c.side, "style", c.style, "qty", c.total,
		"for", dur.Round(time.Second), "limit", c.limit, "arrival", int64(ref))
	if c.style == whaleSlicer && r.Float64() < 0.35 {
		w.slice(now, v, true) // open with a block
	}
}

// finish ends the campaign: whatever is left is abandoned, a share of the
// slippage becomes permanent.
func (w *whale) finish(now time.Time, why string) {
	c := w.c
	w.c = nil
	w.idleUntil = now.Add(time.Duration((0.5 + w.rng.ExpFloat64()) * float64(w.idle)))
	w.campaigns.Add(1)
	avg, slip := 0.0, 0.0
	if c.done > 0 {
		avg = c.notional / float64(c.done)
		slip = math.Log(avg / c.arrival) // + when the price was pushed up
		if (c.side == wire.Buy) == (slip > 0) {
			w.value.Nudge(0.5 * math.Min(math.Abs(slip), 0.005) * math.Copysign(1, slip))
		}
	}
	if why == "" {
		why = "deadline"
		if c.done >= c.total {
			why = "filled"
		}
	}
	w.log.Info("whale: done", "sym", w.sym, "side", c.side, "style", c.style, "filled", c.done, "of", c.total,
		"avg", math.Round(avg), "slippage_bp", math.Round(slip*1e5)/10, "slices", c.slices, "blocks", c.blocks,
		"took", now.Sub(c.start).Round(time.Second), "why", why)
}

// cleanup pulls a resting child that outlived its campaign.
func (w *whale) cleanup() {
	if w.c == nil && w.rest != 0 && w.restID != 0 && w.pend == 0 && w.cr.take() {
		w.sendCancel()
	}
}

// behind is how far the campaign lags its schedule: a share of the volume
// traded since it started, and at least 80 % of a straight time schedule.
func (w *whale) behind(now time.Time, v *View) uint64 {
	c := w.c
	frac := now.Sub(c.start).Seconds() / c.deadline.Sub(c.start).Seconds()
	target := math.Max(c.pov*float64(v.Volume-c.vol0), 0.8*frac*float64(c.total))
	target = math.Min(target, float64(c.total))
	if t := uint64(target); t > c.done {
		return t - c.done
	}
	return 0
}

// slice sends one aggressive child for what the campaign lags behind (or, as
// an opening block, 10–25 % of the parent), limited by the campaign's limit.
func (w *whale) slice(now time.Time, v *View, block bool) {
	c := w.c
	if w.ioc != 0 || !w.cr.take() {
		return
	}
	qty := w.behind(now, v)
	slipBps := 1 + 2*w.rng.Float64()
	if block {
		qty = uint64(float64(c.total) * (0.1 + 0.15*w.rng.Float64()))
		slipBps = 5 + 10*w.rng.Float64()
	}
	// Never more than the parent: what rests is already working.
	qty = min(qty, c.total-min(c.total, c.done+w.restQty))
	if qty == 0 {
		return
	}
	o := wire.NewOrder{ClientTag: w.nextTag(), Symbol: w.sym, Side: c.side, Qty: qty, TIF: wire.IOC}
	if c.side == wire.Buy {
		if v.Ask == 0 || v.Ask > c.limit {
			return // nothing to buy within the limit: wait
		}
		o.Price = min(c.limit, v.Ask+int64(math.Ceil(float64(v.Ask)*slipBps/1e4)))
	} else {
		if v.Bid == 0 || v.Bid < c.limit {
			return
		}
		o.Price = max(c.limit, v.Bid-int64(math.Ceil(float64(v.Bid)*slipBps/1e4)))
	}
	if w.newOrder(o) {
		c.slices++
		if block {
			c.blocks++
		}
		w.ioc, w.iocQty = o.ClientTag, qty
	}
}

// iceberg keeps a small clip at its side's best price and refreshes it on
// fill; far behind schedule it also crosses the spread.
func (w *whale) iceberg(now time.Time, v *View) {
	c := w.c
	left := c.total - min(c.total, c.done+w.iocQty)
	best, touchQty := v.Bid, v.BidQty
	if c.side == wire.Sell {
		best, touchQty = v.Ask, v.AskQty
	}
	switch {
	case w.rest == 0:
		if best == 0 || left == 0 || !w.cr.take() {
			break
		}
		clip := uint64(math.Max(1, math.Round(float64(max(touchQty, 1))*(1+2*w.rng.Float64()))))
		w.place(w.clampLimit(best), min(clip, left))
	case w.restID != 0 && w.pend == 0 && best != 0 && now.Sub(w.lastPeg) > 200*time.Millisecond:
		// Someone improved the price ahead of the clip: join them.
		px := w.clampLimit(best)
		ahead := (c.side == wire.Buy && px > w.restPx) || (c.side == wire.Sell && px < w.restPx)
		if ahead && w.cr.take() {
			w.lastPeg = now
			w.sendModify(px, w.restQty)
		}
	}
	if w.behind(now, v) > left/3 {
		w.slice(now, v, false)
	}
}

// wall rests the bulk of the parent a few bp behind the touch.
func (w *whale) wall(now time.Time, v *View) {
	c := w.c
	ref, ok := v.Micro()
	if !ok {
		return
	}
	d := ref * c.wallBps / 1e4
	px := int64(math.Floor(ref - d))
	if c.side == wire.Sell {
		px = int64(math.Ceil(ref + d))
	}
	px = w.clampLimit(px)
	switch {
	case w.rest == 0:
		if left := c.total - min(c.total, c.done+w.iocQty); left > 0 && w.cr.take() {
			w.place(px, left)
		}
	case w.restID != 0 && w.pend == 0 && now.Sub(w.lastPeg) > time.Second:
		// Trail a market that ran away (never towards it: a wall that backs
		// off when approached would be spoofing).
		gap := float64(px - w.restPx)
		if c.side == wire.Sell {
			gap = -gap
		}
		if gap > d && w.cr.take() {
			w.lastPeg = now
			w.sendModify(px, w.restQty)
		}
	}
	// Late in the campaign a wall that nobody hit turns into slicing.
	frac := now.Sub(c.start).Seconds() / c.deadline.Sub(c.start).Seconds()
	if frac > 0.7 && w.behind(now, v) > (c.total-c.done)/2 {
		if w.restID != 0 && w.pend == 0 && w.restQty > 1 && w.cr.take() {
			w.sendModify(w.restPx, w.restQty/2) // size-down keeps its queue place
		}
		w.slice(now, v, false)
	}
}

func (w *whale) clampLimit(px int64) int64 {
	if w.c.side == wire.Buy {
		return max(1, min(px, w.c.limit))
	}
	return max(px, w.c.limit, 1)
}

func (w *whale) place(px int64, qty uint64) {
	if qty == 0 || px < 1 {
		return
	}
	tag := w.nextTag()
	if w.newOrder(wire.NewOrder{ClientTag: tag, Symbol: w.sym, Side: w.c.side, Price: px, Qty: qty}) {
		w.rest, w.restID, w.restPx, w.restQty = tag, 0, px, qty
	}
}

func (w *whale) sendModify(px int64, qty uint64) {
	tag := w.nextTag()
	if w.modify(wire.Modify{ClientTag: tag, OrderID: w.restID, NewPrice: px, NewQty: max(qty, 1), Symbol: w.sym}) {
		w.pend = tag
	}
}

func (w *whale) sendCancel() {
	tag := w.nextTag()
	if w.cancel(wire.Cancel{ClientTag: tag, OrderID: w.restID, Symbol: w.sym}) {
		w.pend = tag
	}
}

func (w *whale) onFill(price int64, qty uint64) {
	w.filled.Add(qty)
	if c := w.c; c != nil {
		c.done += qty
		c.notional += float64(price) * float64(qty)
	}
}

func (w *whale) apply(ev event) {
	switch ev.kind {
	case evAck:
		if ev.tag == w.rest {
			w.restID = ev.id
		}
	case evFill:
		switch ev.tag {
		case w.ioc:
			w.onFill(ev.price, ev.qty)
			w.iocQty = ev.leaves
			if ev.leaves == 0 {
				w.ioc = 0
			}
		case w.rest:
			w.onFill(ev.price, ev.qty)
			w.restQty = ev.leaves
			if ev.leaves == 0 {
				w.clearRest()
			}
		}
	case evCancelled:
		switch ev.tag {
		case w.ioc:
			w.ioc, w.iocQty = 0, 0
		case w.rest:
			w.clearRest()
		}
	case evModified:
		if ev.tag == w.pend {
			w.pend = 0
			w.restPx, w.restQty = ev.price, ev.qty
			if ev.qty == 0 {
				w.clearRest()
			}
		}
	case evReject:
		switch ev.tag {
		case w.ioc:
			w.ioc, w.iocQty = 0, 0
		case w.rest:
			w.clearRest()
		case w.pend:
			w.pend = 0 // raced a fill; if the order is gone, so is the clip
			if wire.RejectReason(ev.reason) == wire.RejectUnknownOrder {
				w.clearRest()
			}
		}
	}
}

func (w *whale) clearRest() { w.rest, w.restID, w.restQty, w.pend = 0, 0, 0, 0 }
