package bots

import (
	"context"
	"math"
	"math/rand/v2"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// informed is a trader who knows the fundamental value (with a little noise)
// and trades when the market is mispriced by more than its threshold, with
// marketable limits that never pay past the value. It is the only link
// between the hidden value and the book: after news, informed flow sweeps
// stale quotes, makers get adversely selected, widen and re-centre, and the
// price walks to its new level over a few seconds rather than teleporting.
type informed struct {
	*base
	sym      uint32
	feed     *Feed
	value    *Value
	rng      *rand.Rand
	cr       credits
	thBps    float64 // minimum mispricing worth trading
	clip     float64 // typical order size
	inFlight uint64  // tag of the working IOC, 0 if none
}

func newInformed(b *base, sym uint32, feed *Feed, value *Value, rate float64, seed uint64) *informed {
	r := rand.New(rand.NewPCG(seed, 0x1f0))
	return &informed{base: b, sym: sym, feed: feed, value: value, rng: r,
		cr:    credits{rate: rate, burst: max(3, rate/20)},
		thBps: 1.5 + 3*r.Float64(),
		clip:  20 * math.Exp(0.5*r.NormFloat64()),
	}
}

func (t *informed) loop(ctx context.Context) {
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	connected := false
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-t.events:
			switch ev.kind {
			case evConnect:
				connected = true
			case evDisconnect:
				connected, t.inFlight = false, 0
			case evFill:
				if ev.tag == t.inFlight && ev.leaves == 0 {
					t.inFlight = 0
				}
			case evCancelled, evReject:
				if ev.tag == t.inFlight {
					t.inFlight = 0
				}
			}
		case now := <-tick.C:
			t.cr.refill(now)
			if connected && t.inFlight == 0 {
				t.act()
			}
		}
	}
}

func (t *informed) act() {
	v := t.feed.View(t.sym)
	if !v.Ready || v.Bid == 0 || v.Ask == 0 {
		return
	}
	micro, _ := v.Micro()
	val := float64(t.value.Get()) * (1 + 0.3e-4*t.rng.NormFloat64()) // a noisy signal
	mis := (val - micro) / micro * 1e4                               // bp
	if math.Abs(mis) < t.thBps || !t.cr.take() {
		return
	}
	// Bigger mispricing, bigger orders; stop at a price that keeps an edge.
	qty := uint64(math.Max(1, math.Round(t.clip*math.Min(math.Abs(mis)/t.thBps, 5)*math.Exp(0.3*t.rng.NormFloat64()))))
	edge := val * 0.3 * t.thBps / 1e4
	tag := t.nextTag()
	o := wire.NewOrder{ClientTag: tag, Symbol: t.sym, Qty: qty, TIF: wire.IOC}
	if mis > 0 {
		o.Side, o.Price = wire.Buy, int64(math.Floor(val-edge))
		if o.Price < v.Ask {
			return
		}
	} else {
		o.Side, o.Price = wire.Sell, int64(math.Ceil(val+edge))
		if o.Price > v.Bid {
			return
		}
	}
	if t.newOrder(o) {
		t.inFlight = tag
	}
}
