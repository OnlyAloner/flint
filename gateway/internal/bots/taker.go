package bots

import (
	"context"
	"math"
	"math/rand/v2"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// taker removes liquidity in bursts: IOC limits a little through the fair
// value and the occasional market order, alternating between "flows" that
// lean one way for a while, like an execution algo working a parent order.
type taker struct {
	*base
	syms  []uint32
	fairs []*Fair
	rng   *rand.Rand
	cr    credits
	bias  float64 // P(buy) of the current flow
	flowN int     // orders left in the current flow
}

func newTaker(b *base, syms []uint32, fairs []*Fair, rate float64, seed uint64) *taker {
	return &taker{base: b, syms: syms, fairs: fairs,
		rng: rand.New(rand.NewPCG(seed, 0x7a6e)),
		cr:  credits{rate: rate, burst: max(20, rate)}}
}

func (t *taker) loop(ctx context.Context) {
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	connected := false
	burst := 0
	for {
		select {
		case <-ctx.Done():
			return
		case ev := <-t.events:
			switch ev.kind {
			case evConnect:
				connected = true
			case evDisconnect:
				connected = false
			}
		case now := <-tick.C:
			t.cr.refill(now)
			if !connected {
				continue
			}
			// Spend all credits earned this tick in random-sized bursts, so the
			// configured rate is reachable at any tick length.
			for {
				if burst == 0 {
					burst = 2 + t.rng.IntN(12)
				}
				if t.cr.n < float64(burst) {
					break
				}
				for range burst {
					t.cr.take()
					t.fire()
				}
				burst = 0
			}
		}
	}
}

func (t *taker) fire() {
	if t.flowN == 0 {
		t.flowN = 5 + t.rng.IntN(40)
		t.bias = 0.2 + 0.6*t.rng.Float64()
	}
	t.flowN--
	i := t.rng.IntN(len(t.syms))
	fair := t.fairs[i].Get()
	side := wire.Sell
	if t.rng.Float64() < t.bias {
		side = wire.Buy
	}
	unit := max(1, float64(fair)*0.0001)
	through := int64(math.Round(unit * 4 * t.rng.Float64()))
	o := wire.NewOrder{ClientTag: t.nextTag(), Symbol: t.syms[i], Side: side, TIF: wire.IOC,
		Qty: uint64(max(1, math.Round(math.Exp(t.rng.NormFloat64()*0.9+2.3))))}
	switch {
	case t.rng.IntN(12) == 0:
		o.OrdType = wire.Market
	case side == wire.Buy:
		o.Price = fair + through
	default:
		o.Price = max(1, fair-through)
	}
	t.newOrder(o)
}
