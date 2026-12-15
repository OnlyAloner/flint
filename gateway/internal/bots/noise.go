package bots

import (
	"container/heap"
	"math"
	"math/rand/v2"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// noiseTrader is the retail / uninformed crowd, one engine session that
// trades every symbol. Its arrivals follow stylized facts of real order flow:
//
//   - clustered in time: a Hawkes process (each order raises the intensity
//     for a moment), modulated by a slow activity regime and by volatility
//     (busy markets attract more orders);
//   - order sizes are heavy-tailed (Pareto, α ≈ 1.5): mostly small, now and
//     then a big one;
//   - aggressive orders are mostly marketable limits a few ticks through the
//     touch, rarely true market orders, so a single retail order does not
//     sweep the book;
//   - passive orders land at a distance from the best price drawn from a
//     power law (Bouchaud et al.: P(δ) ∝ δ^-(1+μ), μ ≈ 0.6), which builds the
//     familiar hump-shaped depth profile, and are cancelled after a random
//     lifetime that grows with distance;
//   - some traders chase the last second's move, some fade it.
type noiseTrader struct {
	*base
	feed  *Feed
	syms  []uint32
	mids  []int64
	rng   *rand.Rand
	cr    credits
	trend float64 // > 0 trend follower, < 0 contrarian

	connected bool
	last      time.Time
	mu        float64   // baseline arrivals per second, per symbol
	excite    []float64 // Hawkes excitation per symbol (arrivals per second)
	actX      float64   // log activity, Ornstein–Uhlenbeck
	resting   map[uint64]*restOrder
	expiry    expiryHeap
}

type restOrder struct {
	sym uint32
	id  uint64 // 0 until acked
}

const (
	noiseTick   = 5 * time.Millisecond
	hawkesAlpha = 1.2 // jump in intensity per arrival (1/s)
	hawkesBeta  = 2.0 // decay rate (1/s); branching ratio α/β = 0.6
	maxResting  = 4000
)

func newNoiseTrader(b *base, feed *Feed, syms []uint32, mids []int64, rate float64, seed uint64) *noiseTrader {
	r := rand.New(rand.NewPCG(seed, 0x0153))
	n := &noiseTrader{base: b, feed: feed, syms: syms, mids: mids, rng: r,
		cr:      credits{rate: rate, burst: max(10, rate/20)},
		trend:   2*r.Float64() - 1,
		excite:  make([]float64, len(syms)),
		resting: make(map[uint64]*restOrder),
	}
	// Each arrival costs ~1.5 messages on average (passive orders are later
	// cancelled), and self-excitation multiplies the baseline by 1/(1-0.6).
	n.mu = rate / 1.5 * (1 - hawkesAlpha/hawkesBeta) / float64(len(syms))
	return n
}

// step runs every worker tick; arrivals are drawn for the time elapsed since
// the previous step.
func (n *noiseTrader) step(now time.Time) {
	for _, ev := range n.drain() {
		switch ev.kind {
		case evConnect:
			n.connected = true
		case evDisconnect:
			n.connected = false
			clear(n.resting)
			n.expiry = n.expiry[:0]
		default:
			n.apply(ev)
		}
	}
	dt := noiseTick.Seconds()
	if !n.last.IsZero() {
		dt = min(now.Sub(n.last).Seconds(), 0.1)
	}
	n.last = now
	n.cr.refill(now)
	// Activity regime: mean-reverting in log space, half-life ~1 min.
	n.actX += -0.012*n.actX*dt + 0.11*math.Sqrt(dt)*n.rng.NormFloat64()
	if !n.connected {
		return
	}
	n.cancelExpired(now)
	for i, sym := range n.syms {
		v := n.feed.View(sym)
		volBoost := math.Min(math.Max(math.Pow(math.Max(v.VolBps, 0.1)/3, 0.7), 0.5), 4)
		lambda := n.mu*math.Exp(n.actX)*volBoost + n.excite[i]
		k := poisson(n.rng, lambda*dt)
		for range k {
			if !n.cr.take() {
				break
			}
			n.arrive(i, sym, v, now)
			n.excite[i] += hawkesAlpha
		}
		n.excite[i] *= math.Exp(-hawkesBeta * dt)
	}
}

// poisson draws a Poisson variate (Knuth; fine for the small means here).
func poisson(r *rand.Rand, mean float64) int {
	if !(mean > 0) { // also catches NaN, which would never end the loop below
		return 0
	}
	if mean > 30 {
		return max(0, int(math.Round(mean+math.Sqrt(mean)*r.NormFloat64())))
	}
	l, k, p := math.Exp(-mean), 0, 1.0
	for {
		p *= r.Float64()
		if p <= l {
			return k
		}
		k++
	}
}

// pareto draws from a Pareto(xm, a) distribution, capped.
func pareto(r *rand.Rand, xm, a, limit float64) uint64 {
	x := xm * math.Pow(1-r.Float64(), -1/a)
	return uint64(math.Max(1, math.Round(math.Min(x, limit))))
}

func (n *noiseTrader) arrive(i int, sym uint32, v *View, now time.Time) {
	ref, ok := v.Micro()
	if !ok || !v.Ready {
		ref = float64(n.mids[i])
	}
	// Side: a coin, tilted by the last second's move for trend followers and
	// against it for contrarians.
	z := 0.0
	if s := v.VolBps / 1e4; s > 0 {
		z = math.Tanh(v.Ret1s / s)
	}
	side := wire.Sell
	if n.rng.Float64() < 0.5+0.2*n.trend*z {
		side = wire.Buy
	}
	tag := n.nextTag()
	if n.rng.Float64() < 0.45 { // aggressive
		o := wire.NewOrder{ClientTag: tag, Symbol: sym, Side: side, TIF: wire.IOC,
			Qty: pareto(n.rng, 2, 1.5, 3000)}
		switch {
		case n.rng.IntN(25) == 0:
			o.OrdType = wire.Market
			o.Qty = min(o.Qty, 400)
		case side == wire.Buy && v.Ask > 0:
			o.Price = v.Ask + int64(geometric(n.rng, 0.6, 5))
		case side == wire.Sell && v.Bid > 0:
			o.Price = max(1, v.Bid-int64(geometric(n.rng, 0.6, 5)))
		default:
			return // nothing to hit
		}
		n.newOrder(o)
		return
	}

	// Passive: distance from our side's best, power-law distributed.
	if len(n.resting) >= maxResting {
		return
	}
	bp := math.Max(ref/1e4, 0.4)
	d := math.Floor(bp * 0.8 * (math.Pow(1-n.rng.Float64(), -1/0.6) - 1))
	d = math.Min(d, 400)
	var px int64
	if side == wire.Buy {
		best := v.Bid
		if best == 0 {
			best = int64(math.Floor(ref - bp))
		}
		px = best - int64(d)
		if d == 0 && v.Ask > 0 && v.Ask-v.Bid > 1 && n.rng.IntN(4) == 0 {
			px = v.Bid + 1 // improve the touch when the spread is wide
		}
		if v.Ask > 0 {
			px = min(px, v.Ask-1)
		}
	} else {
		best := v.Ask
		if best == 0 {
			best = int64(math.Ceil(ref + bp))
		}
		px = best + int64(d)
		if d == 0 && v.Bid > 0 && v.Ask-v.Bid > 1 && n.rng.IntN(4) == 0 {
			px = v.Ask - 1
		}
		if v.Bid > 0 {
			px = max(px, v.Bid+1)
		}
	}
	if px < 1 {
		return
	}
	o := wire.NewOrder{ClientTag: tag, Symbol: sym, Side: side, Price: px, Qty: pareto(n.rng, 3, 1.5, 2000)}
	if n.newOrder(o) {
		n.resting[tag] = &restOrder{sym: sym}
		life := time.Duration((2 + 0.05*d) * -math.Log(1-n.rng.Float64()) * float64(time.Second))
		heap.Push(&n.expiry, expiry{at: now.Add(life), tag: tag})
	}
}

func geometric(r *rand.Rand, p float64, limit int) int {
	k := 0
	for k < limit && r.Float64() > p {
		k++
	}
	return k
}

func (n *noiseTrader) cancelExpired(now time.Time) {
	for n.expiry.Len() > 0 && n.expiry[0].at.Before(now) {
		e := heap.Pop(&n.expiry).(expiry)
		o, ok := n.resting[e.tag]
		if !ok {
			continue // already filled or cancelled
		}
		if o.id == 0 || !n.cr.take() {
			heap.Push(&n.expiry, expiry{at: now.Add(50 * time.Millisecond), tag: e.tag})
			return
		}
		n.cancel(wire.Cancel{ClientTag: n.nextTag(), OrderID: o.id, Symbol: o.sym})
	}
}

func (n *noiseTrader) apply(ev event) {
	o, ok := n.resting[ev.tag]
	if !ok {
		return
	}
	switch ev.kind {
	case evAck:
		o.id = ev.id
	case evFill:
		if ev.leaves == 0 {
			delete(n.resting, ev.tag)
		}
	case evCancelled, evReject:
		delete(n.resting, ev.tag)
	}
}

type expiry struct {
	at  time.Time
	tag uint64
}

type expiryHeap []expiry

func (h expiryHeap) Len() int           { return len(h) }
func (h expiryHeap) Less(i, j int) bool { return h[i].at.Before(h[j].at) }
func (h expiryHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *expiryHeap) Push(x any)        { *h = append(*h, x.(expiry)) }
func (h *expiryHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}
