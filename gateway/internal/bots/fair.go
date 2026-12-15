package bots

import (
	"context"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

// Fair is a symbol's hidden "true" price that all bots trade around: a
// mean-reverting random walk with occasional jumps. Makers quote around it,
// takers lean on it, so the traded price follows it with realistic noise.
type Fair struct {
	mid  int64 // anchor the walk reverts to
	cap  int64 // exclusive upper bound (engine max price)
	tick atomic.Int64
}

// NewFair starts a fair value at mid.
func NewFair(mid, maxPrice int64) *Fair {
	f := &Fair{mid: mid, cap: maxPrice}
	f.tick.Store(mid)
	return f
}

// Get returns the current fair value in ticks.
func (f *Fair) Get() int64 { return f.tick.Load() }

// step advances the walk by one interval.
func (f *Fair) step(r *rand.Rand, vol, jumpProb float64) {
	cur := float64(f.tick.Load())
	mid := float64(f.mid)
	next := cur + r.NormFloat64()*vol*cur // diffusion
	next -= 0.002 * (cur - mid)           // weak pull back to the anchor
	if r.Float64() < jumpProb {           // news: a 0.3–1.2% gap
		size := (0.003 + 0.009*r.Float64()) * cur
		if r.IntN(2) == 0 {
			size = -size
		}
		next += size
	}
	lo, hi := mid*0.5, min(mid*1.5, float64(f.cap-1))
	f.tick.Store(int64(math.Round(min(max(next, lo), hi))))
}

// walk moves every fair value every interval until ctx ends.
func walk(ctx context.Context, fairs []*Fair, seed uint64, interval time.Duration) {
	r := rand.New(rand.NewPCG(seed, 0xfa17))
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			for _, f := range fairs {
				f.step(r, 0.00012, 0.0005)
			}
		}
	}
}
