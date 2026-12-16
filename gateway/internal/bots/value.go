package bots

import (
	"context"
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"
)

// Value is a symbol's latent fundamental value. Nobody quotes around it
// directly: only informed traders observe it, and the traded price follows it
// because their orders move the book (price discovery). Makers see only the
// market.
//
// The process is a log-price random walk with
//   - GARCH(1,1) stochastic volatility, so calm and busy periods cluster;
//   - Student-t shocks (fat tails);
//   - rare "news" jumps, which also feed the variance and so leave a burst of
//     volatility behind them;
//   - a very weak pull towards the starting price and a hard ±40% band, so a
//     demo that runs for weeks stays in a sensible range.
type Value struct {
	anchor float64 // log of the starting price
	lo, hi float64 // log bounds
	logv   float64
	h      float64 // conditional variance of one step's log return

	ticks atomic.Int64
	sigma atomic.Uint64 // float64 bits: current per-step volatility
	nudge atomic.Int64  // pending log shift from other goroutines, in 1e-9 units
}

// ValueParams are per-step parameters (one step = ValueStep).
type ValueParams struct {
	Sigma    float64 // unconditional per-step volatility of log returns
	Alpha    float64 // GARCH reaction to the last shock
	Beta     float64 // GARCH persistence
	DF       float64 // Student-t degrees of freedom (> 2)
	JumpProb float64 // per step
	JumpSize float64 // median jump, as a log return
	Revert   float64 // per-step pull towards the anchor
}

// ValueStep is the time between steps of the value process.
const ValueStep = 100 * time.Millisecond

// DefaultValueParams: ~3 bp/s of volatility on average, regimes lasting tens
// of seconds, a news jump of ~0.4% every ~3 minutes.
var DefaultValueParams = ValueParams{
	Sigma:    0.0001,
	Alpha:    0.04,
	Beta:     0.955,
	DF:       4,
	JumpProb: 1.0 / 1800,
	JumpSize: 0.004,
	Revert:   1e-5,
}

// NewValue starts a value process at mid ticks; maxPrice is exclusive.
func NewValue(mid, maxPrice int64, p ValueParams) *Value {
	a := math.Log(float64(mid))
	v := &Value{anchor: a, logv: a, h: p.Sigma * p.Sigma,
		lo: a + math.Log(0.6), hi: math.Min(a+math.Log(1.4), math.Log(float64(maxPrice-1)))}
	v.ticks.Store(mid)
	v.sigma.Store(math.Float64bits(p.Sigma))
	return v
}

// Get returns the current value in ticks.
func (v *Value) Get() int64 { return v.ticks.Load() }

// Nudge shifts the value by a log return at its next step. It is how a
// whale's meta-order leaves a permanent part of its impact: big, persistent
// one-sided flow is itself information. Safe from any goroutine.
func (v *Value) Nudge(logRet float64) {
	if !math.IsNaN(logRet) && !math.IsInf(logRet, 0) {
		v.nudge.Add(int64(math.Round(math.Max(-0.05, math.Min(0.05, logRet)) * 1e9)))
	}
}

// Sigma returns the current per-step volatility (a log-return stdev).
func (v *Value) Sigma() float64 { return math.Float64frombits(v.sigma.Load()) }

// studentT draws a unit-variance Student-t variate.
func studentT(r *rand.Rand, df float64) float64 {
	z := r.NormFloat64()
	var chi float64
	n := int(df)
	for range n {
		x := r.NormFloat64()
		chi += x * x
	}
	t := z / math.Sqrt(chi/df)
	return t * math.Sqrt((df-2)/df)
}

func (v *Value) step(r *rand.Rand, p ValueParams) {
	eps := math.Sqrt(v.h) * studentT(r, p.DF)
	jump := 0.0
	if r.Float64() < p.JumpProb {
		jump = p.JumpSize * math.Exp(0.6*r.NormFloat64())
		if r.IntN(2) == 0 {
			jump = -jump
		}
	}
	shock := eps + jump
	omega := p.Sigma * p.Sigma * (1 - p.Alpha - p.Beta)
	v.h = omega + p.Alpha*shock*shock + p.Beta*v.h
	v.h = math.Min(v.h, 100*p.Sigma*p.Sigma) // keep a crash from exploding the variance
	v.logv += shock - p.Revert*(v.logv-v.anchor) + float64(v.nudge.Swap(0))*1e-9
	v.logv = math.Min(math.Max(v.logv, v.lo), v.hi)
	v.ticks.Store(int64(math.Round(math.Exp(v.logv))))
	v.sigma.Store(math.Float64bits(math.Sqrt(v.h)))
}

// evolve steps every value process until ctx ends.
func evolve(ctx context.Context, values []*Value, p ValueParams, seed uint64) {
	r := rand.New(rand.NewPCG(seed, 0x7a1e))
	t := time.NewTicker(ValueStep)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			for _, v := range values {
				v.step(r, p)
			}
		}
	}
}
