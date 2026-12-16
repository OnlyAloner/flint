// Package bots is a small agent-based market for the live demo. Every agent
// is its own engine session with CANCEL_ON_DISCONNECT:
//
//   - a latent fundamental value per symbol (value.go) with clustered
//     volatility, fat tails and news jumps — seen only by informed traders;
//   - market makers (maker.go) quoting a ladder around the observed
//     microprice, skewed by inventory, widened by volatility and toxicity;
//   - an uninformed crowd (noise.go) with self-exciting arrivals,
//     heavy-tailed sizes and power-law placement of passive orders;
//   - informed traders (informed.go) who trade mispricing and so pull the
//     market to the value;
//   - whales (whale.go) working parent orders many times the book's depth
//     over minutes: POV slicing with sweeps, icebergs, walls.
//
// Market data comes from one shared feed session (view.go). Every agent
// measures request → Ack/Modified/Reject round trips.
package bots

import (
	"context"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/OnlyAloner/flint/gateway/internal/hist"
	"github.com/OnlyAloner/flint/gateway/internal/wire"
)

// Symbol is an engine symbol and its starting fair value in ticks.
type Symbol struct {
	ID  uint32
	Mid int64
}

// Config configures a bot swarm.
type Config struct {
	Addr              string
	Symbols           []Symbol
	MaxPrice          int64
	Rate              float64 // total messages per second across all bots
	TakerShare        float64 // fraction of Rate given to takers (default 0.25)
	MakersPerSymbol   int
	Takers            int // uninformed "crowd" sessions (each trades every symbol)
	InformedPerSymbol int
	WhalesPerSymbol   int
	WhaleIdle         time.Duration // mean pause between a whale's campaigns (default 2m)
	Levels            int           // quote levels per side per maker
	ReportEvery       time.Duration // latency log period
	Workers           int           // goroutines that drive the agents (default: GOMAXPROCS/2)
	Seed              uint64
	Logger            *slog.Logger

	whaleStyles []whaleStyle // tests: the styles whales may pick (default: all)
}

// Report is one latency/throughput sample, as logged every ReportEvery.
type Report struct {
	Sent, Fills, Rejects uint64
	RejectsBy            [8]uint64 // by wire.RejectReason
	WhaleQty             uint64    // lots filled by whales
	WhaleCampaigns       uint64    // whale campaigns finished
	Elapsed              time.Duration
	RTT                  *hist.Histogram
}

func (r Report) String() string {
	secs := r.Elapsed.Seconds()
	rej := fmt.Sprint(r.Rejects)
	if r.Rejects > 0 {
		var parts []string
		for reason, n := range r.RejectsBy {
			if n > 0 {
				parts = append(parts, fmt.Sprintf("%v: %d", wire.RejectReason(reason), n))
			}
		}
		rej += " (" + strings.Join(parts, ", ") + ")"
	}
	return fmt.Sprintf("sent %.0f msg/s, fills %.0f/s, rejects %s, whales %.0f lots/s | rtt p50=%s p99=%s p99.9=%s max=%s (n=%d)",
		float64(r.Sent)/secs, float64(r.Fills)/secs, rej, float64(r.WhaleQty)/secs,
		hist.Fmt(r.RTT.Quantile(0.5)), hist.Fmt(r.RTT.Quantile(0.99)),
		hist.Fmt(r.RTT.Quantile(0.999)), hist.Fmt(r.RTT.Max()), r.RTT.Count())
}

// Run starts the swarm and blocks until ctx ends. onReport, if non-nil, is
// called with each periodic sample (it is also logged).
func Run(ctx context.Context, cfg Config, onReport func(Report)) error {
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.ReportEvery <= 0 {
		cfg.ReportEvery = 10 * time.Second
	}
	if cfg.WhaleIdle <= 0 {
		cfg.WhaleIdle = 2 * time.Minute
	}
	nMakers := cfg.MakersPerSymbol * len(cfg.Symbols)
	if nMakers+cfg.Takers == 0 {
		return fmt.Errorf("bots: nothing to run")
	}
	// Makers carry most of the flow (quotes and requotes), takers the rest.
	share := cfg.TakerShare
	if share <= 0 || share >= 1 {
		share = 0.25
	}
	makerRate, takerRate := cfg.Rate*(1-share), cfg.Rate*share
	if cfg.Takers == 0 {
		makerRate = cfg.Rate
	}
	if nMakers == 0 {
		takerRate = cfg.Rate
	}

	values := make([]*Value, len(cfg.Symbols))
	ids := make([]uint32, len(cfg.Symbols))
	mids := make([]int64, len(cfg.Symbols))
	for i, s := range cfg.Symbols {
		values[i] = NewValue(s.Mid, cfg.MaxPrice, DefaultValueParams)
		ids[i], mids[i] = s.ID, s.Mid
	}
	feed := NewFeed(cfg.Addr, ids, cfg.Logger)

	var wg sync.WaitGroup
	var all []*base
	nw := cfg.Workers
	if nw <= 0 {
		nw = max(1, min(16, runtime.GOMAXPROCS(0)/2))
	}
	muxes := make([]*mux, nw)
	for i := range muxes {
		muxes[i] = newMux(fmt.Sprintf("worker-%d", i), cfg.Addr, cfg.Logger)
	}
	start := func(b *base, a agent) {
		muxes[len(all)%nw].add(b, a)
		all = append(all, b)
	}
	wg.Go(func() { feed.Run(ctx) })
	wg.Go(func() { evolve(ctx, values, DefaultValueParams, cfg.Seed) })
	for i, s := range cfg.Symbols {
		for k := range cfg.MakersPerSymbol {
			b := newBase(fmt.Sprintf("mm-%d-%d", s.ID, k))
			m := newMaker(b, s.ID, feed, s.Mid, cfg.Levels, makerRate/float64(nMakers), cfg.Seed+uint64(100*i+k))
			start(b, m)
		}
	}
	// The aggressive budget: most of it is the uninformed crowd, a slice is
	// informed flow (it needs little: it only trades when the price is off).
	noiseRate, infRate := takerRate*0.85, takerRate*0.15
	if cfg.InformedPerSymbol == 0 {
		noiseRate = takerRate
	}
	for k := range cfg.Takers {
		b := newBase(fmt.Sprintf("crowd-%d", k))
		n := newNoiseTrader(b, feed, ids, mids, noiseRate/float64(cfg.Takers), cfg.Seed+uint64(1000+k))
		start(b, n)
	}
	for i, s := range cfg.Symbols {
		for k := range cfg.InformedPerSymbol {
			b := newBase(fmt.Sprintf("informed-%d-%d", s.ID, k))
			n := newInformed(b, s.ID, feed, values[i], infRate/float64(cfg.InformedPerSymbol*len(cfg.Symbols)),
				cfg.Seed+uint64(2000+10*i+k))
			start(b, n)
		}
	}

	// Whales send a few dozen messages a second each, outside the rate budget.
	var whales []*whale
	for i, s := range cfg.Symbols {
		for k := range cfg.WhalesPerSymbol {
			name := fmt.Sprintf("whale-%d-%d", s.ID, k)
			b := newBase(name)
			w := newWhale(b, s.ID, feed, values[i], s.Mid, cfg.WhaleIdle, cfg.Logger.With("bot", name),
				cfg.Seed+uint64(3000+10*i+k))
			w.styles = cfg.whaleStyles
			whales = append(whales, w)
			start(b, w)
		}
	}

	runWorkers(ctx, &wg, muxes)

	wg.Go(func() {
		tick := time.NewTicker(cfg.ReportEvery)
		defer tick.Stop()
		last := time.Now()
		var prevSent, prevFills, prevRej, prevWhale, prevCamp uint64
		var prevBy [8]uint64
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-tick.C:
				r := Report{Elapsed: now.Sub(last), RTT: hist.New()}
				var sent, fills, rej uint64
				for _, b := range all {
					sent += b.sent.Load()
					fills += b.fills.Load()
					rej += b.rejects.Load()
					b.drainLatency(r.RTT)
					for i := range r.RejectsBy {
						r.RejectsBy[i] += b.rejectsBy[i].Load()
					}
				}
				for i := range r.RejectsBy {
					r.RejectsBy[i], prevBy[i] = r.RejectsBy[i]-prevBy[i], r.RejectsBy[i]
				}
				var wq, wc uint64
				for _, w := range whales {
					wq += w.filled.Load()
					wc += w.campaigns.Load()
				}
				r.WhaleQty, r.WhaleCampaigns, prevWhale, prevCamp = wq-prevWhale, wc-prevCamp, wq, wc
				r.Sent, r.Fills, r.Rejects = sent-prevSent, fills-prevFills, rej-prevRej
				prevSent, prevFills, prevRej, last = sent, fills, rej, now
				cfg.Logger.Info("bots: " + r.String())
				if onReport != nil {
					onReport(r)
				}
			}
		}
	})
	wg.Wait()
	return ctx.Err()
}

// agent is anything the workers drive: it reads its inbox, decides and
// queues orders in step; the worker flushes the shared connection after.
type agent interface {
	step(now time.Time)
}

// AgentTick is how often every agent is stepped.
const AgentTick = 2 * time.Millisecond

// runWorkers drives each mux's agents from one goroutine with one ticker,
// instead of a goroutine, a channel and a timer per agent: at ~1 M msg/s the
// scheduler handoffs, not the trading logic, were most of the CPU.
func runWorkers(ctx context.Context, wg *sync.WaitGroup, muxes []*mux) {
	for _, m := range muxes {
		wg.Go(func() { m.run(ctx) })
		wg.Go(func() {
			t := time.NewTicker(AgentTick)
			defer t.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case now := <-t.C:
					for _, a := range m.agents {
						a.step(now)
					}
					_ = m.sess.Flush() // one write for the whole worker
				}
			}
		})
	}
}
